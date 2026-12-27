// Pulse evaluates one logical stream in Redis commit order across all replicas.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const window = 50
const history = "pulse:history"
const summary = "pulse:summary"

var (
	accepted  = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_events_total", Help: "Events committed to the window."})
	anomalies = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_anomalies_total", Help: "Events outside two standard deviations."})
	latency   = promauto.NewHistogram(prometheus.HistogramOpts{Name: "pulse_duration_seconds", Help: "POST handler time including Redis.", Buckets: []float64{.00025, .0005, .001, .002, .003, .005, .01, .02, .05, .1, .25, .5, 1}})
	failures  = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_failures_total", Help: "Failed POST requests."})
	hits      = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_cache_hits_total", Help: "Cached GET responses."})
)

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       *float64  `json:"cpu"`
	RPS       *float64  `json:"rps"`
}
type Result struct {
	Samples  int     `json:"samples"`
	Forecast float64 `json:"forecast_rps"`
	Sigma    float64 `json:"sigma"`
	Anomaly  bool    `json:"anomaly"`
	Ready    bool    `json:"ready"`
}

// Welford's algorithm avoids catastrophic cancellation on nearly constant signals.
func analyze(values []float64, current float64) Result {
	var mean, m2 float64
	for i, v := range values {
		d := v - mean
		mean += d / float64(i+1)
		m2 += d * (v - mean)
	}
	r := Result{Samples: len(values), Forecast: mean, Ready: len(values) == window}
	if len(values) > 0 {
		r.Sigma = math.Sqrt(m2 / float64(len(values)))
	}
	// With zero variance any nonzero deviation after warmup is a spike.
	r.Anomaly = r.Ready && math.Abs(current-mean) > 2*r.Sigma
	return r
}
func parseInput(w http.ResponseWriter, req *http.Request) (Metric, error) {
	var m Metric
	dec := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, err
	}
	if dec.Decode(new(any)) != io.EOF || m.Timestamp.IsZero() || m.CPU == nil || m.RPS == nil || *m.CPU < 0 || *m.CPU > 100 || *m.RPS < 0 || *m.RPS > 1e12 {
		return m, errors.New("invalid metric")
	}
	return m, nil
}

type job struct {
	ctx    context.Context
	metric Metric
	reply  chan outcome
}
type outcome struct {
	result Result
	err    error
}
type service struct {
	local localCache
	db    *redis.Client
	jobs  chan job
}

func numbers(rows []string) ([]float64, error) {
	values := make([]float64, len(rows))
	for i, s := range rows {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		values[i] = v
	}
	return values, nil
}
func (s *service) process(ctx context.Context, m Metric) (Result, error) {
	// MULTI/EXEC reads the preceding window, inserts one event and invalidates
	// the cached forecast atomically. No process-local state is lost on scale-up.
	pipe := s.db.TxPipeline()
	prev := pipe.LRange(ctx, history, 0, window-1)
	pipe.LPush(ctx, history, *m.RPS)
	pipe.LTrim(ctx, history, 0, window-1)
	pipe.Del(ctx, summary)
	pipe.Publish(ctx, invalidateChannel, "changed")
	body, _ := json.Marshal(m)
	pipe.Set(ctx, "pulse:last", body, 10*time.Minute)
	_, execErr := pipe.Exec(ctx)
	s.local.invalidate() // clear also on ambiguous commit errors
	if execErr != nil {
		return Result{}, execErr
	}
	vs, err := numbers(prev.Val())
	if err != nil {
		return Result{}, err
	}
	r := analyze(vs, *m.RPS)
	accepted.Inc()
	if r.Anomaly {
		anomalies.Inc()
	}
	return r, nil
}
func (s *service) worker() {
	for j := range s.jobs {
		r, err := s.process(j.ctx, j.metric)
		j.reply <- outcome{r, err}
	}
}
func (s *service) ingest(w http.ResponseWriter, req *http.Request) {
	timer := prometheus.NewTimer(latency)
	defer timer.ObserveDuration()
	fail := func(code int) { failures.Inc(); http.Error(w, http.StatusText(code), code) }
	m, err := parseInput(w, req)
	if err != nil {
		fail(400)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), time.Second)
	defer cancel()
	j := job{ctx, m, make(chan outcome, 1)}
	select {
	case s.jobs <- j:
	default:
		fail(429)
		return
	}
	select {
	case <-ctx.Done():
		fail(504)
	case out := <-j.reply:
		if out.err != nil {
			fail(503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out.result)
	}
}

// GET returns the next forecast. WATCH prevents stale cache writes if a
// concurrent POST moves the window between LRANGE and SET.
func (s *service) forecast(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	w.Header().Set("Content-Type", "application/json")
	mode := req.URL.Query().Get("cache")
	bypass := mode == "off"
	useLocal := !bypass && mode != "redis"
	started := time.Now()
	var generation uint64
	send := func(body []byte, source string) {
		status := "MISS"
		if source == "go" || source == "redis" {
			status = "HIT"
			hits.Inc()
		}
		forecastReads.WithLabelValues(source).Inc()
		w.Header().Set("X-Cache", status)
		w.Header().Set("X-Cache-Source", source)
		w.Write(body)
	}
	if useLocal {
		var body []byte
		body, generation = s.local.lookup(started)
		if body != nil {
			send(body, "go")
			return
		}
	}
	if !bypass {
		if body, err := s.db.Get(ctx, summary).Bytes(); err == nil {
			if useLocal {
				s.local.put(generation, started, body)
			}
			send(body, "redis")
			return
		}
	}
	var body []byte
	err := s.db.Watch(ctx, func(tx *redis.Tx) error {
		rows, err := tx.LRange(ctx, history, 0, window-1).Result()
		if err != nil {
			return err
		}
		vs, err := numbers(rows)
		if err != nil {
			return err
		}
		r := analyze(vs, 0)
		body, err = json.Marshal(map[string]any{"forecast_rps": r.Forecast, "samples": r.Samples, "sigma": r.Sigma})
		if err != nil || bypass {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error { p.Set(ctx, summary, body, 30*time.Second); return nil })
		return err
	}, history)
	if err != nil && !errors.Is(err, redis.TxFailedErr) {
		http.Error(w, "redis unavailable", 503)
		return
	}
	if bypass {
		send(body, "bypass")
		return
	}
	if err == nil && useLocal {
		s.local.put(generation, started, body)
	}
	send(body, "compute")
}
func (s *service) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /analyze", s.ingest)
	mux.HandleFunc("GET /analyze", s.forecast)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.db.Ping(r.Context()).Err() != nil {
			http.Error(w, "redis unavailable", 503)
			return
		}
		fmt.Fprintln(w, "ready")
	})
	return mux
}
func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
func main() {
	db := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "127.0.0.1:6379"), MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, ContextTimeoutEnabled: true})
	defer db.Close()
	s := &service{db: db, jobs: make(chan job, 256)}
	for i := 0; i < 16; i++ {
		go s.worker()
	}
	srv := http.Server{Addr: env("LISTEN", ":8080"), Handler: s.routes(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() { log.Print(http.ListenAndServe("127.0.0.1:6060", nil)) }()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go s.listen(ctx)
	go func() {
		log.Printf("listening %s, window=%d", srv.Addr, window)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Print(err)
	}
}
