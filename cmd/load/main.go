// Fixed-rate open-loop HTTP generator. Latencies include local transport and body read.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://127.0.0.1:18080/analyze", "test endpoint")
	rate := flag.Int("rps", 500, "scheduled requests per second")
	seconds := flag.Int("seconds", 300, "duration")
	get := flag.Bool("get", false, "read forecast instead of posting")
	flag.Parse()
	if *rate < 1 || *seconds < 1 {
		panic("positive arguments required")
	}
	n := *rate * *seconds
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 128}}
	lat := make([]float64, n)
	status := make([]int, n)
	var wg sync.WaitGroup
	start := time.Now()
	fmt.Printf("UTC %s  target=%d RPS  duration=%ds  GET=%t\n", start.UTC().Format(time.RFC3339), *rate, *seconds, *get)
	for i := 0; i < n; i++ {
		time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(*rate))))
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v := 500 + 13*math.Sin(float64(i)/31)
			if i%1000 == 777 {
				v += 200
			}
			body := []byte(fmt.Sprintf(`{"timestamp":%q,"cpu":36.2,"rps":%.2f}`, time.Now().UTC().Format(time.RFC3339Nano), v))
			t := time.Now()
			var resp *http.Response
			var err error
			if *get {
				resp, err = client.Get(*url)
			} else {
				resp, err = client.Post(*url, "application/json", bytes.NewReader(body))
			}
			if err == nil {
				_, err = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if err == nil {
					status[i] = resp.StatusCode
				}
			}
			lat[i] = float64(time.Since(t)) / 1e6
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	counts := map[int]int{}
	sum := 0.
	for i, s := range status {
		counts[s]++
		sum += lat[i]
	}
	sort.Float64s(lat)
	q := func(v float64) float64 { return lat[int(math.Ceil(float64(n)*v))-1] }
	fmt.Printf("requests=%d  status=%v  elapsed=%.3fs\nsuccess=%.4f%%  successful RPS=%.2f\nlatency ms: mean=%.3f  p50=%.3f  p95=%.3f  p99=%.3f  max=%.3f\n", n, counts, elapsed, 100*float64(counts[200])/float64(n), float64(counts[200])/elapsed, sum/float64(n), q(.5), q(.95), q(.99), q(1))
	if counts[200] != n {
		os.Exit(1)
	}
}
