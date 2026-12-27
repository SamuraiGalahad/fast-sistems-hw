// Run with go run ./cmd/cachecheck > requests.tsv. Only GETs against the local Pulse Ingress.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"
)

const base = "http://127.0.0.1:18080/analyze?cache="
const rps = 500

var client = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 128}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type result struct {
	status int
	cache  string
	source string
	ns     int64
	same   bool
}

var ref []byte

func request(mode string) result {
	start := time.Now()
	resp, err := client.Get(base + mode)
	if err != nil {
		return result{ns: time.Since(start).Nanoseconds()}
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	elapsed := time.Since(start).Nanoseconds()
	return result{resp.StatusCode, resp.Header.Get("X-Cache"), resp.Header.Get("X-Cache-Source"), elapsed, err == nil && bytes.Equal(body, ref)}
}
func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.LUTC)
	resp, err := client.Get(base + "off")
	if err != nil {
		log.Fatal(err)
	}
	ref, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	var check struct {
		Samples int `json:"samples"`
	}
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(ref, &check) != nil || check.Samples != 50 {
		log.Fatal("full 50-event window required")
	}
	log.Printf("GET %s{on,redis,off} reference=%s, rate=%d", base, ref, rps)
	for _, m := range []string{"on", "on", "redis", "off"} {
		r := request(m)
		log.Printf("probe %s status=%d cache=%s source=%s equal=%v", m, r.status, r.cache, r.source, r.same)
		if !r.same || r.status != 200 {
			log.Fatal("bad probe")
		}
	}
	out := bufio.NewWriter(os.Stdout)
	fmt.Fprintln(out, "phase\tblock\tseq\tmode\tstatus\tcache\tsource\tequal\tns")
	rng := rand.New(rand.NewSource(42))
	run := func(phase string, modes []string, blocksize int) {
		results := make([]result, len(modes))
		var wg sync.WaitGroup
		start := time.Now()
		log.Println("start", phase, start.UTC().Format(time.RFC3339Nano))
		for i, mode := range modes {
			time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / rps)))
			wg.Add(1)
			go func(i int, m string) { defer wg.Done(); results[i] = request(m) }(i, mode)
		}
		wg.Wait()
		log.Printf("finish %s requests=%d elapsed=%.4f", phase, len(modes), time.Since(start).Seconds())
		for i, r := range results {
			fmt.Fprintf(out, "%s\t%d\t%d\t%s\t%d\t%s\t%s\t%t\t%d\n", phase, i/blocksize+1, i, modes[i], r.status, r.cache, r.source, r.same, r.ns)
		}
		if err := out.Flush(); err != nil {
			log.Fatal(err)
		}
	}
	// Consecutive triples cover all modes in random order at 500 total RPS.
	combos := [][]string{{"off", "redis", "on"}, {"off", "on", "redis"}, {"redis", "on", "off"}, {"redis", "off", "on"}, {"on", "off", "redis"}, {"on", "redis", "off"}}
	triples := func(seconds int) []string {
		a := make([]string, 0, seconds*rps)
		for len(a) < seconds*rps {
			a = append(a, combos[rng.Intn(6)]...)
		}
		return a
	}
	run("warmup", triples(6), 3*rps)
	run("mixed", triples(90), 3*rps)
	// Two complete sets of permutations, 12 blocks of 3 x 3 seconds.
	var modes []string
	for _, j := range rng.Perm(12) {
		for _, m := range combos[j%6] {
			for i := 0; i < 3*rps; i++ {
				modes = append(modes, m)
			}
		}
	}
	run("separate", modes, 9*rps)
}
