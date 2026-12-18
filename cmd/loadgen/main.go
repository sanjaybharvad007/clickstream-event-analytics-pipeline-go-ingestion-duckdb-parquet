// loadgen simulates users, sends their events to the collector the way an
// unreliable network would (out of order, some twice), and writes down the
// exact answer the pipeline should compute.
//
//	loadgen -url http://127.0.0.1:8080 -users 5000 -days 14 -truth truth.json -report load.json
//	loadgen -out events.ndjson -users 5000 -days 14 -truth truth.json      (no server: write a file)
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"eventpipe/ingest"
	"eventpipe/simulate"
)

type report struct {
	Events          int     `json:"events_sent"`
	Unique          int     `json:"unique_events"`
	Requests        int     `json:"requests"`
	Batch           int     `json:"batch"`
	Concurrency     int     `json:"concurrency"`
	Seconds         float64 `json:"seconds"`
	EventsPerSecond float64 `json:"events_per_second"`
	P50             float64 `json:"p50_ms"`
	P95             float64 `json:"p95_ms"`
	P99             float64 `json:"p99_ms"`
	Accepted        int64   `json:"accepted"`
	Rejected        int64   `json:"rejected"`
	Throttled       int64   `json:"throttled_429"`
	Retries         int64   `json:"retries"`
	Failed          int64   `json:"failed_requests"`
}

func main() {
	url := flag.String("url", "", "collector base URL")
	out := flag.String("out", "", "write events to this NDJSON file instead of sending them")
	users := flag.Int("users", 2000, "simulated users")
	days := flag.Int("days", 14, "simulated days")
	seed := flag.Int64("seed", 1, "random seed")
	start := flag.String("start", "2026-01-01", "first simulated day (UTC)")
	batch := flag.Int("batch", 500, "events per request")
	concurrency := flag.Int("concurrency", 8, "parallel connections")
	dup := flag.Float64("dup", 0.02, "fraction of events sent twice")
	window := flag.Int("shuffle", 2000, "events are shuffled within windows of this size")
	limit := flag.Int("limit", 0, "send at most this many events (0: all)")
	truthPath := flag.String("truth", "", "write the expected answer here")
	reportPath := flag.String("report", "", "write the load report here")
	ackedPath := flag.String("acked", "", "write the ids of acknowledged events here, one per line")
	token := flag.String("token", "", "bearer token")
	maxRetries := flag.Int("retries", 5, "retries per request before giving up")
	flag.Parse()

	t0, err := time.Parse("2006-01-02", *start)
	if err != nil {
		log.Fatal(err)
	}
	clean, truth := simulate.Generate(*seed, *users, *days, t0)
	events := simulate.Disorder(clean, *seed+1, *window, *dup)
	if *limit > 0 && *limit < len(events) {
		events = events[:*limit]
	}
	if *truthPath != "" {
		data, _ := json.MarshalIndent(truth, "", " ")
		if err := os.WriteFile(*truthPath, data, 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatal(err)
		}
		w := bufio.NewWriterSize(f, 1<<20)
		enc := json.NewEncoder(w)
		now := time.Now().UnixMilli()
		for i := range events {
			events[i].ReceivedAt = now
			_ = enc.Encode(&events[i])
		}
		_ = w.Flush()
		_ = f.Close()
		fmt.Printf("wrote %d events (%d unique) to %s\n", len(events), len(clean), *out)
		return
	}
	if *url == "" {
		log.Fatal("give -url or -out")
	}

	var batches [][]ingest.Event
	for lo := 0; lo < len(events); lo += *batch {
		hi := min(lo+*batch, len(events))
		batches = append(batches, events[lo:hi])
	}
	var accepted, rejected, throttled, retries, failed atomic.Int64
	latencies := make([]float64, len(batches))
	ackedOK := make([]bool, len(batches))
	work := make(chan int)
	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *concurrency}}
	var wg sync.WaitGroup
	began := time.Now()
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				body, _ := json.Marshal(batches[i])
				for attempt := 0; ; attempt++ {
					req, _ := http.NewRequest(http.MethodPost, *url+"/v1/events", bytes.NewReader(body))
					req.Header.Set("Content-Type", "application/json")
					if *token != "" {
						req.Header.Set("Authorization", "Bearer "+*token)
					}
					t := time.Now()
					resp, err := client.Do(req)
					if err == nil && resp.StatusCode == http.StatusOK {
						var r struct{ Accepted, Rejected int64 }
						_ = json.NewDecoder(resp.Body).Decode(&r)
						resp.Body.Close()
						latencies[i] = float64(time.Since(t).Microseconds()) / 1000
						accepted.Add(r.Accepted)
						rejected.Add(r.Rejected)
						ackedOK[i] = true
						break
					}
					if err == nil {
						io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
						if resp.StatusCode == http.StatusTooManyRequests {
							throttled.Add(1)
						}
					}
					if attempt >= *maxRetries { // at-least-once delivery: retry, and accept that a retry may duplicate
						failed.Add(1)
						break
					}
					retries.Add(1)
					time.Sleep(time.Duration(50*(attempt+1)) * time.Millisecond)
				}
			}
		}()
	}
	for i := range batches {
		work <- i
	}
	close(work)
	wg.Wait()
	seconds := time.Since(began).Seconds()

	if *ackedPath != "" {
		f, err := os.Create(*ackedPath)
		if err != nil {
			log.Fatal(err)
		}
		w := bufio.NewWriter(f)
		for i, ok := range ackedOK {
			if ok {
				for _, e := range batches[i] {
					fmt.Fprintln(w, e.EventID)
				}
			}
		}
		_ = w.Flush()
		_ = f.Close()
	}
	var done []float64
	for i, ok := range ackedOK {
		if ok {
			done = append(done, latencies[i])
		}
	}
	sort.Float64s(done)
	pct := func(p float64) float64 {
		if len(done) == 0 {
			return 0
		}
		return done[min(int(p*float64(len(done))), len(done)-1)]
	}
	r := report{Events: len(events), Unique: len(clean), Requests: len(batches), Batch: *batch, Concurrency: *concurrency, Seconds: seconds,
		EventsPerSecond: float64(accepted.Load()) / seconds, P50: pct(0.50), P95: pct(0.95), P99: pct(0.99), Accepted: accepted.Load(),
		Rejected: rejected.Load(), Throttled: throttled.Load(), Retries: retries.Load(), Failed: failed.Load()}
	data, _ := json.MarshalIndent(r, "", " ")
	if *reportPath != "" {
		if err := os.WriteFile(*reportPath, data, 0o644); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Println(string(data))
}
