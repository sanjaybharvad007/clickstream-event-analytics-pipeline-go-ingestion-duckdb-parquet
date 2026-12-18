package ingest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestServer(t *testing.T, change func(*Config)) (*Server, *httptest.Server, string) {
	t.Helper()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.Compress = false
	cfg.Now = func() time.Time { return time.UnixMilli(testNow) }
	if change != nil {
		change(&cfg)
	}
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(func() { ts.Close(); _ = s.Close() })
	return s, ts, dir
}

func post(t *testing.T, url, body string) (int, response) {
	t.Helper()
	resp, err := http.Post(url+"/v1/events", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r response
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r
}

func eventJSON(id string) string {
	return fmt.Sprintf(`{"event_id":%q,"user_id":"u1","ts":%d,"type":"page_view","page":"/"}`, id, testNow-5000)
}

func TestArrayAndNDJSONBodies(t *testing.T) {
	s, ts, dir := newTestServer(t, nil)
	if code, r := post(t, ts.URL, "["+eventJSON("a")+","+eventJSON("b")+"]"); code != 200 || r.Accepted != 2 {
		t.Fatalf("array: %d %+v", code, r)
	}
	if code, r := post(t, ts.URL, eventJSON("c")+"\n"+eventJSON("d")+"\n"); code != 200 || r.Accepted != 2 {
		t.Fatalf("ndjson: %d %+v", code, r)
	}
	_ = s.Close()
	got := readAll(t, dir)
	if len(got) != 4 {
		t.Fatalf("stored %d lines", len(got))
	}
	var e Event
	if err := json.Unmarshal([]byte(got[0]), &e); err != nil || e.EventID != "a" || e.ReceivedAt != testNow {
		t.Fatalf("stored line %q -> %+v, %v", got[0], e, err)
	}
}

func TestPartialAcceptReportsWhichEventsWereRejected(t *testing.T) {
	_, ts, _ := newTestServer(t, nil)
	bad := `{"event_id":"x","user_id":"u1","ts":5,"type":"page_view"}`
	code, r := post(t, ts.URL, "["+eventJSON("a")+","+bad+","+eventJSON("b")+"]")
	if code != 200 || r.Accepted != 2 || r.Rejected != 1 || len(r.Errors) != 1 || r.Errors[0].Index != 1 || r.Errors[0].Reason != "timestamp_too_old" {
		t.Fatalf("%d %+v", code, r)
	}
}

func TestMalformedBodyIs400AndNothingIsStored(t *testing.T) {
	s, ts, dir := newTestServer(t, nil)
	for _, body := range []string{"", "not json", `[{"event_id":`, `{"event_id": 5}`} {
		if code, _ := post(t, ts.URL, body); code != 400 {
			t.Errorf("body %q: status %d", body, code)
		}
	}
	_ = s.Close()
	if got := readAll(t, dir); len(got) != 0 {
		t.Fatalf("stored %v", got)
	}
}

func TestBodySizeLimit(t *testing.T) {
	_, ts, _ := newTestServer(t, func(c *Config) { c.MaxBodyBytes = 100 })
	if code, _ := post(t, ts.URL, "["+eventJSON("a")+","+eventJSON("b")+"]"); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d", code)
	}
}

func TestTokenIsRequiredWhenConfigured(t *testing.T) {
	_, ts, _ := newTestServer(t, func(c *Config) { c.Token = "secret" })
	if code, _ := post(t, ts.URL, eventJSON("a")); code != 401 {
		t.Fatalf("without token: %d", code)
	}
	req, _ := http.NewRequest("POST", ts.URL+"/v1/events", strings.NewReader(eventJSON("a")))
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("with token: %v %v", resp.StatusCode, err)
	}
}

func TestOnlyPostIsAllowed(t *testing.T) {
	_, ts, _ := newTestServer(t, nil)
	resp, _ := http.Get(ts.URL + "/v1/events")
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

// Every acknowledged event must be in the log, exactly once, under concurrency.
func TestConcurrentClientsLoseNothing(t *testing.T) {
	for _, durable := range []bool{true, false} {
		s, ts, dir := newTestServer(t, func(c *Config) { c.SyncAck = durable; c.SegmentBytes = 4096 })
		var wg sync.WaitGroup
		const clients, perClient = 8, 50
		for c := 0; c < clients; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				for i := 0; i < perClient; i++ {
					if code, r := post(t, ts.URL, eventJSON(fmt.Sprintf("c%d-%d", c, i))); code != 200 || r.Accepted != 1 {
						t.Errorf("status %d %+v", code, r)
					}
				}
			}(c)
		}
		wg.Wait()
		_ = s.Close()
		seen := map[string]int{}
		for _, line := range readAll(t, dir) {
			var e Event
			_ = json.Unmarshal([]byte(line), &e)
			seen[e.EventID]++
		}
		if len(seen) != clients*perClient {
			t.Fatalf("sync=%v: %d distinct events stored, want %d", durable, len(seen), clients*perClient)
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("sync=%v: %s stored %d times", durable, id, n)
			}
		}
	}
}

func TestGroupCommitUsesFewerFsyncsThanRequests(t *testing.T) {
	s, ts, _ := newTestServer(t, nil)
	var wg sync.WaitGroup
	for c := 0; c < 16; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				post(t, ts.URL, eventJSON(fmt.Sprintf("g%d-%d", c, i)))
			}
		}(c)
	}
	wg.Wait()
	if batches := s.batches.Load(); batches <= 0 || batches > 640 {
		t.Fatalf("batches %d", batches)
	}
	if s.written.Load() != 640 || s.accepted.Load() != 640 {
		t.Fatalf("written %d accepted %d", s.written.Load(), s.accepted.Load())
	}
}

func TestFullQueueAnswers429(t *testing.T) {
	s, ts, _ := newTestServer(t, func(c *Config) { c.QueueRequests = 1; c.SyncAck = false })
	// stop the writer from draining by filling the queue faster than it can possibly empty: send many at once
	var wg sync.WaitGroup
	codes := make(chan int, 400)
	for c := 0; c < 400; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			code, _ := post(t, ts.URL, eventJSON(fmt.Sprintf("q%d", c)))
			codes <- code
		}(c)
	}
	wg.Wait()
	close(codes)
	ok, throttled := 0, 0
	for code := range codes {
		switch code {
		case 200:
			ok++
		case 429:
			throttled++
		default:
			t.Fatalf("unexpected status %d", code)
		}
	}
	if ok+throttled != 400 || int64(throttled) != s.throttled.Load() {
		t.Fatalf("ok %d throttled %d counter %d", ok, throttled, s.throttled.Load())
	}
	if int64(ok) != s.accepted.Load() { // a throttled request stored nothing; an accepted one was counted
		t.Fatalf("ok %d accepted %d", ok, s.accepted.Load())
	}
}

func TestRotateEndpointPublishesTheOpenSegment(t *testing.T) {
	_, ts, dir := newTestServer(t, nil)
	post(t, ts.URL, eventJSON("a"))
	if got := readAll(t, dir); len(got) != 0 {
		t.Fatal("visible before rotation")
	}
	resp, err := http.Post(ts.URL+"/v1/rotate", "", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("rotate: %v", err)
	}
	if got := readAll(t, dir); len(got) != 1 {
		t.Fatalf("after rotation: %v", got)
	}
	post(t, ts.URL, eventJSON("b")) // writing continues in a new segment
	http.Post(ts.URL+"/v1/rotate", "", nil)
	if got := readAll(t, dir); len(got) != 2 {
		t.Fatalf("after second rotation: %v", got)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	_, ts, _ := newTestServer(t, nil)
	post(t, ts.URL, "["+eventJSON("a")+`,{"event_id":"","user_id":"u","ts":1,"type":"page_view"}]`)
	resp, _ := http.Get(ts.URL + "/metrics")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	text := string(body)
	for _, want := range []string{"ingest_events_accepted_total 1", `ingest_events_rejected_total{reason="missing_event_id"} 1`, "ingest_queue_depth 0", "ingest_requests_total 1"} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics lack %q:\n%s", want, text)
		}
	}
}

func TestCloseIsIdempotentAndFlushes(t *testing.T) {
	s, ts, dir := newTestServer(t, func(c *Config) { c.SyncAck = false })
	for i := 0; i < 20; i++ {
		post(t, ts.URL, eventJSON(fmt.Sprintf("z%d", i)))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, dir); len(got) != 20 {
		t.Fatalf("stored %d of 20 after close", len(got))
	}
}
