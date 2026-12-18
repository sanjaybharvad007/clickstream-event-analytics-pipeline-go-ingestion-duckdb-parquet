package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config sets the collector's trade-offs.
type Config struct {
	Dir           string        // where segments are written
	SegmentBytes  int64         // seal a segment at this size
	Compress      bool          // gzip sealed segments
	SyncAck       bool          // true: acknowledge after fsync (no acknowledged event is ever lost); false: acknowledge on enqueue
	QueueRequests int           // pending requests before the server answers 429
	MaxBatch      int           // events written per fsync at most (group commit)
	FlushInterval time.Duration // in async mode, fsync at least this often
	MaxBodyBytes  int64
	Token         string // if set, required as "Authorization: Bearer <token>"
	Now           func() time.Time
}

// DefaultConfig is the durable configuration.
func DefaultConfig(dir string) Config {
	return Config{Dir: dir, SegmentBytes: 64 << 20, Compress: true, SyncAck: true, QueueRequests: 1024, MaxBatch: 20000,
		FlushInterval: 200 * time.Millisecond, MaxBodyBytes: 8 << 20, Now: time.Now}
}

type pending struct {
	lines [][]byte
	done  chan error // nil in async mode
	seal  bool       // seal the segment after writing
}

// Server is the collector. Create it with NewServer, serve its Handler, and
// call Close to flush on shutdown.
type Server struct {
	cfg   Config
	log   *Log
	queue chan pending
	wg    sync.WaitGroup
	once  sync.Once

	accepted, requests, throttled, batches, written atomic.Int64
	mu                                              sync.Mutex
	rejected                                        map[string]int64
}

// NewServer opens the log (recovering after a crash) and starts the writer.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	log, err := OpenLog(cfg.Dir, cfg.SegmentBytes, cfg.Compress)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, log: log, queue: make(chan pending, cfg.QueueRequests), rejected: map[string]int64{}}
	s.wg.Add(1)
	go s.writer()
	return s, nil
}

// writer is the only goroutine that touches the log. It takes one pending
// request, then everything else already waiting (up to MaxBatch events),
// writes them with a single fsync and wakes all their callers: group commit.
func (s *Server) writer() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.FlushInterval)
	defer ticker.Stop()
	dirty := false
	for {
		select {
		case first, ok := <-s.queue:
			if !ok {
				return
			}
			group := []pending{first}
			lines := first.lines
			seal := first.seal
		drain:
			for len(lines) < s.cfg.MaxBatch {
				select {
				case next, ok := <-s.queue:
					if !ok {
						break drain
					}
					group = append(group, next)
					lines = append(lines, next.lines...)
					seal = seal || next.seal
				default:
					break drain
				}
			}
			var err error
			if len(lines) > 0 {
				err = s.log.Append(lines, s.cfg.SyncAck)
				s.batches.Add(1)
				if err == nil {
					s.written.Add(int64(len(lines)))
				}
			}
			if seal && err == nil {
				err = s.log.Seal()
			}
			dirty = !s.cfg.SyncAck && !seal
			for _, p := range group {
				if p.done != nil {
					p.done <- err
				}
			}
		case <-ticker.C:
			if dirty {
				_ = s.log.Sync()
				dirty = false
			}
		}
	}
}

// Close stops accepting, writes what is queued, and seals the last segment.
func (s *Server) Close() error {
	var err error
	s.once.Do(func() {
		close(s.queue)
		s.wg.Wait()
		err = s.log.Close()
	})
	return err
}

// Rotate seals the current segment so that the batch pipeline can read it
// without waiting for the size limit.
func (s *Server) Rotate() error {
	done := make(chan error, 1)
	s.queue <- pending{done: done, seal: true}
	return <-done
}

type rejection struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

type response struct {
	Accepted int         `json:"accepted"`
	Rejected int         `json:"rejected"`
	Errors   []rejection `json:"errors,omitempty"`
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", s.handleEvents)
	mux.HandleFunc("/v1/rotate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || (s.cfg.Token != "" && r.Header.Get("Authorization") != "Bearer "+s.cfg.Token) {
			s.reply(w, http.StatusUnauthorized, map[string]string{"error": "POST with the token"})
			return
		}
		if err := s.Rotate(); err != nil {
			s.reply(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.reply(w, http.StatusOK, map[string]string{"status": "sealed"})
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

func (s *Server) reply(w http.ResponseWriter, code int, body any) {
	s.requests.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// parse accepts a JSON array of events or newline-delimited JSON objects.
func parse(body []byte) ([]Event, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, errors.New("empty body")
	}
	var events []Event
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &events); err != nil {
			return nil, err
		}
		return events, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	for {
		var e Event
		if err := dec.Decode(&e); err == io.EOF {
			return events, nil
		} else if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.reply(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST only"})
		return
	}
	if s.cfg.Token != "" && r.Header.Get("Authorization") != "Bearer "+s.cfg.Token {
		s.reply(w, http.StatusUnauthorized, map[string]string{"error": "missing or wrong token"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes))
	if err != nil {
		s.reply(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
		return
	}
	events, err := parse(body)
	if err != nil {
		s.reply(w, http.StatusBadRequest, map[string]string{"error": "body is not JSON events: " + err.Error()})
		return
	}
	now := s.cfg.Now().UnixMilli()
	out := response{}
	lines := make([][]byte, 0, len(events))
	reasons := map[string]int64{}
	for i := range events {
		e := &events[i]
		if err := e.Validate(now); err != nil {
			out.Rejected++
			reasons[err.Error()]++
			if len(out.Errors) < 10 {
				out.Errors = append(out.Errors, rejection{i, err.Error()})
			}
			continue
		}
		e.ReceivedAt = now
		line, _ := json.Marshal(e)
		lines = append(lines, line)
	}
	if len(reasons) > 0 {
		s.mu.Lock()
		for k, v := range reasons {
			s.rejected[k] += v
		}
		s.mu.Unlock()
	}
	if len(lines) == 0 {
		s.reply(w, http.StatusOK, out)
		return
	}
	p := pending{lines: lines}
	if s.cfg.SyncAck {
		p.done = make(chan error, 1)
	}
	select {
	case s.queue <- p:
	default: // the disk cannot keep up: tell the client to back off instead of buffering without bound
		s.throttled.Add(1)
		w.Header().Set("Retry-After", "1")
		s.reply(w, http.StatusTooManyRequests, map[string]string{"error": "ingestion queue is full, retry"})
		return
	}
	if p.done != nil {
		if err := <-p.done; err != nil {
			s.reply(w, http.StatusInternalServerError, map[string]string{"error": "could not write events"})
			return
		}
	}
	out.Accepted = len(lines)
	s.accepted.Add(int64(len(lines)))
	s.reply(w, http.StatusOK, out)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	var b strings.Builder
	counter := func(name string, v int64) { fmt.Fprintf(&b, "# TYPE %s counter\n%s %d\n", name, name, v) }
	counter("ingest_events_accepted_total", s.accepted.Load())
	counter("ingest_events_written_total", s.written.Load())
	counter("ingest_requests_total", s.requests.Load())
	counter("ingest_requests_throttled_total", s.throttled.Load())
	counter("ingest_write_batches_total", s.batches.Load())
	s.mu.Lock()
	reasons := make([]string, 0, len(s.rejected))
	for k := range s.rejected {
		reasons = append(reasons, k)
	}
	sort.Strings(reasons)
	b.WriteString("# TYPE ingest_events_rejected_total counter\n")
	for _, k := range reasons {
		fmt.Fprintf(&b, "ingest_events_rejected_total{reason=%q} %d\n", k, s.rejected[k])
	}
	s.mu.Unlock()
	fmt.Fprintf(&b, "# TYPE ingest_queue_depth gauge\ningest_queue_depth %d\n", len(s.queue))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	io.WriteString(w, b.String())
}
