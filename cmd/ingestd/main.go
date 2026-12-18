// ingestd is the event collector.
//
//	ingestd -addr :8080 -dir data/raw            durable: acknowledge after fsync
//	ingestd -addr :8080 -dir data/raw -sync=false   fast: acknowledge on enqueue
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"eventpipe/ingest"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	dir := flag.String("dir", "data/raw", "segment directory")
	sync := flag.Bool("sync", true, "acknowledge only after fsync")
	segmentMB := flag.Int64("segment-mb", 64, "seal a segment at this size")
	compress := flag.Bool("compress", true, "gzip sealed segments")
	queue := flag.Int("queue", 1024, "pending requests before answering 429")
	token := flag.String("token", os.Getenv("INGEST_TOKEN"), "bearer token required from clients (empty: none)")
	flag.Parse()

	cfg := ingest.DefaultConfig(*dir)
	cfg.SyncAck, cfg.SegmentBytes, cfg.Compress, cfg.QueueRequests, cfg.Token = *sync, *segmentMB<<20, *compress, *queue, *token
	server, err := ingest.NewServer(cfg)
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &http.Server{Addr: *addr, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second}

	stop := make(chan os.Signal, 1)
	drained := make(chan struct{})
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx) // stop taking requests and let the running ones finish
		close(drained)
	}()

	log.Printf("ingestd listening on %s, writing to %s (sync=%v)", *addr, *dir, *sync)
	if err := httpServer.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
	<-drained                              // ListenAndServe returns as soon as shutdown starts; wait until no handler can still enqueue
	if err := server.Close(); err != nil { // write what is queued and seal the last segment
		log.Fatal(err)
	}
	log.Print("ingestd stopped cleanly")
}
