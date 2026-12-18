package ingest

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readAll(t *testing.T, dir string) []string {
	t.Helper()
	segments, err := Segments(dir)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, path := range segments {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(path, ".gz") {
			zr, err := gzip.NewReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			data, _ = io.ReadAll(zr)
		}
		for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
			if line != "" {
				lines = append(lines, line)
			}
		}
	}
	return lines
}

func lines(words ...string) [][]byte {
	out := make([][]byte, len(words))
	for i, w := range words {
		out[i] = []byte(w)
	}
	return out
}

func TestAppendSealAndRead(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenLog(dir, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(lines("a", "b"), true); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, dir); len(got) != 0 {
		t.Fatalf("readers must not see the open segment, saw %v", got)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, dir); strings.Join(got, ",") != "a,b" {
		t.Fatalf("got %v", got)
	}
	if l.Synced < 1 || l.Sealed != 1 || l.Bytes != 4 {
		t.Fatalf("counters: synced %d sealed %d bytes %d", l.Synced, l.Sealed, l.Bytes)
	}
}

func TestRotationBySizeKeepsOrder(t *testing.T) {
	dir := t.TempDir()
	l, _ := OpenLog(dir, 10, false)
	for _, w := range []string{"aaaaaa", "bbbbbb", "cccccc", "dddddd", "e"} {
		if err := l.Append(lines(w), false); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if l.Sealed != 3 {
		t.Fatalf("expected 3 segments, sealed %d", l.Sealed)
	}
	if got := strings.Join(readAll(t, dir), ","); got != "aaaaaa,bbbbbb,cccccc,dddddd,e" {
		t.Fatalf("got %s", got)
	}
}

func TestCompressionRoundTrip(t *testing.T) {
	dir := t.TempDir()
	l, _ := OpenLog(dir, 1<<20, true)
	_ = l.Append(lines("hello", "world"), true)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	segments, _ := Segments(dir)
	if len(segments) != 1 || !strings.HasSuffix(segments[0], ".ndjson.gz") {
		t.Fatalf("segments: %v", segments)
	}
	if got := strings.Join(readAll(t, dir), ","); got != "hello,world" {
		t.Fatalf("got %s", got)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(leftovers) != 0 {
		t.Fatalf("temporary files left: %v", leftovers)
	}
}

func TestRecoveryDropsATornLineAndKeepsTheRest(t *testing.T) {
	dir := t.TempDir()
	// what a crash leaves: two complete lines and half of a third
	if err := os.WriteFile(filepath.Join(dir, "seg-1-000001.open"), []byte("one\ntwo\nthr"), 0o644); err != nil {
		t.Fatal(err)
	}
	l := &Log{Dir: dir, MaxBytes: 1 << 20}
	dropped, err := l.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 3 {
		t.Fatalf("dropped %d bytes, want 3", dropped)
	}
	if got := strings.Join(readAll(t, dir), ","); got != "one,two" {
		t.Fatalf("got %s", got)
	}
	if open, _ := filepath.Glob(filepath.Join(dir, "*.open")); len(open) != 0 {
		t.Fatal("open segment left behind")
	}
}

func TestRecoveryRemovesAnOpenSegmentWithNoCompleteLine(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "seg-1-000001.open"), []byte("partial"), 0o644)
	if _, err := OpenLog(dir, 1<<20, false); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("directory not empty: %v", entries)
	}
}

func TestWritingContinuesAfterRecovery(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "seg-1-000001.open"), []byte("old\n"), 0o644)
	l, err := OpenLog(dir, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Append(lines("new"), true)
	_ = l.Close()
	if got := strings.Join(readAll(t, dir), ","); got != "old,new" {
		t.Fatalf("got %s", got)
	}
}

func TestEmptySegmentIsNotPublished(t *testing.T) {
	dir := t.TempDir()
	l, _ := OpenLog(dir, 1<<20, false)
	_ = l.Append(nil, false)
	_ = l.Close()
	if segments, _ := Segments(dir); len(segments) != 0 {
		t.Fatalf("segments: %v", segments)
	}
}
