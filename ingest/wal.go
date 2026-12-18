package ingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Log is an append-only event log split into segment files.
//
// The segment being written is "<name>.open". When it reaches MaxBytes it is
// sealed: fsynced, closed and renamed to "<name>.ndjson" (then compressed to
// "<name>.ndjson.gz" in the background if Compress is set). Readers only ever
// look at sealed segments, so they never see a half-written file.
//
// Log is not safe for concurrent Append; the server gives it a single writer.
type Log struct {
	Dir      string
	MaxBytes int64
	Compress bool

	file   *os.File
	buf    *bufio.Writer
	name   string
	size   int64
	seq    int
	gzWG   sync.WaitGroup
	Sealed int   // segments sealed since Open
	Synced int   // fsync calls since Open
	Bytes  int64 // bytes appended since Open
}

// OpenLog prepares dir and recovers anything a crash left behind.
func OpenLog(dir string, maxBytes int64, compress bool) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Log{Dir: dir, MaxBytes: maxBytes, Compress: compress}
	if _, err := l.Recover(); err != nil {
		return nil, err
	}
	return l, nil
}

// Recover seals segments left open by a crash. A torn final line (a write
// that was cut off) is dropped: it was never acknowledged, because
// acknowledgement follows fsync. Returns the number of bytes dropped.
func (l *Log) Recover() (int64, error) {
	open, err := filepath.Glob(filepath.Join(l.Dir, "*.open"))
	if err != nil {
		return 0, err
	}
	var dropped int64
	for _, path := range open {
		data, err := os.ReadFile(path)
		if err != nil {
			return dropped, err
		}
		keep := bytes.LastIndexByte(data, '\n') + 1
		dropped += int64(len(data) - keep)
		if keep == 0 {
			if err := os.Remove(path); err != nil {
				return dropped, err
			}
			continue
		}
		if keep < len(data) {
			if err := os.Truncate(path, int64(keep)); err != nil {
				return dropped, err
			}
		}
		if err := os.Rename(path, strings.TrimSuffix(path, ".open")+".ndjson"); err != nil {
			return dropped, err
		}
	}
	return dropped, syncDir(l.Dir)
}

func (l *Log) openSegment() error {
	l.seq++
	l.name = filepath.Join(l.Dir, fmt.Sprintf("seg-%d-%06d", time.Now().UnixNano(), l.seq))
	f, err := os.OpenFile(l.name+".open", os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	l.file, l.buf, l.size = f, bufio.NewWriterSize(f, 1<<16), 0
	return nil
}

// Append writes lines (each without a trailing newline) to the current
// segment. With sync it returns only after the data is on disk.
func (l *Log) Append(lines [][]byte, sync bool) error {
	if l.file == nil {
		if err := l.openSegment(); err != nil {
			return err
		}
	}
	for _, line := range lines {
		if _, err := l.buf.Write(line); err != nil {
			return err
		}
		if err := l.buf.WriteByte('\n'); err != nil {
			return err
		}
		l.size += int64(len(line) + 1)
		l.Bytes += int64(len(line) + 1)
	}
	if err := l.buf.Flush(); err != nil {
		return err
	}
	if sync {
		if err := l.file.Sync(); err != nil {
			return err
		}
		l.Synced++
	}
	if l.size >= l.MaxBytes {
		return l.Seal()
	}
	return nil
}

// Sync forces buffered data of the open segment to disk.
func (l *Log) Sync() error {
	if l.file == nil {
		return nil
	}
	l.Synced++
	return l.file.Sync()
}

// Seal closes the open segment and publishes it to readers.
func (l *Log) Seal() error {
	if l.file == nil {
		return nil
	}
	if err := l.buf.Flush(); err != nil {
		return err
	}
	if err := l.file.Sync(); err != nil {
		return err
	}
	if err := l.file.Close(); err != nil {
		return err
	}
	l.file = nil
	sealed := l.name + ".ndjson"
	if l.size == 0 {
		return os.Remove(l.name + ".open")
	}
	if err := os.Rename(l.name+".open", sealed); err != nil {
		return err
	}
	if err := syncDir(l.Dir); err != nil {
		return err
	}
	l.Sealed++
	if l.Compress {
		l.gzWG.Add(1)
		go func() {
			defer l.gzWG.Done()
			_ = compressFile(sealed)
		}()
	}
	return nil
}

// Close seals the open segment and waits for background compression.
func (l *Log) Close() error {
	err := l.Seal()
	l.gzWG.Wait()
	return err
}

// Segments lists sealed segment files, oldest first.
func Segments(dir string) ([]string, error) {
	var out []string
	for _, pattern := range []string{"*.ndjson", "*.ndjson.gz"} {
		m, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil {
			return nil, err
		}
		out = append(out, m...)
	}
	sort.Strings(out)
	return out, nil
}

// compressFile writes path+".gz" next to path and then removes path. The gzip
// file appears under its final name only once it is complete.
func compressFile(path string) error {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := path + ".gz.tmp"
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	zw, _ := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if _, err := io.Copy(zw, in); err != nil {
		out.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path+".gz"); err != nil {
		return err
	}
	return os.Remove(path)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
