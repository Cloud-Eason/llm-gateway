package metering

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ErrSpoolFull is returned by Append when the spool would exceed its size cap; the caller drops the event (§17.3).
var ErrSpoolFull = errors.New("metering spool is full")

const (
	segmentPrefix = "seg-"
	segmentSuffix = ".jsonl"
	lockFile      = "spool.lock"
	rejectedDir   = "rejected"
)

// Spool is the publisher's disk buffer for events Kafka did not take (DESIGN.md §17.3): append-only JSONL segments,
// replayed oldest first and deleted once every record in them is acknowledged. One process owns a directory at a time.
type Spool struct {
	dir      string
	maxBytes int64
	segBytes int64

	lock *os.File

	mu      sync.Mutex
	cur     *os.File
	curName string
	curSize int64
	sizes   map[string]int64 // segment name -> bytes, including the current one
	total   int64
}

// OpenSpool opens (or creates) a spool directory and takes its lock; it fails if another process holds the lock.
func OpenSpool(dir string, maxBytes, segBytes int64) (*Spool, error) {
	if err := os.MkdirAll(filepath.Join(dir, rejectedDir), 0o755); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("metering spool %s is in use by another process (each gateway instance needs its own spool_dir): %w", dir, err)
	}
	s := &Spool{dir: dir, maxBytes: maxBytes, segBytes: segBytes, lock: lock, sizes: map[string]int64{}}
	names, err := s.list()
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	for _, n := range names {
		fi, err := os.Stat(filepath.Join(dir, n))
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.sizes[n] = fi.Size()
		s.total += fi.Size()
	}
	return s, nil
}

// Append writes one record (a JSON line without the newline).
func (s *Spool) Append(rec []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := int64(len(rec) + 1)
	if s.total+n > s.maxBytes {
		return ErrSpoolFull
	}
	if s.cur == nil || s.curSize >= s.segBytes {
		if err := s.rotate(); err != nil {
			return err
		}
	}
	line := make([]byte, 0, len(rec)+1)
	if _, err := s.cur.Write(append(append(line, rec...), '\n')); err != nil {
		return err
	}
	s.curSize += n
	s.sizes[s.curName] += n
	s.total += n
	return nil
}

// rotate closes the current segment and starts a new one. Names sort by creation time.
func (s *Spool) rotate() error {
	if err := s.seal(); err != nil {
		return err
	}
	name := fmt.Sprintf("%s%020d%s", segmentPrefix, time.Now().UnixNano(), segmentSuffix)
	f, err := os.OpenFile(filepath.Join(s.dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.cur, s.curName, s.curSize = f, name, 0
	s.sizes[name] = 0
	return nil
}

func (s *Spool) seal() error {
	if s.cur == nil {
		return nil
	}
	err := errors.Join(s.cur.Sync(), s.cur.Close())
	s.cur, s.curName, s.curSize = nil, "", 0
	return err
}

// Sealed closes the current segment and returns every segment, oldest first: they are complete and safe to replay.
func (s *Spool) Sealed() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.seal(); err != nil {
		return nil, err
	}
	return s.list()
}

// Read calls fn for every record of a sealed segment, in order.
func (s *Spool) Read(name string, fn func(rec []byte) error) error {
	f, err := os.Open(filepath.Join(s.dir, name))
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		if err := fn(slices.Clone(sc.Bytes())); err != nil {
			return err
		}
	}
	return sc.Err()
}

// Remove deletes a replayed segment.
func (s *Spool) Remove(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if name == s.curName {
		return errors.New("cannot remove the open segment")
	}
	if err := os.Remove(filepath.Join(s.dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	s.total -= s.sizes[name]
	delete(s.sizes, name)
	return nil
}

// Reject keeps a record that can no longer be replayed safely (older than the spool's max age, §17.6) for manual reconciliation.
func (s *Spool) Reject(rec []byte, day time.Time) error {
	name := filepath.Join(s.dir, rejectedDir, "rejected-"+day.Format("2006-01-02")+segmentSuffix)
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	line := make([]byte, 0, len(rec)+1)
	_, werr := f.Write(append(append(line, rec...), '\n'))
	return errors.Join(werr, f.Close())
}

// Bytes is the size of every segment not yet replayed.
func (s *Spool) Bytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}

// Close seals the current segment and releases the lock.
func (s *Spool) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.seal()
	return errors.Join(err, s.lock.Close())
}

func (s *Spool) list() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if n := e.Name(); !e.IsDir() && strings.HasPrefix(n, segmentPrefix) && strings.HasSuffix(n, segmentSuffix) {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	return names, nil
}
