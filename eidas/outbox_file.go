package eidas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gmb-lib/go-platform-kit/broker"
)

// FileOutbox is the shipped durable Outbox: each buffered signing-evidence event
// is one JSON file in a spool directory, so events written on the request path
// survive a crash/redeploy and are re-published by the drainer after restart
// (construct the FileOutbox over the same directory). Use it — or a DB-backed
// Outbox — in production instead of the non-durable MemoryOutbox default.
//
// Ordering is FIFO (file names sort by enqueue time). A record is removed from
// disk when Dequeue hands it to the drainer, and written again at the back of
// the queue as soon as a publish of it fails, so the loss window is a crash
// during a publish.
//
// A file is removed only after it was read and decoded. One that cannot be read
// stays where it is, goes to the back of the queue and Dequeue returns an
// error. One that cannot be decoded is moved to the "refused" folder, and
// Dequeue returns an error that says so.
//
// The "refused" folder inside the spool directory also keeps the events that
// can never be published, for somebody to look at. The emitter never reads,
// retries or removes those files, and the capacity does not count them.
//
// It is safe for concurrent Enqueue with a single Dequeue consumer (the
// Drain/Flush contract). The directory must be private to one Emitter instance;
// two processes (or two Outboxes — e.g. an eIDAS-audit and a GDPR-audit spool)
// must not share a spool directory.
type FileOutbox struct {
	dir      string
	capacity int

	mu     sync.Mutex
	names  []string // FIFO queue of pending spool-file names
	unread map[string]bool
	seq    uint64
	notify chan struct{}
}

const (
	spoolSuffix = ".json"
	refusedDir  = "refused"
)

// spoolError is a spool file that was not handed out.
type spoolError struct {
	file string
	err  error
	// setAside says the file was moved to the refused folder.
	setAside bool
	// first says no other file was unreadable when this one was found so.
	first bool
}

func (e *spoolError) Error() string {
	return fmt.Sprintf("eidas-audit: spool file %s: %v", e.file, e.err)
}

func (e *spoolError) Unwrap() error { return e.err }

// NewFileOutbox opens (creating if needed) the spool directory dir, recovers
// any records left over from a previous run, and returns a durable Outbox
// holding up to capacity records (DefaultOutboxCapacity when capacity <= 0).
func NewFileOutbox(dir string, capacity int) (*FileOutbox, error) {
	if capacity <= 0 {
		capacity = DefaultOutboxCapacity
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("eidas-audit: create outbox spool dir: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("eidas-audit: read outbox spool dir: %w", err)
	}

	var names []string

	for _, e := range entries {
		if e.IsDir() {
			continue
		}

		name := e.Name()

		// Clean up incomplete writes from a previous crash.
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(dir, name))

			continue
		}

		if strings.HasSuffix(name, spoolSuffix) {
			names = append(names, name)
		}
	}

	sort.Strings(names) // zero-padded timestamps → enqueue order

	return &FileOutbox{dir: dir, capacity: capacity, names: names, unread: map[string]bool{}, notify: make(chan struct{}, 1)}, nil
}

// Enqueue durably buffers rec (write-to-temp + rename), returning ErrOutboxFull
// when at capacity.
func (o *FileOutbox) Enqueue(rec *broker.Envelope) error {
	return o.add(rec, true)
}

// restore takes back a record Dequeue handed out, capacity or not.
func (o *FileOutbox) restore(rec *broker.Envelope) error {
	return o.add(rec, false)
}

// setAside keeps a refused record apart from the queue.
func (o *FileOutbox) setAside(rec *broker.Envelope) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("eidas-audit: marshal refused record: %w", err)
	}

	dir := filepath.Join(o.dir, refusedDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("eidas-audit: create refused dir: %w", err)
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	return writeFile(filepath.Join(dir, o.nextName()), data)
}

// nextName names a spool file so that names sort by time; o.mu must be held.
func (o *FileOutbox) nextName() string {
	o.seq++

	return fmt.Sprintf("%020d-%06d%s", time.Now().UnixNano(), o.seq, spoolSuffix)
}

// writeFile writes data whole or not at all (write-to-temp + rename).
func writeFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("eidas-audit: write outbox record: %w", err)
	}

	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)

		return fmt.Errorf("eidas-audit: commit outbox record: %w", err)
	}

	return nil
}

func (o *FileOutbox) add(rec *broker.Envelope, bounded bool) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("eidas-audit: marshal outbox record: %w", err)
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if bounded && len(o.names) >= o.capacity {
		return ErrOutboxFull
	}

	name := o.nextName()
	if err := writeFile(filepath.Join(o.dir, name), data); err != nil {
		return err
	}

	o.names = append(o.names, name)

	select {
	case o.notify <- struct{}{}:
	default:
	}

	return nil
}

// Dequeue returns the next buffered record (removing it from the spool),
// blocking until one is available or ctx is done. It returns an error for a
// file it cannot read or decode, and keeps that file (see FileOutbox).
func (o *FileOutbox) Dequeue(ctx context.Context) (*broker.Envelope, error) {
	for {
		o.mu.Lock()

		for len(o.names) > 0 {
			name := o.names[0]
			o.names = o.names[1:]

			rec, err := o.take(name)
			if rec == nil && err == nil {
				continue // somebody else removed the file
			}

			o.mu.Unlock()

			return rec, err
		}

		o.mu.Unlock()

		select {
		case <-o.notify:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// take reads the spool file name, already off the queue, and removes it once it
// is decoded; o.mu must be held.
func (o *FileOutbox) take(name string) (*broker.Envelope, error) {
	path := filepath.Join(o.dir, name)

	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		delete(o.unread, name)

		return nil, nil
	}

	if err != nil {
		return nil, o.keep(name, err)
	}

	rec := &broker.Envelope{}
	if decodeErr := json.Unmarshal(data, rec); decodeErr != nil {
		dir := filepath.Join(o.dir, refusedDir)

		err := os.MkdirAll(dir, 0o700)
		if err == nil {
			err = os.Rename(path, filepath.Join(dir, name))
		}

		if err != nil {
			return nil, o.keep(name, errors.Join(decodeErr, err))
		}

		delete(o.unread, name)

		return nil, &spoolError{file: name, err: decodeErr, setAside: true}
	}

	delete(o.unread, name)

	_ = os.Remove(path)

	return rec, nil
}

// keep puts a file that could not be taken at the back of the queue; o.mu must
// be held.
func (o *FileOutbox) keep(name string, err error) error {
	first := len(o.unread) == 0
	o.unread[name] = true
	o.names = append(o.names, name)

	return &spoolError{file: name, err: err, first: first}
}

// Len reports the number of currently buffered records.
func (o *FileOutbox) Len() int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return len(o.names)
}
