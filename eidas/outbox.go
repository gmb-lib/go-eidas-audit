package eidas

import (
	"context"
	"errors"

	"github.com/gmb-lib/go-platform-kit/broker"
)

// DefaultOutboxCapacity is the default maximum number of buffered signing-evidence
// events the local fallback buffer holds before Enqueue reports ErrOutboxFull.
const DefaultOutboxCapacity = 1024

// ErrOutboxFull is returned by Enqueue when the buffer is at capacity.
var ErrOutboxFull = errors.New("eidas-audit: outbox is full")

// ErrClosed is wrapped by the error Emit returns when, once Close has begun, an
// event could not be published and the outbox ends with the process.
var ErrClosed = errors.New("eidas-audit: emitter is closed")

// DurableOutbox is an Outbox that can say its records outlive the process. Such
// an outbox takes events also while Close runs and after it, and what is left
// there is sent by the next run. An Outbox that does not implement this is
// treated as one that ends with the process.
type DurableOutbox interface {
	Outbox
	// Durable reports whether a record the outbox has taken is still there after
	// the process has ended.
	Durable() bool
}

// Outbox is the local buffer signing-evidence events are written to before the
// background drainer publishes them to the broker (durable-first emission). An
// Emitter has no outbox unless Options gives it one. MemoryOutbox is per-pod and
// NON-DURABLE — buffered events are lost on a crash/redeploy — so production
// services should supply the shipped disk-backed FileOutbox (or a DB-backed
// implementation that is a DurableOutbox), so buffered legal evidence survives a
// crash/redeploy. Implementations must be safe for concurrent Enqueue while a
// single drainer/flusher consumes via Dequeue.
type Outbox interface {
	// Enqueue buffers rec, returning ErrOutboxFull when at capacity.
	Enqueue(rec *broker.Envelope) error
	// Dequeue returns the next buffered record, blocking until one is available
	// or ctx is done (in which case it returns ctx.Err()).
	Dequeue(ctx context.Context) (*broker.Envelope, error)
	// Len reports the number of currently buffered records.
	Len() int
}

// MemoryOutbox is an in-process, bounded Outbox backed by a buffered channel.
type MemoryOutbox struct {
	ch chan *broker.Envelope
}

// NewMemoryOutbox returns a MemoryOutbox holding up to capacity records.
func NewMemoryOutbox(capacity int) *MemoryOutbox {
	if capacity <= 0 {
		capacity = DefaultOutboxCapacity
	}

	return &MemoryOutbox{ch: make(chan *broker.Envelope, capacity)}
}

// Enqueue buffers rec without blocking, returning ErrOutboxFull if the buffer is
// full so the caller can decide whether the loss is acceptable.
func (o *MemoryOutbox) Enqueue(rec *broker.Envelope) error {
	select {
	case o.ch <- rec:
		return nil
	default:
		return ErrOutboxFull
	}
}

// Dequeue returns the next buffered record or ctx.Err() when ctx is done.
func (o *MemoryOutbox) Dequeue(ctx context.Context) (*broker.Envelope, error) {
	select {
	case rec := <-o.ch:
		return rec, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Len reports the number of buffered records.
func (o *MemoryOutbox) Len() int {
	return len(o.ch)
}
