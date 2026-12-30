package eidas

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/gmb-lib/go-platform-kit/broker"
)

// unmarked is an outbox that does not say whether its records outlive the
// process. Enqueue, when gate is set, waits there first.
type unmarked struct {
	Outbox

	entered chan struct{}
	gate    chan struct{}
}

func (o *unmarked) Enqueue(rec *broker.Envelope) error {
	if o.gate != nil {
		o.entered <- struct{}{}

		<-o.gate
	}

	return o.Outbox.Enqueue(rec)
}

func closeNow(t *testing.T, r *rig) {
	t.Helper()

	qt.Assert(t, qt.IsNil(r.e.Close(context.Background())))
}

func TestEmitAfterCloseIsPublishedAtOnce(t *testing.T) {
	for name, outbox := range map[string]Outbox{
		"memory":   NewMemoryOutbox(8),
		"unmarked": &unmarked{Outbox: NewMemoryOutbox(8)},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, outbox, func(int, string) error { return nil })
			closeNow(t, r)

			inRequest(t, func(ctx *azugo.Context) {
				qt.Check(t, qt.IsNil(r.e.Emit(ctx, event("late"))))
			})

			qt.Check(t, qt.DeepEquals(r.taken, []string{"late"}))
			qt.Check(t, qt.Equals(outbox.Len(), 0))
			qt.Check(t, qt.HasLen(r.dead, 0))
		})
	}
}

// The pause Emit makes after a failed direct publish is not made once Close has
// begun: a broker that answers again gets the event.
func TestEmitAfterCloseTriesTheBrokerDespiteARecentFailure(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, string) error { return nil })
	r.e.inlineAfter.Store(time.Now().Add(time.Hour).UnixNano())
	closeNow(t, r)

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(r.e.Emit(ctx, event("late"))))
	})

	qt.Check(t, qt.DeepEquals(r.taken, []string{"late"}))
}

// A durable outbox takes an event after Close as at any other time: the broker
// is not waited for, whether it is there or not.
func TestEmitAfterCloseKeepsTheEventInAFileOutbox(t *testing.T) {
	for name, answer := range map[string]error{"broker up": nil, "broker away": errAway} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			r := newRig(t, fileOutbox(t, dir, 8), func(int, string) error { return answer })
			closeNow(t, r)

			inRequest(t, func(ctx *azugo.Context) {
				qt.Check(t, qt.IsNil(r.e.Emit(ctx, event("late"))))
			})

			qt.Check(t, qt.HasLen(r.tried, 0))
			qt.Check(t, qt.HasLen(r.dead, 0))

			// The next start sends it.
			var stop context.CancelFunc

			next := newRig(t, fileOutbox(t, dir, 8), func(int, string) error {
				stop()

				return nil
			})
			run(t, next, func(cancel context.CancelFunc) { stop = cancel })

			qt.Check(t, qt.DeepEquals(next.taken, []string{"late"}))
		})
	}
}

// A full durable outbox after Close: Emit publishes the event itself, whatever
// an earlier try said, and a broker that answers gets it.
func TestEmitAfterCloseWithAFullFileOutboxTriesTheBroker(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(int, string) error { return nil })
	closeNow(t, r)
	enqueue(t, ob, "earlier")
	r.e.inlineAfter.Store(time.Now().Add(time.Hour).UnixNano())

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(r.e.Emit(ctx, event("late"))))
	})

	qt.Check(t, qt.DeepEquals(r.taken, []string{"late"}))
}

// Such an event that is not taken either is named in a log line at once, although
// the last one about a full outbox is moments old.
func TestEmitAfterCloseWithAFullFileOutboxAndNoBrokerSaysSo(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(int, string) error { return errAway })
	closeNow(t, r)
	enqueue(t, ob, "earlier")
	r.e.fullReported = time.Now()

	inRequest(t, func(ctx *azugo.Context) {
		err := r.e.Emit(ctx, event("late"))
		qt.Check(t, qt.ErrorIs(err, ErrOutboxFull))
		qt.Check(t, qt.ErrorIs(err, errAway))
	})

	qt.Check(t, qt.DeepEquals(r.dead, []string{"late"}))
	qt.Check(t, qt.Equals(ob.Len(), 1))
	qt.Check(t, qt.HasLen(r.logs.FilterMessageSnippet("outbox full").All(), 1))
}

func TestEmitAfterCloseWithoutAPlaceToKeepTheEventSaysSo(t *testing.T) {
	mem := NewMemoryOutbox(8)
	plain := NewMemoryOutbox(8)

	for name, tc := range map[string]struct {
		outbox Outbox
		held   func() int
	}{
		"memory":   {mem, mem.Len},
		"unmarked": {&unmarked{Outbox: plain}, plain.Len},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, tc.outbox, func(int, string) error { return errAway })
			closeNow(t, r)

			inRequest(t, func(ctx *azugo.Context) {
				err := r.e.Emit(ctx, event("late"))
				qt.Check(t, qt.ErrorIs(err, ErrClosed))
				qt.Check(t, qt.ErrorIs(err, errAway))
			})

			qt.Check(t, qt.DeepEquals(r.dead, []string{"late"}))
			qt.Check(t, qt.Equals(tc.held(), 0))
			// Named in a line of its own: nothing will report it later.
			lines := r.errorLines()
			qt.Assert(t, qt.HasLen(lines, 1))
			qt.Check(t, qt.Equals(lines[0].ContextMap()["event_id"], any("late")))
		})
	}
}

func TestEmitAfterCloseSetsAsideWhatCanNeverBePublished(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, string) error { return errors.New("nats: maximum payload exceeded") })
	closeNow(t, r)

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.ErrorIs(r.e.Emit(ctx, event("big")), ErrClosed))
	})

	qt.Check(t, qt.DeepEquals(r.dead, []string{"big"}))
	qt.Check(t, qt.Equals(ob.Len(), 0))
	qt.Assert(t, qt.HasLen(r.errorLines(), 1))
	qt.Check(t, qt.Equals(r.errorLines()[0].ContextMap()["reason"], any("over the broker's message limit")))
}

// durable is an outbox that says its records outlive the process.
type durable struct{ *unmarked }

func (durable) Durable() bool { return true }

// Close is not held by an Enqueue under way into a durable outbox: what arrives
// after the flush is sent by the next start.
func TestCloseIsNotHeldByADurableOutboxsEnqueue(t *testing.T) {
	ob := durable{&unmarked{Outbox: NewMemoryOutbox(8), entered: make(chan struct{}), gate: make(chan struct{})}}
	r := newRig(t, ob, func(int, string) error { return nil })

	inRequest(t, func(ctx *azugo.Context) {
		emitted := make(chan error, 1)
		closed := make(chan error, 1)
		ev := event("a")

		go func() { emitted <- r.e.Emit(ctx, ev) }()

		<-ob.entered

		go func() { closed <- r.e.Close(context.Background()) }()

		select {
		case err := <-closed:
			qt.Check(t, qt.IsNil(err))
			close(ob.gate)
		case <-time.After(2 * time.Second):
			t.Error("Close waits for an Enqueue of a durable outbox")
			close(ob.gate)
			qt.Check(t, qt.IsNil(<-closed))
		}

		qt.Check(t, qt.IsNil(<-emitted))
	})
}

// An outbox of the host's own that does not say it is durable keeps what it holds
// through a second Close: only a MemoryOutbox is emptied, so only it is closed
// to a record put back.
func TestCloseTwiceLeavesAnOutboxOfTheHostsOwnItsRecords(t *testing.T) {
	ob := &unmarked{Outbox: NewMemoryOutbox(8)}
	r := newRig(t, ob, func(int, string) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.e.Close(context.Background()), errAway))
	qt.Check(t, qt.ErrorIs(r.e.Close(context.Background()), errAway))

	qt.Check(t, qt.Equals(ob.Len(), 5))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

// Two Close calls at once never both wait for the last event.
func TestTwoCloseCallsAtOnceBothEnd(t *testing.T) {
	for round := range 2000 {
		ob := NewMemoryOutbox(8)
		e := New(broker.NewPublisher(&captureTransportStub{}, "svc"), "", Options{Outbox: ob})
		enqueue(t, ob, "a", "b", "c")

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)

		var wg sync.WaitGroup

		for range 2 {
			wg.Go(func() { _ = e.Close(ctx) })
		}

		wg.Wait()

		ended := ctx.Err()

		cancel()
		qt.Assert(t, qt.IsNil(ended), qt.Commentf("round %d: a Close ended only with its context", round))
	}
}

// A Drain that starts beside Close ends by itself, and takes no event Close
// waits for.
func TestADrainStartedBesideCloseEnds(t *testing.T) {
	for round := range 2000 {
		ob := NewMemoryOutbox(8)
		e := New(broker.NewPublisher(&captureTransportStub{}, "svc"), "", Options{Outbox: ob})
		enqueue(t, ob, "a")

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		drained := make(chan struct{})

		go func() {
			defer close(drained)

			e.Drain(context.Background())
		}()

		qt.Check(t, qt.IsNil(e.Close(ctx)))

		cancel()

		select {
		case <-drained:
		case <-time.After(time.Second):
			t.Fatalf("round %d: the drainer goes on after Close", round)
		}
	}
}

// A Flush beside a running drainer does not wait for the event the drainer took.
func TestFlushBesideTheDrainerEnds(t *testing.T) {
	ob := NewMemoryOutbox(8)
	e := New(broker.NewPublisher(&captureTransportStub{}, "svc"), "", Options{Outbox: ob})

	ctx, cancel := context.WithCancel(context.Background())
	drained := make(chan struct{})

	go func() {
		defer close(drained)

		e.Drain(ctx)
	}()

	defer func() {
		cancel()
		<-drained
	}()

	waitUntilDraining(e)

	for round := range 2000 {
		enqueue(t, ob, "a")

		limit, stop := context.WithTimeout(context.Background(), time.Second)
		err := e.Flush(limit)
		ended := limit.Err()

		stop()
		qt.Assert(t, qt.IsNil(ended), qt.Commentf("round %d: Flush waited for an event that was gone", round))
		qt.Assert(t, qt.IsNil(err))
	}
}

// slowBack takes a record back only after a while.
type slowBack struct {
	*MemoryOutbox
	slow atomic.Bool
}

func (o *slowBack) Enqueue(rec *broker.Envelope) error {
	if o.slow.Load() {
		time.Sleep(250 * time.Millisecond)
	}

	return o.MemoryOutbox.Enqueue(rec)
}

// Close whose time is up waits long enough for a drainer whose outbox takes a
// moment to have the record back.
func TestCloseOutOfTimeWaitsForASlowPutBack(t *testing.T) {
	ob := &slowBack{MemoryOutbox: NewMemoryOutbox(8)}
	started, release := make(chan struct{}, 8), make(chan struct{})

	defer close(release)

	e := New(broker.NewPublisher(transportFunc(func(context.Context, string) error {
		started <- struct{}{}

		<-release

		return errAway
	}), "svc"), "", Options{Outbox: ob})
	enqueue(t, ob, "a")
	ob.slow.Store(true)

	go e.Drain(context.Background())

	<-started

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	qt.Check(t, qt.ErrorIs(e.Close(ctx), context.Canceled))
	qt.Check(t, qt.Equals(ob.Len(), 1))
}

// An event on its way into the outbox when Close begins is waited for and sent.
func TestCloseWaitsForAnEventBeingPutIntoTheOutbox(t *testing.T) {
	ob := &unmarked{Outbox: NewMemoryOutbox(8), entered: make(chan struct{}), gate: make(chan struct{})}
	r := newRig(t, ob, func(int, string) error { return nil })

	inRequest(t, func(ctx *azugo.Context) {
		emitted := make(chan error, 1)
		closed := make(chan error, 1)
		ev := event("a")

		go func() { emitted <- r.e.Emit(ctx, ev) }()

		<-ob.entered

		go func() { closed <- r.e.Close(context.Background()) }()

		select {
		case err := <-closed:
			qt.Check(t, qt.IsNil(err))
			t.Error("Close ended while an event was on its way into the outbox")
			close(ob.gate)
		case <-time.After(100 * time.Millisecond):
			close(ob.gate)
			qt.Check(t, qt.IsNil(<-closed))
		}

		qt.Check(t, qt.IsNil(<-emitted))
	})

	qt.Check(t, qt.DeepEquals(r.taken, []string{"a"}))
	qt.Check(t, qt.Equals(ob.Len(), 0))
}

// Close does not wait for an Emit that is waiting for the broker.
func TestCloseDoesNotWaitForAnEmitThatWaitsForTheBroker(t *testing.T) {
	for name, closedFirst := range map[string]bool{"outbox full": false, "after close": true} {
		t.Run(name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})

			var ob Outbox = fileOutbox(t, t.TempDir(), 1)
			if closedFirst {
				ob = NewMemoryOutbox(1)
			}

			e := New(broker.NewPublisher(transportFunc(func(_ context.Context, id string) error {
				if id == "slow" {
					close(started)
					<-release
				}

				return nil
			}), "svc"), "", Options{Outbox: ob})

			if closedFirst {
				qt.Assert(t, qt.IsNil(e.Close(context.Background())))
			} else {
				enqueue(t, ob, "kept")
			}

			inRequest(t, func(ctx *azugo.Context) {
				emitted := make(chan error, 1)
				closed := make(chan error, 1)
				ev := event("slow")

				go func() { emitted <- e.Emit(ctx, ev) }()

				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Error("the event was not tried at the broker")
					close(release)

					return
				}

				go func() { closed <- e.Close(context.Background()) }()

				select {
				case err := <-closed:
					qt.Check(t, qt.IsNil(err))
					close(release)
				case <-time.After(2 * time.Second):
					t.Error("Close waits for an Emit that waits for the broker")
					close(release)
					qt.Check(t, qt.IsNil(<-closed))
				}

				qt.Check(t, qt.IsNil(<-emitted))
			})
		})
	}
}

// An event a full outbox costs while Close runs is named in a log line although
// the last such line is moments old.
func TestAnEventAFullOutboxCostsAfterCloseIsLogged(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})

	ob := fileOutbox(t, t.TempDir(), 1)
	enqueue(t, ob, "kept")

	core, logs := observer.New(zapcore.DebugLevel)
	e := New(broker.NewPublisher(transportFunc(func(_ context.Context, id string) error {
		if id == "slow" {
			close(started)
			<-release
		}

		return errAway
	}), "svc"), "", Options{Outbox: ob, Logger: zap.New(core)})
	e.fullReported = time.Now()

	inRequest(t, func(ctx *azugo.Context) {
		emitted := make(chan error, 1)
		ev := event("slow")

		go func() { emitted <- e.Emit(ctx, ev) }()

		<-started

		qt.Check(t, qt.ErrorIs(e.Close(context.Background()), errAway))
		close(release)
		qt.Check(t, qt.ErrorIs(<-emitted, ErrOutboxFull))
	})

	qt.Check(t, qt.HasLen(logs.FilterMessageSnippet("outbox full").All(), 1))
}

func TestCloseTwice(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, string) error { return nil })
	enqueue(t, ob, "a")

	closeNow(t, r)
	closeNow(t, r)

	qt.Check(t, qt.DeepEquals(r.taken, []string{"a"}))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

// A record the drainer still holds when Close has already emptied a memory
// outbox is not put into it; a durable outbox takes it.
func TestARecordIsNotPutBackIntoAnEmptiedMemoryOutbox(t *testing.T) {
	mem := NewMemoryOutbox(8)
	r := newRig(t, mem, func(int, string) error { return nil })
	closeNow(t, r)

	qt.Check(t, qt.ErrorIs(r.e.putBack(event("a")), ErrClosed))
	qt.Check(t, qt.Equals(mem.Len(), 0))

	own := &unmarked{Outbox: NewMemoryOutbox(8)}
	r = newRig(t, own, func(int, string) error { return nil })
	closeNow(t, r)

	qt.Check(t, qt.IsNil(r.e.putBack(event("a"))))
	qt.Check(t, qt.Equals(own.Len(), 1))

	file := fileOutbox(t, t.TempDir(), 8)
	r = newRig(t, file, func(int, string) error { return nil })
	closeNow(t, r)

	qt.Check(t, qt.IsNil(r.e.putBack(event("a"))))
	qt.Check(t, qt.Equals(file.Len(), 1))
}

// Close whose time is already up still sees the drainer give its record back.
func TestCloseOutOfTimeLosesNothingTheDrainerHolds(t *testing.T) {
	dir := t.TempDir()

	for name, outbox := range map[string]Outbox{
		"memory": NewMemoryOutbox(8),
		"file":   fileOutbox(t, dir, 8),
	} {
		t.Run(name, func(t *testing.T) {
			started, release := make(chan struct{}, 8), make(chan struct{})
			defer close(release)

			var (
				mu   sync.Mutex
				dead []string
			)

			e := New(broker.NewPublisher(transportFunc(func(context.Context, string) error {
				started <- struct{}{}

				<-release

				return errAway
			}), "svc"), "", Options{Outbox: outbox, DeadLetter: func(rec *broker.Envelope) {
				mu.Lock()
				defer mu.Unlock()

				dead = append(dead, rec.EventID)
			}})
			enqueue(t, outbox, "a")

			go e.Drain(context.Background())

			<-started

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			qt.Check(t, qt.ErrorIs(e.Close(ctx), context.Canceled))

			mu.Lock()
			defer mu.Unlock()

			if name == "file" {
				qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 1))
				qt.Check(t, qt.HasLen(dead, 0))

				return
			}

			qt.Check(t, qt.DeepEquals(dead, []string{"a"}))
			qt.Check(t, qt.Equals(outbox.Len(), 0))
		})
	}
}

// Events given while Close runs: each is published, kept on disk, or told to the
// caller or the dead-letter sink, and only one of these.
func TestNoEventIsLostWithoutAWordWhileCloseRuns(t *testing.T) {
	const events = 60

	for _, kind := range []string{"memory", "file"} {
		t.Run(kind, func(t *testing.T) {
			for round := range 4 {
				dir := t.TempDir()

				var outbox Outbox = NewMemoryOutbox(events)
				if kind == "file" {
					outbox = fileOutbox(t, dir, events)
				}

				var mu sync.Mutex

				published, dead, told := map[string]int{}, map[string]int{}, map[string]bool{}

				e := New(broker.NewPublisher(transportFunc(func(_ context.Context, id string) error {
					// Every other round the broker takes everything.
					if round%2 == 1 && rand.N(3) == 0 {
						return errAway
					}

					mu.Lock()
					defer mu.Unlock()

					published[id]++

					return nil
				}), "svc"), "", Options{Outbox: outbox, RetryBackoff: time.Millisecond, DeadLetter: func(rec *broker.Envelope) {
					mu.Lock()
					defer mu.Unlock()

					dead[rec.EventID]++
				}})

				drained := make(chan struct{})

				go func() {
					defer close(drained)

					e.Drain(context.Background())
				}()

				waitUntilDraining(e)

				inRequest(t, func(ctx *azugo.Context) {
					var wg sync.WaitGroup

					// Stamped one by one: the request context is not for sharing.
					evs := make([]*broker.Envelope, events)
					for i := range evs {
						evs[i] = event(fmt.Sprintf("%02d", i))
						evs[i].CorrelationID, evs[i].TraceID = "c", "t"
					}

					closed := make(chan struct{})

					for i, ev := range evs {
						switch i {
						case events / 3:
							wg.Go(func() {
								defer close(closed)

								_ = e.Close(context.Background())
							})
						case events * 2 / 3:
							// The last third is given when Close has ended.
							<-closed
						}

						id := ev.EventID

						wg.Go(func() {
							if err := e.Emit(ctx, ev); err != nil {
								mu.Lock()
								defer mu.Unlock()

								told[id] = true
							}
						})
					}

					wg.Wait()
				})

				qt.Assert(t, qt.IsNil(waitDone(drained)))

				kept := map[string]int{}

				if kind == "file" {
					left := fileOutbox(t, dir, events)
					for left.Len() > 0 {
						rec, err := left.Dequeue(context.Background())
						qt.Assert(t, qt.IsNil(err))

						kept[rec.EventID]++
					}
				} else {
					qt.Check(t, qt.Equals(outbox.Len(), 0))
				}

				var wrong []string

				for i := range events {
					id := fmt.Sprintf("%02d", i)
					if published[id]+kept[id]+dead[id] != 1 || told[id] && dead[id] != 1 {
						wrong = append(wrong, fmt.Sprintf("%s: published %d, kept %d, dead %d, told %t",
							id, published[id], kept[id], dead[id], told[id]))
					}
				}

				qt.Check(t, qt.HasLen(slices.Clip(wrong), 0), qt.Commentf("round %d", round))
			}
		})
	}
}

func waitUntilDraining(e *Emitter) {
	for {
		e.lcMu.Lock()
		draining := e.draining
		e.lcMu.Unlock()

		if draining {
			return
		}

		time.Sleep(time.Millisecond)
	}
}

// waitDone waits for done, with a limit.
func waitDone(done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-time.After(5 * time.Second):
		return errors.New("the drainer did not stop")
	}
}

func TestNoOutboxWarningNamesNoSetting(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	New(broker.NewPublisher(&captureTransportStub{}, "svc"), "", Options{Logger: zap.New(core)})

	lines := logs.All()
	qt.Assert(t, qt.HasLen(lines, 1))
	qt.Check(t, qt.Not(qt.StringContains(lines[0].Message, "EIDAS_AUDIT_")))
}

type captureTransportStub struct{}

func (captureTransportStub) Publish(context.Context, string, string, []byte) error { return nil }
