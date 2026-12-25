package eidas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"
	"github.com/valyala/fasthttp"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/gmb-lib/go-platform-kit/broker"
)

var errAway = errors.New("nats: no responders available for request")

type transportFunc func(ctx context.Context, id string) error

func (f transportFunc) Publish(ctx context.Context, _, key string, _ []byte) error {
	return f(ctx, key)
}

// rig is an emitter whose drainer does not sleep: the waits it asks for are
// kept instead. Its transport is script, called with the number of the publish.
type rig struct {
	e     *Emitter
	logs  *observer.ObservedLogs
	tried []string // event id of every publish, in order
	taken []string // event ids the broker accepted
	waits []time.Duration
	dead  []string
}

func newRig(t *testing.T, outbox Outbox, script func(n int, id string) error) *rig {
	t.Helper()

	core, logs := observer.New(zapcore.DebugLevel)
	r := &rig{logs: logs}

	transport := transportFunc(func(_ context.Context, id string) error {
		r.tried = append(r.tried, id)

		err := script(len(r.tried), id)
		if err == nil {
			r.taken = append(r.taken, id)
		}

		return err
	})

	r.e = New(broker.NewPublisher(transport, "svc"), "", Options{
		Outbox:     outbox,
		Logger:     zap.New(core),
		MaxRetries: 1,
		DeadLetter: func(rec *broker.Envelope) { r.dead = append(r.dead, rec.EventID) },
	})
	r.e.wait = func(ctx context.Context, d time.Duration) bool {
		r.waits = append(r.waits, d)

		return ctx.Err() == nil
	}

	return r
}

func (r *rig) errorLines() []observer.LoggedEntry {
	return r.logs.FilterLevelExact(zapcore.ErrorLevel).All()
}

func event(id string) *broker.Envelope {
	return &broker.Envelope{
		EventID:    id,
		OccurredAt: time.Now().UTC(),
		EventType:  EventSignatureApplied,
		Categories: []broker.Category{broker.CategorySigning},
		Outcome:    broker.OutcomeSuccess,
		Attributes: map[string]any{"envelope_id": "subject-of-" + id},
	}
}

func enqueue(t *testing.T, outbox Outbox, ids ...string) {
	t.Helper()

	for _, id := range ids {
		qt.Assert(t, qt.IsNil(outbox.Enqueue(event(id))))
	}
}

func fileOutbox(t *testing.T, dir string, capacity int) *FileOutbox {
	t.Helper()

	o, err := NewFileOutbox(dir, capacity)
	qt.Assert(t, qt.IsNil(err))

	return o
}

// run drains until the script cancels, with a limit for a script that never does.
func run(t *testing.T, r *rig, script func(cancel context.CancelFunc)) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	script(cancel)
	r.e.Drain(ctx)
	qt.Check(t, qt.Not(qt.ErrorIs(ctx.Err(), context.DeadlineExceeded)))
}

func inRequest(t *testing.T, fn func(ctx *azugo.Context)) {
	t.Helper()

	app := azugo.NewTestApp()
	app.Get("/t", func(ctx *azugo.Context) {
		fn(ctx)
		ctx.StatusCode(fasthttp.StatusNoContent)
	})
	app.Start(t)

	defer app.Stop()

	resp, err := app.TestClient().Get("/t")
	qt.Assert(t, qt.IsNil(err))
	fasthttp.ReleaseResponse(resp)
}

func TestDrainNeverGivesARecordUp(t *testing.T) {
	const failures = 40

	var stop context.CancelFunc

	ob := NewMemoryOutbox(4)
	r := newRig(t, ob, func(n int, _ string) error {
		if n <= failures {
			return errAway
		}

		stop()

		return nil
	})
	enqueue(t, ob, "a")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.taken, []string{"a"}))
	qt.Check(t, qt.HasLen(r.dead, 0))
	qt.Assert(t, qt.HasLen(r.waits, failures))

	want := time.Second
	for i, got := range r.waits {
		qt.Check(t, qt.Equals(got, want), qt.Commentf("wait %d", i))
		want = min(2*want, 5*time.Minute)
	}

	qt.Check(t, qt.Equals(r.waits[failures-1], 5*time.Minute))
}

func TestDrainStartsTheWaitOverOnceTheSinkAnswers(t *testing.T) {
	var stop context.CancelFunc

	ob := NewMemoryOutbox(4)
	r := newRig(t, ob, func(n int, _ string) error {
		switch n {
		case 1, 2, 4:
			return errAway
		case 5:
			stop()
		}

		return nil
	})
	enqueue(t, ob, "a", "b")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.waits, []time.Duration{time.Second, 2 * time.Second, time.Second}))
}

func TestDrainTriesOneRecordPerWaitAndTheyTakeTurns(t *testing.T) {
	var stop context.CancelFunc

	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(n int, id string) error {
		// The sink is away for four posts; after that only "a" keeps failing.
		if n <= 4 || id == "a" && n < 8 {
			return errAway
		}

		if id == "a" {
			stop()
		}

		return nil
	})
	enqueue(t, ob, "a", "b", "c")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	// b and c are delivered while a still fails.
	qt.Check(t, qt.DeepEquals(r.tried, []string{"a", "b", "c", "a", "b", "c", "a", "a"}))
	qt.Check(t, qt.DeepEquals(r.taken, []string{"b", "c", "a"}))
	// One wait for every failed post, so never two tries without one.
	qt.Check(t, qt.HasLen(r.waits, 5))
}

func TestDrainSetsARefusedRecordAside(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	r := newRig(t, ob, func(_ int, id string) error {
		if id == "bad" {
			return errors.New("publish: nats: maximum payload exceeded")
		}

		stop()

		return nil
	})
	enqueue(t, ob, "bad", "good")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.tried, []string{"bad", "good"}))
	qt.Check(t, qt.HasLen(r.waits, 0))
	qt.Check(t, qt.DeepEquals(r.dead, []string{"bad"}))

	files, err := filepath.Glob(filepath.Join(dir, "refused", "*.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(files, 1))

	data, err := os.ReadFile(files[0])
	qt.Assert(t, qt.IsNil(err))

	var kept broker.Envelope
	qt.Assert(t, qt.IsNil(json.Unmarshal(data, &kept)))
	qt.Check(t, qt.Equals(kept.EventID, "bad"))

	// The next run does not take it back into the queue.
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 0))

	lines := r.errorLines()
	qt.Assert(t, qt.HasLen(lines, 1))

	fields := lines[0].ContextMap()
	qt.Check(t, qt.Equals(fields["event_id"], any("bad")))
	qt.Check(t, qt.Equals(fields["reason"], any("over the broker's message limit")))
	qt.Check(t, qt.IsFalse(strings.Contains(fmt.Sprint(lines[0].Message, fields), "subject-of-")))
}

// The drainer takes a record out, a new one fills the outbox while it is being
// posted, and the post fails: the first one must not be lost for that.
func TestDrainKeepsTheRecordAFullOutboxCannotTakeBack(t *testing.T) {
	for name, outbox := range map[string]Outbox{
		"memory": NewMemoryOutbox(1),
		"file":   fileOutbox(t, t.TempDir(), 1),
	} {
		t.Run(name, func(t *testing.T) {
			var stop context.CancelFunc

			r := newRig(t, outbox, func(n int, _ string) error {
				switch n {
				case 1:
					qt.Check(t, qt.IsNil(outbox.Enqueue(event("new"))))

					return errAway
				case 3:
					stop()
				}

				return nil
			})
			enqueue(t, outbox, "old")
			run(t, r, func(cancel context.CancelFunc) { stop = cancel })

			slices.Sort(r.taken)
			qt.Check(t, qt.DeepEquals(r.taken, []string{"new", "old"}), qt.Commentf("posted %v", r.tried))
			qt.Check(t, qt.HasLen(r.dead, 0))
			qt.Check(t, qt.HasLen(r.errorLines(), 0))
		})
	}
}

func TestFullOutboxIsLoggedByNumber(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(int, string) error { return errAway })

	inRequest(t, func(ctx *azugo.Context) {
		qt.Assert(t, qt.IsNil(r.e.Emit(ctx, event("kept"))))

		for i := range 4 {
			qt.Check(t, qt.ErrorIs(r.e.Emit(ctx, event(fmt.Sprint(i))), ErrOutboxFull))
		}
	})

	qt.Check(t, qt.HasLen(r.errorLines(), 1))
	qt.Check(t, qt.IsNotNil(r.e.Close(context.Background())))

	var counts []any

	for _, line := range r.errorLines() {
		qt.Check(t, qt.Equals(line.Message, "eidas-audit: outbox full; signing-evidence events dropped"))
		counts = append(counts, line.ContextMap()["count"])
	}

	qt.Check(t, qt.DeepEquals(counts, []any{int64(1), int64(3)}))
	qt.Check(t, qt.HasLen(r.dead, 4))
}

// A publish to a dead broker takes seconds to fail, and one request emits
// several events: with a full outbox only the first of them may wait for it.
func TestFullOutboxTriesADeadBrokerOnceInAWhile(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	away := true
	r := newRig(t, ob, func(int, string) error {
		if away {
			return errAway
		}

		return nil
	})
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	r.e.now = func() time.Time { return now }

	inRequest(t, func(ctx *azugo.Context) {
		qt.Assert(t, qt.IsNil(r.e.Emit(ctx, event("kept"))))

		for _, id := range []string{"a", "b", "c"} {
			qt.Check(t, qt.ErrorIs(r.e.Emit(ctx, event(id)), ErrOutboxFull))
		}

		qt.Check(t, qt.DeepEquals(r.tried, []string{"a"}))

		// Later it is tried again; once the broker takes one, all go through.
		away = false
		now = now.Add(inlineHold)

		for _, id := range []string{"d", "e"} {
			qt.Check(t, qt.IsNil(r.e.Emit(ctx, event(id))))
		}
	})

	qt.Check(t, qt.DeepEquals(r.taken, []string{"d", "e"}))
	qt.Check(t, qt.DeepEquals(r.dead, []string{"a", "b", "c"}))
}

// An event the broker refuses for its own sake does not keep the next one back.
func TestARefusedEventDoesNotHoldTheNextBack(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(n int, _ string) error {
		if n == 1 {
			return errors.New("nats: maximum payload exceeded")
		}

		return nil
	})

	inRequest(t, func(ctx *azugo.Context) {
		qt.Assert(t, qt.IsNil(r.e.Emit(ctx, event("kept"))))
		qt.Check(t, qt.IsNotNil(r.e.Emit(ctx, event("too-large"))))
		qt.Check(t, qt.IsNil(r.e.Emit(ctx, event("next"))))
	})

	qt.Check(t, qt.DeepEquals(r.taken, []string{"next"}))
}

func TestCloseLeavesADurableOutboxItsRecords(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	r := newRig(t, ob, func(int, string) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.e.Close(context.Background()), errAway))
	// Three in a row say the sink is away; the others are not tried.
	qt.Check(t, qt.HasLen(r.tried, 3))
	qt.Check(t, qt.HasLen(r.dead, 0))
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 5))
}

func TestCloseHandsOverWhatAMemoryOutboxHolds(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, string) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.e.Close(context.Background()), errAway))
	slices.Sort(r.dead)
	qt.Check(t, qt.DeepEquals(r.dead, []string{"a", "b", "c", "d", "e"}))

	lines := r.errorLines()
	qt.Assert(t, qt.HasLen(lines, 1))
	qt.Check(t, qt.Equals(lines[0].ContextMap()["count"], any(int64(5))))
}

// A durable outbox has the record on disk again while the drainer waits, even
// when a new one has filled it in the meantime.
func TestDrainPutsARecordBackOnDiskPastTheCapacity(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 1)
	r := newRig(t, ob, func(int, string) error {
		qt.Check(t, qt.IsNil(ob.Enqueue(event("new"))))

		return errAway
	})
	enqueue(t, ob, "old")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	onDisk := 0
	r.e.wait = func(context.Context, time.Duration) bool {
		onDisk = fileOutbox(t, dir, 1).Len()

		return false
	}
	r.e.Drain(ctx)

	qt.Check(t, qt.Equals(onDisk, 2))
}

// A file that cannot be read (here a directory in its place, as good as a
// permission or no file descriptor left) stays, is logged once and is
// delivered when it can be read again.
func TestDrainKeepsAFileItCannotRead(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "a", "b")

	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(files, 2))

	kept := map[string][]byte{}

	for _, f := range files {
		data, err := os.ReadFile(f)
		qt.Assert(t, qt.IsNil(err))

		kept[f] = data

		qt.Assert(t, qt.IsNil(os.Remove(f)))
		qt.Assert(t, qt.IsNil(os.Mkdir(f, 0o700)))
	}

	r := newRig(t, ob, func(n int, _ string) error {
		if n == 2 {
			stop()
		}

		return nil
	})

	waits := 0
	r.e.wait = func(ctx context.Context, _ time.Duration) bool {
		waits++
		if waits == 5 {
			qt.Check(t, qt.Equals(ob.Len(), 2))

			for f, data := range kept {
				qt.Check(t, qt.IsNil(os.Remove(f)))
				qt.Check(t, qt.IsNil(os.WriteFile(f, data, 0o600)))
			}
		}

		return ctx.Err() == nil && waits < 20
	}

	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	slices.Sort(r.taken)
	qt.Check(t, qt.DeepEquals(r.taken, []string{"a", "b"}))
	qt.Check(t, qt.Equals(waits, 5))
	qt.Check(t, qt.HasLen(r.errorLines(), 1))
}

func TestDrainMovesAFileItCannotDecode(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(dir, "00000000000000000001-000001.json"), []byte("{not json"), 0o600)))

	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "good")

	r := newRig(t, ob, func(int, string) error {
		stop()

		return nil
	})
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.taken, []string{"good"}))
	qt.Check(t, qt.HasLen(r.waits, 0))
	qt.Check(t, qt.HasLen(r.errorLines(), 1))

	data, err := os.ReadFile(filepath.Join(dir, "refused", "00000000000000000001-000001.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "{not json"))
}

// noReturn is an outbox that cannot take a record back once it has been handed
// out, as a disk with no room cannot.
type noReturn struct {
	*MemoryOutbox
	broken bool
}

func (o *noReturn) Enqueue(rec *broker.Envelope) error {
	if o.broken {
		return errors.New("no space left on device")
	}

	return o.MemoryOutbox.Enqueue(rec)
}

func TestDrainHoldsEveryRecordTheOutboxCannotTakeBack(t *testing.T) {
	var stop context.CancelFunc

	ob := &noReturn{MemoryOutbox: NewMemoryOutbox(8)}
	enqueue(t, ob, "a", "b", "c")
	ob.broken = true

	r := newRig(t, ob, func(n int, _ string) error {
		if n <= 3 {
			return errAway
		}

		if n == 6 {
			stop()
		}

		return nil
	})
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	slices.Sort(r.taken)
	qt.Check(t, qt.DeepEquals(r.taken, []string{"a", "b", "c"}))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

func TestDrainSaysAgainHowManyWait(t *testing.T) {
	start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start

	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, string) error { return errAway })

	for _, id := range []string{"a", "b", "c"} {
		rec := event(id)
		rec.OccurredAt = start
		qt.Assert(t, qt.IsNil(ob.Enqueue(rec)))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	r.e.now = func() time.Time { return now }
	r.e.wait = func(_ context.Context, d time.Duration) bool {
		now = now.Add(d)

		return now.Sub(start) < 2*time.Hour
	}
	r.e.Drain(ctx)

	var (
		ages   []time.Duration
		levels []zapcore.Level
	)

	for _, line := range r.logs.FilterMessageSnippet("are waiting").All() {
		fields := line.ContextMap()
		qt.Check(t, qt.Equals(fields["count"], any(int64(3))))

		age, _ := fields["oldest_age"].(time.Duration)
		ages = append(ages, age)
		levels = append(levels, line.Level)
	}

	qt.Assert(t, qt.IsTrue(len(ages) >= 6 && len(ages) <= 9), qt.Commentf("lines at ages %v", ages))
	qt.Check(t, qt.Equals(ages[0], time.Duration(0)))

	for i, age := range ages {
		if i > 0 {
			qt.Check(t, qt.IsTrue(age-ages[i-1] >= 15*time.Minute), qt.Commentf("lines at ages %v", ages))
			qt.Check(t, qt.IsTrue(age-ages[i-1] <= 20*time.Minute), qt.Commentf("lines at ages %v", ages))
		}

		want := zapcore.WarnLevel
		if age > time.Hour {
			want = zapcore.ErrorLevel
		}

		qt.Check(t, qt.Equals(levels[i], want), qt.Commentf("line at age %v", age))
	}
}

func TestUnpublishable(t *testing.T) {
	bad := event("a")
	bad.Attributes = map[string]any{"n": math.NaN()}

	for name, tc := range map[string]struct {
		rec   *broker.Envelope
		err   error
		never bool
	}{
		"client limit":    {event("a"), errors.New("broker: publish to \"x\": natsbroker: publish \"x\": nats: maximum payload exceeded"), true},
		"stream limit":    {event("a"), errors.New("nats: API error: code=400 err_code=10054 description=message size exceeds maximum allowed"), true},
		"no envelope":     {&broker.Envelope{EventID: "a"}, errors.New("broker: envelope missing occurred_at"), true},
		"does not encode": {bad, errors.New("broker: marshal envelope: json: unsupported value"), true},
		"away":            {event("a"), errAway, false},
		"time-out":        {event("a"), context.DeadlineExceeded, false},
		"stream full":     {event("a"), errors.New("nats: message size exceeds max bytes"), false},
		"permission":      {event("a"), errors.New("nats: permissions violation"), false},
		"no stream":       {event("a"), errors.New("nats: no response from stream"), false},
	} {
		_, never := unpublishable(tc.rec, tc.err)
		qt.Check(t, qt.Equals(never, tc.never), qt.Commentf("%s", name))
	}
}

// The NATS transport bounds a publish by its own clock and not by the caller's,
// so a stop does not wait for one that hangs, and keeps the event.
func TestCloseDoesNotWaitOutAHungPublishAndKeepsTheEvent(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "a")

	started := make(chan struct{}, 8)
	release := make(chan struct{})

	defer close(release)

	e := New(broker.NewPublisher(transportFunc(func(context.Context, string) error {
		started <- struct{}{}

		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}

		return errAway
	}), "svc"), "", Options{Outbox: ob})

	go e.Drain(context.Background())

	<-started

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	begun := time.Now()
	qt.Check(t, qt.IsNotNil(e.Close(ctx)))
	qt.Check(t, qt.IsTrue(time.Since(begun) < 3*time.Second), qt.Commentf("Close took %v", time.Since(begun)))
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 1))
}
