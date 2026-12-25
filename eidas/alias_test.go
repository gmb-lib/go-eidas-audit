package eidas_test

import (
	"bufio"
	"testing"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"

	"github.com/gmb-lib/go-eidas-audit/v2/eidas"
	"github.com/gmb-lib/go-platform-kit/broker"
	"github.com/gmb-lib/go-platform-kit/propagation"
)

// The server reads the next request of a connection into the same buffers, and a
// buffered event is published after that. It must still name what its own
// request named, in the outbox and in the dead-letter sink.
func TestBufferedEventKeepsItsOwnRequestsValues(t *testing.T) {
	ob := eidas.NewMemoryOutbox(1)

	var dead []*broker.Envelope

	em := eidas.New(broker.NewPublisher(&captureTransport{err: fasthttp.ErrTimeout}, "svc"), "", eidas.Options{
		Outbox:     ob,
		DeadLetter: func(rec *broker.Envelope) { dead = append(dead, rec) },
	})

	app := azugo.NewTestApp()
	app.Get("/t/{doc}", func(ctx *azugo.Context) {
		ctx.SetUserValue(propagation.RequestValueName(), ctx.Header.Get("X-Test-Correlation"))

		// The first is buffered; the outbox is then full and the broker away, so
		// the second goes to the dead-letter sink.
		for range 2 {
			if ob.Len() == 1 && len(dead) > 0 {
				break
			}

			_ = em.DocumentDownloaded(ctx, eidas.Download{
				Actor:        broker.Actor{ID: ctx.Header.Get("X-Test-Actor"), Type: "user"},
				DataSubjects: []string{ctx.Header.Get("X-Test-Actor")},
				DocumentID:   ctx.Params.String("doc"),
			})
		}

		ctx.StatusCode(fasthttp.StatusNoContent)
	})
	app.Start(t)

	defer app.Stop()

	ln := fasthttputil.NewInmemoryListener()
	server := &fasthttp.Server{Handler: app.Handler}

	go func() { _ = server.Serve(ln) }()

	defer func() { _ = ln.Close() }()

	conn, err := ln.Dial()
	qt.Assert(t, qt.IsNil(err))

	defer func() { _ = conn.Close() }()

	answers := bufio.NewReader(conn)

	get := func(doc, actor, correlation string) {
		_, err := conn.Write([]byte("GET /t/" + doc + " HTTP/1.1\r\nHost: test\r\nX-Test-Actor: " + actor +
			"\r\nX-Test-Correlation: " + correlation + "\r\n\r\n"))
		qt.Assert(t, qt.IsNil(err))

		var resp fasthttp.Response
		qt.Assert(t, qt.IsNil(resp.Read(answers)))
		qt.Assert(t, qt.Equals(resp.StatusCode(), fasthttp.StatusNoContent))
	}

	get("doc-1", "user-1", "corr-1")

	buffered, err := ob.Dequeue(t.Context())
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(dead, 1))
	qt.Assert(t, qt.IsNil(ob.Enqueue(buffered)))

	get("doc-2", "user-2", "corr-2")

	buffered, err = ob.Dequeue(t.Context())
	qt.Assert(t, qt.IsNil(err))

	for where, ev := range map[string]*broker.Envelope{"outbox": buffered, "dead letter": dead[0]} {
		at := qt.Commentf("%s", where)
		qt.Check(t, qt.Equals(ev.CorrelationID, "corr-1"), at)
		qt.Check(t, qt.Equals(ev.Actor.ID, "user-1"), at)
		qt.Check(t, qt.DeepEquals(ev.DataSubjects, []string{"user-1"}), at)
		qt.Check(t, qt.Equals(ev.Resource.ID, "doc-1"), at)
	}
}
