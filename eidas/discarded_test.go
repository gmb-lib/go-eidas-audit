package eidas_test

import (
	"strings"
	"testing"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"

	"github.com/gmb-lib/go-eidas-audit/v2/eidas"
	"github.com/gmb-lib/go-platform-kit/broker"
)

func discarded() eidas.Signature {
	return eidas.Signature{
		Actor:                 broker.Actor{ID: "user-1", Type: "user", Assurance: "high"},
		EnvelopeID:            "env-1",
		Slot:                  "slot-1",
		StateRef:              "job-7",
		Format:                eidas.FormatPAdES,
		RequestedLevel:        eidas.LevelQES,
		SimpleSignRef:         "ss-ref-9",
		BaselineExpected:      true,
		QualifiedTimestampRef: "tsa-ref-3",
	}
}

func TestSignatureDiscarded_IsAFailedSigningAppliedWithItsReason(t *testing.T) {
	tr := &captureTransport{}
	em := newEmitter(tr, "")

	var err error

	withCtx(t, func(ctx *azugo.Context) {
		err = em.SignatureDiscarded(ctx, discarded(), "err:signing:envelopeCancelled")
	})

	qt.Assert(t, qt.IsNil(err))

	msg, ev := tr.last()
	qt.Assert(t, qt.IsNotNil(ev))
	qt.Check(t, qt.Equals(msg.topic, eidas.DefaultTopic))
	qt.Check(t, qt.Equals(ev.EventType, eidas.EventSignatureApplied))
	qt.Check(t, qt.Equals(ev.Outcome, broker.OutcomeFailure))
	qt.Check(t, qt.Equals(ev.Operation, broker.OpSign))
	qt.Check(t, qt.DeepEquals(ev.Categories, []broker.Category{broker.CategorySigning}))
	qt.Check(t, qt.DeepEquals(ev.Actor, &broker.Actor{ID: "user-1", Type: "user", Assurance: "high"}))
	qt.Check(t, qt.DeepEquals(ev.Resource, &broker.Resource{Type: eidas.ResourceEnvelope, ID: "env-1"}))
	// Nothing was stored, so the event says nothing of what a stored signature has.
	qt.Check(t, qt.DeepEquals(ev.Attributes, map[string]any{
		"slot":             "slot-1",
		"signature_format": "PAdES",
		"requested_level":  "QES",
		"state_ref":        "job-7",
		"reason":           "err:signing:envelopeCancelled",
	}))
}

func TestSignatureDiscarded_LeavesEmptyValuesOut(t *testing.T) {
	tr := &captureTransport{}
	em := newEmitter(tr, "")

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(em.SignatureDiscarded(ctx, eidas.Signature{EnvelopeID: "env-1"}, "slot_signed")))
	})

	_, ev := tr.last()
	qt.Assert(t, qt.IsNotNil(ev))
	qt.Check(t, qt.IsNil(ev.Actor))
	qt.Check(t, qt.DeepEquals(ev.Attributes, map[string]any{"reason": "slot_signed"}))
}

func TestSignatureDiscarded_WithoutAReasonNothingIsWritten(t *testing.T) {
	for _, reason := range []string{"", "  \t"} {
		tr := &captureTransport{}
		ob := eidas.NewMemoryOutbox(4)
		direct := newEmitter(tr, "")
		buffered := eidas.New(broker.NewPublisher(tr, "svc"), "", eidas.Options{Outbox: ob})

		withCtx(t, func(ctx *azugo.Context) {
			qt.Check(t, qt.ErrorMatches(direct.SignatureDiscarded(ctx, discarded(), reason), `.*needs a reason`))
			qt.Check(t, qt.ErrorMatches(buffered.SignatureDiscarded(ctx, discarded(), reason), `.*needs a reason`))
		})

		qt.Check(t, qt.Equals(tr.count(), 0))
		qt.Check(t, qt.Equals(ob.Len(), 0))
	}
}

func TestSignatureDiscarded_CutsALongReason(t *testing.T) {
	tr := &captureTransport{}
	em := newEmitter(tr, "")

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(em.SignatureDiscarded(ctx, discarded(), strings.Repeat("ā", eidas.MaxAttrValueLen+1))))
	})

	_, ev := tr.last()
	qt.Assert(t, qt.IsNotNil(ev))
	qt.Check(t, qt.Equals(str(ev.Attributes[eidas.AttrReason]), strings.Repeat("ā", eidas.MaxAttrValueLen)))
}

func TestSignatureDiscarded_IsBufferedWhenThereIsAnOutbox(t *testing.T) {
	tr := &captureTransport{}
	ob := eidas.NewMemoryOutbox(4)
	em := eidas.New(broker.NewPublisher(tr, "svc"), "", eidas.Options{Outbox: ob})

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(em.SignatureDiscarded(ctx, discarded(), "expired")))
	})

	qt.Assert(t, qt.Equals(tr.count(), 0))
	qt.Assert(t, qt.Equals(ob.Len(), 1))

	ev, err := ob.Dequeue(t.Context())
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(ev.Outcome, broker.OutcomeFailure))
	qt.Check(t, qt.Equals(str(ev.Attributes[eidas.AttrReason]), "expired"))
	qt.Check(t, qt.Not(qt.Equals(ev.EventID, "")))
}

func TestSignatureDiscarded_WithoutAPublisherIsAnError(t *testing.T) {
	var em *eidas.Emitter

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNotNil(em.SignatureDiscarded(ctx, discarded(), "expired")))
	})
}

func TestSignatureApplied_NamesItsStateReferenceOnlyWhenGiven(t *testing.T) {
	tr := &captureTransport{}
	em := newEmitter(tr, "")

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(em.SignatureApplied(ctx, discarded())))
	})

	_, ev := tr.last()
	qt.Assert(t, qt.IsNotNil(ev))
	qt.Check(t, qt.Equals(ev.Outcome, broker.OutcomeSuccess))
	qt.Check(t, qt.Equals(str(ev.Attributes[eidas.AttrStateRef]), "job-7"))
	_, present := ev.Attributes[eidas.AttrReason]
	qt.Check(t, qt.IsFalse(present))

	s := discarded()
	s.StateRef = ""

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(em.SignatureApplied(ctx, s)))
	})

	_, ev = tr.last()
	qt.Assert(t, qt.IsNotNil(ev))
	_, present = ev.Attributes[eidas.AttrStateRef]
	qt.Check(t, qt.IsFalse(present))
}
