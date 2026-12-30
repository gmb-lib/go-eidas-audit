package eidas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"azugo.io/azugo"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/gmb-lib/go-platform-kit/broker"
	"github.com/gmb-lib/go-platform-kit/observability"
)

// DefaultTopic is the broker topic the audit/evidence sink consumes eIDAS-audit
// signing-evidence events from.
const DefaultTopic = "audit.signing"

// Default resilience knobs for the background drainer, used when Options leaves
// them unset.
const (
	// DefaultMaxRetries is not used.
	//
	// Deprecated: there is no maximum number of tries.
	DefaultMaxRetries   = 5
	DefaultRetryBackoff = time.Second
)

// maxBackoff caps the drainer's exponential backoff.
const maxBackoff = 5 * time.Minute

// flushGiveUp is how many failures in a row tell Flush the broker is away.
const flushGiveUp = 3

// abandonAfter is how long a publish in progress is still waited for once the
// drainer or a shutdown has run out of time.
const abandonAfter = 100 * time.Millisecond

// closeGrace is how long Close waits for a stopped drainer once its context has
// ended: abandonAfter for the publish in progress, and the rest for the outbox
// to have the event back, with the disk syncs that takes.
const closeGrace = 500 * time.Millisecond

// flushRecheck is how often Flush, waiting for the drainer to leave the outbox,
// looks whether anything is still in it.
const flushRecheck = 10 * time.Millisecond

// fullReportInterval is the least time between two log lines about events
// dropped because the outbox is full.
const fullReportInterval = time.Minute

// inlineHold is how long Emit stops trying the broker itself after such a try
// failed. Each try holds the request for as long as the publish takes to fail,
// and one request emits several events.
const inlineHold = 30 * time.Second

// errInlineHeld says that Emit did not try the broker, see inlineHold.
var errInlineHeld = errors.New("eidas: broker not tried, the last direct publish failed moments ago")

// While the broker is away the events waiting for it are reported at most once
// per waitingReportInterval, at error level once the oldest of them is older
// than waitingTooLong.
const (
	waitingReportInterval = 15 * time.Minute
	waitingTooLong        = time.Hour
)

// MetricEmitTotal counts signing-evidence events by emission-lifecycle outcome.
// Alert on the dropped outcome — it means legal evidence was lost.
const MetricEmitTotal = "eidas_audit_emit_total"

// Emission-lifecycle metric label values.
const (
	outcomePublished = "published" // delivered to the broker (sync, enqueue-fallback, or drained)
	outcomeBuffered  = "buffered"  // written to the durable outbox for background delivery
	outcomeDropped   = "dropped"   // not delivered and not buffered (dead-lettered when configured)
	outcomeRefused   = "refused"   // can never be published; set aside, not retried
)

// DeadLetterFunc receives an event the Emitter gives up on (the outbox is full
// or cannot take it and the synchronous publish failed too, it can never be
// published, the emitter is closed with it still in a MemoryOutbox, or it could
// not be published once Close had begun and the outbox ends with the process) so
// the service can persist it out-of-band instead of losing legal evidence. It
// must not block for long and must not panic.
type DeadLetterFunc func(rec *broker.Envelope)

// Emitter publishes eIDAS-audit signing-evidence events. Construct one per
// service with New (or NewEmitter for the legacy synchronous mode). With a
// durable Outbox it emits non-blocking + durable: Emit stamps and spools the
// event and returns, while Drain publishes it to the broker in the background
// and Close flushes on shutdown. It is safe for concurrent use.
type Emitter struct {
	pub   *broker.Publisher
	topic string

	// Durable-outbox emission. A nil outbox selects the legacy synchronous
	// publish (Emit publishes inline; Drain/Flush/Close are no-ops).
	outbox       Outbox
	log          *zap.Logger
	deadLetter   DeadLetterFunc
	retryBackoff time.Duration

	// wait sleeps between two tries of the drainer; false when ctx ended.
	wait func(ctx context.Context, d time.Duration) bool
	// now is the clock the drainer's reports and inlineAfter go by.
	now func() time.Time

	// when Emit may try the broker itself again (unix nanoseconds; 0: at once)
	inlineAfter atomic.Int64

	// events dropped on a full outbox and not yet named in a log line
	fullMu       sync.Mutex
	fullDropped  int
	fullReported time.Time

	// closing: Close has begun.
	closing atomic.Bool

	// For an outbox that ends with the process only: held for reading around a
	// look at closing or emptied and the Enqueue that follows it, and for writing
	// to set them, so that no record goes into the outbox after the last one who
	// would empty it. Never held while the broker is waited for.
	closeMu sync.RWMutex
	emptied bool // Close has emptied a MemoryOutbox

	// reading is held by the one consumer in the outbox, the drainer or a flush,
	// so that two never wait for one event.
	reading chan struct{}

	// Drain lifecycle (owned by Drain / Close).
	lcMu      sync.Mutex
	draining  bool
	drainStop context.CancelFunc
	drainDone chan struct{}
}

// Options configures durable, non-blocking emission for New.
type Options struct {
	// Outbox makes emission durable + non-blocking: Emit spools the event and
	// returns, and a background Drain publishes it. The shipped FileOutbox is
	// safe against a crash and a power cut; the default (nil here) is the legacy
	// synchronous publish, which is NOT durable. Production signing services
	// should supply a FileOutbox.
	Outbox Outbox
	// Logger is used for drop/lifecycle warnings. Defaults to a no-op logger.
	Logger *zap.Logger
	// DeadLetter, when set, receives every event the Emitter gives up on
	// so it can be persisted out-of-band. Strongly recommended for evidence.
	DeadLetter DeadLetterFunc
	// MaxRetries is not used: a buffered event is retried until the broker takes
	// it, or set aside when it can never be published.
	//
	// Deprecated: accepted and changes nothing.
	MaxRetries int
	// RetryBackoff is the initial drain backoff; it doubles up to five minutes,
	// with jitter. 0 selects DefaultRetryBackoff.
	RetryBackoff time.Duration
}

// NewEmitter returns a legacy synchronous Emitter that publishes to topic over
// pub (no outbox — events are NOT durable). Pass DefaultTopic unless the
// deployment overrides it. Prefer New with a durable Outbox for production.
func NewEmitter(pub *broker.Publisher, topic string) *Emitter {
	return New(pub, topic, Options{})
}

// New returns an Emitter publishing to topic over pub. With opts.Outbox set it
// emits non-blocking + durable (run Drain in a background goroutine and call
// Close on shutdown); without it, emission is synchronous and non-durable.
func New(pub *broker.Publisher, topic string, opts Options) *Emitter {
	if topic == "" {
		topic = DefaultTopic
	}

	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}

	retryBackoff := opts.RetryBackoff
	if retryBackoff <= 0 {
		retryBackoff = DefaultRetryBackoff
	}

	if opts.Outbox == nil {
		log.Warn("eidas-audit: no outbox configured — signing-evidence events publish synchronously and are NOT durable; supply a durable Outbox (e.g. FileOutbox) for production")
	}

	return &Emitter{
		pub:          pub,
		topic:        topic,
		outbox:       opts.Outbox,
		log:          log,
		deadLetter:   opts.DeadLetter,
		retryBackoff: retryBackoff,
		wait:         sleep,
		now:          time.Now,
		reading:      make(chan struct{}, 1),
	}
}

// Emit is the escape hatch for events not covered by a typed helper. It tags the
// envelope as a signing event when no category is set, strips the attributes
// whose names mark certificates, revocation and archive material, keys, digests
// or document bytes, and cuts long strings. It does not look for personal data: a
// name or an e-mail address a caller puts there goes through. It then stamps the
// event id / occurrence time / correlation from ctx and validates. With a durable
// Outbox it spools the (now frozen) event and returns without touching the broker
// — so the request path never blocks on NATS and the event survives a crash; the
// background Drain publishes it. Without an outbox it publishes synchronously.
// Prefer the typed helpers — they fix the event_type and attribute shape so the
// chain stays consistent.
//
// A DurableOutbox (such as FileOutbox) takes an event in this way at any time,
// also while Close runs and after it; what Close did not send, the next run
// sends. With any other outbox an event given once Close has begun is published
// at once, and when that fails Emit answers an error that wraps ErrClosed and
// hands the event to DeadLetter.
func (e *Emitter) Emit(ctx *azugo.Context, ev *broker.Envelope) error {
	if e == nil || e.pub == nil {
		return errors.New("eidas: emitter has no publisher")
	}

	if ev == nil {
		return errors.New("eidas: nil envelope")
	}

	if len(ev.Categories) == 0 {
		ev.Categories = []broker.Category{broker.CategorySigning}
	}

	ev.Attributes = sanitize(ev.Attributes)

	// Freeze identity + correlation NOW, on the request path, so a deferred
	// (drained) publish preserves the originating request's occurred_at and
	// trace ids rather than the drain's.
	broker.Stamp(ctx, ev)

	if err := ev.Validate(); err != nil {
		return err
	}

	// No outbox: legacy synchronous publish.
	if e.outbox == nil {
		return e.publish(ctx, ev)
	}

	// From here the event outlives the request, in the outbox or a dead-letter
	// sink, so it must not share the request's buffer (see detach).
	ev = detach(ev)

	// Durable-first: spool locally and return immediately; the drainer publishes.
	refused, err := e.enqueue(ev)
	if refused {
		return e.emitClosing(ctx, ev)
	}

	if err != nil {
		// The spool is full or the disk is failing. Do NOT silently drop legal
		// evidence: attempt a synchronous publish (the event is already stamped
		// and validated). Only if that also fails do we dead-letter. Once Close
		// has begun the broker is tried whatever an earlier try said.
		publish := e.publishInline
		if e.closing.Load() {
			publish = e.publish
		}

		if pErr := publish(ctx, ev); pErr != nil {
			cause := errors.Join(err, pErr)

			switch reason, never := unpublishable(ev, pErr); {
			case never:
				e.refuse(ev, reason, cause)
			case errors.Is(err, ErrOutboxFull):
				e.dropFull(ev)
			default:
				e.drop(ev, "enqueue failed and synchronous publish failed", cause)
			}

			return fmt.Errorf("eidas: evidence not buffered and not published: %w", cause)
		}

		return nil
	}

	incEmit(outcomeBuffered)
	e.reportFull(false)

	return nil
}

// durable reports whether what the outbox holds outlives the process.
func (e *Emitter) durable() bool {
	d, ok := e.outbox.(DurableOutbox)

	return ok && d.Durable()
}

// enqueue puts ev into the outbox. An outbox that ends with the process takes
// nothing once Close has begun, since nothing may drain it any more; refused is
// then true.
func (e *Emitter) enqueue(ev *broker.Envelope) (refused bool, err error) {
	if e.durable() {
		return false, e.outbox.Enqueue(ev)
	}

	e.closeMu.RLock()
	defer e.closeMu.RUnlock()

	if e.closing.Load() {
		return true, nil
	}

	return false, e.outbox.Enqueue(ev)
}

// emitClosing delivers an event that an outbox ending with the process no longer
// takes. The broker is tried whatever an earlier try said (see inlineHold), and
// what it does not take is told to the caller.
func (e *Emitter) emitClosing(ctx context.Context, ev *broker.Envelope) error {
	pErr := e.publish(ctx, ev)
	if pErr == nil {
		return nil
	}

	cause := errors.Join(ErrClosed, pErr)

	if reason, never := unpublishable(ev, pErr); never {
		e.refuse(ev, reason, cause)

		return fmt.Errorf("eidas: evidence not published: %w", cause)
	}

	e.drop(ev, "the emitter is closed and the publish failed", cause)

	return fmt.Errorf("eidas: evidence not published: %w", cause)
}

// publishInline is publish on the request path, for an event the outbox did not
// take. After a failure it answers errInlineHeld for inlineHold without trying,
// so that a request does not wait out a dead broker once for each of its events.
func (e *Emitter) publishInline(ctx context.Context, ev *broker.Envelope) error {
	if e.now().UnixNano() < e.inlineAfter.Load() {
		return errInlineHeld
	}

	err := e.publish(ctx, ev)
	if err == nil {
		e.inlineAfter.Store(0)

		return nil
	}

	// An event that can never be published says nothing about the broker.
	if _, never := unpublishable(ev, err); !never {
		e.inlineAfter.Store(e.now().Add(inlineHold).UnixNano())
	}

	return err
}

// publish delivers an already-stamped event over the broker and records the
// published outcome on success. ctx may be the request *azugo.Context (which
// satisfies context.Context) or a plain background context from the drainer.
func (e *Emitter) publish(ctx context.Context, ev *broker.Envelope) error {
	err := e.pub.PublishStamped(ctx, e.topic, ev)
	if err == nil {
		incEmit(outcomePublished)
	}

	return err
}

// signing builds a eIDAS-audit envelope skeleton with the given event type,
// operation and outcome already set.
func signing(eventType string, op broker.Operation, outcome broker.Outcome) *broker.Envelope {
	return &broker.Envelope{
		EventType:  eventType,
		Categories: []broker.Category{broker.CategorySigning},
		Operation:  op,
		Outcome:    outcome,
	}
}

// DocumentUpload is a document-uploaded material event.
type DocumentUpload struct {
	Actor        broker.Actor
	DataSubjects []string
	DocumentID   string
	ContentHash  string
	MIME         string
	Size         int64
}

// DocumentUploaded records a document entering the system with its content hash.
func (e *Emitter) DocumentUploaded(ctx *azugo.Context, d DocumentUpload) error {
	ev := signing(EventDocumentUploaded, broker.OpCreate, broker.OutcomeSuccess)
	ev.Actor = actor(d.Actor)
	ev.DataSubjects = d.DataSubjects
	ev.Resource = &broker.Resource{Type: ResourceDocument, ID: d.DocumentID}
	ev.Attributes = compact(map[string]any{
		AttrContentHash: d.ContentHash,
		AttrMIME:        d.MIME,
		AttrSize:        d.Size,
	})

	return e.Emit(ctx, ev)
}

// Preview is a document/envelope preview-opened event.
type Preview struct {
	Actor        broker.Actor
	DataSubjects []string
	DocumentID   string
	EnvelopeID   string
}

// DocumentPreviewed records a document/envelope being opened for review — the
// "what-you-saw-is-what-you-signed" anchor.
func (e *Emitter) DocumentPreviewed(ctx *azugo.Context, p Preview) error {
	ev := signing(EventDocumentPreviewed, broker.OpRead, broker.OutcomeSuccess)
	ev.Actor = actor(p.Actor)
	ev.DataSubjects = p.DataSubjects
	ev.Resource = resource(p.EnvelopeID, p.DocumentID)

	return e.Emit(ctx, ev)
}

// Consent is a consent/intent-to-sign capture.
type Consent struct {
	Actor        broker.Actor
	EnvelopeID   string
	Slot         string
	DocumentHash string
}

// ConsentCaptured records consent/intent to sign against the exact document hash
// shown to the signer.
func (e *Emitter) ConsentCaptured(ctx *azugo.Context, c Consent) error {
	ev := signing(EventConsentCaptured, broker.OpCreate, broker.OutcomeSuccess)
	ev.Actor = actor(c.Actor)
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: c.EnvelopeID}
	ev.Attributes = compact(map[string]any{
		AttrSlot:         c.Slot,
		AttrDocumentHash: c.DocumentHash,
	})

	return e.Emit(ctx, ev)
}

// Assurance is the authentication-assurance-at-signing event.
type Assurance struct {
	Actor            broker.Actor
	EnvelopeID       string
	Method           string // eID | eParaksts Mobile | Cloud eSeal
	LevelOfAssurance string // e.g. "high"
	BindingOutcome   string // login-method ↔ signing-identity binding result
	StepUp           string // step-up result
}

// AuthAssurance records the authentication assurance established at signing time
// (method, LoA, login↔signing-identity binding, step-up result).
func (e *Emitter) AuthAssurance(ctx *azugo.Context, a Assurance) error {
	ev := signing(EventAuthAssurance, "", broker.OutcomeSuccess)
	ac := actor(a.Actor)
	if ac != nil && ac.Assurance == "" {
		ac.Assurance = a.LevelOfAssurance
	}

	ev.Actor = ac
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: a.EnvelopeID}
	ev.Attributes = compact(map[string]any{
		AttrMethod:           a.Method,
		AttrLevelOfAssurance: a.LevelOfAssurance,
		AttrBindingOutcome:   a.BindingOutcome,
		AttrStepUp:           a.StepUp,
	})

	return e.Emit(ctx, ev)
}

// SigningInit is a signing-initiated event.
type SigningInit struct {
	Actor      broker.Actor
	EnvelopeID string
	Slot       string
	Method     string
	InputType  InputType
	SessionID  string // simpleSign sessionId (a reference, not a secret)
}

// SigningInitiated records that signing started for a slot via a chosen method.
func (e *Emitter) SigningInitiated(ctx *azugo.Context, s SigningInit) error {
	ev := signing(EventSigningInitiated, "", broker.OutcomeSuccess)
	ev.Actor = actor(s.Actor)
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: s.EnvelopeID}
	ev.Attributes = compact(map[string]any{
		AttrSlot:      s.Slot,
		AttrMethod:    s.Method,
		AttrInputType: string(s.InputType),
		AttrSessionID: s.SessionID,
	})

	return e.Emit(ctx, ev)
}

// Provider is a redirect-to / callback-from a remote trust service.
type Provider struct {
	Actor      broker.Actor
	EnvelopeID string
	Slot       string
	Provider   SigningProvider
	StateRef   string // state-token reference (not the token itself)
	Outcome    broker.Outcome
}

// ProviderRedirect records the signer being redirected to LVRTC / Entrust.
func (e *Emitter) ProviderRedirect(ctx *azugo.Context, p Provider) error {
	return e.provider(ctx, EventProviderRedirect, p)
}

// ProviderCallback records the LVRTC / Entrust callback returning.
func (e *Emitter) ProviderCallback(ctx *azugo.Context, p Provider) error {
	return e.provider(ctx, EventProviderCallback, p)
}

func (e *Emitter) provider(ctx *azugo.Context, eventType string, p Provider) error {
	ev := signing(eventType, "", outcomeOr(p.Outcome))
	ev.Actor = actor(p.Actor)
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: p.EnvelopeID}
	ev.Attributes = compact(map[string]any{
		AttrProvider: string(p.Provider),
		AttrSlot:     p.Slot,
		AttrStateRef: p.StateRef,
	})

	return e.Emit(ctx, ev)
}

// Signature is a signature-applied event.
type Signature struct {
	Actor      broker.Actor
	EnvelopeID string
	Slot       string
	// StateRef names the signing attempt the signature came from, such as the job
	// that drove it (a reference, never a token). Left out of the event when empty.
	StateRef string
	Format   SignatureFormat
	// RequestedLevel is the level the producer asked for. Nothing has checked the
	// signature when this event is written; what a validator found is recorded by
	// Validation.SignatureLevel.
	RequestedLevel SignatureLevel
	SimpleSignRef  string
	// BaselineExpected records that the producer expects the AdES baseline level
	// B-LT (qualified signature timestamp + embedded revocation data; see
	// AttrBaselineExpected). It is not a confirmation.
	BaselineExpected      bool
	QualifiedTimestampRef string
}

// SignatureApplied records a signature being applied to a slot, with lean
// references to the LVRTC-held evidence (no certificates or digests).
func (e *Emitter) SignatureApplied(ctx *azugo.Context, s Signature) error {
	ev := signatureApplied(s, broker.OutcomeSuccess)
	ev.Attributes = compact(map[string]any{
		AttrSlot:                  s.Slot,
		AttrStateRef:              s.StateRef,
		AttrSignatureFormat:       string(s.Format),
		AttrRequestedLevel:        string(s.RequestedLevel),
		AttrSimpleSignRef:         s.SimpleSignRef,
		AttrBaselineExpected:      s.BaselineExpected,
		AttrQualifiedTimestampRef: s.QualifiedTimestampRef,
	})

	return e.Emit(ctx, ev)
}

// SignatureDiscarded records a signature that was made at the provider and not
// stored: signing.applied with the outcome failure and the reason, such as an
// error code of the producer. A blank reason is refused and nothing is recorded.
// Of s, the event takes the actor, envelope, slot, state reference, format and
// requested level; the references and expectations of a stored signature are
// left out.
func (e *Emitter) SignatureDiscarded(ctx *azugo.Context, s Signature, reason string) error {
	if strings.TrimSpace(reason) == "" {
		return errors.New("eidas: a discarded signature needs a reason")
	}

	ev := signatureApplied(s, broker.OutcomeFailure)
	ev.Attributes = compact(map[string]any{
		AttrSlot:            s.Slot,
		AttrStateRef:        s.StateRef,
		AttrSignatureFormat: string(s.Format),
		AttrRequestedLevel:  string(s.RequestedLevel),
		AttrReason:          reason,
	})

	return e.Emit(ctx, ev)
}

// signatureApplied is the signing.applied envelope of s, without its attributes.
func signatureApplied(s Signature, outcome broker.Outcome) *broker.Envelope {
	ev := signing(EventSignatureApplied, broker.OpSign, outcome)
	ev.Actor = actor(s.Actor)
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: s.EnvelopeID}

	return ev
}

// Validation is a validation-performed event.
type Validation struct {
	Actor       broker.Actor
	EnvelopeID  string
	DocumentID  string
	Policy      ValidationPolicy
	ReportLevel string // e.g. "basic" | "detailed"
	Format      string // e.g. "PAdES_BASELINE_LTA"
	Passed      bool
	ReportS3Ref string
	// SignatureLevel is the level the validator found, as the validator's own code
	// (e.g. "QESIG", "ADESIG_QC", "INDETERMINATE_QESIG"), unchanged. It is left out
	// of the event when empty. It is not one of the SignatureLevel constants, which
	// name what was asked for.
	SignatureLevel string
}

// ValidationPerformed records a validation pass; Outcome is success when Passed,
// failure otherwise.
func (e *Emitter) ValidationPerformed(ctx *azugo.Context, v Validation) error {
	outcome := broker.OutcomeSuccess
	if !v.Passed {
		outcome = broker.OutcomeFailure
	}

	ev := signing(EventValidationPerformed, "", outcome)
	ev.Actor = actor(v.Actor)
	ev.Resource = resource(v.EnvelopeID, v.DocumentID)
	ev.Attributes = compact(map[string]any{
		AttrValidationPolicy:    string(v.Policy),
		AttrReportLevel:         v.ReportLevel,
		AttrFormat:              v.Format,
		AttrSignatureLevel:      v.SignatureLevel,
		AttrValidationReportRef: v.ReportS3Ref,
	})

	return e.Emit(ctx, ev)
}

// Transition is an envelope lifecycle state change.
type Transition struct {
	Actor      broker.Actor
	EnvelopeID string
	From       string
	To         string
	Reason     string // populated for declines/cancellations
}

// EnvelopeTransition records an envelope lifecycle transition
// (draft→sent→in_progress→completed|declined|expired|cancelled).
func (e *Emitter) EnvelopeTransition(ctx *azugo.Context, t Transition) error {
	ev := signing(EventEnvelopeTransition, broker.OpUpdate, broker.OutcomeSuccess)
	ev.Actor = actor(t.Actor)
	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: t.EnvelopeID}
	ev.Attributes = compact(map[string]any{
		AttrFromState: t.From,
		AttrToState:   t.To,
		AttrReason:    t.Reason,
	})

	return e.Emit(ctx, ev)
}

// CoSigner is a co-signer-invited event.
type CoSigner struct {
	Actor          broker.Actor
	EnvelopeID     string
	Slot           string
	InvitedSubject string // the invited party — drives GDPR-audit indexing
}

// CoSignerInvited records the moment one party's action causes processing of
// another person's data.
func (e *Emitter) CoSignerInvited(ctx *azugo.Context, c CoSigner) error {
	ev := signing(EventCoSignerInvited, broker.OpCreate, broker.OutcomeSuccess)
	ev.Actor = actor(c.Actor)
	if c.InvitedSubject != "" {
		ev.DataSubjects = []string{c.InvitedSubject}
	}

	ev.Resource = &broker.Resource{Type: ResourceEnvelope, ID: c.EnvelopeID}
	ev.Attributes = compact(map[string]any{AttrSlot: c.Slot})

	return e.Emit(ctx, ev)
}

// Download is a signed-document / evidence-downloaded event.
type Download struct {
	Actor        broker.Actor
	DataSubjects []string
	DocumentID   string
	EnvelopeID   string
	What         string // e.g. "signed_document" | "evidence_package"
	FileRef      string
}

// DocumentDownloaded records a signed document or evidence artefact being
// downloaded.
func (e *Emitter) DocumentDownloaded(ctx *azugo.Context, d Download) error {
	ev := signing(EventDocumentDownloaded, broker.OpExport, broker.OutcomeSuccess)
	ev.Actor = actor(d.Actor)
	ev.DataSubjects = d.DataSubjects
	ev.Resource = resource(d.EnvelopeID, d.DocumentID)
	ev.Attributes = compact(map[string]any{
		AttrWhat:    d.What,
		AttrFileRef: d.FileRef,
	})

	return e.Emit(ctx, ev)
}

// Purge is a retention-sweep event.
type Purge struct {
	Actor             broker.Actor // usually a service identity
	ResourceType      string
	Count             int
	Basis             string
	RetainedUnderHold int
}

// RetentionPurge records a retention sweep deleting material; the fact of
// deletion is itself retained.
func (e *Emitter) RetentionPurge(ctx *azugo.Context, p Purge) error {
	ev := signing(EventRetentionPurge, broker.OpDelete, broker.OutcomeSuccess)
	ev.Actor = actor(p.Actor)
	if p.ResourceType != "" {
		ev.Resource = &broker.Resource{Type: p.ResourceType}
	}

	ev.Attributes = compact(map[string]any{
		AttrCount:             p.Count,
		AttrBasis:             p.Basis,
		AttrRetainedUnderHold: p.RetainedUnderHold,
	})

	return e.Emit(ctx, ev)
}

// actor returns a pointer to a copy of a when it carries any identity, else nil
// so the omitempty envelope field stays absent for system-less events.
func actor(a broker.Actor) *broker.Actor {
	if a.ID == "" && a.Type == "" && a.Assurance == "" {
		return nil
	}

	return &a
}

// resource builds a resource ref, preferring the envelope and falling back to
// the document, so an event scoped to either is labelled consistently.
func resource(envelopeID, documentID string) *broker.Resource {
	if envelopeID != "" {
		return &broker.Resource{Type: ResourceEnvelope, ID: envelopeID}
	}

	if documentID != "" {
		return &broker.Resource{Type: ResourceDocument, ID: documentID}
	}

	return nil
}

// outcomeOr defaults an unset outcome to success.
func outcomeOr(o broker.Outcome) broker.Outcome {
	if o == "" {
		return broker.OutcomeSuccess
	}

	return o
}

// MaxAttrValueLen is the maximum length (in runes) of a string attribute value;
// longer values are truncated by sanitize. Attributes are lean references and
// bounded operational metadata (e.g. a decline Reason), never narratives.
const MaxAttrValueLen = 256

// forbiddenAttrKeys are attribute-key fragments that signal "fat" cryptographic
// or document payloads the lean eIDAS-audit store must never hold. They are
// stripped defensively; typed helpers never produce them. None of them names a
// person's data.
var forbiddenAttrKeys = []string{
	"certificate", "cert_", "ocsp", "crl", "digest",
	"document_bytes", "content_bytes", "file_bytes", "validation_blob",
	"archive", "private_key", "signature_bytes", "pdf_bytes",
}

// sanitize drops any attribute whose key names a forbidden fat payload and
// truncates string values to MaxAttrValueLen runes. It never mutates the input
// map — a sanitized copy is returned when anything must change, so caller-owned
// maps stay intact. The publisher additionally strips bearer-token-shaped keys
// (broker.Stamp).
func sanitize(attrs map[string]any) map[string]any {
	if len(attrs) == 0 {
		return attrs
	}

	var out map[string]any // allocated only when something changes

	cow := func() {
		if out == nil {
			out = make(map[string]any, len(attrs))
			for ck, cv := range attrs {
				out[ck] = cv
			}
		}
	}

	for k, v := range attrs {
		lk := strings.ToLower(k)
		for _, f := range forbiddenAttrKeys {
			if strings.Contains(lk, f) {
				cow()
				delete(out, k)

				break
			}
		}

		if s, ok := v.(string); ok {
			if r := []rune(s); len(r) > MaxAttrValueLen {
				cow()
				if _, kept := out[k]; kept {
					out[k] = string(r[:MaxAttrValueLen])
				}
			}
		}
	}

	if out == nil {
		return attrs
	}

	return out
}

// compact removes nil and empty-string attribute values so events stay lean and
// the chain is not cluttered with absent fields. Booleans and numbers (incl.
// zero) are kept — false/0 can be meaningful.
func compact(attrs map[string]any) map[string]any {
	for k, v := range attrs {
		if v == nil {
			delete(attrs, k)

			continue
		}

		if s, ok := v.(string); ok && s == "" {
			delete(attrs, k)
		}
	}

	if len(attrs) == 0 {
		return nil
	}

	return attrs
}

// Drain publishes buffered events until ctx is cancelled. Run it once in a
// background goroutine with an application-lifetime context (go e.Drain(appCtx)),
// never a per-request context; prefer stopping it via Close, which also flushes.
// A second concurrent Drain call is ignored. It is a no-op when the Emitter has
// no outbox (synchronous mode).
//
// An event is never given up for the number of tries. One that could not be
// published goes to the back of the outbox, and the drainer waits before its
// next try: from RetryBackoff, doubling up to five minutes, jittered, and back
// to RetryBackoff once the broker takes one. While the broker is away that is
// one try per wait, whatever the outbox holds; an event that fails on its own
// does not keep the others from their turn. The events waiting are logged with
// their number and the age of the oldest, at most once every 15 minutes, at
// error level once that age is over an hour.
//
// An event that can never be published (it is not a valid envelope, it does not
// encode, or it is over the broker's message limit) is not retried: it is
// logged once at error level, kept in the "refused" folder of a FileOutbox, and
// handed to the DeadLetter sink when one is configured.
//
// A buffered event the outbox cannot hand out is waited for in the same way.
//
// A Drain called once Close has begun returns at once.
func (e *Emitter) Drain(ctx context.Context) {
	if e == nil || e.outbox == nil {
		return
	}

	e.lcMu.Lock()
	// Looked at under lcMu: Close sets closing before it looks for a drainer to
	// stop, so it either stops this one or this one sees it.
	if e.closing.Load() {
		e.lcMu.Unlock()

		return
	}

	if e.draining {
		e.lcMu.Unlock()
		e.log.Warn("eidas-audit: Drain already running; ignoring duplicate call")

		return
	}

	dctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	e.draining = true
	e.drainStop = cancel
	e.drainDone = done
	e.lcMu.Unlock()

	defer func() {
		cancel()

		e.lcMu.Lock()
		e.draining = false
		e.drainStop = nil
		e.drainDone = nil
		e.lcMu.Unlock()

		close(done)
	}()

	e.drain(dctx)
}

func (e *Emitter) drain(ctx context.Context) {
	// held are the events the outbox would not take back. They go in again as
	// soon as it takes them.
	var held []*broker.Envelope

	defer func() {
		for _, rec := range held {
			if err := e.putBack(rec); err != nil {
				e.drop(rec, "drain stopped and outbox cannot take it back", err)
			}
		}
	}()

	backoff := e.retryBackoff

	// When the oldest event that failed since the broker last took one
	// happened, and when the waiting was last reported.
	var oldest, reported time.Time

	handingOutFails := false

	// An outbox may hand out a record although ctx has ended, so ask first.
	for ctx.Err() == nil {
		var rec *broker.Envelope

		if len(held) > 0 && e.outbox.Len() == 0 {
			rec, held = held[0], held[1:]
		} else {
			var err error

			rec, err = e.dequeue(ctx)

			switch {
			case err == nil:
				handingOutFails = false

				for len(held) > 0 && e.putBack(held[0]) == nil {
					held = held[1:]
				}
			case ctx.Err() != nil:
				return
			case !e.notHandedOut(err, &handingOutFails):
				continue
			case len(held) > 0:
				rec, held = held[0], held[1:]
			default:
				if !e.wait(ctx, backoff) {
					return
				}

				backoff = min(backoff*2, maxBackoff)

				continue
			}
		}

		err := e.publishWithin(ctx, rec)
		reason, never := unpublishable(rec, err)

		switch {
		case err == nil:
			e.reportFull(false)
		case never:
			e.refuse(rec, reason, err)
		default:
			if backErr := e.putBack(rec); backErr != nil {
				if len(held) == 0 && !errors.Is(backErr, ErrOutboxFull) && !errors.Is(backErr, ErrClosed) {
					e.log.Warn("eidas-audit: the outbox cannot take an event back; it is held in memory", zap.Error(backErr))
				}

				held = append(held, rec)
			}

			if ctx.Err() != nil {
				return
			}

			if !rec.OccurredAt.IsZero() && (oldest.IsZero() || rec.OccurredAt.Before(oldest)) {
				oldest = rec.OccurredAt
			}

			if now := e.now(); now.Sub(reported) >= waitingReportInterval {
				reported = now
				e.reportWaiting(rec, err, e.outbox.Len()+len(held), oldest, now)
			}

			if !e.wait(ctx, backoff) {
				return
			}

			backoff = min(backoff*2, maxBackoff)

			continue
		}

		backoff, oldest = e.retryBackoff, time.Time{}
	}
}

// dequeue is the drainer's Dequeue, as the outbox's one consumer.
func (e *Emitter) dequeue(ctx context.Context) (*broker.Envelope, error) {
	select {
	case e.reading <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	defer func() { <-e.reading }()

	return e.outbox.Dequeue(ctx)
}

// take is Flush's Dequeue, as the outbox's one consumer. It does not wait for an
// event that another consumer has had: ok is false when the outbox holds none.
func (e *Emitter) take(ctx context.Context) (rec *broker.Envelope, ok bool, err error) {
	for {
		select {
		case e.reading <- struct{}{}:
			defer func() { <-e.reading }()

			if e.outbox.Len() == 0 {
				return nil, false, nil
			}

			rec, err = e.outbox.Dequeue(ctx)

			return rec, true, err
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(flushRecheck):
			if e.outbox.Len() == 0 {
				return nil, false, nil
			}
		}
	}
}

// publishWithin publishes rec and stops waiting when ctx ends: a transport may
// bound a publish by its own clock only, and a stop must not outlast its time.
// An abandoned publish may still arrive; the sink takes an event_id once.
func (e *Emitter) publishWithin(ctx context.Context, rec *broker.Envelope) error {
	done := make(chan error, 1)

	go func() { done <- e.publish(ctx, rec) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}

	select {
	case err := <-done:
		return err
	case <-time.After(abandonAfter):
		return fmt.Errorf("eidas-audit: publish abandoned: %w", ctx.Err())
	}
}

// What a NATS client and a JetStream server say of a message that is too big.
// The library does not import them, so it goes by their words.
var tooBig = []string{"maximum payload exceeded", "message size exceeds maximum allowed"}

// unpublishable says why a publish that failed with err can never succeed, so
// that no later try can deliver the event.
func unpublishable(rec *broker.Envelope, err error) (string, bool) {
	if err == nil {
		return "", false
	}

	if rec.Validate() != nil {
		return "not a valid envelope", true
	}

	if _, encErr := json.Marshal(rec); encErr != nil {
		return "it does not encode", true
	}

	for _, words := range tooBig {
		if strings.Contains(err.Error(), words) {
			return "over the broker's message limit", true
		}
	}

	return "", false
}

// restorer is an outbox that takes back a record it handed out even when newer
// ones have filled it since.
type restorer interface {
	restore(rec *broker.Envelope) error
}

// setAsider is an outbox with a durable place for events that can never be
// published, apart from the queue.
type setAsider interface {
	setAside(rec *broker.Envelope) error
}

// putBack returns an event that is still to be published to the outbox. A
// MemoryOutbox that Close has emptied takes nothing back, and putBack answers
// ErrClosed.
func (e *Emitter) putBack(rec *broker.Envelope) error {
	if _, mem := e.outbox.(*MemoryOutbox); mem {
		e.closeMu.RLock()
		defer e.closeMu.RUnlock()

		if e.emptied {
			return ErrClosed
		}
	}

	if r, ok := e.outbox.(restorer); ok {
		return r.restore(rec)
	}

	return e.outbox.Enqueue(rec)
}

// refuse sets aside an event that can never be published, and says so once.
func (e *Emitter) refuse(rec *broker.Envelope, reason string, err error) {
	incEmit(outcomeRefused)

	var (
		kept    bool
		keepErr error
	)

	if s, ok := e.outbox.(setAsider); ok {
		keepErr = s.setAside(rec)
		kept = keepErr == nil
	}

	e.log.Error("eidas-audit: signing-evidence event can never be published; it will not be retried",
		zap.String("event_id", rec.EventID),
		zap.String("reason", reason),
		zap.Bool("set_aside_on_disk", kept),
		zap.Error(errors.Join(err, keepErr)),
	)

	if e.deadLetter != nil {
		e.deadLetter(rec)
	}
}

// reportWaiting says how many events wait for the broker; at error level once
// the oldest of them is over an hour old.
func (e *Emitter) reportWaiting(rec *broker.Envelope, err error, count int, oldest, now time.Time) {
	var age time.Duration
	if !oldest.IsZero() {
		age = now.Sub(oldest).Truncate(time.Second)
	}

	level := zapcore.WarnLevel
	if age > waitingTooLong {
		level = zapcore.ErrorLevel
	}

	e.log.Log(level, "eidas-audit: signing-evidence events are waiting; they are kept and tried again",
		zap.Int("count", count),
		zap.Duration("oldest_age", age),
		zap.String("event_id", rec.EventID),
		zap.Error(err),
	)
}

// notHandedOut logs why the outbox handed out no event, and reports whether the
// drainer should wait before it asks again. failing is set while an outbox that
// is not a FileOutbox keeps failing, so that it is logged once.
func (e *Emitter) notHandedOut(err error, failing *bool) bool {
	var spool *spoolError

	switch {
	case !errors.As(err, &spool):
		if !*failing {
			e.log.Error("eidas-audit: the outbox cannot hand out an event; it is asked again", zap.Error(err))
		}

		*failing = true
	case spool.setAside:
		incEmit(outcomeRefused)
		e.log.Error("eidas-audit: a buffered event cannot be decoded; it was moved to the refused folder",
			zap.String("file", spool.file), zap.Error(spool.err))

		return false
	case spool.first:
		e.log.Error("eidas-audit: a buffered event cannot be read; it stays on disk and is tried again",
			zap.String("file", spool.file), zap.Error(spool.err))
	}

	return true
}

// sleep waits for d, jittered; false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(jitter(d))
	defer t.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// jitter spreads a backoff delay over [d/2, d] so recovering brokers are not hit
// by a thundering herd of synchronized retries.
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}

	half := d / 2

	return half + rand.N(half+1)
}

// Flush synchronously tries every currently-buffered event once, for graceful
// shutdown. An event that is not taken stays in the outbox, and after three such
// failures in a row Flush stops: the broker is away. The error then wraps the
// last failure. Prefer Close, which stops the drainer first so the two do not
// both consume the Outbox. It is a no-op when the Emitter has no outbox.
func (e *Emitter) Flush(ctx context.Context) error {
	if e == nil || e.outbox == nil {
		return nil
	}

	var last error

	handingOutFails := false

	for n, failed := e.outbox.Len(), 0; n > 0 && failed < flushGiveUp && e.outbox.Len() > 0; n-- {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rec, ok, err := e.take(ctx)
		if !ok {
			if err != nil {
				return err
			}

			break
		}

		if err != nil {
			if ctx.Err() != nil {
				return err
			}

			if e.notHandedOut(err, &handingOutFails) {
				last = err
				failed++
			}

			continue
		}

		err = e.publishWithin(ctx, rec)
		reason, never := unpublishable(rec, err)

		switch {
		case err == nil:
			failed = 0
		case never:
			e.refuse(rec, reason, err)

			failed = 0
		default:
			last = err
			failed++

			if backErr := e.putBack(rec); backErr != nil {
				e.drop(rec, "flush failed and outbox cannot take it back", backErr)
			}
		}
	}

	if last != nil {
		return fmt.Errorf("eidas-audit: flush: events not published: %w", last)
	}

	return nil
}

// Close stops the background drainer (if running), waits for it to exit, then
// flushes the outbox — the single shutdown call. It is a no-op when the Emitter
// has no outbox.
//
// ctx bounds the waiting for the drainer and the broker. Once it has ended,
// Close still waits up to 500 ms for the drainer to put back the event it holds.
// Calls of the outbox and of DeadLetter are not cut short, and with an outbox
// that is not a DurableOutbox Close also waits for the Enqueue calls Emit has
// under way.
//
// What the broker did not take stays in the outbox, which keeps it for the next
// run when it is durable. A MemoryOutbox ends with the process, so what it
// still holds is handed to the DeadLetter sink, counted as dropped and logged
// with its number.
//
// Emit may still be called (see Emit): a DurableOutbox goes on taking events,
// and with any other outbox Emit publishes them itself. Close does not wait for
// those publishes.
func (e *Emitter) Close(ctx context.Context) error {
	if e == nil || e.outbox == nil {
		return nil
	}

	if e.durable() {
		e.closing.Store(true)
	} else {
		// Waits for the events on their way into the outbox, which Flush then
		// sends.
		e.closeMu.Lock()
		e.closing.Store(true)
		e.closeMu.Unlock()
	}

	e.lcMu.Lock()
	stop, done := e.drainStop, e.drainDone
	e.lcMu.Unlock()

	if stop != nil {
		stop()

		select {
		case <-done:
		case <-ctx.Done():
			// A stopped drainer needs abandonAfter to give up a publish and put
			// its event back; leaving before that would lose the event.
			select {
			case <-done:
			case <-time.After(closeGrace):
			}

			e.abandon()

			return ctx.Err()
		}
	}

	err := e.Flush(ctx)
	e.abandon()

	return err
}

// abandon accounts for the events still buffered as the emitter closes.
func (e *Emitter) abandon() {
	e.reportFull(true)

	mem, ok := e.outbox.(*MemoryOutbox)
	if !ok {
		if n := e.outbox.Len(); n > 0 {
			e.log.Warn("eidas-audit: closed with events still in the outbox", zap.Int("count", n))
		}

		return
	}

	lost := e.empty(mem)
	for _, rec := range lost {
		incEmit(outcomeDropped)

		if e.deadLetter != nil {
			e.deadLetter(rec)
		}
	}

	if len(lost) > 0 {
		e.log.Error("eidas-audit: closed with events in the in-memory outbox; only a dead-letter sink can have kept them",
			zap.Int("count", len(lost)), zap.Bool("dead_letter", e.deadLetter != nil))
	}
}

// empty takes everything out of mem and closes it to records put back. It takes
// them as the outbox's one consumer: a flush under way must not wait for one.
func (e *Emitter) empty(mem *MemoryOutbox) []*broker.Envelope {
	e.reading <- struct{}{}
	defer func() { <-e.reading }()

	e.closeMu.Lock()
	e.emptied = true
	e.closeMu.Unlock()

	var recs []*broker.Envelope

	for {
		select {
		case rec := <-mem.ch:
			recs = append(recs, rec)
		default:
			return recs
		}
	}
}

// drop counts, logs and (when configured) dead-letters an event that could not
// be published or buffered.
func (e *Emitter) drop(rec *broker.Envelope, reason string, err error) {
	incEmit(outcomeDropped)
	e.log.Error("eidas-audit: dropping signing-evidence event",
		zap.String("reason", reason),
		zap.String("event_id", rec.EventID),
		zap.String("event_type", rec.EventType),
		zap.Error(err),
	)

	if e.deadLetter != nil {
		e.deadLetter(rec)
	}
}

// dropFull is drop for a full outbox. An outage fills it and then costs every
// further event, so these are logged by their number, not one by one.
func (e *Emitter) dropFull(rec *broker.Envelope) {
	incEmit(outcomeDropped)

	e.fullMu.Lock()
	e.fullDropped++
	e.fullMu.Unlock()

	// Once Close has begun there may be no later line: say it now.
	e.reportFull(e.closing.Load())

	if e.deadLetter != nil {
		e.deadLetter(rec)
	}
}

// reportFull logs how many events a full outbox has cost since the last such
// line, at most once per fullReportInterval unless now is set.
func (e *Emitter) reportFull(now bool) {
	e.fullMu.Lock()
	defer e.fullMu.Unlock()

	if e.fullDropped == 0 || (!now && time.Since(e.fullReported) < fullReportInterval) {
		return
	}

	e.log.Error("eidas-audit: outbox full; signing-evidence events dropped", zap.Int("count", e.fullDropped))
	e.fullDropped, e.fullReported = 0, time.Now()
}

// detach returns a copy of rec that shares no string with it. A handler builds
// an event from values read off the request (a route's id, the correlation id
// from a header), and those point into a buffer the server reuses for the next
// request on the connection; a record kept past its request would come to name
// whatever that next request carried. Attribute values other than strings and
// string slices are kept as given.
func detach(rec *broker.Envelope) *broker.Envelope {
	out := *rec

	out.EventID = strings.Clone(rec.EventID)
	out.CorrelationID = strings.Clone(rec.CorrelationID)
	out.TraceID = strings.Clone(rec.TraceID)
	out.EventType = strings.Clone(rec.EventType)
	out.Operation = broker.Operation(strings.Clone(string(rec.Operation)))
	out.LawfulBasis = strings.Clone(rec.LawfulBasis)
	out.Purpose = strings.Clone(rec.Purpose)
	out.Outcome = broker.Outcome(strings.Clone(string(rec.Outcome)))
	out.IP = strings.Clone(rec.IP)
	out.Device = strings.Clone(rec.Device)
	out.PrevHash = strings.Clone(rec.PrevHash)
	out.Hash = strings.Clone(rec.Hash)

	if rec.Categories != nil {
		out.Categories = make([]broker.Category, len(rec.Categories))
		for i, cat := range rec.Categories {
			out.Categories[i] = broker.Category(strings.Clone(string(cat)))
		}
	}

	if rec.Actor != nil {
		out.Actor = &broker.Actor{
			ID:        strings.Clone(rec.Actor.ID),
			Type:      strings.Clone(rec.Actor.Type),
			Assurance: strings.Clone(rec.Actor.Assurance),
		}
	}

	out.DataSubjects = cloneStrings(rec.DataSubjects)

	if rec.Resource != nil {
		out.Resource = &broker.Resource{
			Type: strings.Clone(rec.Resource.Type),
			ID:   strings.Clone(rec.Resource.ID),
		}
	}

	if rec.Attributes != nil {
		out.Attributes = make(map[string]any, len(rec.Attributes))
		for k, v := range rec.Attributes {
			switch val := v.(type) {
			case string:
				v = strings.Clone(val)
			case []string:
				v = cloneStrings(val)
			}

			out.Attributes[strings.Clone(k)] = v
		}
	}

	return &out
}

func cloneStrings(ss []string) []string {
	if ss == nil {
		return nil
	}

	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = strings.Clone(s)
	}

	return out
}

func incEmit(outcome string) {
	observability.IncCounter(MetricEmitTotal, map[string]string{
		observability.LabelOutcome: outcome,
	})
}
