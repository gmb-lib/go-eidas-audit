# go-eidas-audit

The **eIDAS-audit** (signing & evidence) audit emitter for eIDAS signing services. A thin
library that gives every signing-event service **one correct way** to publish
structured, schema-correct material-signing events to the broker, so the hash-chained
trail consumed by the audit/evidence sink is consistent regardless of producer.

**Scope:** this library targets [Azugo](https://azugo.io) services — its entrypoints take
`*azugo.Context` by design, and it is versioned in lockstep with the Azugo-based platform
kit. `DataSubjects` values must be **pseudonymous internal identity references**, never
national identifiers, names, or e-mail addresses.

It builds on [`go-platform-kit`](https://github.com/gmb-lib/go-platform-kit)'s `broker`: every event is the
**frozen `broker.Envelope`**, tagged `signing`, stamped with a ULID id, a
high-precision occurrence time, and the request's correlation/trace ids, then published to
the signing topic. Async is fine here — **integrity, not latency**, is the priority.

> **Lean / reference-only.** The portal is *not* a certified Qualified
> validation service. The cryptographic evidence lives with LVRTC and inside the
> self-contained B-LT file (authoritative within its validity horizon); this stream stores only the **minimum to find and trust** that
> evidence — material events + references. It must **never** carry certificates, digests,
> OCSP/CRL, archive material, full validation blobs, or document bytes. The emitter strips
> such "fat" attribute keys defensively, and the publisher strips bearer-token-shaped keys.
> Both go by the names of the attributes. Neither looks for personal data: a name or an e-mail
> address put into an event goes into the trail.

## Install

```sh
go get github.com/gmb-lib/go-eidas-audit/v2
```

See [`CHANGELOG.md`](./CHANGELOG.md) for what each release changed, and what it means for code that
already uses this library, before you bump.

Pinned in lockstep to `github.com/gmb-lib/go-platform-kit` (which pins the `azugo.io/*` line; see `go.mod` for the current version).

## Usage

Construct one `Emitter` per service over the service's `broker.Publisher` (the publisher
carries the injected transport — TLS + per-topic ACLs — and stamps every event):

```go
import (
    "github.com/gmb-lib/go-eidas-audit/v2/eidas"
    "github.com/gmb-lib/go-platform-kit/broker"
)

pub := broker.NewPublisher(transport, cfg.ServiceName) // transport wired by the service
audit := eidas.NewEmitter(pub, eidas.DefaultTopic)      // or a configured topic
```

Then emit material signing events with the typed helpers — the event type, category,
operation and lean attribute shape are fixed for you:

```go
func (r *router) upload(ctx *azugo.Context) {
    // …store the document, compute its hash…
    err := audit.DocumentUploaded(ctx, eidas.DocumentUpload{
        Actor:        broker.Actor{ID: ctx.User().ID(), Type: "user"},
        DataSubjects: []string{ctx.User().ID()},
        DocumentID:   doc.ID,
        ContentHash:  doc.SHA256,
        MIME:         doc.MIME,
        Size:         doc.Size,
    })
    // …
}

audit.SignatureApplied(ctx, eidas.Signature{
    Actor:                 broker.Actor{ID: signer, Type: "user", Assurance: "high"},
    EnvelopeID:            env.ID,
    Slot:                  slot.ID,
    Format:                eidas.FormatPAdES,
    RequestedLevel:        eidas.LevelQES, // what was asked for, not what was found
    SimpleSignRef:         resp.Reference, // a reference, not crypto material
    BaselineExpected:      true,
    QualifiedTimestampRef: resp.TSARef,
})

// …and when a validator has read the signed file:
audit.ValidationPerformed(ctx, eidas.Validation{
    EnvelopeID:     env.ID,
    Format:         report.Format,
    Passed:         report.Passed,
    SignatureLevel: report.Level, // the validator's own code, unchanged
})
```

`signing.applied` states what was asked for (`requested_level`, `baseline_expected`): nothing has
checked the signature yet. The level a validator found is `signature_level` on
`signing.validation`, left out when the producer has none.

For events not covered by a helper, use the `Emit` escape hatch — it defaults the category
to `signing` and takes out the same "fat" and token-shaped attribute keys before publishing.

A signature that was made at the provider and then not stored (what it was to sign was cancelled
meanwhile, say) is recorded as `signing.applied` with the outcome **failure** and the reason, so
read the outcome before taking the event for a signature on a document:

```go
audit.SignatureDiscarded(ctx, eidas.Signature{
    Actor:          broker.Actor{ID: signer, Type: "user"},
    EnvelopeID:     env.ID,
    Slot:           slot.ID,
    StateRef:       job.ID, // the signing attempt
    Format:         eidas.FormatPAdES,
    RequestedLevel: eidas.LevelQES,
}, reason) // a short code, such as the producer's error code; never free text about a person
```

## Durable emission

Give the emitter an `Outbox` and `Emit` spools the event and returns; `Drain` publishes it in
the background and `Close` flushes on shutdown:

```go
outbox, err := eidas.NewFileOutbox("/var/spool/eidas-audit", eidas.DefaultOutboxCapacity)
// …
audit := eidas.New(pub, eidas.DefaultTopic, eidas.Options{Outbox: outbox, Logger: logger})
go audit.Drain(appCtx)
defer audit.Close(shutdownCtx)
```

**A buffered event is never given up for the number of tries.** The drainer waits between tries:
from `Options.RetryBackoff` (1s), doubling up to 5 minutes, jittered over [d/2, d], and back to
the start once the broker takes one. An event that is not taken goes to the back of the queue,
so while the broker is away there is **one try per wait** however many events are buffered, and
an event that fails on its own does not keep the others from their turn. While events wait, a
line says how many and how old the oldest is, at most once every 15 minutes: a warning, and an
error once the oldest is over an hour old.

**An event that can never be published** (it is not a valid envelope, it does not encode, or it
is over the broker's message limit) is not retried: it is logged once at error level, counted
as `refused` in `eidas_audit_emit_total`, handed to `DeadLetter`, and with a `FileOutbox` kept
in the `refused/` folder of the spool directory. The two message limits are recognised by the
words of the NATS client and JetStream server.

**The buffer is bounded** by the capacity you give the outbox (1024 by default). When it is full,
`Emit` tries to publish the new event itself; if that fails too, it returns an error, the event
goes to `DeadLetter`, and error lines say how many were dropped (at most one a minute, and one
at `Close` for the rest). Such a call takes as long as the failing publish does; after one failure
`Emit` does not try the broker again for 30 seconds and returns the error at once.
**Set the capacity for the outage you want to ride out:** at least the most events your service
emits in a second, times the seconds the broker may be away. A `FileOutbox` keeps one file for
each event: allow one filesystem block (typically 4 KiB) and one inode for each.

### What a FileOutbox writes

Each file is synced to the disk before it is renamed into the spool directory, and the directory
after it, so a buffered event is there after a power cut. That is two syncs on the request path
for every event. When the disk refuses one of them, no file is left and `Emit` goes on as with a
full outbox: it publishes the event itself. On Windows, and on a file system that cannot sync a
directory, only the file is synced. Callers of `Emit` queue behind one lock while a file is
synced.

The removal of a file is not synced. After a power cut, an event already published can therefore
be sent once more; a receiver tells it by its `event_id`.

### Files the outbox cannot hand out

A spool file is removed only after it was read and decoded. One that **cannot be read** (no file
descriptor left, a permission, a failing disk) stays where it is; it is logged when the trouble
starts, and the drainer waits and tries again. One that **cannot be decoded** is moved to
`refused/` and logged once.

### Publishing a refused event again

Remove the cause first (raise the broker's message limit, or repair the file). Then move the file
from `refused/` back into the spool directory, keeping its name, and restart the service: the
directory is listed only at start. The sink takes a repeated `event_id` once.

`refused/` is on the same volume as the queue and nothing limits it. If it fills the volume, new
events cannot be buffered. Watch its size and clear what you have dealt with.

### Stopping the service

`Close` stops the drainer, waiting a moment (100 ms) for a publish in progress, and tries what is
buffered once more within its context, giving up after three failures in a row. With a
`FileOutbox` what the broker did not take stays on disk for the next run. A `MemoryOutbox` ends
with the process: what it holds goes to `DeadLetter`, is counted as `dropped` and logged with its
number. A process that is **killed** during a publish loses the event being published.

**`Emit` may still be called** while `Close` runs and after it, by a request that has not ended
yet. A `FileOutbox` takes such an event as at any other time, without waiting for the broker, and
the next start sends what `Close` did not. With an outbox that ends with the process the event is
published at once; when that fails, `Emit` returns an error that wraps `ErrClosed` and the event
goes to `DeadLetter`. An outbox of your own says that it outlives the process by implementing
`DurableOutbox`; without it, it is treated as one that does not. `Close` does not wait for these
publishes, so stop the HTTP server first where you can. A `Drain` called once `Close` has begun
returns at once.

The context given to `Close` bounds the waiting for the drainer and the broker. Once it has
ended, `Close` still waits up to 500 ms for the drainer to put back the event it holds. Calls of
the outbox and of `DeadLetter` are not cut short.

## Events

One typed helper per eIDAS-audit material event:

| Helper | `event_type` |
|---|---|
| `DocumentUploaded` | `document.uploaded` |
| `DocumentPreviewed` | `document.previewed` |
| `ConsentCaptured` | `signing.consent` |
| `AuthAssurance` | `signing.assurance` |
| `SigningInitiated` | `signing.initiated` |
| `ProviderRedirect` / `ProviderCallback` | `signing.redirect` / `signing.callback` |
| `SignatureApplied` / `SignatureDiscarded` | `signing.applied` (outcome success / failure) |
| `ValidationPerformed` | `signing.validation` |
| `EnvelopeTransition` | `envelope.transition` |
| `CoSignerInvited` | `envelope.cosigner_invited` |
| `DocumentDownloaded` | `document.downloaded` |
| `RetentionPurge` | `retention.purge` |

GDPR-audit (GDPR access) and NIS2-audit (NIS2 security) are **separate mechanisms** with their
own libraries — [`go-gdpr-audit`](https://github.com/gmb-lib/go-gdpr-audit) and [`go-sec-events`](https://github.com/gmb-lib/go-sec-events).
A service that uploads a document emits the eIDAS-audit event here *and* the corresponding
access record there; this library does not route across regimes.

## Develop

```sh
go build ./...
go test ./...
go vet ./...
```

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) names the gate a
change has to pass, what a change to this library needs, and the sign-off every commit carries.

Suspected vulnerabilities go through the private route in [SECURITY.md](SECURITY.md) — never a
public issue.

## License

MIT — see [LICENSE](./LICENSE).
