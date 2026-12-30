# Changelog

Notable changes to this library, newest first. Versions are git tags; this file is written
for whoever bumps the dependency — what changed, and what it means for code that already
uses it.

## v2.2.0

**A `MemoryOutbox` no longer takes an event it will never send, and what the file outbox has taken survives a power
cut.**

### Changed

- **`Emit` once `Close` has begun, with an outbox that ends with the process** (`MemoryOutbox`, or one without
  `Durable()`), publishes the event at once instead of buffering it, so the call takes as long as a publish does.
  Before, it answered no error and the event was never sent. When the publish fails, `Emit` returns an error and the
  event goes to `DeadLetter`. With a `FileOutbox`, `Emit` does as before: the event is buffered and the next start
  sends it.
- **`FileOutbox` syncs each file before the rename and the folder after it.** `Emit` takes longer by these two syncs;
  how much depends on the disk, and callers of `Emit` queue behind one lock while a file is synced. A sync that fails
  is an `Enqueue` error, and no file is left. On Windows, and on a file system that cannot sync a folder, only the file
  is synced.
- **`Close` whose context has ended** waits up to 500 ms more for the drainer to put back the event it holds.
- **`Drain` called once `Close` has begun** returns at once, and two consumers of the outbox no longer wait for one
  event, one of them for ever.
- The warning about a missing outbox no longer names a setting, and the comments say that sanitizing goes by
  attribute names and does not look for personal data.

### Added

- **`ErrClosed`:** wrapped by the error `Emit` returns when, after `Close`, an event could not be published and the
  outbox ends with the process.
- **`DurableOutbox`:** an outbox whose records outlive the process says so with `Durable() bool`; `FileOutbox` does.

### What to do

- If you have an `Outbox` of your own that keeps records on disk or in a database, add `Durable()` to it. Without it,
  an event given after `Close` is published at once and, while the broker is away, refused and handed to `DeadLetter`.
- Stop taking requests before you call `Close`, and give `DeadLetter` a sink if you use a `MemoryOutbox`.

## v2.1.0

**A signature that was made and not stored can be recorded.** Additive: the events already written do not change.

### Added

- **`Emitter.SignatureDiscarded(ctx, signature, reason)`:** writes `signing.applied` with the outcome **failure**, for a
  signature that was made at the provider and not stored. Its attributes are `slot`, `state_ref`, `signature_format`,
  `requested_level` and `reason`; an empty one is left out. A blank `reason` is refused and nothing is recorded.
- **`Signature.StateRef`:** the signing attempt the signature came from. `SignatureApplied` writes it as `state_ref`
  too, when it is set.

### What to check

- A reader of the trail that takes every `signing.applied` for a signature on a document must read the outcome: with
  `failure`, nothing was stored.

## v2.0.0

**The evidence record no longer states a signature level that nothing checked, and a buffered event is
no longer given up.** The first changes the attributes written into the chain and the Go field names, so
the module path gains `/v2`.

### Changed

- **Import path** `github.com/gmb-lib/go-eidas-audit/v2` (was `github.com/gmb-lib/go-eidas-audit`).
- **`signing.applied`:** the attribute `signature_level` is now `requested_level`, and
  `baseline_confirmed` is now `baseline_expected`. In Go: `Signature.Level` → `Signature.RequestedLevel`,
  `Signature.BaselineConfirmed` → `Signature.BaselineExpected`, `AttrBaselineConfirmed` →
  `AttrBaselineExpected`, and the new `AttrRequestedLevel`.
- **`LevelQES`, `LevelAdES` and `LevelSeal`** name what was asked for, not what the signature is. Their
  values are unchanged.
- **`AttrSignatureLevel`** (`signature_level`) is now written on `signing.validation` only.

### Added

- **`Validation.SignatureLevel`:** the level the validator found, as its own code, unchanged. Left out of
  the event when empty.

### Delivery from the outbox

- **The drainer retries without limit.** It used to drop an event after 5 tries, so a broker outage of a few
  seconds lost every event buffered in it. `Options.MaxRetries` and `DefaultMaxRetries` still compile and do nothing.
- **The wait between tries starts at 1s (was 500ms) and doubles up to 5 minutes (was 30s).**
- **The outbox now fills during a long outage.** Once it is full, each `Emit` tries the broker itself and, failing,
  returns an error. A failed try takes as long as the publish needs to time out; for the next 30 seconds `Emit` then
  returns the error at once, so one request waits at most once. Size the capacity for the outage you want to ride
  out, and treat the error as something to log, not to fail the request on.
- **An event that can never be published** (not a valid envelope, does not encode, over the broker's message limit)
  is logged once, counted as the new `refused` outcome, handed to `DeadLetter` and, with a `FileOutbox`, kept in
  `<spool>/refused/`.
- **`Close` and `Flush` no longer drop what the broker does not take.** It stays in the outbox; `Flush` returns an
  error (it returned `nil`) and stops after three failures in a row. What a `MemoryOutbox` still holds after `Close`
  goes to `DeadLetter` and one error line gives the number.
- **A stop no longer waits out a publish that hangs:** it is left after 100 ms and the event is put back. It may still
  arrive, so it can be published twice; the sink takes an `event_id` once.
- **A `FileOutbox` removes a file only after it was read and decoded.** It used to remove a file it could not read and
  lose the event without a line. `Dequeue` returns an error for an unreadable or undecodable file.
- **Log lines:** records waiting are reported at most once every 15 minutes (error level once the oldest is over an
  hour old); drops on a full outbox are reported by number; a dropped event is logged at error level (was warning).
- Cancelling the drainer's context while the broker was away could keep `Drain` running.

### Fixed

- **A buffered or dead-lettered event no longer changes with a later request.** Values a handler read off the request
  point into a buffer the server reuses, so a `MemoryOutbox` or a `DeadLetter` sink could come to hold what the next
  request on the connection carried. The emitter now copies an event before it buffers it. (A `FileOutbox` wrote it at
  once and was not affected.)

### What a consumer must change

- Change the import path and require `/v2`.
- Rename the two fields where `SignatureApplied` is called.
- Pass the validator's level to `ValidationPerformed`, where you have it.
- **Whatever reads the chain** must read `requested_level` and `baseline_expected` on `signing.applied`.
  Events already written keep the old names, so a reader of old and new events sees both: there,
  `signature_level` on `signing.applied` was the level asked for, not a finding.

## v1.5.0

**Brings Azugo v0.53** (through go-platform-kit v1.16.0). No source change in this library.

### Changed

- **go-platform-kit v1.16.0, Azugo v0.53.0 and Azugo Core v0.52.2**, with the remaining dependency graph refreshed. A
  service that takes this version inherits them. Read go-platform-kit v1.16.0's entry for what Azugo v0.53
  changes for a service (a proxy listed by address stays trusted, `ctx.JSON` writes into a pooled buffer that must not
  be kept past the response, `ctx.Accepts` honours `q` weights).

## v1.4.0

**Requires Go 1.27.5** (was 1.27.4) **and brings Azugo v0.52** (through go-platform-kit v1.15.0). No source change in
this library.

### Changed

- **go-platform-kit v1.15.0, Azugo v0.52.1, Azugo Core v0.52.1 and fasthttp v1.83.0**, with the remaining dependency
  graph refreshed. A service that takes this version inherits Azugo v0.52: read go-platform-kit v1.15.0's entry for what
  it changes (cookies secure by default and `CookieDefaultSecurity()` removed, the request context after the request
  ends, forwarded headers read from the right).

## v1.3.0

**Requires Go 1.27.4** (was 1.27.3) **and brings Azugo v0.50.** No source change in this library: every exported symbol, signature and behaviour is as in v1.2.7.

### Changed

- `github.com/gmb-lib/go-platform-kit` → v1.13.0.
- Azugo v0.50.2, Azugo Core v0.50.1 and fasthttp v1.79.0, with the remaining dependency graph refreshed. A service that takes this version inherits Azugo v0.50: `ctx.Body.Bytes()`, `ctx.Form.Values()`, `StringOptional()`, `FileOptional()` and `Files()` now return `(value, error)` and stop the build until the error is handled (answer it with `ctx.Error(err)`); the framework holds a request body to a limit (the route's `ctx.SetMaxBodySize`, else `SERVER_MAX_REQUEST_BODY_SIZE`, else 4 MiB) and answers 413 over it, so a route that takes larger uploads must set its own; a form or multipart body is read only when a handler asks for it; a gzip multipart body is held to the limit after unpacking.

## v1.2.7

This release requires **Go 1.27.3** (was 1.27.2). Raise your own module's `go` directive before upgrading.
No library source or public API changed.

### Changed

- `azugo.io/azugo` → v0.40.2, `azugo.io/core` → v0.40.1, `go-platform-kit` → v1.11.5,
  and `fasthttp` → v1.77.0. Their transitive dependencies were refreshed.

## v1.2.6

A security and dependency release with two things to act on: **this library now needs Go 1.27.2**,
and it **requires azugo v0.40.0 and go-platform-kit v1.11.4**, which your service inherits when it
takes this version. No source changed here and nothing it does behaves differently.

### Changed

- **The module declares `go 1.27.2`** (was `1.27.0`). Go 1.27.2 and `golang.org/x/net` v0.61.0 fix
  vulnerabilities that this library's code reaches under the old set. `govulncheck` found six it
  calls before the move and none after it: GO-2026-6603, -6608, -6611, -6612, -6613 and -6617, in
  `net/http`, `net/textproto`, `mime/multipart` and `golang.org/x/net`. Raise your own module's `go`
  directive to `1.27.2`; from there the go command downloads and uses that toolchain by itself. CI
  that reads `go-version-file: go.mod` follows with no workflow edit.

- **`azugo.io/azugo` and `azugo.io/core` → v0.40.0** (were v0.38.1), with **`go-platform-kit` →
  v1.11.4**. Nothing in this library's API changed with them. What azugo v0.40.0 changes for a
  service (outbound calls stop at the request deadline, cookies found by their bare name, `303`
  after a non-GET redirect, a wider cache interface, one more cache at start) is listed in the
  `go-platform-kit` v1.11.4 notes.

### Notes

- **Also moved:** `fasthttp` → **v1.75.0**, `golang.org/x/net` → **v0.61.0**, and the indirect
  modules that came with the platform kit, OpenTelemetry → v1.47.0 and gRPC → v1.84.0 among them.

- **CI's linter moved to golangci-lint v2.14.0** (was v2.13.1). The earlier release cannot read Go
  1.27.2's compiled standard library and stops before linting anything. CI's pinned GitHub Actions
  also moved to their current commits. No code changed with either.

- The gate is green on Go 1.27.2: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`,
  golangci-lint v2.14.0, `go test -race` with **0 races**; `govulncheck` reports nothing this library
  calls.

## v1.2.5

Dependency maintenance with one thing to act on: **this library now needs Go 1.27**. No source
changed here and nothing it does behaves differently — but the platform kit moves two patch
releases in one step, and one upstream behaviour change rides along with it. See *Notes*.

### Changed

- **The module declares `go 1.27.0`** (was `1.26.6`), so your own module has to be on Go 1.27
  before it can build against this one. A dependency's `go` line does **not** make the go command
  fetch a newer toolchain for you — measured both ways: a consumer whose own `go` directive is
  lower stops with a `requires go >= 1.27.0 (running go 1.26.6)` error, and it stops there with
  `GOTOOLCHAIN` on its `auto` default just as it does under `local`. Raise your own `go` directive
  to `1.27.0` first; from there the go command downloads and uses the 1.27 toolchain by itself, so
  nobody has to install Go by hand. CI that reads `go-version-file: go.mod` follows the bump with
  no workflow edit — a workflow naming a Go version in the YAML needs that line changed.

### Notes

- **`github.com/gmb-lib/go-platform-kit` → v1.11.3** (was v1.11.1), and with it the framework this
  library pins in lockstep: `azugo.io/azugo`, `azugo.io/core` and `azugo.io/opentelemetry` →
  **v0.38.1**, `github.com/valyala/fasthttp` → **v1.74.0**. Nothing this library takes from any of
  them moved — it has no metrics code and touches fasthttp only in a test. The hash-chained event
  envelope is untouched, as it has to be.

  **One thing in that framework release is visible to your monitoring, not to your code, and it
  arrives with nothing to opt into.** From azugo v0.38.1 the metrics endpoint no longer negotiates
  OpenMetrics: a scraper sending `Accept: application/openmetrics-text` is answered
  `Content-Type: text/plain; version=0.0.4; charset=utf-8` with no `# EOF` terminator, where it used
  to get the OpenMetrics format. **The metric names, labels and values are unchanged.** It reaches a
  service through the platform kit, which binds azugo's metrics configuration — so if your scrape
  configuration demands the OpenMetrics content type, or treats a missing `# EOF` as a truncated
  scrape, **check it before you deploy**.

- **One module leaves the dependency graph and another joins it**, both transitively through
  fasthttp: `github.com/andybalholm/brotli` is gone and `github.com/molecule-man/go-brrr` v1.1.0
  provides the brotli implementation in its place. Also moved indirectly:
  `go-playground/validator/v10` → v10.30.4, `klauspost/compress` → v1.20.0, `golang.org/x/crypto` →
  v0.57.0, `x/net` → v0.59.0, `x/sys` → v0.48.0, `x/text` → v0.42.0, and the
  `google.golang.org/genproto/googleapis/{api,rpc}` snapshots → 20260911204522. Nothing in this
  library calls any of them directly.

- The repository gained a code of conduct, and the advisory DCO workflow was removed now that the
  sign-off is enforced by the organisation's app together with a branch ruleset. What a contribution
  has to carry is unchanged.

- The gate is green on the new set: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`, and
  `go test -race` with **0 races**; `govulncheck` finds nothing.

## v1.2.4

### Changed

- **`azugo.io/azugo` and `azugo.io/core` → v0.38.0, `github.com/gmb-lib/go-platform-kit` →
  v1.10.0.** No source change here: the platform-kit release is additive — a size cap on a
  JetStream stream, which this library does not configure — and nothing else reaches this code.

  One thing in the framework release is worth knowing if you use azugo directly: `user.Basic`'s
  `MarshalJSON` **moved to a pointer receiver**, so marshalling a `Basic` *value* silently produces
  default field JSON instead of the custom form — no compile error.

### Notes

- The repository gained the open-source kit it was missing — `SECURITY.md`, `CONTRIBUTING.md`,
  a secret-scan configuration and the README sections pointing at them — plus this file.

---

The entries below were **reconstructed from git history** rather than written at the time, so they
say what each tag contains, not why it was decided.

## v1.2.3 · v1.2.2 · v1.2.1

- Dependency updates only.

## v1.2.0

- No library change: continuous-integration and linter configuration, dependency updates, and a
  README correction.

## v1.1.0

- **Emission can be made durable and non-blocking.** `New` takes an `Options` carrying an `Outbox`:
  `Emit` then spools the event and returns, and a background drainer publishes it. The shipped
  `FileOutbox` writes each buffered signing-evidence event as one JSON file in a spool directory, so
  events written on the request path **survive a crash or redeploy** and are re-published after
  restart from the same directory.

  Also on `Options`: `DeadLetter` receives every event the emitter would otherwise drop, so evidence
  can be persisted out of band; `MaxRetries` and `RetryBackoff` bound the drainer's retries (backoff
  doubles with jitter up to an internal cap). New lifecycle methods `Drain`, `Flush` and `Close`.

  **The default is unchanged and is not durable.** With no `Outbox`, `New` keeps the previous
  synchronous publish. Existing code compiles and behaves as before; a signing service that wants
  the guarantee has to supply the outbox.

## v1.0.3 and earlier

- Not reconstructed. See the git history and the tag list.
