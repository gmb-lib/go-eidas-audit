package eidas

import (
	"context"
	"os"
	"os/exec"
	"testing"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"

	"github.com/gmb-lib/go-platform-kit/broker"
)

const exitDirEnv = "SPOOL_DIR_OF_A_PROCESS_THAT_ENDS"

// A request that outlives the server's stop emits once Close has begun, and the
// process ends while the broker, which is away, is still being waited for.
func TestAnEventAfterCloseOutlivesAProcessThatEnds(t *testing.T) {
	if dir := os.Getenv(exitDirEnv); dir != "" {
		e := New(broker.NewPublisher(transportFunc(func(context.Context, string) error {
			os.Exit(0) // the end of the process, during the publish

			return nil
		}), "svc"), "", Options{Outbox: fileOutbox(t, dir, 8)})
		qt.Assert(t, qt.IsNil(e.Close(context.Background())))

		inRequest(t, func(ctx *azugo.Context) {
			_ = e.Emit(ctx, event("late"))

			os.Exit(0)
		})

		return
	}

	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$") //nolint:gosec // this test binary
	cmd.Env = append(os.Environ(), exitDirEnv+"="+dir)

	out, err := cmd.CombinedOutput()
	qt.Assert(t, qt.IsNil(err), qt.Commentf("%s", out))

	next := fileOutbox(t, dir, 8)
	qt.Assert(t, qt.Equals(next.Len(), 1))

	rec, err := next.Dequeue(t.Context())
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(rec.EventID, "late"))
}
