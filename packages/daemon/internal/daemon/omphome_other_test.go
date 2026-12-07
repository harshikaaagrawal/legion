//go:build !linux && e2e

// takeDownOmpHome where the live proofs cannot run. Its Linux counterpart ends every process
// still running under the proof's Oh My Pi home before removing it (omphome_linux_test.go), which
// it does by reading each process's environment from /proc and holding each by a pidfd; neither
// is there to read on another platform. Every proof that calls installProofPlugins drives real
// Oh My Pi panes through internal/daemon's local runtime, which starts process groups, reads
// /proc and signals them, so none of them runs here either: this file exists so that the package
// still builds for the vet this repository runs with GOOS=darwin, not so that a proof may run.
package daemon

import (
	"os"
	"testing"
)

func takeDownOmpHome(t *testing.T, home string) {
	t.Helper()
	if err := os.RemoveAll(home); err != nil {
		t.Errorf("remove the run's Oh My Pi home %s: %v", home, err)
	}
}
