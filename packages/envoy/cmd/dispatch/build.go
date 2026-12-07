package main

import (
	"crypto/rand"
	"sync"

	"github.com/sjawhar/envoy/internal/buildversion"
)

// buildCommit is the legion commit this binary was built from. Only the image build stamps it
// (packages/envoy/docker/Dockerfile passes its LEGION_COMMIT build argument through -ldflags -X,
// and refuses anything but a full commit sha); every other build leaves it empty, and /healthz
// then reports the commit as null rather than naming one it cannot vouch for.
var buildCommit string

// processBuild names the build this process is, for the Legion facts consumer's record of the
// build that last read each project whole (legionfacts.Deps.Build). legionfacts/scope.go's
// legionProjects says why a pass under a build that record does not name reads the project whole
// again.
//
// It is buildCommit where the image build stamped one. Every process of one release then
// answers that one commit, so the fleet reads each project whole once per release and after that
// computes only the issues its feeds name.
//
// Every other build leaves buildCommit empty, and the string is then what buildversion answers
// with a suffix this process drew at its start. buildversion answers the release tag where a
// release stamped one, `devel (<commit>)` where go build read a checkout, and `devel` where it
// read none, which is every image a local compose file builds. Each of those names a binary
// rather than a run of it, so two runs of one unstamped binary would be one build without the
// suffix. The suffix makes them two builds: a developer who edits the phase-work rule
// (legion/session_title.go, legion.PhaseWorkKeys) and restarts has every project read whole
// under the edited rule, where the record the run before it left would say each was read whole
// already. What that read costs is in legionfacts/scope.go's legionProjects.
//
// It answers one string for as long as the process runs: the loop compares the string it
// recorded, and a process that answered two would read every project whole on every pass.
var processBuild = sync.OnceValue(func() string {
	if buildCommit != "" {
		return buildCommit
	}
	return buildversion.String() + " " + rand.Text()
})
