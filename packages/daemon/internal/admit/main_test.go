package admit

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/sjawhar/envoy/testparallel"

	"github.com/sjawhar/legion/daemon/internal/testnats"
	"github.com/sjawhar/legion/daemon/internal/testpg"
)

// admitTestParallelism is how many of this package's tests run at once when the command line
// names no -parallel. Every test calls t.Parallel as its first statement: each clones a database
// of its own (migratedPool) or judges values of its own, and changes nothing the whole process
// shares (the environment, the default logger, which a test built with a nil logger writes to but
// none sets, a package variable, flags), and the one test that publishes to NATS (testJetStream)
// holds a server of testnats' pool to itself, as testnats.URL says. A test that has to change such
// a thing, or that holds a wall-clock bound the parallel tests' load could make it miss, says why
// in a `Not parallel:` comment on its first line instead, and go test runs it alone, before the
// parallel ones.
// TestEveryTestCallsParallelOrSaysWhyNot fails a test that does neither. Four is the CI runner's
// own core count, the one internal/intake and internal/workflow run at.
//
// go test parses its flags inside m.Run, so a -parallel on the command line still wins.
const admitTestParallelism = 4

// TestMain sets this package's default -parallel (admitTestParallelism), drops the migrated
// template migratedPool clones its databases from (testpg.Main) and removes the NATS containers
// the package's tests take (testnats.Main).
func TestMain(m *testing.M) {
	if err := flag.Set("test.parallel", strconv.Itoa(admitTestParallelism)); err != nil {
		fmt.Fprintf(os.Stderr, "TestMain: set this package's default -parallel: %v\n", err)
		os.Exit(1)
	}
	os.Exit(testpg.Main("legion_admit_test", func() int { return testnats.Main(m) }))
}

// Every test of this package calls t.Parallel() as its first statement or says why not
// (admitTestParallelism, testparallel.Require).
func TestEveryTestCallsParallelOrSaysWhyNot(t *testing.T) {
	t.Parallel()
	testparallel.Require(t, ".")
}
