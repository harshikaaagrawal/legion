package specresults

import (
	"os"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// TestMain runs the package's tests storetest.DefaultParallel at a time (SetDefaultParallel), each
// test that writes a read on a database of its own (storetest.Open), and drops the databases once
// they end. It makes Open's template before the tests (storetest.MainEager), so no test pays for it.
func TestMain(m *testing.M) {
	storetest.SetDefaultParallel()
	os.Exit(storetest.MainEager(m))
}
