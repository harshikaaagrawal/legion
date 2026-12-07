package gcp

import (
	"testing"

	"github.com/sjawhar/envoy/testparallel"
)

// TestEveryTestCallsParallelOrSaysWhyNot holds the tests to the rule in docs/testing.md,
// "A test in a package whose tests run beside each other". It reads both test packages in this
// directory, gcp and gcp_test, including files under every build tag.
func TestEveryTestCallsParallelOrSaysWhyNot(t *testing.T) {
	t.Parallel()
	testparallel.Require(t, ".")
}
