//go:build cipher_test_time_unit

package main

// A broker built with the tag cipher_test_time_unit takes BROKER_TEST_SECOND and
// BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL on a development store outside a cluster. Only tests
// build it (buildBrokerWithTestTimeUnit); every other build refuses both settings at start
// (refuseTestTimeUnitInOrdinaryBuild).
func init() {
	testTimeUnitAllowed = true
}
