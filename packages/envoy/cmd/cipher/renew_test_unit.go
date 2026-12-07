//go:build cipher_test_time_unit

package main

// An agent-secrets built with the tag cipher_test_time_unit takes AGENT_SECRETS_RENEW_TEST_SECOND
// from the environment of a pod's or a box's renewal. Only tests build it; every other build
// refuses the setting before it sends anything (renewModel).
func init() {
	renewTestSecondAllowed = true
}
