package config

import (
	"slices"
	"testing"
)

// `controller_p0` lets the project's controller make work P0 with its own credential
// (dispatch://INFRA-7563 R1). It is off unless the file sets it true; a value that is no boolean is
// refused naming the key; and on beside the shared Dispatch token it loads with the one warning
// that says it changes nothing there, since only a daemon under dispatch_token_broker publishes the
// controller's session.
func TestControllerP0IsOffUnlessTheFileTurnsItOn(t *testing.T) {
	broker := kubernetesWith(dispatchTokenLine, brokerOn) + exchangeAudienceBlock
	for name, tc := range map[string]struct {
		body    string
		on      bool
		warning bool
	}{
		"left out":                      {body: broker},
		"false":                         {body: broker + "controller_p0: false\n"},
		"true under the broker":         {body: broker + "controller_p0: true\n", on: true},
		"true beside the shared token":  {body: minimalFile + "controller_p0: true\n", on: true, warning: true},
		"false beside the shared token": {body: minimalFile + "controller_p0: false\n"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("LoadForValidation: %v", err)
			}
			if cfg.ControllerP0 != tc.on {
				t.Fatalf("ControllerP0 = %t, want %t", cfg.ControllerP0, tc.on)
			}
			if warned := slices.Contains(cfg.Warnings, controllerP0WithoutBroker); warned != tc.warning {
				t.Fatalf("warnings %q hold the controller_p0 warning = %t, want %t", cfg.Warnings, warned, tc.warning)
			}
		})
	}

	const refusal = "controller_p0 must be true or false"
	_, err := LoadForValidation(writeConfigFile(t, broker+"controller_p0: yes please\n"), noEnv)
	if err == nil || err.Error() != refusal {
		t.Fatalf("LoadForValidation error = %v, want %q", err, refusal)
	}
}
