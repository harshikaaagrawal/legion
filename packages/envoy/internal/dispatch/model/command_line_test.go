package model

import "testing"

func TestIsCommandLineUsesOnlyTheFirstCharacter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		body string
		want bool
	}{
		{"/", true},
		{"/ \t", true},
		{"/models:example", true},
		{"!", true},
		{"! \t", true},
		{"", false},
		{" /model", false},
		{"\t!true", false},
		{"Please run /model", false},
		{"／model", false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			if got := IsCommandLine(tc.body); got != tc.want {
				t.Fatalf("IsCommandLine(%q) = %t, want %t", tc.body, got, tc.want)
			}
		})
	}
}
