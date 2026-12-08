package api

import (
	"fmt"
	"net/http"
	"testing"
)

// An accepted Aside command reports its recorded outcome, or not_known when the session
// recorded none, just as a Send does.
func TestAnAcceptedAsideCommandRecordsItsOutcomeAndIsListedAsACommand(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := newCommandReplyFixture(t, version)
			run := f.send("/effort low", "aside", true)
			f.body(run.ID, "Thinking set to low.", "ran", false, http.StatusCreated)
			shell := f.send("!printf hi", "aside", true)
			f.body(shell.ID, "!printf hi\n\n```\nhi\n```", "ran", false, http.StatusCreated)
			refused := f.send("/new", "aside", true)
			f.body(refused.ID, "/new runs only in the session's own terminal; nothing was sent.", "refused", false, http.StatusCreated)
			claudeShell := f.send("!printf cc", "aside", true)

			items := f.answers()
			requireCommandAnswer(t, items, run, "ran")
			requireCommandAnswer(t, items, shell, "ran")
			requireCommandAnswer(t, items, refused, "refused")
			requireCommandAnswer(t, items, claudeShell, "not_known")
		})
	}
}
