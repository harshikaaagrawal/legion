package api

import (
	"fmt"
	"net/http"
	"testing"
)

// claudeTokenlessRefusal is specific to command.run rejecting a nameless slash command.
// A generic prompt refusal cannot prove a command outcome.
const claudeTokenlessRefusal = "This message was not run: the mod could not command.run: claude-envoy: $.command.run takes { command, args? } (the command's name without the slash)"

// A nameless slash is command history even when the host records no outcome.
func TestATokenlessSlashSendIsListedAsACommand(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := newCommandReplyFixture(t, version)
			words := f.send("/ please reply with the single word banana.", "steer", true)
			f.body(words.ID, claudeTokenlessRefusal, "refused", false, http.StatusCreated)
			bare := f.send("/", "steer", true)
			f.body(bare.ID, claudeTokenlessRefusal, "refused", false, http.StatusCreated)
			prompt := f.send("/ please reply with the single word cherry.", "steer", true)

			items := f.answers()
			requireCommandAnswer(t, items, words, "refused")
			requireCommandAnswer(t, items, bare, "refused")
			requireCommandAnswer(t, items, prompt, "not_known")
		})
	}
}
