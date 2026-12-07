package intake

import (
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/ghrepo"
)

// headRepositoryActions are the pull-request actions on an issue's branch the decoder reads, and
// edited, which it makes no fact of.
var headRepositoryActions = []string{"opened", "reopened", "synchronize", "edited", "closed", "dequeued", "review_requested", "review_request_removed"}

// headRepositoryPayload is a pull-request event of repo on LEGION-208's branch for action, whose
// head_repo is head, or none when head is noHeadRepo.
func headRepositoryPayload(t *testing.T, repo, action string, head any) []byte {
	t.Helper()
	payload := map[string]any{"kind": "pr", "repo": repo, "number": "42", "action": action,
		"head_ref": "legion/LEGION-208", "head_sha": "head", "head_repo": head, "merged": "true", "merge_commit_sha": "merge"}
	if _, absent := head.(noHeadRepo); absent {
		delete(payload, "head_repo")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// noHeadRepo stands for a payload that carries no head_repo key at all.
type noHeadRepo struct{}

// A pull request's branch is a branch of its head repository, so a fork can name one as an issue's
// branch is named. A pull-request event of a heard repository is taken only when its head_repo is
// that same repository, compared without case: the event's repo and head_repo are the names GitHub
// holds both repositories under at that moment, so after a transfer a repository at the old name
// is another repository, even where the daemon hears both names of a configured rename. An event
// whose head_repo is another repository, or names none (GitHub sends null once a fork is deleted,
// and a listener before legion-envoy-v29.1.0 sent none), is no fact, whatever its action: nothing
// of it reaches the workflow, which finds the issue by the branch name.
func TestAPullRequestWithoutItsOwnHeadRepositoryIsNoFact(t *testing.T) {
	t.Parallel()
	transferred := []ghrepo.Repository{ghrepo.MustParse("sjawhar/legion"), ghrepo.MustParse("cybermonklabs/legion")}
	for _, head := range []struct {
		name  string
		repo  string
		value any
	}{
		{"fork", "sjawhar/legion", "contributor/legion"},
		{"empty", "sjawhar/legion", ""},
		{"deleted repository", "sjawhar/legion", nil},
		{"unreadable", "sjawhar/legion", 42},
		{"absent", "sjawhar/legion", noHeadRepo{}},
		{"the old name after a transfer", "cybermonklabs/legion", "sjawhar/legion"},
	} {
		for _, action := range headRepositoryActions {
			t.Run(head.name+"/"+action, func(t *testing.T) {
				subject := "notifications.github." + strings.ReplaceAll(head.repo, "/", ".") + ".pr.42"
				decoded, err := decodeMessage(subject, "CAPTURE", transferred,
					envelopeJSON(t, "head-repository", "github", string(headRepositoryPayload(t, head.repo, action, head.value))), nil)
				if err != nil || decoded.Fact != nil {
					t.Fatalf("%s of %s with head repository %v decoded to %T, %v; want no fact and no error", action, head.repo, head.value, decoded.Fact, err)
				}
			})
		}
	}
	// The control: the same events with the event's own repository as head_repo, in other
	// capitals, are facts, each but edited.
	for _, action := range headRepositoryActions {
		t.Run("own repository/"+action, func(t *testing.T) {
			decoded, err := decodeMessage("notifications.github.sjawhar.legion.pr.42", "CAPTURE", capturedRepositories,
				envelopeJSON(t, "head-repository", "github", string(headRepositoryPayload(t, "sjawhar/legion", action, "SJAWHAR/Legion"))), nil)
			if err != nil || (decoded.Fact == nil) != (action == "edited") {
				t.Fatalf("%s with the event's own repository as head decoded to %T, %v; want a fact for every action but edited", action, decoded.Fact, err)
			}
		})
	}
}

// droppedHeadLine is the message of the consumer's line for a pull request on an issue's branch
// whose head is in another repository.
const droppedHeadLine = "intake: a pull request on an issue's branch was dropped: its head is not in the event's repository"

// A pull request on an issue's branch whose head is in another repository is acknowledged as no
// fact, and the consumer logs the drop rather than make it in silence: at INFO naming the other
// repository, and at WARN when the event names none, which is a deleted fork or a listener before
// legion-envoy-v29.1.0, whose every pull-request event the daemon now drops. A fork's pull request
// on any other branch is dropped as any pull request on a branch of no issue is, with no line.
func TestAConsumedPullRequestWhoseHeadIsInAnotherRepositoryLogsItsDrop(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, level, headRepo string
		head                  any
	}{
		{name: "a fork", level: "level=INFO", head: "contributor/legion", headRepo: "head_repo=contributor/legion"},
		{name: "no head repository", level: "level=WARN", head: noHeadRepo{}, headRepo: `head_repo=""`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			logs := &lockedBuffer{}
			ctx, spec, names, dropped := dropConsumer(t, logs)
			var acks atomic.Int64
			message := deliveredMessage{unexpectedMessage: unexpectedMessage{t: t}, subject: "notifications.github.sjawhar.legion.pr.42",
				data: envelopeJSON(t, "dropped-head", "github", string(headRepositoryPayload(t, "sjawhar/legion", "opened", tc.head))), acks: &acks}
			if decoded, err := decodeMessage(message.subject, "CAPTURE", capturedRepositories, message.data, nil); err != nil || decoded.Fact != nil {
				t.Fatalf("the pull request decoded to %T, %v; want no fact to acknowledge and log", decoded.Fact, err)
			}
			if !consumeDropped(ctx, message, spec, nil, names, dropped) || acks.Load() != 1 {
				t.Fatalf("the pull request was not acknowledged once (%d); the consumer's log:\n%s", acks.Load(), logs)
			}
			requireLogLine(t, logs, tc.level, `msg="`+droppedHeadLine+`"`, "event_id=dropped-head", "branch=legion/LEGION-208", tc.headRepo)
		})
	}
	t.Run("a fork's pull request on a branch of no issue", func(t *testing.T) {
		t.Parallel()
		logs := &lockedBuffer{}
		ctx, spec, names, dropped := dropConsumer(t, logs)
		payload := map[string]any{"kind": "pr", "repo": "sjawhar/legion", "number": "42", "action": "opened",
			"head_ref": "contributor-change", "head_sha": "head", "head_repo": "contributor/legion"}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		var acks atomic.Int64
		message := deliveredMessage{unexpectedMessage: unexpectedMessage{t: t}, subject: "notifications.github.sjawhar.legion.pr.42",
			data: envelopeJSON(t, "other-branch", "github", string(body)), acks: &acks}
		if !consumeDropped(ctx, message, spec, nil, names, dropped) || acks.Load() != 1 {
			t.Fatalf("the pull request was not acknowledged once (%d); the consumer's log:\n%s", acks.Load(), logs)
		}
		if strings.Contains(logs.String(), droppedHeadLine) {
			t.Fatalf("a pull request on a branch of no issue logged its head repository:\n%s", logs)
		}
	})
}
