package api

import (
	"context"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// serverCommentsState holds comment-write and comment-delivery state.
type serverCommentsState struct {
	// beforeCommentCommit runs on a comment write's own request, once the comment, its node and
	// every event it appended are written and before its transaction commits, with those events;
	// its error stands in for the commit failing, so the route answers it and rolls the write
	// back. Only a test sets it: it is how a case holds a write open after its events are
	// appended, to read whether any of them reaches a subscriber before the commit, and how it
	// ends one in a rollback.
	beforeCommentCommit func(ctx context.Context, events []model.Event) error
	// mentionLookupBound replaces mentionLookupTimeout, the bound on each try of each listener
	// lookup a comment's creation makes, for the target that lookup is of (commentLookupBound);
	// nil, which every server the deployment builds leaves it, keeps mentionLookupTimeout for every
	// target. Only a test sets it, so which of a comment's lookups that bound ends and which the
	// listener's answer ends is the test's choice rather than a race between a loaded machine and
	// 250 ms of wall clock. It is called as each lookup try starts, on that try's own goroutine,
	// just before the try's bound begins, so a test may block in it to hold the start of a lookup
	// (TestAListenerThatAnswersNoLookupDelaysARoutedCommentByOneTimeoutAtMost does).
	mentionLookupBound func(target string) time.Duration
	// mentions sends comment mentions after their comment's response (comment_mention_sender.go),
	// on every server register mounts.
	mentions *mentionSender
}
