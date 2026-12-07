package api

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The mention sender writes each of its WARN and ERROR lines through its log: to the logger it was
// built with, and, built with none as the server's sender is (startMentionSender), to the default
// logger as it is at that line. sendCommentMention, the sender's send, writes its two lines through
// the same log. The first row builds a sender through newMentionSender with a logger of its own and
// drives each of the ten lines in turn: the stand-ins for its three statements fail, its one send
// waits and parks, and the park's timer never runs, so no try is in flight while the test drives
// the rest; keepClaims first ticks an hour after the sender starts, so it refreshes nothing of its
// own before the row stops the sender; the send's two lines run on a server whose pool is closed,
// so each of its statements fails before it reaches a database. The second row builds the server's
// sender through startMentionSender and writes one WARN of the sender; it then sets the default
// logger again and writes a second WARN of the sender and an ERROR of its send. So a line of the
// sender that writes to slog.Default() past the logger the sender was built with, or a
// newMentionSender that drops the logger it is handed, fails the first row, which finds the line in
// the default and not in the sender's logger; a nil logger resolved once, when the sender is built
// (in startMentionSender or newMentionSender) or when its log writes its first line, fails the
// second, whose later lines then go to the default as it was before the row set it again; and a
// line of sendCommentMention that does either fails the row that reads it.
func TestTheMentionSenderWritesToItsLoggerAndWithNoneWhereTheDefaultPointsAtEachLine(t *testing.T) {
	// Not parallel: it sets the process's default logger (captureLogs), which is what it tests.
	ctx := context.Background()
	// written is message as the text handler writes it, so a line that is merely similar does not
	// stand in for it.
	written := func(message string) string { return "msg=" + strconv.Quote(message) }
	// The pool names no server and is closed at once, so every statement on it fails without a
	// connection: the copy rule's read (mentionCopyHolderFor) and the delivery's begin alike.
	closed, err := pgxpool.New(ctx, "postgres://dispatch@127.0.0.1:1/none")
	if err != nil {
		t.Fatalf("build the pool that names no server: %v", err)
	}
	closed.Close()
	unreachable := Deps{OutboxPublishes: true, Store: &store.Store{Pool: store.NewPool(closed)}}
	const (
		heldWarn       = "dispatch: a comment mention's send waits behind an earlier event of its owner"
		ruleReadFailed = "dispatch: read whether a comment mention's session must take an earlier event first; the send waits"
	)

	t.Run("a sender built with a logger writes every line to it and none to the default", func(t *testing.T) {
		// The default catches any line that goes past the logger the sender was built with.
		defaults := captureLogs(t)
		logs := &storetest.LockedLog{}
		lifetime, stop := context.WithCancel(ctx)
		sender := newMentionSender(lifetime, slog.New(slog.NewTextHandler(logs, nil)), time.Hour,
			func(_ context.Context, item mentionSend) (mentionSend, bool) { return item, true },
			func(context.Context, []mentionClaim) ([]mentionClaim, error) { return nil, errDatabaseUnreachable },
			func(context.Context, []mentionClaim) ([]mentionClaim, error) { return nil, errDatabaseUnreachable },
			func(context.Context, []mentionClaim) error { return errDatabaseUnreachable },
		)
		// The queue holds one send, so a second one is refused. The park's timer signals parked and
		// never runs, so the parked lane gets no goroutine again.
		parked := make(chan struct{}, 1)
		sender.mu.Lock()
		sender.capacity = 1
		sender.after = func(time.Duration, func()) { parked <- struct{}{} }
		sender.mu.Unlock()
		t.Cleanup(func() { stopMentionSender(t, stop, sender) })
		c1 := mentionSend{
			comment: model.Comment{ID: "c1", IssueKey: new("T-1")}, mention: ResolvedMention{Target: "session:s1"},
			attempt: 1, claimed: time.Now(),
		}
		c2, c3 := c1, c1
		c2.comment = model.Comment{ID: "c2", IssueKey: new("T-1")}
		c3.comment = model.Comment{ID: "c3", IssueKey: new("T-1")}

		// c1's lane sends it, the send waits, and the lane parks it: once the park's timer is asked
		// for, no try of c1 is in flight, and c1 holds the queue's one place.
		sender.enqueue(ctx, c1)
		testwait.Receive(t, "the timer of c1's park, its send having waited", parked)
		// c2 finds the queue full, and the claim it gives back fails.
		sender.enqueue(ctx, c2)
		// The refresh of c1's claim fails, which leaves the claim unsure, and its re-read fails too.
		sender.refreshHeldClaims(ctx)
		// c1's claim is still unsure, so its try reads the claim first, and that read fails.
		sender.claimKnown(c1)
		waited := c1
		waited.heldSince = time.Now().Add(-time.Minute)
		sender.warnHeld(waited, heldWait{session: "s1", by: model.MentionCopyHolder{EventID: 9}}, time.Now())
		// The send of a server bound to the sender: a send that waited before reads the copy rule
		// alone, which fails, and one that did not begins its whole delivery, which fails.
		served := &server{deps: unreachable, mentions: sender}
		waited.heldFor = "s1"
		served.sendCommentMention(ctx, waited)
		served.sendCommentMention(ctx, c1)
		// The drain gives back c1's claim, which fails, and c3, queued after the stop, is refused, and
		// the claim it gives back fails.
		stopMentionSender(t, stop, sender)
		sender.enqueue(ctx, c3)

		if got := defaults.String(); got != "" {
			t.Errorf("the default logger holds lines of a sender built with a logger of its own:\n%s", got)
		}
		logged := logs.String()
		for _, message := range []string{
			"dispatch: comment mention queue full; the delivery sweep sends the pending attempt",
			"dispatch: give back the claim of a comment mention this sender refused",
			"dispatch: write the claims of the queued comment mentions again; the claims it named are unknown until read",
			"dispatch: read the claims of the comment mentions a lost refresh may have written",
			"dispatch: read the claim of a comment mention a lost refresh may have written",
			heldWarn,
			ruleReadFailed,
			"dispatch: comment mention delivery",
			"dispatch: give back the claims of the comment mentions this sender never started",
			"dispatch: comment mention not sent: the mention sender has stopped; the delivery sweep sends the pending attempt",
		} {
			if !strings.Contains(logged, written(message)) {
				t.Errorf("the sender's logger holds no line %q", message)
			}
		}
		if t.Failed() {
			t.Logf("the sender's logger holds:\n%s", logged)
		}
	})

	t.Run("the server's sender, built with none, writes where the default points at that line", func(t *testing.T) {
		before := captureLogs(t)
		lifetime, stop := context.WithCancel(ctx)
		served := &server{lifetime: lifetime, deps: unreachable}
		served.mentions = served.startMentionSender()
		t.Cleanup(func() { stopMentionSender(t, stop, served.mentions) })
		late := mentionSend{
			comment: model.Comment{ID: "late", IssueKey: new("T-2")}, mention: ResolvedMention{Target: "session:s2"},
			attempt: 1, claimed: time.Now(), heldFor: "s2", heldSince: time.Now().Add(-time.Minute),
		}
		early := late
		early.comment = model.Comment{ID: "early", IssueKey: new("T-2")}
		served.mentions.warnHeld(early, heldWait{session: "s2", by: model.MentionCopyHolder{EventID: 10}}, time.Now())
		after := captureLogs(t)
		served.mentions.warnHeld(late, heldWait{session: "s2", by: model.MentionCopyHolder{EventID: 11}}, time.Now())
		served.sendCommentMention(ctx, late)

		if lines := before.Lines(written(heldWarn)); !strings.Contains(lines, " comment=early ") {
			t.Errorf("the default as it was when the server's sender was built holds no line %q naming comment early:\n%s",
				heldWarn, before.String())
		}
		if before.Lines(" comment=late ") != "" {
			t.Errorf("the default as it was when the server's sender was built holds a line naming comment late, written after it was set again:\n%s",
				before.String())
		}
		for _, message := range []string{heldWarn, ruleReadFailed} {
			if lines := after.Lines(written(message)); !strings.Contains(lines, " comment=late ") {
				t.Errorf("the default set after the server's sender was built holds no line %q naming comment late:\n%s",
					message, after.String())
			}
		}
		if after.Lines(" comment=early ") != "" {
			t.Errorf("the default set after the server's sender was built holds a line naming comment early, written before it was set:\n%s",
				after.String())
		}
	})
}
