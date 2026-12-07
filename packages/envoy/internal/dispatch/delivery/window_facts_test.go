package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

// windowRows is every row of the window's facts, reviews and merge groups, one line each and
// sorted, without their timestamps: what a test compares after each write. A facts row shows the
// number of the queue move waiting for a queue read (queue_request), and a review a writers-only
// read answered ends "writer".
func windowRows(t *testing.T, ctx context.Context, pool *store.Pool) string {
	t.Helper()
	rows, err := pool.Query(ctx, `
		select 'facts head=' || f.head_sha || ' draft=' || coalesce(f.draft::text, '<nil>') || ' queued=' || f.queued::text
			|| ' request=' || coalesce(f.queue_request::text, '<nil>')
			|| ' failed=[' || coalesce(array_to_string(c.failed_checks, ' '), '') || '] checks=' || coalesce(c.head_sha, '')
			|| ' stack=' || f.stack_head || '/' || f.stack_base || ':' || coalesce(f.stack_number::text, '<nil>') || '/' || coalesce(f.stack_base_ref, '<nil>')
			|| ' unread=[' || array_to_string(f.unread, ' ') || ']'
		from pull_request_window_facts f
		left join pull_request_window_checks c on (c.repo, c.number, c.head_sha) = (f.repo, f.number, f.head_sha)
		union all select 'review ' || reviewer || ' ' || review_id || ' ' || state || ' ' || commit_sha
			|| case when write_access then ' writer' else '' end from pull_request_reviews
		union all select 'group ' || head_sha || ' ' || head_ref || ' ' || base_sha || case when destroyed_at is null then '' else ' destroyed' end
			from merge_window_merge_groups
		order by 1`)
	if err != nil {
		t.Fatalf("read the window's rows: %v", err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("read the window's rows: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the window's rows: %v", err)
	}
	return strings.Join(lines, "\n")
}

// A reviewer's opinions arrive in any order: the row keeps the latest by submission time and then
// review id, so an older review delivered late changes nothing. A dismissal dismisses only the
// review it names, and the replay of a dismissed review does not restore it; a newer review does.
func TestWindowReviewOrderingAndDismissal(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	for _, step := range []struct{ id, state, action, want string }{
		{"12", "approved", "submitted", "review alice 12 APPROVED h1"},
		{"11", "changes_requested", "submitted", "review alice 12 APPROVED h1"},
		{"13", "changes_requested", "submitted", "review alice 13 CHANGES_REQUESTED h1"},
		{"12", "approved", "dismissed", "review alice 13 CHANGES_REQUESTED h1"},
		{"13", "changes_requested", "dismissed", "review alice 13 DISMISSED h1"},
		{"13", "approved", "submitted", "review alice 13 DISMISSED h1"},
		{"14", "approved", "submitted", "review alice 14 APPROVED h1"},
	} {
		payload, err := json.Marshal(map[string]string{"kind": "review", "repo": "acme/widgets", "number": "7", "head_sha": "h1", "author": "alice",
			"review_id": step.id, "state": step.state, "action": step.action, "commit_id": "h1", "submitted_at": "2026-01-01T00:00:00Z"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"}, string(payload)); err != nil {
			t.Fatalf("record review %s %s: %v", step.id, step.action, err)
		}
		rows := windowRows(t, ctx, pool)
		if got := rows[strings.Index(rows, "review "):]; got != step.want {
			t.Fatalf("after review %s %s %s the review row is %q, want %q", step.id, step.state, step.action, got, step.want)
		}
	}
}

// ReadWindow answers a subject's stack below it through base-ref chains, up to the default
// branch and no further: an open pull request whose head branch shares the default branch's
// name, as a fork's often does, is no layer of a pull request that lands on the default branch.
// A pull request approved at no commit and not queued is no subject, and its layers are not read
// for it; a closed pull request is not read at all.
func TestReadWindowStopsTheChainAtTheDefaultBranch(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	for _, head := range []PullRequestHead{
		{Number: 1, HeadSHA: "fork", HeadRef: "main", BaseRef: "main", State: "open"},
		{Number: 2, HeadSHA: "bottom", HeadRef: "layer-1", BaseRef: "main", State: "open"},
		{Number: 3, HeadSHA: "top", HeadRef: "layer-2", BaseRef: "layer-1", State: "open"},
		{Number: 4, HeadSHA: "alone", HeadRef: "alone", BaseRef: "main", State: "open"},
		{Number: 5, HeadSHA: "shut", HeadRef: "shut", BaseRef: "main", State: "closed"},
	} {
		head.Repo = "acme/widgets"
		if err := UpsertPullRequestHead(ctx, pool, nil, head); err != nil {
			t.Fatalf("seed #%d: %v", head.Number, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		insert into merge_window_repositories (repo, default_branch, base_sha, required_checks, read_at)
		values ('acme/widgets', 'main', 'base', '{}', now());
		insert into pull_request_reviews (repo, number, reviewer, review_id, state, commit_sha, submitted_at, write_access)
		values ('acme/widgets', 3, 'alice', 1, 'APPROVED', 'top', now(), true), ('acme/widgets', 5, 'alice', 2, 'APPROVED', 'shut', now(), true)`); err != nil {
		t.Fatal(err)
	}
	read, err := ReadWindow(ctx, pool, "acme/widgets")
	if err != nil {
		t.Fatal(err)
	}
	var numbers []string
	for _, p := range read.PullRequests {
		numbers = append(numbers, fmt.Sprint(p.Head.Number))
	}
	if got := strings.Join(numbers, " "); got != "2 3" {
		t.Fatalf("ReadWindow answered #%s, want #2 and #3: the subject #3 and the layer below it, and not the fork #1 whose head branch is named main", got)
	}
}

// recordWindowPayload records one envelope payload of acme/widgets for the window, failing the
// test on an error.
func recordWindowPayload(t *testing.T, ctx context.Context, pool *store.Pool, payload map[string]any) {
	t.Helper()
	payload["repo"] = "acme/widgets"
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"}, string(raw)); err != nil {
		t.Fatalf("record %s: %v", raw, err)
	}
}

// A chain steps onto no fork's pull request: a fork's head branch can share a name with a layer
// of this repository's stack. Fork #10 and this repository's #20 both have the head branch
// layer-1, and #30 is approved on top of layer-1; #30's layer is #20, whatever the numbers' order.
func TestReadWindowStepsOntoNoForksBranch(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	for _, pr := range []struct {
		number           int
		head, base, from string
	}{
		{10, "layer-1", "main", "stranger/widgets"},
		{20, "layer-1", "main", "acme/widgets"},
		{30, "layer-2", "layer-1", "acme/widgets"},
	} {
		sha := fmt.Sprintf("head-%d", pr.number)
		if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: pr.number, HeadSHA: sha, HeadRef: pr.head, BaseRef: pr.base, State: "open"}); err != nil {
			t.Fatalf("seed #%d: %v", pr.number, err)
		}
		recordWindowPayload(t, ctx, pool, map[string]any{"kind": "pr", "action": "opened", "number": fmt.Sprint(pr.number),
			"head_sha": sha, "head_ref": pr.head, "base_ref": pr.base, "head_repo": pr.from, "draft": "false"})
	}
	seedWriterApproval(t, ctx, pool, 30, "alice", "head-30")
	if _, err := pool.Exec(ctx, `
		insert into merge_window_repositories (repo, default_branch, base_sha, required_checks, read_at)
		values ('acme/widgets', 'main', 'base', '{}', now())`); err != nil {
		t.Fatal(err)
	}
	read, err := ReadWindow(ctx, pool, "acme/widgets")
	if err != nil {
		t.Fatal(err)
	}
	var numbers []string
	for _, p := range read.PullRequests {
		numbers = append(numbers, fmt.Sprint(p.Head.Number))
	}
	if got := strings.Join(numbers, " "); got != "20 30" {
		t.Fatalf("ReadWindow answered #%s, want #20 and #30: #30's layer is this repository's #20, not fork #10", got)
	}
}

// An older pull_request event must not move the head back, and a push asks for a read of the
// queue only of a row that waits for one: GitHub takes a pushed pull request out of the queue, so
// a push to a row neither queued nor waiting changes nothing the window holds of the queue. Queue
// webhooks are hints: in whatever order and with whatever updated_at GitHub delivers them, or with
// none, a queue move never sets queued, and each takes the next queue request, which a read of
// the queue answers.
func TestALatePullRequestEventDoesNotMoveTheFactsBack(t *testing.T) {
	t.Parallel()
	const early, middle, late = "2026-01-01T00:00:00Z", "2026-01-01T00:02:00Z", "2026-01-01T00:05:00Z"
	for _, row := range []struct {
		name   string
		events []map[string]any
		want   string
	}{
		{"a push to h2, then the push to h1 delivered late",
			[]map[string]any{{"action": "synchronize", "head_sha": "h2", "updated_at": late}, {"action": "synchronize", "head_sha": "h1", "updated_at": early}},
			"head=h2 queued=false request=<nil>"},
		{"an enqueue, then a push while the queue read is due",
			[]map[string]any{{"action": "enqueued", "head_sha": "h1", "updated_at": early}, {"action": "synchronize", "head_sha": "h2", "updated_at": late}},
			"head=h2 queued=false request=2"},
		{"queue moves never set queued, in any order and at any time",
			[]map[string]any{
				{"action": "enqueued", "head_sha": "h1", "updated_at": late}, {"action": "dequeued", "head_sha": "h1", "updated_at": early},
				{"action": "dequeued", "head_sha": "h1", "updated_at": late}, {"action": "enqueued", "head_sha": "h1", "updated_at": early},
				{"action": "dequeued", "head_sha": "h1", "updated_at": early}, {"action": "dequeued", "head_sha": "h1"},
				{"action": "labeled", "head_sha": "h1", "updated_at": late}, {"action": "dequeued", "head_sha": "h1", "updated_at": middle},
				{"action": "enqueued", "head_sha": "h1", "updated_at": middle},
			},
			"head=h1 queued=false request=8"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			pool, ctx := deliveryTestPool(t)
			for _, event := range row.events {
				event["kind"], event["number"], event["base_ref"] = "pr", "7", "main"
				recordWindowPayload(t, ctx, pool, event)
			}
			var got string
			if err := pool.QueryRow(ctx, `
				select 'head=' || head_sha || ' queued=' || queued::text || ' request=' || coalesce(queue_request::text, '<nil>')
				from pull_request_window_facts where repo = 'acme/widgets' and number = 7`).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != row.want {
				t.Fatalf("#7's facts = %s, want %s", got, row.want)
			}
		})
	}
}

// A pull_request event that is too old to apply leaves its row as it found it, its updated_at
// included: the reconcile writes nothing over a row an event touched after its read began, so a
// touch by an event that wrote nothing would keep the pass in flight from repairing the row.
func TestARefusedPullRequestEventLeavesTheRowUntouched(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	recordWindowPayload(t, ctx, pool, map[string]any{"kind": "pr", "action": "labeled", "number": "7", "head_sha": "h2", "base_ref": "main", "updated_at": "2026-01-01T00:05:00Z"})
	var before time.Time
	if err := pool.QueryRow(ctx, `select updated_at from pull_request_window_facts where repo = 'acme/widgets' and number = 7`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	wrote, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"},
		`{"kind":"pr","action":"labeled","repo":"acme/widgets","number":"7","head_sha":"h1","base_ref":"main","updated_at":"2026-01-01T00:00:00Z"}`)
	if err != nil || wrote {
		t.Fatalf("a pull_request event older than the one applied: wrote %t, %v; want nothing written", wrote, err)
	}
	var after time.Time
	var head string
	if err := pool.QueryRow(ctx, `select updated_at, head_sha from pull_request_window_facts where repo = 'acme/widgets' and number = 7`).Scan(&after, &head); err != nil {
		t.Fatal(err)
	}
	if !after.Equal(before) || head != "h2" {
		t.Fatalf("after a refused event: updated_at %v (was %v), head %s; want the row as it was, at h2", after, before, head)
	}
}

// A pull_request event that waits for its row's lock is judged by the row as it is once the lock
// is granted: a reconcile write that commits a newer read while the event waits makes the event
// too old to apply. Another transaction locks #7's row first, the event's update then waits on it,
// and the other transaction writes a read at h2 of a newer time and commits; the event, of h1 at an
// older time, must leave the row at h2.
func TestAPullRequestEventIsFencedByTheRowItLocks(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	recordWindowPayload(t, ctx, pool, map[string]any{"kind": "pr", "action": "opened", "number": "7", "head_sha": "h0", "base_ref": "main", "updated_at": "2026-01-01T00:00:00Z"})
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOnItsOwnContext(ctx, holder)
	if _, err := holder.Exec(ctx, `select 1 from pull_request_window_facts where repo = 'acme/widgets' and number = 7 for update`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"},
			`{"kind":"pr","action":"labeled","repo":"acme/widgets","number":"7","head_sha":"h1","base_ref":"main","updated_at":"2026-01-01T00:02:00Z"}`)
		done <- err
	}()
	testwait.Eventually(t, "the event's update waits for the row's lock", func() bool {
		var waiting int
		err := pool.QueryRow(ctx, `
			select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.Waiting+` and query like '%update pull_request_window_facts f%'`).Scan(&waiting)
		return err == nil && waiting == 1
	})
	if _, err := holder.Exec(ctx, `
		update pull_request_window_facts set head_sha = 'h2', event_at = '2026-01-01T00:05:00Z', updated_at = now()
		where repo = 'acme/widgets' and number = 7`); err != nil {
		t.Fatal(err)
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := testwait.Receive(t, "the event's write", done); err != nil {
		t.Fatal(err)
	}
	var head string
	if err := pool.QueryRow(ctx, `select head_sha from pull_request_window_facts where repo = 'acme/widgets' and number = 7`).Scan(&head); err != nil {
		t.Fatal(err)
	}
	if head != "h2" {
		t.Fatalf("head after an older event that waited for a newer read = %s, want h2", head)
	}
}

// Only a settlement at the row's head clears its checks from unread: a late settlement of an
// older head says nothing of the head's own checks, which stay unread until their own record or
// settlement comes.
func TestALateSettlementLeavesTheHeadsChecksUnread(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedApprovedSeven(t, ctx, pool, "h2")
	recordWindowPayload(t, ctx, pool, map[string]any{"kind": "checks", "number": "7", "sha": "h1", "failed": map[string]any{"checks": []string{"ci-ok"}}})
	if got, want := windowCurrentChecks(t, ctx, pool), "checks= failed=[] unread=true"; got != want {
		t.Fatalf("after a late settlement of h1, #7 reads %s, want %s", got, want)
	}
	recordWindowPayload(t, ctx, pool, map[string]any{"kind": "checks", "number": "7", "sha": "h2"})
	if got, want := windowCurrentChecks(t, ctx, pool), "checks=h2 failed=[] unread=false"; got != want {
		t.Fatalf("after the settlement of h2, #7 reads %s, want %s", got, want)
	}
}

// recordWindowSettlement records a checks settlement of #7 of acme/widgets, as the listener
// publishes one (cistore.Summary), failing the test on an error.
func recordWindowSettlement(t *testing.T, ctx context.Context, pool *store.Pool, s cistore.Summary) {
	t.Helper()
	s.Kind, s.Repo, s.Number = "checks", "acme/widgets", "7"
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"}, string(raw)); err != nil {
		t.Fatalf("record the settlement %s: %v", raw, err)
	}
}

// windowSettlement is a settlement of sha at generation: each run named with its id and what it
// concluded (failure, cancelled or success), in the groups the listener puts it in, and statuses.
func windowSettlement(sha string, generation uint64, runs []windowSettledRun, statuses ...cistore.StatusRef) cistore.Summary {
	s := cistore.Summary{SHA: sha, Generation: generation, Snapshot: fmt.Sprintf("%s-%d-%v-%v", sha, generation, runs, statuses), Statuses: statuses,
		Failed: cistore.StatusGroup{Checks: []string{}}, Cancelled: cistore.StatusGroup{Checks: []string{}}, Passed: cistore.StatusGroup{Checks: []string{}}}
	for _, run := range runs {
		s.CheckRuns = append(s.CheckRuns, cistore.CheckRunRef{Name: run.name, ID: run.id, Conclusion: run.conclusion})
		group := &s.Passed
		switch run.conclusion {
		case "failure":
			group = &s.Failed
		case "cancelled":
			group = &s.Cancelled
		}
		group.Checks, group.Count = append(group.Checks, run.name), group.Count+1
	}
	return s
}

type windowSettledRun struct {
	name       string
	id         uint64
	conclusion string
}

// windowCurrentChecks is #7 as ReadWindow answers it: the head its checks fact is at, the failed
// checks there, and whether checks is unread.
func windowCurrentChecks(t *testing.T, ctx context.Context, pool *store.Pool) string {
	t.Helper()
	read, err := ReadWindow(ctx, pool, "acme/widgets")
	if err != nil {
		t.Fatalf("ReadWindow: %v", err)
	}
	for _, p := range read.PullRequests {
		if p.Head.Number == 7 && p.Facts != nil {
			return fmt.Sprintf("checks=%s failed=%v unread=%t", p.Facts.ChecksHead, p.Facts.FailedChecks, slices.Contains(p.Facts.Unread, mergewindow.UnreadChecks))
		}
	}
	t.Fatalf("ReadWindow answered no facts of #7: %+v", read.PullRequests)
	return ""
}

// seedApprovedSeven writes #7's head row at head and alice's approval of it as a writers-only read
// of GitHub answers one, so ReadWindow answers #7.
func seedApprovedSeven(t *testing.T, ctx context.Context, pool *store.Pool, head string) {
	t.Helper()
	if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: 7, HeadSHA: head, HeadRef: "feature", BaseRef: "main", State: "open"}); err != nil {
		t.Fatal(err)
	}
	recordWindowPayload(t, ctx, pool, map[string]any{"kind": "pr", "action": "synchronize", "number": "7", "head_sha": head, "base_ref": "main", "draft": "false"})
	seedWriterApproval(t, ctx, pool, 7, "alice", head)
}

// seedWriterApproval writes reviewer's approval of acme/widgets#number at commit as the
// reconcile's writers-only read of GitHub writes one (WindowReconcile.writePull): with write
// access, so it counts.
func seedWriterApproval(t *testing.T, ctx context.Context, pool *store.Pool, number int, reviewer, commit string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOnItsOwnContext(ctx, tx)
	if err := writeWindowReview(ctx, tx, PullRequestReview{Repo: "acme/widgets", Number: number, Reviewer: reviewer, ReviewID: int64(number),
		State: "APPROVED", CommitSHA: commit, SubmittedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}, true); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// readWindowQueryer is a refs.Queryer over another that calls between before its second Query:
// ReadWindow's read of the reviews, after its read of the head rows (readWindowPullRequests).
type readWindowQueryer struct {
	refs.Queryer
	queries int
	between func()
}

func (q *readWindowQueryer) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if q.queries++; q.queries == 2 {
		q.between()
	}
	return q.Queryer.Query(ctx, sql, args...)
}

// ReadWindow reads the open head rows and their reviews in two statements. The test reads
// through a pool, outside the production callers' REPEATABLE READ transaction, so each
// statement has a snapshot of its own. #8, whose approval Dispatch kept while it was closed,
// reopens between them, so its review is in the second read and its head row is not in the
// first: the review is left out with #8, never filed under another pull request. Beside #7 open
// in the first read, #7 reads its own approval alone; with no pull request open in the first
// read, the read answers none rather than failing.
func TestReadWindowFilesEachReviewUnderItsOwnPullRequest(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name  string
		seven bool // whether #7 is open in the first read
		want  string
	}{
		{"beside an open pull request", true, "#7 alice"},
		{"with no pull request open in the first read", false, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			pool, ctx := deliveryTestPool(t)
			if row.seven {
				seedApprovedSeven(t, ctx, pool, "head-7")
			}
			if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: 8, HeadSHA: "head-8", HeadRef: "branch-8", BaseRef: "main", State: "closed"}); err != nil {
				t.Fatal(err)
			}
			seedWriterApproval(t, ctx, pool, 8, "bob", "head-8")
			q := &readWindowQueryer{Queryer: pool, between: func() {
				if _, err := pool.Exec(ctx, `update pull_request_heads set state = 'open' where repo = 'acme/widgets' and number = 8`); err != nil {
					t.Error(err)
				}
			}}
			read, err := ReadWindow(ctx, q, "acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, p := range read.PullRequests {
				for _, review := range p.Reviews {
					got = append(got, fmt.Sprintf("#%d %s", p.Head.Number, review.Reviewer))
				}
			}
			if strings.Join(got, ", ") != row.want {
				t.Fatalf("ReadWindow's reviews with #8 reopened between its two reads = %q, want %q", got, row.want)
			}
			if q.queries < 2 {
				t.Fatalf("ReadWindow made %d queries, so #8 never reopened between the head rows and the reviews", q.queries)
			}
		})
	}
}

// ReadWindow reads the head rows and the reviews in two statements. The test reads through a
// pool, outside the production callers' REPEATABLE READ transaction, so each statement has a
// snapshot of its own. Before the hook, #7 has either alice's confirmed approval and a facts
// row, or neither. Between the statements, a review event records her later approval, which
// proves no write access. The head-row statement reads no reviews and can miss the facts row the
// event writes. The review statement classifies the approval from its own snapshot. ReadWindow
// answers #7 with her approval counted or with its reviews unread, never with neither, which
// would leave #7 out of the window. Each row first checks the stored state before the hook and
// that the replacement came between the two statements.
// Negative control: a ReadWindow that marks an unconfirmed approval in the head rows' statement
// alone, and leaves it out of the reviews' statement, answers no #7.
func TestReadWindowKeepsAnApprovalReplacedBetweenItsReads(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name   string
		facts  bool   // whether #7 has a facts row and alice's counted approval before the hook
		before string // #7's stored review rows before the hook
	}{
		{"over an approval a writers-only read returned", true, "review alice 7 APPROVED head-7 writer"},
		{"with no facts row in the first read", false, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			pool, ctx := deliveryTestPool(t)
			if row.facts {
				seedApprovedSeven(t, ctx, pool, "head-7")
			} else if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: 7, HeadSHA: "head-7", HeadRef: "feature", BaseRef: "main", State: "open"}); err != nil {
				t.Fatal(err)
			}
			var factsBefore bool
			var reviewsBefore, reviewsAfter string
			q := &readWindowQueryer{Queryer: pool, between: func() {
				factsBefore = strings.Contains(windowRows(t, ctx, pool), "facts head=")
				reviewsBefore = windowReviewRows(t, ctx, pool)
				recordWindowPayload(t, ctx, pool, map[string]any{"kind": "review", "action": "submitted", "number": "7", "author": "alice", "review_id": "99",
					"state": "approved", "commit_id": "head-7", "head_sha": "head-7", "submitted_at": "2026-01-02T00:00:00Z"})
				reviewsAfter = windowReviewRows(t, ctx, pool)
			}}
			read, err := ReadWindow(ctx, q, "acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			if q.queries < 2 || factsBefore != row.facts || reviewsBefore != row.before || reviewsAfter != "review alice 99 APPROVED head-7" {
				t.Fatalf("the replacement did not come between ReadWindow's reads as planned: %d queries, a stored facts row before the hook %t, reviews %q before and %q after",
					q.queries, factsBefore, reviewsBefore, reviewsAfter)
			}
			i := slices.IndexFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 7 })
			counted := i >= 0 && slices.ContainsFunc(read.PullRequests[i].Reviews, func(r PullRequestReview) bool { return r.Reviewer == "alice" && r.State == "APPROVED" })
			unread := i >= 0 && read.PullRequests[i].Facts != nil && slices.Contains(read.PullRequests[i].Facts.Unread, mergewindow.UnreadReviews)
			if !counted && !unread {
				t.Fatalf("ReadWindow with alice's approval of #7 replaced between its reads answered %+v, want #7 with her approval counted or its reviews unread", read.PullRequests)
			}
		})
	}
}

// The window reads a head's checks as one fact per head, reduced from every settlement of that
// head by the order packages/contracts/README.md gives consumers: each check name by its newest
// run id, the same attempt set by generation, and each status by its created_at. A settlement can
// reach Dispatch before the push that made its head the pull request's, a record recreated after
// its TTL can leave out a check that failed, two settlements can each hold the newer run of a
// different check, and an older settlement can come last; none of them loses a failure or brings
// one back.
func TestWindowUsesCurrentHeadCheckFacts(t *testing.T) {
	t.Parallel()
	ok, failed := "success", "failure"
	for _, row := range []struct {
		name  string
		steps func(t *testing.T, ctx context.Context, pool *store.Pool)
		want  string
	}{
		{"a red settlement before its push", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 1, []windowSettledRun{{"ci-ok", 100, ok}}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h2", 1, []windowSettledRun{{"ci-ok", 200, failed}}))
			seedApprovedSeven(t, ctx, pool, "h2")
		}, "checks=h2 failed=[ci-ok] unread=false"},
		{"a sparse replay that leaves out an earlier failure", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 2, []windowSettledRun{{"ci-ok", 100, failed}, {"lint", 101, ok}}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 3, []windowSettledRun{{"lint", 102, ok}}))
		}, "checks=h1 failed=[ci-ok] unread=false"},
		{"mixed attempts, each name by its newest run", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 3, []windowSettledRun{{"ci-ok", 901, ok}, {"lint", 800, failed}}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 2, []windowSettledRun{{"ci-ok", 900, failed}, {"lint", 801, ok}}))
		}, "checks=h1 failed=[] unread=false"},
		{"an older settlement delivered last", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 3, []windowSettledRun{{"ci-ok", 901, ok}}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 2, []windowSettledRun{{"ci-ok", 900, failed}}))
		}, "checks=h1 failed=[] unread=false"},
		{"a later commit status, then an older one", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 5, []windowSettledRun{{"ci-ok", 100, ok}},
				cistore.StatusRef{Context: "legacy", State: "failure", CreatedAt: "2026-01-01T00:02:00Z"}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 4, []windowSettledRun{{"ci-ok", 100, ok}},
				cistore.StatusRef{Context: "legacy", State: "success", CreatedAt: "2026-01-01T00:01:00Z"}))
		}, "checks=h1 failed=[legacy] unread=false"},
		{"a later status in an otherwise stale settlement", func(t *testing.T, ctx context.Context, pool *store.Pool) {
			seedApprovedSeven(t, ctx, pool, "h1")
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 5, []windowSettledRun{{"ci-ok", 100, failed}},
				cistore.StatusRef{Context: "legacy", State: "failure", CreatedAt: "2026-01-01T00:02:00Z"}))
			recordWindowSettlement(t, ctx, pool, windowSettlement("h1", 4, []windowSettledRun{{"ci-ok", 99, ok}},
				cistore.StatusRef{Context: "legacy", State: "success", CreatedAt: "2026-01-01T00:03:00Z"}))
		}, "checks=h1 failed=[ci-ok] unread=false"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			pool, ctx := deliveryTestPool(t)
			row.steps(t, ctx, pool)
			if got := windowCurrentChecks(t, ctx, pool); got != row.want {
				t.Fatalf("#7's checks = %s, want %s", got, row.want)
			}
		})
	}
}

// windowReviewRows is #7's review rows, one line each.
func windowReviewRows(t *testing.T, ctx context.Context, pool *store.Pool) string {
	t.Helper()
	rows := windowRows(t, ctx, pool)
	var reviews []string
	for line := range strings.SplitSeq(rows, "\n") {
		if strings.HasPrefix(line, "review ") {
			reviews = append(reviews, line)
		}
	}
	return strings.Join(reviews, "\n")
}

// GitHub delivers a review's dismissal and its submission in either order, and Dispatch's
// redelivery sweep can send the submission again an hour later. A dismissal that arrives first
// keeps the review dismissed when its submission comes, so the approval never stands; a newer
// review of the same reviewer stands, and the dismissal of the older one delivered again does not
// dismiss it.
func TestWindowDoesNotRestoreADismissedReview(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	review := func(id, state, action, submitted string) map[string]any {
		return map[string]any{"kind": "review", "action": action, "number": "7", "head_sha": "h1", "author": "alice",
			"review_id": id, "state": state, "commit_id": "h1", "submitted_at": submitted}
	}
	for _, step := range []struct {
		name    string
		payload map[string]any
		want    string
	}{
		{"the dismissal of review 5, before it", review("5", "dismissed", "dismissed", "2026-01-01T00:00:00Z"), "review alice 5 DISMISSED h1"},
		{"review 5's approval", review("5", "approved", "submitted", "2026-01-01T00:00:00Z"), "review alice 5 DISMISSED h1"},
		{"a newer approval, review 6", review("6", "approved", "submitted", "2026-01-01T00:05:00Z"), "review alice 6 APPROVED h1"},
		{"review 5's dismissal again", review("5", "dismissed", "dismissed", "2026-01-01T00:00:00Z"), "review alice 6 APPROVED h1"},
	} {
		recordWindowPayload(t, ctx, pool, step.payload)
		if got := windowReviewRows(t, ctx, pool); got != step.want {
			t.Fatalf("after %s the review rows are %q, want %q", step.name, got, step.want)
		}
	}
}

// The window's tables notify the evaluator only for a statement that changed a row: every
// wake makes the evaluator read the window again, and a refused event or an insert that found
// its row already there changed nothing it reads. Each probe listens on a connection of its own;
// the write that changes a row is the control that the listener hears.
func TestTheWindowNotifiesOnlyWhenARowChanges(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	labeled := func(head, at string) map[string]any {
		return map[string]any{"kind": "pr", "action": "labeled", "number": "7", "head_sha": head, "base_ref": "main", "updated_at": at}
	}
	group := map[string]any{"kind": "merge_group", "action": "checks_requested", "head_sha": "group", "head_ref": "queue", "base_sha": "base"}
	for _, probe := range []struct {
		name    string
		payload map[string]any
		heard   bool
	}{
		{"a pull_request event that applies", labeled("h2", "2026-01-01T00:05:00Z"), true},
		{"an older pull_request event, refused", labeled("h1", "2026-01-01T00:00:00Z"), false},
		{"a merge group's first checks_requested", group, true},
		{"the same checks_requested again", group, false},
	} {
		conn := listenConn(t, ctx, pool, mergewindow.MergeWindowChannel)
		recordWindowPayload(t, ctx, pool, probe.payload)
		wait := 2 * time.Second
		if !probe.heard {
			wait = 500 * time.Millisecond
		}
		if heard := nextNotification(t, ctx, conn, wait) != nil; heard != probe.heard {
			t.Fatalf("%s: notified %t, want %t", probe.name, heard, probe.heard)
		}
	}
}

// Two open pull requests can share a head branch: #10, opened before Dispatch knew where its
// branch lives, and #20, known to be this repository's. #30 is stacked on that branch. ReadWindow
// chooses one layer for the branch, the known one, and says which (SelectedLayer), so a reader that
// walks chains of base branches walks onto #20 and not onto the lower-numbered #10; and each pull
// request's issue link and the time a read of GitHub last decided it come from one read of one
// head row.
func TestWindowSelectsOneInRepositoryLayer(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	if _, err := pool.Exec(ctx, `
		insert into merge_window_repositories (repo, default_branch, base_sha, required_checks, read_at)
		values ('acme/widgets', 'main', 'base', '{}', now())`); err != nil {
		t.Fatal(err)
	}
	checked := map[int]time.Time{10: time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC), 20: time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC), 30: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
	for _, pr := range []struct {
		number           int
		head, base, from string
	}{
		{10, "layer-1", "main", ""},
		{20, "layer-1", "main", "acme/widgets"},
		{30, "layer-2", "layer-1", "acme/widgets"},
	} {
		sha, issue, at := fmt.Sprintf("head-%d", pr.number), seedHeadIssue(t, ctx, pool, pr.number), checked[pr.number]
		if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: pr.number, HeadSHA: sha, HeadRef: pr.head, BaseRef: pr.base,
			State: "open", IssueKey: &issue, AttributionComplete: true, CheckedAt: &at}); err != nil {
			t.Fatalf("seed #%d: %v", pr.number, err)
		}
		recordWindowPayload(t, ctx, pool, map[string]any{"kind": "pr", "action": "opened", "number": fmt.Sprint(pr.number),
			"head_sha": sha, "head_ref": pr.head, "base_ref": pr.base, "head_repo": pr.from, "draft": "false"})
		seedWriterApproval(t, ctx, pool, pr.number, "alice", sha)
	}
	read, err := ReadWindow(ctx, pool, "acme/widgets")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range read.PullRequests {
		issue, at := "<nil>", "<nil>"
		if p.Head.IssueKey != nil {
			issue = *p.Head.IssueKey
		}
		if p.Head.CheckedAt != nil {
			at = p.Head.CheckedAt.UTC().Format(time.RFC3339)
		}
		got = append(got, fmt.Sprintf("#%d %s layer=%t issue=%s checked=%s", p.Head.Number, p.Head.HeadRef, p.SelectedLayer, issue, at))
	}
	want := []string{
		"#10 layer-1 layer=false issue=HEAD-10 checked=2026-11-29T10:00:00Z",
		"#20 layer-1 layer=true issue=HEAD-20 checked=2026-11-29T11:00:00Z",
		"#30 layer-2 layer=true issue=HEAD-30 checked=2026-11-29T12:00:00Z",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ReadWindow answered\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
