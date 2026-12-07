package delivery

// The merge window's facts: what the window reads beside pull_request_heads, recorded from
// GitHub's events here and from the reconcile's reads (window_reconcile.go). Five tables hold
// them, and each carries the statement triggers merge_window_notify, which notify
// mergewindow.MergeWindowChannel for each statement that changes a row. A head's checks are reduced apart,
// by head (window_checks.go).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// MergeWindowRefreshChannel wakes a GitHub read between complete passes. A queue move
// requests queue membership. A submitted approval, or a read an event fenced off (writePull or
// markUnread) while an unconfirmed approval is pending, requests a writers-only review read. An
// issue write that owes the window the read of an open pull request whose link it changed
// (Attributor.QueueLinkedReads) requests that read, at its commit, and a read of those that took as
// many as it may while more were due asks for the next (WindowReconcile.readLinkedHeads). The
// payload names the repository.
// mergewindow.MergeWindowChannel instead wakes the evaluator when stored facts change.
const MergeWindowRefreshChannel = "dispatch_merge_window_refresh"

// PullRequestReview is one reviewer's latest opinion of a pull request (pull_request_reviews):
// APPROVED, CHANGES_REQUESTED or DISMISSED, at the commit it was given on. ReadWindow answers an
// approval only where a writers-only read of GitHub returned it (write_access), the one evidence the
// window takes that its reviewer can write to the repository; while the pull request holds an
// approval no such read has returned, ReadWindow answers its reviews unread (readWindowPullRequests).
type PullRequestReview struct {
	Repo             string
	Number           int
	Reviewer         string
	ReviewID         int64
	State, CommitSHA string
	SubmittedAt      time.Time
}

// WindowFacts is a pull request's facts as ReadWindow answers them, at the head its head row
// holds. HeadSHA is the head the row's draft flag was read at. Queued is the newest read of the
// merge queue's answer, and QueueHead is the head the last queue read found it queued at, ""
// where none did; a queue move no read has answered since, a failed queue read of a queued row, or
// a queued row's QueueHead that differs from the head row's head adds mergewindow.UnreadQueue to
// Unread, so Ready finds no queued basis on it. ChecksHead is the head row's head when a checks
// settlement or a CI record of that head was read, and "" while none was; FailedChecks are every
// failed check name there (window_checks.go), and Unread holds mergewindow.UnreadChecks while the
// last read of that head's CI record failed or found none. The stack is known at a head when
// StackHead and StackBase are that head and its base_ref, and StackNumber nil there means no
// stack. Unread names each fact (mergewindow.UnreadState and the rest) whose last read failed,
// or, in a row an event created, that no event or read has given yet, until a read or an event
// carries it, and holds mergewindow.UnreadReviews while the snapshot ReadWindow read the pull
// request's reviews in holds an approval no writers-only read has returned (readWindowPullRequests);
// it is sorted, each name once. Conflicting is whether the newest read of GitHub that answered
// the pull request's mergeable CONFLICTING or MERGEABLE answered CONFLICTING, at the head row's
// head and base_ref (conflicting_head and conflicting_base_ref, WindowReconcile.writePull): an
// UNKNOWN answer changes nothing, and a conflict at another head or on another base is none.
type WindowFacts struct {
	HeadSHA              string
	Draft                *bool
	Queued               bool
	QueueHead            string
	queueStay            bool // unread place at this head on the repository's queue, with no pending move
	FailedChecks         []string
	ChecksHead           string
	StackHead, StackBase string
	StackNumber          *int
	StackBaseRef         *string
	Unread               []string
	Conflicting          bool
}

// WindowRepository is a repository's row of merge_window_repositories: its default branch and
// that branch's head, the names its rulesets require (status-check contexts and code-scanning
// tools), and when the reconcile's last complete read of it began.
type WindowRepository struct {
	Repo, DefaultBranch, BaseSHA string
	RequiredChecks               []string
	ReadAt                       time.Time
}

// WindowPullRequest is one open pull request as the window reads it: its head row, read whole in
// one row, so its IssueKey, CheckedAt and LinkReadOwed are of one write of it; its facts (nil while
// none is recorded, unless its reviews hold an approval no writers-only read has returned: then
// facts with nothing read but that, its state and its reviews unread); and its reviewers' latest
// opinions, without such an approval. LinkReadOwed is whether an issue link
// changed since the read that decided IssueKey and the read it owes the window has not answered it
// (pull_request_link_reads, Attributor.QueueLinkedReads): IssueKey is
// then the issue of a read the links have overtaken, which the results and the timeline keep and
// the window takes as not read. SelectedLayer is whether it is the one pull request ReadWindow's
// chains step onto for its head branch (windowLayers): a stack layer is its head branch, and of
// several open pull requests with that branch only the chosen one is that layer, so a reader that
// walks chains of base branches walks onto this one alone. cross is whether its head branch is a
// fork's, nil while no event or read has said, which only that choice reads. closedRead is whether
// the window's last read of GitHub answered it closed or merged at the head its facts hold
// (pull_request_window_facts.closed_head), though its head row is open: a close event lost, and a
// read through the App that has not closed the row (WindowReconcile.headRow). Only that choice
// reads it too: no chain steps onto such a pull request.
type WindowPullRequest struct {
	Head          PullRequestHead
	LinkReadOwed  bool
	Facts         *WindowFacts
	Reviews       []PullRequestReview
	SelectedLayer bool
	cross         *bool
	closedRead    bool
}

// WindowRead is ReadWindow's answer: the repository's row (nil before the reconcile's first
// complete read), the pull requests, the heads of the merge groups GitHub has open, and the merge
// queue as the last read of it found it, front first, with when that read began (QueueReadAt, nil
// before the first read recorded one).
type WindowRead struct {
	Repository   *WindowRepository
	PullRequests []WindowPullRequest
	MergeGroups  []string
	Queue        []mergewindow.QueueEntry
	QueueReadAt  *time.Time
}

// unreadEdit is the SQL of a facts row's unread array with the names of the text[] parameter add
// added and those of clear taken out, each name once, sorted: the one form every writer of the
// array uses. Both parameters are windowNames, never null.
func unreadEdit(add, clear string) string {
	return unreadEditOf("unread", add, clear)
}

// unreadEditOf is unreadEdit of the array column names, for a statement where unread alone is
// ambiguous: an upsert's do update, which also sees excluded.unread.
func unreadEditOf(column, add, clear string) string {
	return "array(select distinct u from unnest(" + column + " || " + add + "::text[]) u where not (u = any(" + clear + "::text[])) order by u)"
}

// windowNames is names as a text[] parameter: never nil, since a null array would empty the
// unread array unreadEdit builds.
func windowNames(names ...string) []string {
	return append([]string{}, names...)
}

// RecordWindowEnvelope records one envelope payload's window facts for a repository in repos:
// kinds pr, review, checks, merge_group and push (the default branch). It answers whether it wrote
// a row. Intake.route records the payload it has decoded already (recordWindowFields).
//
// A pr event that applies, and every review the window records, touches the pull request's facts
// row (writeWindowFacts), so its updated_at is the time of the newest event and a reconcile read
// that began before it writes nothing over it (WindowReconcile). A row an event creates has its
// state unread until an event or a read gives its draft flag: a review says nothing of it. A
// checks settlement reduces into its head's checks (window_checks.go), which a newer or older
// read of the same head's CI record reduces into by the same order.
func RecordWindowEnvelope(ctx context.Context, pool *store.Pool, repos []string, payload string) (bool, error) {
	if len(repos) == 0 {
		return false, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &fields); err != nil {
		return false, err
	}
	return recordWindowFields(ctx, pool, repos, flatPayload(fields), fields)
}

// windowEnvelope is one envelope a repository of the window's sent: the repository as the setting
// names it, the payload's string fields, and the payload as decoded.
type windowEnvelope struct {
	repo   string
	p      map[string]string
	fields map[string]json.RawMessage
}

// number is the envelope's pull request number.
func (e windowEnvelope) number() (int, error) {
	number, err := strconv.Atoi(e.p["number"])
	if err != nil || number <= 0 {
		return 0, fmt.Errorf("window %s payload has no pull request number", e.p["kind"])
	}
	return number, nil
}

// recordWindowFields is RecordWindowEnvelope over a payload already decoded: fields, and p, their
// flat string map (flatPayload). A repository outside repos records nothing.
func recordWindowFields(ctx context.Context, pool *store.Pool, repos []string, p map[string]string, fields map[string]json.RawMessage) (bool, error) {
	i := slices.IndexFunc(repos, func(repo string) bool { return strings.EqualFold(repo, p["repo"]) })
	if i < 0 {
		return false, nil
	}
	e := windowEnvelope{repo: repos[i], p: p, fields: fields}
	switch p["kind"] {
	case "pr":
		return recordWindowPullRequestEvent(ctx, pool, e)
	case "review":
		return recordWindowReview(ctx, pool, e)
	case "checks":
		return recordWindowChecks(ctx, pool, e)
	case "merge_group":
		return recordWindowMergeGroup(ctx, pool, e)
	case "push":
		return recordWindowPush(ctx, pool, e)
	}
	return false, nil
}

// writeWindowFacts runs write in one transaction after creating a pull request's facts row at
// head where none is, with its state unread. Stamp the row at the write, not at the start of the
// transaction: a reconcile read can start while the event waits to write. A review always touches
// the row, even when its opinion is older. A pull request event stamps the row itself only when
// it applies. write answers whether it wrote.
func writeWindowFacts(ctx context.Context, pool *store.Pool, repo string, number int, head string, touch bool, write func(pgx.Tx) (bool, error)) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer rollbackOnItsOwnContext(ctx, tx)
	onConflict := "do nothing"
	if touch {
		onConflict = "do update set updated_at = clock_timestamp()"
	}
	if _, err := tx.Exec(ctx, `
		insert into pull_request_window_facts (repo, number, head_sha, unread, updated_at)
		values ($1, $2, $3, $4, clock_timestamp())
		on conflict (repo, number) `+onConflict,
		repo, number, head, windowNames(mergewindow.UnreadState)); err != nil {
		return false, err
	}
	wrote, err := write(tx)
	if err != nil {
		return false, err
	}
	return wrote, tx.Commit(ctx)
}

// recordWindowPullRequestEvent writes a pr envelope's facts: its head, its draft flag (the
// payload's, or the one ready_for_review and converted_to_draft name), whether it comes from a
// fork, and its stack where the listener read one (stack_read; a payload without it is an older
// listener's, which leaves the stack as it was). Each pr envelope carries the head, the draft
// flag, the fork flag and the stack whole, so an envelope older than the newest event or read
// applied (event_at, GitHub's updated_at) writes none of them. Equal times apply, and an envelope
// with no time applies.
//
// A queue move, enqueued or dequeued, says nothing of the queue the window can keep: GitHub leaves
// updated_at as it is when a pull request enters or leaves the queue, so two moves of one pull
// request carry one time, and a late delivery of either would win. It is a reason to read the
// queue instead: it takes the next number of merge_window_queue_requests as the row's
// queue_request, whatever its time, which keeps the row's queue place unread until a read of the
// queue that began after it (WindowReconcile.readQueue), and notifies MergeWindowRefreshChannel,
// which wakes that read. A push (synchronize) is such a move only for a row the window holds as
// queued or waiting for a read of the queue, since GitHub takes a pushed pull request out of the
// queue: a push to any other row leaves what the window holds of the queue as true as it was.
// A current observation of a changed base also requires a new read. The first event carrying
// that base can arrive before the edit event. It cannot preserve the old queue place.
//
// Moves and pushes request a read even when their event is late. Only current base
// observations request a read for a retarget.
//
// An envelope that says the pull request is open, and is newer than the newest event or read
// applied, clears the head a read answered it closed at (closed_head, WindowReconcile.writePull):
// GitHub reopened it after that read. One of the read's own second, or with no time, cannot be
// ordered after the read, and one that says closed or no state (an older listener's) says nothing
// of a reopen, so each of those keeps closed_head, and the pull request stays out of every chain
// (windowLayers) until a read or a later event says it is open.
func recordWindowPullRequestEvent(ctx context.Context, pool *store.Pool, e windowEnvelope) (bool, error) {
	number, err := e.number()
	if err != nil {
		return false, err
	}
	var draft, cross *bool
	if value, err := strconv.ParseBool(e.p["draft"]); err == nil {
		draft = &value
	}
	action := e.p["action"]
	switch action {
	case "ready_for_review":
		draft = new(false)
	case "converted_to_draft":
		draft = new(true)
	}
	move, push := action == "enqueued" || action == "dequeued", action == "synchronize"
	base := e.p["base_ref"]
	eventAt := envelopeTime(e.p["updated_at"])
	if headRepo := e.p["head_repo"]; headRepo != "" {
		cross = new(!headInOwnRepository(e.p["repo"], headRepo))
	}
	stackRead := e.p["stack_read"] == "true"
	canObserveBase := base != "" && (stackRead || action == "edited")
	var stack *int
	var trunk *string
	if value, err := strconv.Atoi(e.p["stack_number"]); err == nil && value > 0 {
		stack, trunk = &value, new(e.p["stack_base_ref"])
	}
	clear := windowNames()
	if draft != nil {
		clear = append(clear, mergewindow.UnreadState)
	}
	if stackRead {
		clear = append(clear, mergewindow.UnreadStack)
	}
	head := e.p["head_sha"]
	return writeWindowFacts(ctx, pool, e.repo, number, head, false, func(tx pgx.Tx) (bool, error) {
		requested := false
		if move || push || canObserveBase {
			tag, err := tx.Exec(ctx, `
				update pull_request_window_facts set queue_request = nextval('merge_window_queue_requests')
				where repo = $1 and number = $2 and
					($3 or ((queued or queue_request is not null) and
						($4 or ($5 and stack_base <> '' and stack_base <> $6 and
							($7::timestamptz is null or event_at is null or $7 >= event_at)))))`,
				e.repo, number, move, push, canObserveBase, base, eventAt)
			if err != nil {
				return false, err
			}
			if requested = tag.RowsAffected() > 0; requested {
				if _, err := tx.Exec(ctx, `select pg_notify($1, $2)`, MergeWindowRefreshChannel, e.repo); err != nil {
					return false, err
				}
			}
		}
		// The fence reads the columns of the row the update locks, or the queue request above
		// locked already, never a separate read of the table: a reconcile write that commits while
		// this transaction waits for the row's lock is then what it compares with, since Postgres
		// evaluates the update again on the row's newest version once the lock is granted, where a
		// subquery's row would stay as the statement first read it.
		tag, err := tx.Exec(ctx, `
			update pull_request_window_facts f
			set head_sha = case when $3 <> '' then $3 else f.head_sha end,
				draft = coalesce($4, f.draft),
				cross_repository = coalesce($5, f.cross_repository),
				stack_head = case when $6 then $3 else f.stack_head end,
				stack_base = case when $6 then $7 else f.stack_base end,
				stack_number = case when $6 then $8 else f.stack_number end,
				stack_base_ref = case when $6 then $9 else f.stack_base_ref end,
				event_at = greatest(f.event_at, $10),
				closed_head = case when $12 and $10::timestamptz is not null and (f.event_at is null or $10 > f.event_at)
					then null else f.closed_head end,
				updated_at = clock_timestamp(),
				unread = `+unreadEditOf("f.unread", "'{}'", "$11")+`
			where f.repo = $1 and f.number = $2 and ($10::timestamptz is null or f.event_at is null or $10 >= f.event_at)`,
			e.repo, number, head, draft, cross, stackRead, base, stack, trunk, eventAt, clear, e.p["state"] == "open")
		if err != nil {
			return false, err
		}
		return requested || tag.RowsAffected() > 0, nil
	})
}

// recordWindowReview keeps a review a reviewer submitted, approving or asking for changes, and a
// dismissal of one. A review that names no author is no opinion: GitHub names none for an
// account deleted since it reviewed.
//
// The opinion is kept with no write access, so an approval the event carries counts only once a
// writers-only read of the pull request returns it: GitHub counts an approval only from an account
// that can write to the repository, a public repository takes an approving review from any
// account, and a review event proves no write access. For such an approval the event notifies
// MergeWindowRefreshChannel, which wakes that read (WindowReconcile.Refresh). A request for changes
// and a dismissal can only take an approval away, so they stand as the event delivers them. No
// event clears the pull request's reviews from unread: one reviewer's opinion says nothing of the
// others' a failed read left out.
func recordWindowReview(ctx context.Context, pool *store.Pool, e windowEnvelope) (bool, error) {
	number, err := e.number()
	if err != nil {
		return false, err
	}
	action, state := e.p["action"], strings.ToUpper(e.p["state"])
	if action != "dismissed" && (action != "submitted" || (state != "APPROVED" && state != "CHANGES_REQUESTED") || e.p["author"] == "") {
		return false, nil
	}
	id, err := strconv.ParseInt(e.p["review_id"], 10, 64)
	if err != nil || id <= 0 {
		return false, errors.New("window review has no review id")
	}
	submitted, parseErr := time.Parse(time.RFC3339Nano, e.p["submitted_at"])
	if parseErr != nil && action != "dismissed" {
		return false, fmt.Errorf("window review submitted_at: %w", parseErr)
	}
	keyed := e.p["author"] != "" && parseErr == nil
	return writeWindowFacts(ctx, pool, e.repo, number, e.p["head_sha"], true, func(tx pgx.Tx) (bool, error) {
		switch {
		case action == "dismissed" && !keyed:
			// A dismissal that names no author or time keys no reviewer's row: it dismisses the
			// review it names where a row holds it, and nothing else.
			if _, err := tx.Exec(ctx, `
				update pull_request_reviews set state = 'DISMISSED'
				where repo = $1 and number = $2 and review_id = $3`, e.repo, number, id); err != nil {
				return false, err
			}
		case action == "dismissed":
			// The dismissal is the reviewer's opinion of the review it names, at that review's time,
			// so a submission of the same review delivered after it is no later opinion and leaves it
			// dismissed (writeWindowReview), and a dismissal of an older review is refused.
			state = "DISMISSED"
			fallthrough
		default:
			if err := writeWindowReview(ctx, tx, PullRequestReview{Repo: e.repo, Number: number, Reviewer: e.p["author"],
				ReviewID: id, State: state, CommitSHA: e.p["commit_id"], SubmittedAt: submitted}, false); err != nil {
				return false, err
			}
		}
		if action == "submitted" && state == "APPROVED" {
			if _, err := tx.Exec(ctx, `select pg_notify($1, $2)`, MergeWindowRefreshChannel, e.repo); err != nil {
				return false, err
			}
		}
		return true, nil
	})
}

// recordWindowChecks reduces a checks settlement into the checks of the head it settled
// (recordWindowObservation), whether or not that head is the pull request's head yet: a head's
// checks can settle before the push that makes it the head reaches Dispatch, and after its
// successor's.
func recordWindowChecks(ctx context.Context, pool *store.Pool, e windowEnvelope) (bool, error) {
	number, err := e.number()
	if err != nil {
		return false, err
	}
	settlement, err := decodeWindowSettlement(e.fields)
	if err != nil {
		return false, err
	}
	return recordWindowObservation(ctx, pool, e.repo, number, e.p["sha"], settlement)
}

// decodeWindowSettlement is the part of a checks settlement's payload its order and its failed
// checks read: its check runs, generation and snapshot, its failed and cancelled groups as the
// listener classified them, and its statuses.
func decodeWindowSettlement(fields map[string]json.RawMessage) (cistore.Summary, error) {
	var s cistore.Summary
	for name, into := range map[string]any{"check_runs": &s.CheckRuns, "generation": &s.Generation, "snapshot": &s.Snapshot,
		"failed": &s.Failed, "cancelled": &s.Cancelled, "statuses": &s.Statuses} {
		if raw, ok := fields[name]; ok {
			if err := json.Unmarshal(raw, into); err != nil {
				return cistore.Summary{}, fmt.Errorf("window checks settlement's %s: %w", name, err)
			}
		}
	}
	return s, nil
}

// recordWindowMergeGroup records a merge group GitHub asked checks of, and marks one GitHub
// destroyed. The destroyed row stays for as long as Dispatch's webhook redelivery can bring the
// group's checks_requested back (WindowReconcile.readQueue deletes it after that), so a queue read
// older than the event finds the group there and does not record it open again, and checks asked
// again of a destroyed group do not reopen it.
func recordWindowMergeGroup(ctx context.Context, pool *store.Pool, e windowEnvelope) (bool, error) {
	head := e.p["head_sha"]
	if head == "" {
		return false, nil
	}
	var statement string
	switch e.p["action"] {
	case "checks_requested":
		statement = `
			insert into merge_window_merge_groups (repo, head_sha, head_ref, base_sha) values ($1, $2, $3, $4)
			on conflict (repo, head_sha) do nothing`
	case "destroyed":
		statement = `
			insert into merge_window_merge_groups (repo, head_sha, head_ref, base_sha, destroyed_at) values ($1, $2, $3, $4, now())
			on conflict (repo, head_sha) do update
			set destroyed_at = coalesce(merge_window_merge_groups.destroyed_at, excluded.destroyed_at)`
	default:
		return false, nil
	}
	tag, err := pool.Exec(ctx, statement, e.repo, head, e.p["head_ref"], e.p["base_sha"])
	return tag.RowsAffected() > 0, err
}

// recordWindowPush moves the default branch's recorded head only from the head the push extends
// (its before): a push GitHub delivers late, or delivers again, never moves the base back, and
// the reconcile settles any base no push extends.
func recordWindowPush(ctx context.Context, pool *store.Pool, e windowEnvelope) (bool, error) {
	tag, err := pool.Exec(ctx, `
		update merge_window_repositories set base_sha = $3
		where repo = $1 and 'refs/heads/' || default_branch = $2 and base_sha = $4 and $4 <> ''`,
		e.repo, e.p["ref"], e.p["after"], e.p["before"])
	return tag.RowsAffected() > 0, err
}

// writeWindowReview stores a reviewer's opinion unless the row already holds a later one, by
// submission time, then review id, then a dismissal above the review it dismisses: GitHub may
// deliver two reviews, or a review and its dismissal, in either order. Both writers store through
// it, so one reviewer is one row whichever wrote it (windowReviewer). writeAccess is whether a
// writers-only read of GitHub returned the opinion, stored with the opinion it keeps: a later
// opinion an event delivers has none until such a read returns it, and the same opinion delivered
// again leaves the row a read answered as it was.
func writeWindowReview(ctx context.Context, tx pgx.Tx, r PullRequestReview, writeAccess bool) error {
	_, err := tx.Exec(ctx, `
		insert into pull_request_reviews (repo, number, reviewer, review_id, state, commit_sha, submitted_at, write_access)
		values ($1, $2, $3, $4, $5, $6, $7, $8)
		on conflict (repo, number, reviewer) do update
		set review_id = excluded.review_id, state = excluded.state, commit_sha = excluded.commit_sha, submitted_at = excluded.submitted_at,
			write_access = excluded.write_access
		where (excluded.submitted_at, excluded.review_id, excluded.state = 'DISMISSED')
			> (pull_request_reviews.submitted_at, pull_request_reviews.review_id, pull_request_reviews.state = 'DISMISSED')`,
		r.Repo, r.Number, windowReviewer(r.Reviewer), r.ReviewID, r.State, r.CommitSHA, r.SubmittedAt, writeAccess)
	return err
}

// windowReviewer is the one spelling a reviewer is keyed by: GraphQL's. GitHub's webhooks and
// REST name a GitHub App's account `name[bot]`, and GraphQL's Bot.login names the same account
// `name`, so the intake's review and the reconcile's read of it would otherwise be two rows, and a
// bot's later opinion would stand beside its earlier one. GraphQL already answers a person named
// `name` and the App `name[bot]` alike, so this joins no two reviewers the list kept apart.
func windowReviewer(login string) string {
	return strings.TrimSuffix(login, "[bot]")
}

// ReadWindow answers every open pull_request_heads row of repo whose base_ref is the default
// branch, whose facts' stack_base_ref is, or whose stack is not known at its head and base, and
// that has an approval a writers-only read returned (pull_request_reviews.write_access), is queued,
// has its reviews unread, an approval no writers-only read has returned among the reasons, or has
// a queue place no read has answered (windowSubject);
// and every open row a chain from one of those reaches by head_ref, up to the default branch. A
// chain steps onto one pull request for each head branch, the one windowLayers chooses, which each
// answer marks SelectedLayer: never a fork's, since a fork's branch of the same name is no layer.
// Before the reconcile's first complete read the default branch is unknown: every approved,
// queued, reviews-unread or queue-unread row is then a subject, and no chain is walked. Each pull
// request's facts are those of its current head (readWindowPullRequests). Beside them it answers
// the open merge groups and the merge queue the last queue read recorded (merge_window_queues). It
// closes each cursor before asking for the next, so it works on a transaction too.
func ReadWindow(ctx context.Context, q refs.Queryer, repo string) (WindowRead, error) {
	var read WindowRead
	var repository WindowRepository
	err := q.QueryRow(ctx, `
		select repo, default_branch, base_sha, required_checks, read_at
		from merge_window_repositories where repo = $1`, repo).
		Scan(&repository.Repo, &repository.DefaultBranch, &repository.BaseSHA, &repository.RequiredChecks, &repository.ReadAt)
	switch {
	case err == nil:
		read.Repository = &repository
	case !errors.Is(err, pgx.ErrNoRows):
		return read, err
	}
	all, err := readWindowPullRequests(ctx, q, repo)
	if err != nil {
		return read, err
	}
	byHeadRef := windowLayers(all)
	selected := make([]bool, len(all))
	for i, p := range all {
		if !windowSubject(p, read.Repository) {
			continue
		}
		for layer := i; !selected[layer]; {
			selected[layer] = true
			base := all[layer].Head.BaseRef
			if read.Repository == nil || base == read.Repository.DefaultBranch {
				break
			}
			below, ok := byHeadRef[base]
			if !ok {
				break
			}
			layer = below
		}
	}
	for i, p := range all {
		if selected[i] {
			layer, found := byHeadRef[p.Head.HeadRef]
			p.SelectedLayer = found && layer == i
			read.PullRequests = append(read.PullRequests, p)
		}
	}
	rows, err := q.Query(ctx, `
		select head_sha from merge_window_merge_groups
		where repo = $1 and destroyed_at is null order by head_sha`, repo)
	if err != nil {
		return read, err
	}
	if read.MergeGroups, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return read, err
	}
	var queueReadAt time.Time
	var entries []windowQueueEntry
	switch err := q.QueryRow(ctx, `select read_at, entries from merge_window_queues where repo = $1`, repo).Scan(&queueReadAt, &entries); {
	case errors.Is(err, pgx.ErrNoRows):
		return read, nil
	case err != nil:
		return read, err
	}
	read.QueueReadAt = &queueReadAt
	for _, e := range entries {
		read.Queue = append(read.Queue, mergewindow.QueueEntry{Number: e.Number, Position: e.Position, Head: e.Head, Group: e.Group, State: e.State, AgainstHeld: e.AgainstHeld})
	}
	return read, nil
}

// windowLayers indexes the open pull requests a chain can step onto by their head branch, one for
// each branch: never a fork's (cross true), nor one GitHub answered closed or merged though its
// head row is open (closedRead), one whose branch is known to be the repository's own before one
// not yet known (cross nil), and the lowest number first among equals. A chain that would step
// onto a pull request read closed finds no layer there, and is broken: the window judges the pull
// request above it Not judged, as it does once the head row is closed, never landing it through a
// layer that can land nothing.
func windowLayers(all []WindowPullRequest) map[string]int {
	byHeadRef := make(map[string]int, len(all))
	for i, p := range all {
		if p.closedRead || p.cross != nil && *p.cross {
			continue
		}
		if taken, ok := byHeadRef[p.Head.HeadRef]; ok && (all[taken].cross != nil || p.cross == nil) {
			continue
		}
		byHeadRef[p.Head.HeadRef] = i
	}
	return byHeadRef
}

// windowSubject is whether an open pull request is one ReadWindow answers for itself: approved
// at any commit, queued, with its reviews unread, so a pull request whose writers-only read
// failed, or that holds an approval no writers-only read has returned yet, reaches Ready as
// unknown rather than as one no writer approved, or with a queue place no read has answered
// (mergewindow.UnreadQueue on its facts), so the evaluator can ask about a pull request that may
// be in the queue; and landing on the default branch, directly or as its stack's trunk, or with a
// stack not known at its head and base.
func windowSubject(p WindowPullRequest, repository *WindowRepository) bool {
	approved := slices.ContainsFunc(p.Reviews, func(r PullRequestReview) bool { return r.State == "APPROVED" })
	reviewsUnread := p.Facts != nil && slices.Contains(p.Facts.Unread, mergewindow.UnreadReviews)
	queueUnread := p.Facts != nil && slices.Contains(p.Facts.Unread, mergewindow.UnreadQueue)
	if !approved && !reviewsUnread && !queueUnread && (p.Facts == nil || !p.Facts.Queued) {
		return false
	}
	if repository == nil || p.Head.BaseRef == repository.DefaultBranch {
		return true
	}
	known := p.Facts != nil && p.Facts.StackHead == p.Head.HeadSHA && p.Facts.StackBase == p.Head.BaseRef
	return !known || (p.Facts.StackBaseRef != nil && *p.Facts.StackBaseRef == repository.DefaultBranch)
}

// unconfirmedReview is the SQL test that the review row r is an approval no writers-only read has
// returned (pull_request_reviews.write_access): one a review event recorded, a writer's later
// approval over the one a read returned or the approval of an account that cannot write, which
// counts for nothing until a writers-only read returns it. A writers-only read the reconcile writes
// ends it either way, since that write replaces every opinion of the pull request with those the
// read returned (WindowReconcile.writePull): it returns the approval with write access, or leaves
// it out, a non-writer's among them. Until then the pull request's reviews are unread, in what
// ReadWindow answers (readWindowPullRequests) and in the mark a stopped refresh leaves
// (unconfirmedApproval), so the window judges it unknown rather than as one no writer approved.
const unconfirmedReview = `r.state = 'APPROVED' and not r.write_access`

// unconfirmedApproval is the SQL test that the pull request of the facts row f holds an approval
// no writers-only read has returned (unconfirmedReview), which WindowReconcile.markApprovalsUnread
// marks unread.
const unconfirmedApproval = `exists (select from pull_request_reviews r
	where r.repo = f.repo and r.number = f.number and ` + unconfirmedReview + `)`

// readWindowPullRequests is every open head row of repo with its facts and its reviews. The head
// row is read in one row, its issue link (IssueKey) beside when a read of GitHub last decided it
// (CheckedAt) and whether a link's read of it is owed (LinkReadOwed). The facts are its current
// head's: the checks of the head row's head
// (pull_request_window_checks), with that head's checks unread while its last CI read failed or
// found none, the queue place unread while a queue move waits for a read of the queue, and
// GitHub's conflict answer only where it was given at the head row's head and base. The
// reviews leave out every approval no writers-only read returned (pull_request_reviews.write_access),
// which counts for nothing until one does. The head rows and the reviews are two statements. The
// head-row statement reads no reviews. LoadWindowSnapshot and ReadWindowTail run both statements
// in one read-only REPEATABLE READ transaction (windowSnapshotTx), so for those callers both read
// one snapshot. A caller outside such a transaction, a pool as the tests pass, gives each
// statement a snapshot of its own. For that caller, a review of a pull request that opened
// between the statements is left out with that pull request, never filed under another: the next
// read finds both. The review statement classifies approvals in its own snapshot
// (unconfirmedReview). It includes approvals a writers-only read returned and leaves out
// unconfirmed approvals, marking that pull request's reviews unread (mergewindow.UnreadReviews)
// instead. So even for that caller, an event that replaces a confirmed approval between the
// statements cannot leave the pull request with neither a counted approval nor reviews unread.
// The head-row statement can miss the facts row that the event writes. In that case the answer
// supplies facts with only state and reviews unread, never evidence that no writer approved.
func readWindowPullRequests(ctx context.Context, q refs.Queryer, repo string) ([]WindowPullRequest, error) {
	rows, err := q.Query(ctx, `
		select h.repo, h.number, h.head_sha, h.head_ref, h.base_ref, h.state, h.issue_key, h.attribution_source, h.title, h.url,
			h.checked_at, exists (select from pull_request_link_reads l where l.repo = lower(h.repo) and l.number = h.number),
			f.head_sha, f.draft, coalesce(f.queued, false), coalesce(f.queue_head, ''),
			f.queue_request is not null or coalesce(f.queued and f.queue_head <> h.head_sha, false),
			coalesce(f.queued and f.queue_head = h.head_sha and f.queue_request is null
				and $2 = any(f.unread)
				and (h.base_ref = w.default_branch or
					(f.stack_head = h.head_sha and f.stack_base = h.base_ref
						and f.stack_number is not null and f.stack_base_ref = w.default_branch)), false),
			coalesce(f.stack_head, ''), coalesce(f.stack_base, ''), f.stack_number, f.stack_base_ref, f.unread, f.cross_repository,
			coalesce(f.closed_head = f.head_sha, false),
			coalesce(f.conflicting_head = h.head_sha and f.conflicting_base_ref = h.base_ref, false),
			c.head_sha, c.failed_checks, coalesce(c.unread, true)
		from pull_request_heads h
		left join pull_request_window_facts f on f.repo = $1 and f.number = h.number
		left join merge_window_repositories w on w.repo = f.repo
		left join pull_request_window_checks c on c.repo = $1 and c.number = h.number and c.head_sha = h.head_sha
		where lower(h.repo) = lower($1) and h.state = 'open' order by h.number`, repo, mergewindow.UnreadQueue)
	if err != nil {
		return nil, err
	}
	all, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WindowPullRequest, error) {
		var p WindowPullRequest
		var f WindowFacts
		var factsHead, checksHead *string
		var queueWaits, checksUnread bool
		var failed []string
		if err := row.Scan(&p.Head.Repo, &p.Head.Number, &p.Head.HeadSHA, &p.Head.HeadRef, &p.Head.BaseRef, &p.Head.State,
			&p.Head.IssueKey, &p.Head.AttributionSource, &p.Head.Title, &p.Head.URL,
			&p.Head.CheckedAt, &p.LinkReadOwed, &factsHead, &f.Draft, &f.Queued, &f.QueueHead, &queueWaits,
			&f.queueStay,
			&f.StackHead, &f.StackBase, &f.StackNumber, &f.StackBaseRef, &f.Unread, &p.cross, &p.closedRead, &f.Conflicting,
			&checksHead, &failed, &checksUnread); err != nil {
			return p, err
		}
		if factsHead == nil {
			return p, nil
		}
		f.HeadSHA = *factsHead
		if checksHead != nil {
			f.ChecksHead, f.FailedChecks = *checksHead, failed
		}
		if checksUnread {
			f.Unread = append(f.Unread, mergewindow.UnreadChecks)
		}
		if queueWaits {
			f.Unread = append(f.Unread, mergewindow.UnreadQueue)
		}
		slices.Sort(f.Unread)
		f.Unread = slices.Compact(f.Unread)
		p.Facts = &f
		return p, nil
	})
	if err != nil {
		return nil, err
	}
	byNumber := make(map[int]int, len(all))
	for i, p := range all {
		byNumber[p.Head.Number] = i
	}
	rows, err = q.Query(ctx, `
		select r.number, r.reviewer, r.review_id, r.state, r.commit_sha, r.submitted_at, `+unconfirmedReview+`
		from pull_request_reviews r join pull_request_heads h on lower(h.repo) = lower(r.repo) and h.number = r.number
		where r.repo = $1 and h.state = 'open'
		order by r.number, r.reviewer`, repo)
	if err != nil {
		return nil, err
	}
	r := PullRequestReview{Repo: repo}
	var unconfirmed bool
	if _, err := pgx.ForEachRow(rows, []any{&r.Number, &r.Reviewer, &r.ReviewID, &r.State, &r.CommitSHA, &r.SubmittedAt, &unconfirmed}, func() error {
		i, ok := byNumber[r.Number]
		switch {
		case !ok:
			// A pull request the head rows' statement did not read: left out with it.
		case !unconfirmed:
			all[i].Reviews = append(all[i].Reviews, r)
		default:
			p := &all[i]
			if p.Facts == nil {
				p.Facts = &WindowFacts{Unread: []string{mergewindow.UnreadState}}
			}
			if k, found := slices.BinarySearch(p.Facts.Unread, mergewindow.UnreadReviews); !found {
				p.Facts.Unread = slices.Insert(p.Facts.Unread, k, mergewindow.UnreadReviews)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return all, nil
}
