package cireconcile

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
)

// unreadHead is one open pull request's head the pass takes up, as pull_request_heads stores it:
// the repository under the row's name, the pull request's number, the head commit, and whether a
// pass stamped the row at that commit (stamped), which only the read beside the older listener
// takes up (openHeadsQuery). The row's name is canonical but lower-cased where a rename pair maps
// it, while every CI record is keyed by the name GitHub gives the repository, in GitHub's case
// (cistore.Key does not lower-case); so the pass keys records by GitHub's name, which a head's
// read answers (githubName).
type unreadHead struct {
	repo    string
	number  int
	sha     string
	stamped bool
}

// headsQuerySelect and headsQueryOrder are the parts of the two reads of the heads a pass takes
// up, which differ only in whether a stamped head is among them.
//
// unreadHeadsQuery reads the open heads no pass has taken up since an event moved them: a row
// whose ci_read_sha is not its head_sha. Every write of a row's head -- the `pull_request` event's,
// the delivery reconcile's read, a read-through -- moves head_sha and leaves ci_read_sha where it
// was, so a new head commit is unread with no writer having to say so, and a write that does not
// move the head leaves a head the pass took up as it is. The partial index of migration
// 20261130021129, pull_request_heads_ci_unread, holds exactly the rows its where clause reads, so
// the read never touches a head a pass has taken up, nor a closed or merged pull request.
// openHeadsQuery reads every open head, stamped or not, as the pass that listed every open pull
// request read every open head at each pass; it reads the open rows through the partial index
// pull_request_heads_open_stale, and its order sorts them rather than reading them in an index's
// order.
//
// In both, a head is taken up only once its event is $1 seconds old (UnreadGrace), so its own
// check runs' webhooks have reached the listener first. The heads the pass waits on (waits.go),
// named by the arrays $3, $4 and $5, are left out, so a head waiting holds no place of the $2 a
// pass takes up. Beside a listener that writes no mark (besideMarks, $10) the heads the pass read
// before that are due again are named, each with when it read it, by the arrays $6, $7, $8 and
// $9, and come after every head the pass has not read, the one read longest ago first, so a round
// of passes reaches each head before it reads one again; and of the heads the pass has not read,
// the newest event comes first, so a head just pushed is read at the next pass. Beside a listener
// that marks records those arrays are empty, every read_at is null, $10 is false, and the order is
// the oldest event first.
const (
	headsQuerySelect = `
	select h.repo, h.number, h.head_sha, h.ci_read_sha is not distinct from h.head_sha from pull_request_heads h
	left join unnest($6::text[], $7::bigint[], $8::text[], $9::timestamptz[]) as r(repo, number, sha, read_at)
	  on r.repo = h.repo and r.number = h.number and r.sha = h.head_sha
	where h.state = 'open' and h.head_sha <> ''`
	headsQueryOrder = `
	  and (h.event_at is null or h.event_at <= now() - make_interval(secs => $1))
	  and not exists (
		select 1 from unnest($3::text[], $4::bigint[], $5::text[]) as w(repo, number, sha)
		where w.repo = h.repo and w.number = h.number and w.sha = h.head_sha)
	order by r.read_at nulls first, case when $10::boolean then h.event_at end desc nulls last,
	  h.event_at nulls first, h.repo, h.number
	limit $2`
	unreadHeadsQuery = headsQuerySelect + ` and h.ci_read_sha is distinct from h.head_sha` + headsQueryOrder
	openHeadsQuery   = headsQuerySelect + headsQueryOrder
)

// unreadHeads reads at most limit heads for the pass to take up, whose event is at least grace
// old: the open heads an event left unread for CI (unreadHeadsQuery), and with stamped every open
// head, those a pass stamped included (openHeadsQuery). It leaves out the heads the pass waits on
// at now beside a listener that marks records or not (marks), and beside the older listener takes
// the heads it read before after the rest. It answers how many heads it left out.
func (r *Reconciler) unreadHeads(ctx context.Context, grace time.Duration, limit int, now time.Time, marks, stamped bool) ([]unreadHead, int, error) {
	pending := r.waitingHeads(now, marks)
	held := len(pending.waitRepos)
	query := unreadHeadsQuery
	if stamped {
		query = openHeadsQuery
	}
	rows, err := r.Pool.Query(ctx, query, grace.Seconds(), limit,
		pending.waitRepos, pending.waitNumbers, pending.waitSHAs,
		pending.readRepos, pending.readNumbers, pending.readSHAs, pending.readTimes, !marks)
	if err != nil {
		return nil, held, err
	}
	defer rows.Close()
	var heads []unreadHead
	for rows.Next() {
		var head unreadHead
		if err := rows.Scan(&head.repo, &head.number, &head.sha, &head.stamped); err != nil {
			return nil, held, err
		}
		heads = append(heads, head)
	}
	return heads, held, rows.Err()
}

// stampRead marks head taken up: its row's ci_read_sha becomes the head it was taken up at, and
// only where the row still holds that head and not that stamp already, so a head an event moved
// since the pass read the row stays unread for the next pass, and a stamped head the round beside
// the older listener takes up again costs no write. Beside a listener that marks records (marks)
// the pass forgets any wait of the head; beside the older listener, whose round reads stamped heads
// too, it remembers when it took the head up (headStamped), so the round reads it again only after
// every head read before it. A stamp that fails is logged, and the head comes back unstamped:
// beside a listener that marks records at the next pass, which takes it up again and stamps it
// then, and beside the older listener in its round, after every head read before it.
func (r *Reconciler) stampRead(ctx context.Context, head unreadHead, marks bool) {
	if marks {
		delete(r.headWaits, head.key())
	} else {
		r.headStamped(head, r.clock())
	}
	if _, err := r.Pool.Exec(ctx, `
		update pull_request_heads set ci_read_sha = $3
		where repo = $1 and number = $2 and head_sha = $3 and ci_read_sha is distinct from $3
	`, head.repo, head.number, head.sha); err != nil {
		r.Logger.Warn("ci reconcile did not stamp a head it took up", "repository", head.repo, "pr", head.number, "sha", head.sha, "error", err)
	}
}

// leaveUnread clears the stamp of one stamped head whose read left a record that carries nothing,
// only where the row still holds that head and that stamp, so the head ends unread as a head the
// pass read and left unread does: beside a listener that marks records, a pass reads it again on
// its doubling wait. The record the pass has just read decides it, for that one head. A clear that
// fails is logged; the head stays stamped, and the round beside the older listener reads it again.
func (r *Reconciler) leaveUnread(ctx context.Context, head unreadHead) {
	if _, err := r.Pool.Exec(ctx, `
		update pull_request_heads set ci_read_sha = null
		where repo = $1 and number = $2 and head_sha = $3 and ci_read_sha = $3
	`, head.repo, head.number, head.sha); err != nil {
		r.Logger.Warn("ci reconcile did not leave unread a head whose record carries nothing", "repository", head.repo, "pr", head.number, "sha", head.sha, "error", err)
	}
}

// Pass runs one reconcile pass within ctx and logs exactly one INFO line for it: the pass line
// (report), or, for a pass that could not bind the CI record writer, the line saying so. It also
// records the pass in ci_reconcile_passes (passes.go), and how the pass ended, which the line
// does not say, since a pass its caller cancelled logs the line a pass that finished logs.
//
// The pass takes up the open heads an event left unread for CI (unreadHeads), the oldest event
// first beside a listener that marks records, and beside the older listener, where this process
// knows which listener ran in the last MarkWindow, every open head, stamped or not (below). For
// each it asks the CI bucket whether the head's record carries it on by itself (cistore's
// CarriesHead): a record a webhook marked (cistore's State.Webhook) that holds a check run, whose
// head settles or whose unfinished run the listener asks Dispatch to read, or GitHub Actions'
// suite waiting for a person to approve its run, which holds the head and has the listener ask for
// reads too. Such a head is stamped read with no GitHub call. One with no record, or whose record
// carries nothing, is read from GitHub whole (readWhole) and recorded by the record's own rules
// (record), under the name GitHub gives the repository. So a pass costs GitHub the heads whose
// record no webhook has marked and nothing for the rest.
//
// A head whose record a webhook marked is stamped after its read. A head whose record no webhook
// has marked is stamped while that lasts only where its record overflowed, which no read mends, or
// where the pass gives the head up (below): a fork's head, whose webhooks name no pull request, a
// head whose every delivery was lost, and a head whose record a listener that does not mark records
// wrote last, until a webhook of the head marks it. The pass cannot tell such a record from one
// only Dispatch's reads change, so it reads the head again, and when depends on the listener it
// runs beside, which it tells, with no setting, by the newest webhook mark the bucket's records
// hold as the pass begins (readMarks, besideMarks, waits.go). Beside a listener that marks records,
// which marks every record it writes and asks Dispatch to read the heads it holds, the pass reads
// such a head again after a wait that doubles from 10 minutes to 6 hours, for as long as the pull
// request is open at that commit, and a rerun, a reopen, a workflow_run chain or a late App's check
// reaches the record at the next read. Beside a listener that writes no mark and asks for no read,
// only an overflowed record carries its head, and a held head whose end webhook was lost reaches
// its record only through the pass's read, so the pass reads every open head again in turn, as the
// pass that listed every open pull request did, stamped or not (openHeadsQuery): first the heads it
// has not read, the newest event first, then those it read longest ago. A process that does not
// know which listener ran in the last MarkWindow (knowsTheLastHour) reads the unread heads by that
// listener's rule and no stamped head. No pass clears the stamps of other heads: a head is stamped
// only where its record carries it or the pass gives it up, and a stamped head whose read leaves a
// record that carries nothing ends unread (leaveUnread). That round costs what the listing pass
// spent, bound by the pass's own bound and RequestPace: some 200 heads a pass. A head whose read
// failed waits the verify loop's wait, 1 minute doubled to 8, before it is read again: beside a
// listener that marks records at the first pass after that wait, and beside the older listener in
// the round, after every head read before its failed read, as the listing pass reached such a head
// only in its next round. One whose read no later read mends
// (permanentVerifyFailure) is stamped and named at WARN: beside a listener that marks records no
// pass takes it up again at that commit, and beside the older listener, where this process knows
// the last MarkWindow, its round reads it again once a round and not first. Each pass costs the
// bucket one read of the records written since the last read of them that succeeded, and the first
// pass of a process, or one whose last such read began more than MarkWindow before, the metadata of
// every record and the records written in the last MarkWindow (cistore's ReadMarks).
//
// A pass that took up its heads with no rate limit ending it then reads each CI-results run an
// event missed (readCIResultsRuns): the completed runs of the two CI-results workflows of each
// repository a project defaults to, created since the listing's watermark, or once each
// CIResultsSweepInterval since CIResultsSweepReach ago, the longest a run can hold a fresh report,
// resumed from the sweep's own position where a pass cut it short (readRunsOf), whose latest
// attempt no read is recorded of, at most CIResultsReadsPerPass of them, each read with the reader
// of CI-results runs (CIResults) under the same bound, pace and limits as the heads. Its counts are
// on the pass's one line (report).
//
// The pass's loop belongs to its caller, which runs it under Lease every Interval. PassTimeout is
// that same interval, and the pass is bound at it: a pass too big for one interval ends on that
// bound, and the heads and the runs it did not reach stay for the next.
//
// Each pass is one attempt at reading GitHub (githubreads), recorded through GitHubReads when it
// ends: the GitHub client notes on it each request and each failure no caller takes as data, and
// the pass notes each head it gave up and a rate limit that ends the pass. A read the pass's own
// ending killed is none of those (cutShort), and a pass its caller cancelled, which is this
// process shutting down, records nothing. Begin also names the read as the caller kind its calls
// to GitHub are counted under, for the rate reading.
func (r *Reconciler) Pass(ctx context.Context) {
	started := time.Now()
	c := counts{paced: true, marks: r.besideMarks(r.clock())}
	// The period counts as served before anything can end the pass, a limit in force or a writer
	// that does not bind among them (serve).
	r.serve(r.clock())
	// The context the caller handed this pass, kept before the pass's own bound goes on it. Its
	// cancellation is the process shutting down, which the row records apart from the bound
	// (passOutcome). It is what the attempt is recorded on, so a pass cut by its own bound is
	// recorded and one cut by the shutdown is not.
	caller := ctx
	ctx, attempt := githubreads.Begin(ctx, githubreads.CIReconcile)
	defer githubreads.Finish(caller, attempt, r.GitHubReads, r.Logger)
	if r.PassTimeout > 0 {
		bounded, done := r.deadlineClock().WithTimeout(ctx, r.PassTimeout)
		defer done()
		ctx = bounded
	}
	// The row this pass leaves behind, opened before it reads anything and closed on every way
	// out below, on a context detached from the pass's own (duty.LeaseCall).
	var at *stop
	record := r.beginPass()
	defer func() { r.endPass(record, &c, at, caller.Err() != nil) }()
	// A limit in force ends the pass before it binds anything or reads GitHub: the App's budget is
	// shared, and a process that waits out a limit another met is why it is recorded at all.
	if at = r.limited(ctx, githubapp.AppScope); at != nil {
		githubreads.NoteFailure(ctx, at.ended("before it took up any head"))
		r.report(&c, at, time.Since(started))
		return
	}
	// The writer is bound for this pass alone, never kept for the next: when nats.go gives up on
	// a connection the bus dials a replacement and installs it under the client, and a writer
	// held from before that would write through the connection nats.go gave up on.
	writer, err := r.Open()
	if err != nil {
		// The listener makes the CI bucket and Dispatch's NATS connects in the background, and
		// every pass binds the writer afresh, so a pass before either, or one while NATS is down,
		// is no fault: it takes up nothing, logs no pass line, and a later pass binds the writer
		// again. Its row is closed as complete with every count at zero.
		r.Logger.Info("ci reconcile pass bound no CI record writer", "error", err)
		return
	}
	r.checkApp(ctx)
	r.readMarks(ctx, writer, &c)
	now := r.clock()
	c.marks = r.besideMarks(now)
	var where string
	at, where = r.takeUp(ctx, writer, &c, !c.marks && r.knowsTheLastHour(now))
	if at == nil {
		at, where = r.readCIResultsRuns(ctx, &c)
	}
	if at != nil {
		// A limit GitHub answered is noted already by the client, and stays the cause; a limit
		// the pass read from the shared ledger is noted here alone.
		githubreads.NoteFailure(ctx, at.ended("at "+where))
	}
	r.report(&c, at, time.Since(started))
}

// takeUp takes up the heads of one pass in turn (takeUpHead), until the last of them, the pass's
// own bound or a rate limit, and answers the limit that ended it with the head it ended at. It
// chooses the heads by the listener the pass runs beside once its read of the marks ended
// (counts.marks), and with stamped, beside the older listener where this process knows which
// listener ran in the last MarkWindow, it takes up the stamped open heads too (openHeadsQuery). A
// process that does not know takes up the unread heads by the older listener's rule, which stamps
// none that a marked record carries, and no stamped head.
func (r *Reconciler) takeUp(ctx context.Context, writer Writer, c *counts, stamped bool) (*stop, string) {
	heads, held, err := r.unreadHeads(ctx, UnreadGrace, UnreadPerPass, r.clock(), c.marks, stamped)
	c.held = held
	if err != nil {
		if !r.cutShort(ctx, c) {
			r.Logger.Warn("ci reconcile read no unread heads", "error", err)
		}
		return nil, ""
	}
	for _, head := range heads {
		if r.cutShort(ctx, c) {
			return nil, ""
		}
		c.unread++
		if at := r.takeUpHead(ctx, writer, head, c); at != nil {
			return at, head.repo + "#" + strconv.Itoa(head.number)
		}
	}
	return nil, ""
}

// takeUpHead takes up one head: it stamps a head whose record carries it on by itself, and reads
// and records one whose record does not, or that has none (Pass), each by the listener the pass
// runs beside as it began (carriesHead). A head whose record still carries nothing after its read
// is left unread to read again, a stamped one among them (leaveUnread): after a wait, named at
// INFO, beside a listener that marks records, and in the round, named by no line of its own,
// beside the older listener, where such heads are some hundreds a pass. It answers the rate limit
// that ended the pass at this head, which leaves the head as it was, and nil for every other
// outcome.
func (r *Reconciler) takeUpHead(ctx context.Context, writer Writer, head unreadHead, c *counts) *stop {
	owner, name, err := refs.SplitGitHubRepo(r.githubName(head.repo))
	if err != nil {
		// A name GitHub does not allow can name no record and no repository a read reaches.
		c.gaveUp++
		r.Logger.Warn("ci reconcile gave up a head whose repository name GitHub does not allow", "repository", head.repo, "pr", head.number, "error", err)
		r.stampRead(ctx, head, c.marks)
		return nil
	}
	number := strconv.Itoa(head.number)
	carried, ok := r.carriesHead(writer, owner, name, number, head, c)
	if !ok {
		return nil
	}
	if carried {
		c.recorded++
		r.stampRead(ctx, head, c.marks)
		return nil
	}
	if at := r.limited(ctx, githubapp.AppScope); at != nil {
		return at
	}
	fail := func(err error) {
		githubreads.NoteFailure(ctx, err)
		if permanentVerifyFailure(err) {
			c.gaveUp++
			r.Logger.Warn("ci reconcile gave up a head: no later read of it mends its failure",
				"repository", head.repo, "pr", head.number, "sha", head.sha, "error", err)
			r.stampRead(ctx, head, c.marks)
			return
		}
		c.failed++
		retry := r.headFailed(head, r.clock())
		r.Logger.Warn("ci reconcile did not read a head", "repository", head.repo, "pr", head.number, "sha", head.sha,
			"retry_in", retry.String(), "error", err)
	}
	token, statuses, err := r.GitHub.RepositoryTokenWithStatuses(ctx, owner, name)
	if at := r.stopAt(err, githubapp.AppScope); at != nil {
		return at
	}
	if err != nil {
		if !r.cutShort(ctx, c) {
			fail(err)
		}
		return nil
	}
	scope := r.GitHub.TokenScope(token)
	if at := r.limited(ctx, scopes(scope)...); at != nil {
		return at
	}
	pull := pullHead{token: token, scope: scope, owner: owner, repo: name, number: number, sha: head.sha, statuses: statuses}
	answer, err := r.readWhole(ctx, pull, c)
	if err != nil {
		if at := r.stopAt(err, scope); at != nil {
			return at
		}
		if !r.cutShort(ctx, c) {
			fail(err)
		}
		return nil
	}
	// The record is keyed by the name GitHub gave the repository in its answer, the name the
	// listener's webhook records are keyed by, which the row may spell in another case.
	if gitHubOwner, gitHubName, ok := r.learnGitHubName(head.repo, answer.suites); ok {
		pull.owner, pull.repo = gitHubOwner, gitHubName
	}
	changed, ok := r.record(ctx, writer, pull, answer)
	c.heads++
	c.mark(pull)
	if changed {
		c.records++
	}
	if !ok {
		// A write that a later read might make land did not: the pass stamps nothing, and a pass
		// after the wait, finding no record or one without what GitHub holds, reads it again.
		c.failed++
		r.headFailed(head, r.clock())
		return nil
	}
	// The head is stamped once its record carries it on by itself (cistore's CarriesHead), which
	// the record decides and keeps across a restart. A head whose record no webhook has marked, or
	// that holds no check run at all, is left unread for the pass to read again (waits.go), and a
	// stamp a pass wrote before, at a read whose record carried the head, is cleared: nothing else
	// reads such a head again beside a listener that marks records.
	carried, ok = r.carriesHead(writer, pull.owner, pull.repo, number, head, c)
	if !ok {
		return nil
	}
	if !carried {
		c.waiting++
		if head.stamped {
			r.leaveUnread(ctx, head)
		}
		if retry := r.headUnrecorded(head, r.clock(), c.marks); retry > 0 {
			r.Logger.Info("ci reconcile reads a head again later: its record carries nothing on by itself",
				"repository", head.repo, "pr", head.number, "sha", head.sha, "retry_in", retry.String())
		}
		return nil
	}
	r.stampRead(ctx, head, c.marks)
	return nil
}

// readMarks reads the webhook marks of the records the CI bucket changed since this process's last
// read of them that succeeded (cistore's ReadMarks), or, at its first and wherever that read began
// more than MarkWindow ago, of every record written in the last MarkWindow, and moves markedAt to
// the newest of them, at most now: the mark's time is the listener's clock, which may run ahead of
// the pass's. A mark is the time a listener's webhook wrote it, which no read or write of
// Dispatch's moves (cistore's State.WebhookAt), so the pass tells the listener it runs beside from
// what the bucket holds rather than from the heads this process has read: a new process beside a
// listener that marked a record in the last MarkWindow begins beside it, and a mark a rolled-back
// listener left in the bucket keeps the pass beside a listener that marks records for MarkWindow
// after that listener's last webhook write and no longer, however often Dispatch writes the record.
//
// A read that fails is named at WARN and moves neither markedAt nor the cursor: the pass goes on
// with what the reads before it found, so it still takes up the heads, and the next pass reads
// again from where the last read that succeeded ended. Which heads a pass takes up then is
// knowsTheLastHour's to say.
func (r *Reconciler) readMarks(ctx context.Context, writer Writer, c *counts) {
	now := r.clock()
	marks, err := writer.ReadMarks(ctx, now, now.Add(-MarkWindow), r.markCursor)
	if err != nil {
		if !r.cutShort(ctx, c) {
			r.Logger.Warn("ci reconcile did not read the webhook marks of the CI bucket", "error", err)
		}
		return
	}
	c.marksRead = true
	r.markCursor = marks.Cursor
	at := marks.Newest
	if at.After(now) {
		at = now
	}
	if at.After(r.markedAt) {
		r.markedAt = at
	}
}

// carriesHead asks the CI bucket whether head's record, keyed by owner, repo and number, carries
// the head on by itself (cistore's CarriesHead), and answers it with ok.
//
// Beside a listener that marks records (counts.marks), the record carries the head as cistore
// decides it. Beside one that writes no mark, only an overflowed record does, which no read mends:
// that listener asks Dispatch for no read of a head it holds, so a marked record it left in place
// carries nothing, and the pass reads the head as the listing pass read every open head.
// A read that fails is counted failed, read again after the verify loop's wait and named at
// WARN, and answers ok false.
func (r *Reconciler) carriesHead(writer Writer, owner, repo, number string, head unreadHead, c *counts) (carried, ok bool) {
	carriage, err := writer.CarriesHead(owner, repo, number, head.sha)
	if err != nil {
		c.failed++
		r.headFailed(head, r.clock())
		r.Logger.Warn("ci reconcile did not read whether a head's CI record carries it", "repository", head.repo, "pr", head.number, "sha", head.sha, "error", err)
		return false, false
	}
	if c.marks {
		return carriage.Carried, true
	}
	return carriage.Overflowed, true
}

// githubName is the name GitHub gives the repository a row names, as a head's read last answered
// it (learnGitHubName), and the row's own name before any read has.
func (r *Reconciler) githubName(row string) string {
	if known, ok := r.githubNames[row]; ok {
		return known
	}
	return row
}

// learnGitHubName takes the name GitHub gives a row's repository from the check suites of a
// head's read -- each carries its repository's full_name, in GitHub's case -- remembers it for
// the row's later heads, and answers it split into owner and name. A read that answered no suite
// names nothing, and the row's own name stands.
func (r *Reconciler) learnGitHubName(row string, suites []object) (owner, name string, ok bool) {
	for _, suite := range suites {
		repository, _ := suite["repository"].(map[string]any)
		fullName, _ := repository["full_name"].(string)
		owner, name, err := refs.SplitGitHubRepo(fullName)
		if err != nil {
			continue
		}
		remember(&r.githubNames, row, fullName)
		return owner, name, true
	}
	return "", "", false
}

// cutShort reports whether the pass's time is up: its own bound (PassTimeout) has passed, or the
// caller whose loop runs it cancelled it. The pass ends where it stands on either, and logs the
// one line every pass logs. It is also what tells a failed read that is the pass's own ending from
// one that is the head's own fault: a request the ending killed is named at no WARN, and the head
// is left as it was.
func (r *Reconciler) cutShort(ctx context.Context, c *counts) bool {
	if ctx.Err() == nil {
		return false
	}
	// Only the pass's own bound is the deadline the line reports: a cancelled caller is the
	// process going down, which is not a pass that ran out of its interval.
	c.deadline = c.deadline || errors.Is(ctx.Err(), context.DeadlineExceeded)
	return true
}
