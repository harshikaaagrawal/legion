package mergewindow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
)

// passState is a repository's row of merge_window_passes as a pass reads it. watched is its
// watched_at, or the pass's now where the repository has no row yet: whichever pass write first
// inserts the row stores that time, and no later write moves it.
type passState struct {
	completed, pending string
	retryAt            time.Time
	mintRetryAt        time.Time
	mintGiveWaySince   time.Time
	failures           int
	observe            bool
	watched            time.Time
}

func (e *Evaluator) readPass(ctx context.Context, lease *pgxpool.Conn, repo string, heads []string, now time.Time) (passState, error) {
	var s passState
	var retry, mintRetry, mintGiveWay *time.Time
	// watched_at is when the window began reading repo. For a repository never read whole the
	// window counts GitHubReadBound from this stored time, so every replica posts one verdict.
	err := lease.QueryRow(ctx, `select completed, pending, retry_at, failures, watched_at,
		mint_retry_at, mint_give_way_since,
		exists (select 1 from merge_window_post_attempts a where a.repo=$1 and a.head_sha=any($2::text[])
			and a.unresolved and (a.observe_after is null or a.observe_after<=$3))
		from merge_window_passes where repo=$1`, repo, heads, now).Scan(&s.completed, &s.pending, &retry, &s.failures, &s.watched,
		&mintRetry, &mintGiveWay, &s.observe)
	if errors.Is(err, pgx.ErrNoRows) {
		return passState{watched: now}, nil
	}
	if retry != nil {
		s.retryAt = *retry
	}
	if mintRetry != nil {
		s.mintRetryAt = *mintRetry
	}
	if mintGiveWay != nil {
		s.mintGiveWaySince = *mintGiveWay
	}
	return s, err
}

// recordMintRetry changes only the fresh mint's cooldown, never the publication retry.
// A cached token's publication does not call it.
func (e *Evaluator) recordMintRetry(lease *pgxpool.Conn, m *member, retry *time.Time) {
	_, err := lease.Exec(m.ctx, `insert into merge_window_passes (repo, watched_at, mint_retry_at)
		values ($1,$2,$3) on conflict (repo) do update set mint_retry_at=excluded.mint_retry_at`,
		m.repo, m.state.watched, retry)
	if err != nil {
		m.log.Error("dispatch: merge window: record the check-token mint retry", "error", err)
	}
}

// beginGiveWayMint spends the unread gap's one fresh mint before HTTP, under the pass's lease.
// It stores the gap's original start, which keeps PostgreSQL's timestamp precision across replicas.
func (e *Evaluator) beginGiveWayMint(lease *pgxpool.Conn, m *member) error {
	if m.mintGiveWaySince.IsZero() {
		return nil
	}
	_, err := lease.Exec(m.ctx, `insert into merge_window_passes (repo, watched_at, mint_give_way_since)
		values ($1,$2,$3) on conflict (repo) do update set mint_give_way_since=excluded.mint_give_way_since`,
		m.repo, m.state.watched, m.mintGiveWaySince)
	if err != nil {
		return fmt.Errorf("record the give-way mint attempt: %w", err)
	}
	return nil
}

func (e *Evaluator) finishPass(lease *pgxpool.Conn, repo, fingerprint string, complete bool, due time.Time, failures int) time.Time {
	ctx, cancel := duty.LeaseCall()
	defer cancel()
	if complete {
		_, err := lease.Exec(ctx, `update merge_window_passes set completed=$2, pending='', retry_at=null, failures=0 where repo=$1`, repo, fingerprint)
		if err != nil {
			e.log().Error("dispatch: merge window: record the completed input", "repository", repo, "error", err)
		}
		return time.Time{}
	}
	if due.IsZero() {
		due = e.clock().Now().Add(passBackoff(failures))
	}
	_, err := lease.Exec(ctx, `update merge_window_passes set retry_at=$2, failures=least(failures+1,8) where repo=$1`, repo, due)
	if err != nil {
		e.log().Error("dispatch: merge window: record the retry", "repository", repo, "error", err)
	}
	return due
}

// passBackoff is how long a repository waits after an incomplete pass, failures being the failed
// passes before it: five seconds, doubled at each, up to a minute.
func passBackoff(failures int) time.Duration {
	return min(5*time.Second*time.Duration(1<<min(failures, 4)), time.Minute)
}

// reservePost serializes a rolling budget on the installation, not on a token, repository or
// process: it reserves an attempt while the installation's attempts of the last minute are fewer
// than perMinute and those of the last hour fewer than perHour, PostsPerMinute and PostsPerHour for
// every post but a patch of a cap wait's numbers, which gets half of each (CapWaitPostsPerMinute,
// CapWaitPostsPerHour). Its transaction ends before HTTP. Ambiguous transport failures keep the
// reservation.
func (e *Evaluator) reservePost(ctx context.Context, installation string, now time.Time, perMinute, perHour int) (int64, time.Time, error) {
	if installation == "" {
		return 0, time.Time{}, fmt.Errorf("check-write token has no installation scope")
	}
	tx, err := e.Pool.Begin(ctx)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `select pg_advisory_xact_lock($1,hashtext($2))`, int32(0x4d575254), installation); err != nil {
		return 0, time.Time{}, err
	}
	if _, err = tx.Exec(ctx, `delete from merge_window_post_attempts where installation=$1 and attempted_at <= $2 and not unresolved`, installation, now.Add(-time.Hour)); err != nil {
		return 0, time.Time{}, err
	}
	// Both thresholds use the same snapshot. With a strict lower bound, the nth newest
	// timestamp is when the window frees a slot, including tied or future-dated attempts.
	var hour, minute *time.Time
	err = tx.QueryRow(ctx, `select
		(select attempted_at from merge_window_post_attempts where installation=$1 and attempted_at>$2
			order by attempted_at desc offset $4 limit 1),
		(select attempted_at from merge_window_post_attempts where installation=$1 and attempted_at>$3
			order by attempted_at desc offset $5 limit 1)`,
		installation, now.Add(-time.Hour), now.Add(-time.Minute), perHour-1, perMinute-1).Scan(&hour, &minute)
	if err != nil {
		return 0, time.Time{}, err
	}
	var due time.Time
	if hour != nil {
		due = hour.Add(time.Hour)
	}
	if minute != nil {
		if frees := minute.Add(time.Minute); frees.After(due) {
			due = frees
		}
	}
	if !due.IsZero() {
		return 0, due, tx.Commit(ctx)
	}
	var id int64
	if err = tx.QueryRow(ctx, `insert into merge_window_post_attempts (installation,attempted_at) values ($1,$2) returning id`, installation, now).Scan(&id); err != nil {
		return 0, time.Time{}, err
	}
	return id, time.Time{}, tx.Commit(ctx)
}

type repositoryToken struct {
	value   string
	expires time.Time
}

// cachedRepoToken peeks at a repository's live token without minting one.
func (e *Evaluator) cachedRepoToken(repo string, cache *map[string]repositoryToken) string {
	e.mu.Lock()
	cached := (*cache)[repo]
	e.mu.Unlock()
	if e.clock().Now().Before(cached.expires.Add(-time.Minute)) {
		return cached.value
	}
	return ""
}

func (e *Evaluator) repoToken(ctx context.Context, owner, name, repo string, cache *map[string]repositoryToken, mint func(context.Context, string, string) (string, time.Time, error)) (string, error) {
	if cached := e.cachedRepoToken(repo, cache); cached != "" {
		return cached, nil
	}
	value, expires, err := mint(ctx, owner, name)
	if err != nil {
		return "", err
	}
	e.mu.Lock()
	if *cache == nil {
		*cache = make(map[string]repositoryToken)
	}
	(*cache)[repo] = repositoryToken{value, expires}
	e.mu.Unlock()
	return value, nil
}

// A memo keeps only the current pass's needed answers. Successful answers survive unrelated
// wakes; errors other than the deterministic stale-stack result are retried with pass backoff.
type workerMemo struct {
	base    string
	carries map[conflicts.ForwardMergePair]bool
	answers Answers
}

func (e *Evaluator) memo(repo, base string) *workerMemo {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.work == nil {
		e.work = map[string]*workerMemo{}
	}
	m := e.work[repo]
	if m == nil || m.base != base {
		m = &workerMemo{base: base, carries: map[conflicts.ForwardMergePair]bool{}, answers: Answers{}}
		e.work[repo] = m
	}
	return m
}

func staleStack(a conflicts.Answer) bool {
	return a.Verdict == conflicts.VerdictError && strings.HasPrefix(a.Error, conflicts.StackNotUpToDatePrefix)
}

// publicationLease exposes only the connection already acquired by duty.Exclusive. Its callback
// and the woken runner use it sequentially; no second lease, goroutine or transaction spans HTTP.
type publicationLease struct {
	duty.Leases
	conn *pgxpool.Conn
}

func (l *publicationLease) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	conn, err := l.Leases.Acquire(ctx)
	l.conn = conn
	return conn, err
}

func beginPublication(ctx context.Context, lease *pgxpool.Conn, attempt int64, repo, head string, create bool) error {
	tx, err := lease.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `update merge_window_post_attempts set repo=$2, head_sha=$3, unresolved=true, creates_run=$4 where id=$1`, attempt, repo, head, create); err != nil {
		return err
	}
	if create {
		if _, err = tx.Exec(ctx, `update merge_window_verdicts set confirmed=false where repo=$1 and head_sha=$2`, repo, head); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func refusePublication(ctx context.Context, lease *pgxpool.Conn, attempt int64, repo, head string, create, confirmed bool) error {
	tx, err := lease.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `update merge_window_post_attempts set unresolved=false where id=$1`, attempt); err != nil {
		return err
	}
	if create {
		if _, err = tx.Exec(ctx, `update merge_window_verdicts set confirmed=$3 where repo=$1 and head_sha=$2`, repo, head, confirmed); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func confirmPublication(ctx context.Context, lease *pgxpool.Conn, attempt int64, repo string, v HeadVerdict, id int64, summary string, at time.Time, confirmed bool) error {
	tx, err := lease.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `
		insert into merge_window_verdicts (repo,head_sha,check_run_id,conclusion,title,summary_sha256,posted_at,confirmed)
		values ($1,$2,$3,$4,$5,$6,$7,$8)
		on conflict (repo,head_sha) do update set check_run_id=excluded.check_run_id, conclusion=excluded.conclusion,
			title=excluded.title, summary_sha256=excluded.summary_sha256, posted_at=excluded.posted_at, confirmed=excluded.confirmed`,
		repo, v.Head, id, v.Conclusion, v.Title, summary, at, confirmed); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `update merge_window_post_attempts set unresolved=false where id=$1`, attempt); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// A result from a lost session can record its own receipt and request observation, but cannot
// overwrite a successor's verdict or completed input. A crash or a lost receipt leaves the
// intent unresolved and periodically observed instead.
func (e *Evaluator) publicationReceipt(attempt, id int64) {
	ctx, cancel := duty.LeaseCall()
	defer cancel()
	_, err := e.Pool.Exec(ctx, `with receipt as (
		update merge_window_post_attempts set received_run_id=$2, observe_after=null
		where id=$1 and unresolved returning repo,head_sha)
		select pg_notify($3, repo || '/' || head_sha) from receipt`, attempt, id, MergeWindowChannel)
	if err != nil {
		e.log().Error("dispatch: merge window: record an unconfirmed write's receipt", "attempt", attempt, "error", err)
	}
}

// publicationReadsPerPass bounds observation requests and the due heads selected per repository.
const publicationReadsPerPass = 60

// The request budget is shared across every head and repository of this leased pass. Each
// latest/history page and the App lookup consumes one slot, including refused requests.
type publicationReadBudget struct {
	remaining int
	appID     int64
}

func (b *publicationReadBudget) take() error {
	if b.remaining == 0 {
		return errors.New("the pass's publication-read budget is exhausted")
	}
	b.remaining--
	return nil
}

// Only unresolved writes cost a read. Oldest observations go first. Both the shared request
// budget and the repository's remaining worker/read deadline bound paging and decoding work.
// Non-subject intents sleep at infinity; exact subject reentry makes them due before reading.
// No receipt is forgotten merely because a draft, dismissed approval or closure hid its head.
func (e *Evaluator) observePublications(ctx context.Context, lease *pgxpool.Conn, repo, owner, name, token string, heads []string, posted map[string]verdictRow, now time.Time, reads *publicationReadBudget) (map[string]bool, bool) {
	if _, err := lease.Exec(ctx, `update merge_window_post_attempts set
		observe_after=case when head_sha=any($2::text[]) then null::timestamptz else 'infinity'::timestamptz end
		where repo=$1 and unresolved and (
			(head_sha=any($2::text[]) and observe_after='infinity'::timestamptz)
			or (not(head_sha=any($2::text[])) and observe_after is distinct from 'infinity'::timestamptz))`, repo, heads); err != nil {
		e.log().Error("dispatch: merge window: defer inactive publication intents", "error", err)
		return allUnread(heads), false
	}
	type observation struct {
		head          string
		receipts      []int64
		knownReceipts []int64
	}
	rows, err := lease.Query(ctx, `select head_sha,
		coalesce(array_agg(id) filter (where received_run_id>0 and creates_run),'{}'::bigint[]),
		coalesce(array_agg(id) filter (where received_run_id>0),'{}'::bigint[])
		from merge_window_post_attempts
		where repo=$1 and head_sha=any($2::text[]) and unresolved and (observe_after is null or observe_after<=$3)
		group by head_sha order by min(coalesce(observe_after,'-infinity'::timestamptz)),head_sha limit $4`,
		repo, heads, now, publicationReadsPerPass)
	if err != nil {
		e.log().Error("dispatch: merge window: read unresolved publications", "error", err)
		return allUnread(heads), false
	}
	pending, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (observation, error) {
		var o observation
		err := row.Scan(&o.head, &o.receipts, &o.knownReceipts)
		return o, err
	})
	if err != nil {
		e.log().Error("dispatch: merge window: collect unresolved publications", "error", err)
		return allUnread(heads), false
	}
	// Backoff is not a successful observation. Keep every unresolved subject unread
	// until this pass actually observes it; otherwise another input wake could mint
	// success merely because a failed observation's retry time is still in the future.
	unread := map[string]bool{}
	more, err := lease.Query(ctx, `select distinct head_sha from merge_window_post_attempts
		where repo=$1 and head_sha=any($2::text[]) and unresolved`, repo, heads)
	if err == nil {
		var head string
		_, err = pgx.ForEachRow(more, []any{&head}, func() error {
			unread[head] = true
			return nil
		})
	}
	if err != nil {
		e.log().Error("dispatch: merge window: identify unread publication intents", "error", err)
		return allUnread(heads), false
	}
	if len(pending) == 0 {
		return unread, len(unread) == 0
	}
	readCtx, cancel := e.clock().WithTimeout(ctx, max(0, now.Add(askTimeout).Sub(e.clock().Now())))
	defer cancel()
	appBefore := reads.remaining
	appID, appErr := reads.appID, error(nil)
	if appID == 0 {
		appErr = reads.take()
		if appErr == nil {
			appID, _, appErr = e.GitHub.AppIdentity(readCtx)
			if appErr == nil {
				reads.appID = appID
			}
		}
	}
	appAttempted := reads.remaining < appBefore
	all := true
	for _, o := range pending {
		head := o.head
		var observation publicationObservation
		readErr := appErr
		before := reads.remaining
		if readErr == nil {
			observation, readErr = e.latestPublication(readCtx, owner, name, token, head, appID, reads)
		}
		if readErr != nil {
			unread[head], all = true, false
			e.log().Error("dispatch: merge window: observe an unresolved publication", "head", head, "error", readErr)
			if reads.remaining < before || (appErr != nil && appAttempted) {
				// Failed reads have their own durable delay, independent of input
				// fingerprints. Do not delay unattempted heads on budget exhaustion,
				// or overwrite the wake from a receipt that arrived during this read.
				if _, err := lease.Exec(ctx, `update merge_window_post_attempts set observe_after=$3
					where repo=$1 and head_sha=$2 and unresolved
						and (received_run_id=0 or id=any($4::bigint[]))
						and (observe_after is null or observe_after<=$5)`,
					repo, head, e.clock().Now().Add(PassInterval), o.knownReceipts, now); err != nil {
					e.log().Error("dispatch: merge window: defer a failed publication observation", "head", head, "error", err)
				}
			}
			continue
		}
		latest := observation.latest
		row, exists := posted[head]
		if exists {
			if latest.id != row.id || latest.conclusion != row.conclusion || latest.title != row.title || observation.highestID > row.id {
				row.confirmed = false
			} else if latest.summary != row.summary {
				// An ambiguous PATCH never loses its run identity.
				row.summary = ""
			}
			if _, err := lease.Exec(ctx, `update merge_window_verdicts set confirmed=$3,summary_sha256=$4 where repo=$1 and head_sha=$2`,
				repo, head, row.confirmed, row.summary); err != nil {
				e.log().Error("dispatch: merge window: invalidate an observed publication", "head", head, "error", err)
				unread[head], all = true, false
				continue
			}
			posted[head] = row
		}
		// Retire only captured create receipts whose exact run was observed. IDs detect
		// uncertainty; they do not stand in for GitHub's completion/admission ordering.
		// A lost-session PATCH has no new id to order its output and remains observable.
		if _, err := lease.Exec(ctx, `update merge_window_post_attempts set
			unresolved=not(id=any($4::bigint[]) and received_run_id=any($5::bigint[])),
			observe_after=case when creates_run and received_run_id>0 and not(id=any($4::bigint[])) then null else $3::timestamptz end
			where repo=$1 and head_sha=$2 and unresolved`, repo, head, now.Add(PassInterval), o.receipts, observation.ids); err != nil {
			e.log().Error("dispatch: merge window: schedule publication observation", "head", head, "error", err)
			unread[head], all = true, false
		} else {
			delete(unread, head)
		}
	}
	return unread, all && len(unread) == 0
}

func allUnread(heads []string) map[string]bool {
	unread := make(map[string]bool, len(heads))
	for _, head := range heads {
		unread[head] = true
	}
	return unread
}

type publicationObservation struct {
	latest    verdictRow
	ids       []int64
	highestID int64
}

// History needs only identity fields. Do not retain large output summaries/text from every
// historical run; only the provider's actual latest response supplies verdict content.
type publicationRun struct {
	ID   int64
	Name string
	Head string `json:"head_sha"`
	App  struct{ ID int64 }
}

func (r publicationRun) matches(head string, appID int64) bool {
	return r.ID > 0 && r.Name == CheckRunName && r.Head == head && r.App.ID == appID
}

// GitHub documents filter=latest by completed_at, not create id. Preserve that response and
// supplement it with bounded history: a later-accepted request can have an older completed_at.
// A greater id flags uncertainty only, never hosted required-check precedence. At most ten
// history pages (1,000 runs) are considered per head, also within the shared 60-request budget.
// An incomplete history is unread; it cannot authorize new success.
func (e *Evaluator) latestPublication(ctx context.Context, owner, repo, token, head string, appID int64, reads *publicationReadBudget) (publicationObservation, error) {
	var observed publicationObservation
	if appID <= 0 {
		return observed, errors.New("GitHub did not identify the check writer")
	}
	path := "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/commits/" + url.PathEscape(head) +
		"/check-runs?check_name=" + url.QueryEscape(CheckRunName) + "&app_id=" + strconv.FormatInt(appID, 10) + "&per_page=100"
	body, err := e.readPublicationPage(ctx, token, path+"&filter=latest", reads)
	if err != nil {
		return observed, err
	}
	var latest struct {
		Total *int `json:"total_count"`
		Runs  []struct {
			publicationRun
			Conclusion string
			Output     struct{ Title, Summary string }
		} `json:"check_runs"`
	}
	if err := json.Unmarshal(body, &latest); err != nil {
		return observed, err
	}
	if latest.Total == nil || latest.Runs == nil || *latest.Total != len(latest.Runs) || *latest.Total > 1 {
		return observed, errors.New("GitHub's completion-filtered check response is incomplete or ambiguous")
	}
	if len(latest.Runs) == 1 {
		run := latest.Runs[0]
		if !run.matches(head, appID) {
			return observed, errors.New("GitHub's check observation did not identify the requested App, head and check")
		}
		observed.latest = verdictRow{id: run.ID, conclusion: run.Conclusion, title: run.Output.Title, summary: summarySHA(run.Output.Summary), confirmed: true}
	}
	seen := map[int64]bool{}
	expected := -1
	observed.ids = []int64{}
	for page := 1; page <= 10; page++ {
		total, runs, err := e.publicationPage(ctx, token, path+"&filter=all&page="+strconv.Itoa(page), head, appID, reads)
		if err != nil {
			return observed, err
		}
		if total > 1000 || (expected != -1 && total != expected) {
			return observed, errors.New("GitHub's check history exceeds the bound or changed during observation")
		}
		expected = total
		for _, run := range runs {
			if seen[run.ID] {
				return observed, errors.New("GitHub repeated a check run while paging its history")
			}
			seen[run.ID] = true
			observed.ids = append(observed.ids, run.ID)
			observed.highestID = max(observed.highestID, run.ID)
		}
		if len(seen) == expected {
			if observed.latest.id != 0 && !seen[observed.latest.id] {
				return observed, errors.New("GitHub's latest response is absent from its check history")
			}
			return observed, nil
		}
		if len(runs) == 0 || len(seen) > expected {
			return observed, errors.New("GitHub's check history is incomplete")
		}
	}
	return observed, errors.New("GitHub's check history exceeds the page bound")
}

func (e *Evaluator) publicationPage(ctx context.Context, token, path, head string, appID int64, reads *publicationReadBudget) (int, []publicationRun, error) {
	body, err := e.readPublicationPage(ctx, token, path, reads)
	if err != nil {
		return 0, nil, err
	}
	var answer struct {
		Total *int             `json:"total_count"`
		Runs  []publicationRun `json:"check_runs"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return 0, nil, err
	}
	if answer.Total == nil || answer.Runs == nil || *answer.Total < len(answer.Runs) || len(answer.Runs) > 100 {
		return 0, nil, errors.New("GitHub's check-run page is incomplete")
	}
	for _, run := range answer.Runs {
		if !run.matches(head, appID) {
			return 0, nil, errors.New("GitHub's check observation did not identify the requested App, head and check")
		}
	}
	return *answer.Total, answer.Runs, nil
}

func (e *Evaluator) readPublicationPage(ctx context.Context, token, path string, reads *publicationReadBudget) ([]byte, error) {
	if err := reads.take(); err != nil {
		return nil, err
	}
	// Match githubapp's existing 100-run polling bound: output.summary and output.text
	// can each carry 65,535 characters. The generic 1 MiB read rejects oversized pages.
	body, status, _, err := e.GitHub.ReadWithin(ctx, token, path, githubapp.PollResponseLimit)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, &githubapp.StatusError{Status: status, Body: string(body)}
	}
	return body, nil
}
