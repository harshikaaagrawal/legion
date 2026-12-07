package store

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// podReleasesIssueSuspendingVersion is the version of the migration this file tests, so a test can
// migrate through everything before it whatever lands beside it.
const podReleasesIssueSuspendingVersion = 20261205224500

// planNode is one node of PostgreSQL's plan as `explain (analyze, buffers, format json)` prints it,
// with the fields this file reads, each of which PostgreSQL printed before 18.
type planNode struct {
	NodeType   string     `json:"Node Type"`
	Relation   string     `json:"Relation Name"`
	Index      string     `json:"Index Name"`
	IndexCond  string     `json:"Index Cond"`
	Loops      float64    `json:"Actual Loops"`
	SharedHit  int64      `json:"Shared Hit Blocks"`
	SharedRead int64      `json:"Shared Read Blocks"`
	Plans      []planNode `json:"Plans"`
}

// ownBlocks is the shared blocks the node read itself, hit or not. Its counts take in its
// children's, the SubPlans it evaluates and a Bitmap Heap Scan's Bitmap Index Scan among them, so
// its own are its counts less its children's.
func (n planNode) ownBlocks() int64 {
	own := n.SharedHit + n.SharedRead
	for _, child := range n.Plans {
		own -= child.SharedHit + child.SharedRead
	}
	return own
}

// tableScan is a node of a plan that reads pod_resumes or pod_releases, with the table it reads.
type tableScan struct {
	planNode
	table string
}

func (s tableScan) isIndexScan() bool {
	switch s.NodeType {
	case "Index Scan", "Index Only Scan", "Bitmap Index Scan":
		return true
	}
	return false
}

// bounded is whether the node reads its table through an index condition: an index scan with an
// Index Cond, or a Bitmap Heap Scan, whose Bitmap Index Scans are scans of the table themselves.
// A Seq Scan reads the whole table, and an index scan with no Index Cond the whole index.
func (s tableScan) bounded() bool {
	return s.NodeType == "Bitmap Heap Scan" || s.isIndexScan() && s.IndexCond != ""
}

func (s tableScan) String() string {
	using := ""
	if s.Index != "" {
		using = " using " + s.Index
	}
	return fmt.Sprintf("%s on %s%s (Index Cond: %q) x%v", s.NodeType, s.table, using, s.IndexCond, s.Loops)
}

// tableScans is each node under n that reads pod_resumes or pod_releases. A Bitmap Index Scan names
// no table: it reads the one its Bitmap Heap Scan names, which heap carries down to it.
func tableScans(n planNode, heap string, out []tableScan) []tableScan {
	table, below := n.Relation, ""
	switch n.NodeType {
	case "Bitmap Heap Scan":
		below = n.Relation
	case "Bitmap Index Scan":
		table = heap
	case "BitmapAnd", "BitmapOr":
		table, below = "", heap
	}
	if table == "pod_resumes" || table == "pod_releases" {
		out = append(out, tableScan{planNode: n, table: table})
	}
	for _, child := range n.Plans {
		out = tableScans(child, below, out)
	}
	return out
}

// readMeasure is one call of a form of podResumesWithoutAFirstTurn on project legion: each scan of
// pod_resumes and pod_releases in its plan, and the ids the read itself answers.
type readMeasure struct {
	scans []tableScan
	ids   []int64
}

// unbounded is each scan of the measured plan that reads its table through no index condition.
func (m readMeasure) unbounded() []tableScan {
	var out []tableScan
	for _, scan := range m.scans {
		if !scan.bounded() {
			out = append(out, scan)
		}
	}
	return out
}

// pairs is whether the scans of small and large pair by position, with the same table, node type
// and index at each: only then is each scan of one size the same node of the plan as the scan at
// its position in the other, and its blocks at the two sizes comparable.
func pairs(small, large []tableScan) bool {
	return slices.EqualFunc(small, large, func(a, b tableScan) bool {
		return a.table == b.table && a.NodeType == b.NodeType && a.Index == b.Index
	})
}

// settleResumeTables analyzes and vacuums pod_releases and pod_resumes, once the rows of a size are
// written and before measureResumesRead measures the reads of them. ANALYZE gives the planner the
// tables' sizes, from every row: the seed keeps each table under the 30,000 rows ANALYZE samples
// at the default statistics target, so the statistics, and the plan they choose, are the same at
// each run. VACUUM marks the pages all-visible, which lets an index-only scan of pod_releases
// leave the heap alone. It marks no page all-visible while the commit of a row's writer, or of any
// transaction that shares the writer's slot of the commit log (an ANALYZE's, say), is not yet
// flushed, which on a server that commits asynchronously (synchronous_commit off) is a moment
// after the commit, so it runs again until every page of both tables is marked: a page left out
// would read its heap at every descent onto it, which no index level explains.
func settleResumeTables(t *testing.T, st *Store) {
	t.Helper()
	ctx := t.Context()
	// VACUUM runs in no transaction, so it goes to the pool, whose Exec with no argument sends it
	// alone over the simple protocol. ANALYZE commits before the first VACUUM, and a VACUUM commits
	// nothing, so a VACUUM that runs again waits for no commit of this helper's own.
	if _, err := st.Pool().Exec(ctx, `analyze pod_releases, pod_resumes`); err != nil {
		t.Fatalf("analyze pod_releases and pod_resumes: %v", err)
	}
	testwait.Eventually(t, "VACUUM marks every page of pod_releases and pod_resumes all-visible", func() bool {
		if _, err := st.Pool().Exec(ctx, `vacuum pod_releases, pod_resumes`); err != nil {
			t.Fatalf("vacuum pod_releases and pod_resumes: %v", err)
		}
		var whole bool
		if err := st.Pool().QueryRow(ctx, `select bool_and(relallvisible = relpages) from pg_class
			where oid in ('pod_releases'::regclass, 'pod_resumes'::regclass)`).Scan(&whole); err != nil {
			t.Fatalf("read how much of pod_releases and pod_resumes is all-visible: %v", err)
		}
		return whole
	})
}

// measureResumesRead explains the form of podResumesWithoutAFirstTurn that unmarked names, with
// the arguments the read binds, and reads the form's answer through the read itself:
// StuckPodResumes for the stuck form, UnfinishedPodResumesTx for the unfinished one. Its caller
// settles the tables first (settleResumeTables).
func measureResumesRead(t *testing.T, st *Store, unmarked bool, bound time.Time) readMeasure {
	t.Helper()
	ctx := t.Context()
	var raw []byte
	if err := st.Pool().QueryRow(ctx, `explain (analyze, buffers, format json) `+podResumesWithoutAFirstTurnQuery(unmarked),
		"legion", bound).Scan(&raw); err != nil {
		t.Fatalf("explain the read (unmarked %t): %v", unmarked, err)
	}
	var plans []struct{ Plan planNode }
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("read the plan (unmarked %t): %d plans, %v\n%s", unmarked, len(plans), err, raw)
	}
	m := readMeasure{scans: tableScans(plans[0].Plan, "", nil)}
	var resumes []PodResume
	var err error
	if unmarked {
		resumes, err = st.StuckPodResumes(ctx, "legion", bound)
	} else {
		resumes, err = unfinishedResumes(ctx, st, "legion", bound)
	}
	if err != nil {
		t.Fatalf("read the resumes (unmarked %t): %v", unmarked, err)
	}
	for _, resume := range resumes {
		m.ids = append(m.ids, resume.ID)
	}
	return m
}

// endedPause records on st a pause of project LEGION, for reason, that an operator began at began
// and ended at ended, and returns its id.
func endedPause(t *testing.T, st *Store, reason string, began, ended time.Time) int64 {
	t.Helper()
	var id int64
	if err := st.Pool().QueryRow(t.Context(), `insert into project_pauses (project, began_at, by_kind, reason, ended_at, ended_by_kind, ended_by_session)
		values ('LEGION', $1, 'operator', $2, $3, 'operator', '') returning id`, began, reason, ended).Scan(&id); err != nil {
		t.Fatalf("record the ended pause: %v", err)
	}
	return id
}

// seedUnfinishedReads writes on st the base the plan test measures, in project legion: issues
// with releases that suspended a role, numbered above releaseFloor so that grow's older releases
// of the same issues fit below them, and with resumes the reads judge, open and unqueued. Of each
// issue's judged resumes, one names its issue's newest release; one names the release before it,
// which the unfinished form leaves out; and one is marked stuck, which the stuck form leaves out.
// A resume of the first issue that an ended pause held names no release and saw its issue's
// newest. The rest of each issue's resumes a first turn or a close ended, so open resumes are few
// enough of the table that the planner reads them by pod_resumes_one_open_per_role at the base's
// size already. want is each form's answer by those marks, keyed by unmarked.
//
// grow adds rows neither form judges: of resumes, ones a first turn or a close ended of the base's
// issues and of another project, and that project's open ones; of releases, older ones of the
// base's issues, newer ones of other issues of legion, and another project's. Each table stays
// under the 30,000 rows ANALYZE samples (settleResumeTables).
func seedUnfinishedReads(t *testing.T, st *Store, woke time.Time) (want map[bool][]int64, grow func()) {
	t.Helper()
	const (
		issues          = 100
		releasesOfIssue = 10
		judgedOfIssue   = 3
		olderJudged     = 2
		stuckJudged     = 3
		endedOfIssue    = 24
		closedEvery     = 20
		releaseFloor    = 1_000_000
		// newestFloor + i is the newest release of the base's issue i, LEGION-(1000+i).
		newestFloor = releaseFloor + (releasesOfIssue-1)*issues
		// The base's row counts, of which grow adds ten times as many to each table.
		baseReleases = issues * releasesOfIssue
		baseResumes  = issues*(judgedOfIssue+endedOfIssue) + 1
		// grow's resumes: ones the base's issues ended, another project's open ones in otherIssues
		// issues, and the rest that project's ended ones.
		goneOfIssue      = 150
		otherIssues      = 50
		otherOpenOfIssue = 2
		otherGone        = 10*baseResumes - issues*goneOfIssue - otherIssues*otherOpenOfIssue
		// grow's releases: older ones of the base's issues, newer ones of other issues of legion,
		// and the rest another project's, of its otherIssues issues.
		olderOfIssue  = 20
		newerIssues   = 200
		newerOfIssue  = 25
		otherReleases = 10*baseReleases - issues*olderOfIssue - newerIssues*newerOfIssue
	)
	ctx := t.Context()
	exec := func(what, sql string, args ...any) {
		t.Helper()
		if _, err := st.Pool().Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	clock := woke.Add(-time.Hour)
	pause := endedPause(t, st, "a pause the held resume waited out", clock.Add(-time.Hour), clock.Add(-30*time.Minute))
	// endedResumes records ofIssue resumes of each of the base's issues, in roles of prefix then 1 up,
	// each naming its issue's newest release and ended by a first turn, one in closedEvery a close.
	endedResumes := func(what, prefix string, ofIssue int) {
		t.Helper()
		exec(what, `insert into pod_resumes (release_id, project, issue, role, kind, at, clock_at, seen_release,
				first_turn_at, closed_at)
			select $1::bigint + i, 'legion', 'LEGION-' || (1000 + i), $6::text || j, 'delivery', $4::timestamptz, $4::timestamptz, $1::bigint + i,
				case when j % $5::int <> 0 then $4::timestamptz + interval '1 minute' end,
				case when j % $5::int = 0 then $4::timestamptz + interval '1 minute' end
			from generate_series(1, $2::int) i, generate_series(1, $3::int) j order by i, j`,
			newestFloor, issues, ofIssue, clock, closedEvery, prefix)
	}
	exec("record the base's releases", `insert into pod_releases (id, project, issue, generation, roles, at)
		select $1::bigint + (k - 1) * $2::int + i, 'legion', 'LEGION-' || (1000 + i), 1, 'implementer',
			$4::timestamptz + k * interval '1 minute'
		from generate_series(1, $3::int) k, generate_series(1, $2::int) i order by k, i`,
		releaseFloor, issues, releasesOfIssue, clock.Add(-24*time.Hour))
	exec("record the base's judged resumes", `insert into pod_resumes (release_id, project, issue, role, kind, at, clock_at, seen_release, stuck)
		select case when j = $4::int then $1::bigint + i - $2::int else $1::bigint + i end, 'legion', 'LEGION-' || (1000 + i),
			'role-' || lpad(j::text, 2, '0'), 'delivery', $5::timestamptz, $5::timestamptz, $1::bigint + i, j = $6::int
		from generate_series(1, $2::int) i, generate_series(1, $3::int) j order by i, j`,
		newestFloor, issues, judgedOfIssue, olderJudged, clock, stuckJudged)
	exec("record the held resume", `insert into pod_resumes (release_id, project, issue, role, kind, at, clock_at, seen_release, pause_id)
		values (0, 'legion', 'LEGION-1001', 'held', 'delivery', $1, $1, $2, $3)`, clock, newestFloor+1, pause)
	endedResumes("record the base's ended resumes", "ended-", endedOfIssue)
	if got := countRows(t, st, "pod_releases"); got != baseReleases {
		t.Fatalf("the base holds %d releases, want %d", got, baseReleases)
	}
	if got := countRows(t, st, "pod_resumes"); got != baseResumes {
		t.Fatalf("the base holds %d resumes, want %d", got, baseResumes)
	}

	marked := func(left string) []int64 {
		t.Helper()
		rows, err := st.Pool().Query(ctx, `select id from pod_resumes
			where role = 'held' or (role like 'role-%' and role <> $1) order by id`, left)
		if err != nil {
			t.Fatalf("read the judged resumes but %s: %v", left, err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			t.Fatalf("read the judged resumes but %s: %v", left, err)
		}
		return ids
	}
	want = map[bool][]int64{
		false: marked(fmt.Sprintf("role-%02d", olderJudged)),
		true:  marked(fmt.Sprintf("role-%02d", stuckJudged)),
	}

	grow = func() {
		t.Helper()
		endedResumes("record the base issues' ended resumes", "gone-", goneOfIssue)
		exec("record another project's open resumes", `insert into pod_resumes (project, issue, role, kind, at, clock_at)
			select 'widgets', 'WIDGETS-' || i, 'role-' || lpad(j::text, 2, '0'), 'delivery', $3::timestamptz, $3::timestamptz
			from generate_series(1, $1::int) i, generate_series(1, $2::int) j order by i, j`,
			otherIssues, otherOpenOfIssue, clock)
		exec("record another project's ended resumes", `insert into pod_resumes (project, issue, role, kind, at, clock_at, first_turn_at, closed_at)
			select 'widgets', 'WIDGETS-' || (n % $2::int + 1), 'gone-' || n, 'delivery', $3::timestamptz, $3::timestamptz,
				case when n % $4::int <> 0 then $3::timestamptz + interval '1 minute' end,
				case when n % $4::int = 0 then $3::timestamptz + interval '1 minute' end
			from generate_series(1, $1::int) n order by n`,
			otherGone, otherIssues, clock, closedEvery)
		exec("record older releases of the base's issues", `insert into pod_releases (id, project, issue, generation, roles, at)
			select (i - 1) * $2::int + k, 'legion', 'LEGION-' || (1000 + i), 1, 'implementer', $3::timestamptz + k * interval '1 second'
			from generate_series(1, $1::int) i, generate_series(1, $2::int) k order by i, k`,
			issues, olderOfIssue, clock.Add(-48*time.Hour))
		exec("record newer releases of other issues of legion", `insert into pod_releases (id, project, issue, generation, roles, at)
			select 2000000 + (k - 1) * $1::int + i, 'legion', 'LEGION-' || (2000 + i), 1, 'implementer', $3::timestamptz + k * interval '1 second'
			from generate_series(1, $2::int) k, generate_series(1, $1::int) i order by k, i`,
			newerIssues, newerOfIssue, clock)
		exec("record another project's releases", `insert into pod_releases (id, project, issue, generation, roles, at)
			select 3000000 + n, 'widgets', 'WIDGETS-' || (n % $2::int + 1), 1, 'implementer', $3::timestamptz + n * interval '1 second'
			from generate_series(1, $1::int) n order by n`,
			otherReleases, otherIssues, clock)
		if got := countRows(t, st, "pod_releases"); got != 11*baseReleases {
			t.Fatalf("after the growth pod_releases holds %d rows, want %d: the base's and ten times as many", got, 11*baseReleases)
		}
		if got := countRows(t, st, "pod_resumes"); got != 11*baseResumes {
			t.Fatalf("after the growth pod_resumes holds %d rows, want %d: the base's and ten times as many", got, 11*baseResumes)
		}
	}
	return want, grow
}

// 20261205224500 indexes pod_releases on (project, issue, id) where roles is not empty, so the
// unfinished form of podResumesWithoutAFirstTurn reaches each judged resume's issue's newest
// release that suspended a role, and for a held resume a later one, by a descent of an index
// rather than a walk of the table. Each form is measured, with the bound the daemon gives it, at
// the base and after grow adds rows neither form judges (seedUnfinishedReads), and each scan of
// pod_resumes and pod_releases in its plan is paired with the scan at its position at the other
// size; a plan whose scans do not pair fails, since no scan's growth can be read from it. On a
// store migrated whole, each scan reads through an Index Cond at both sizes, and its own blocks
// grow by no more than one for each of its Actual Loops, which is one more index level at each
// descent of an index scan; and the answer is the same at both sizes. The negative control is the
// store before the migration, on the same rows: there each scan of pod_releases in the unfinished
// form's plan, the max(id) subquery's and the held resume's not exists, grows past that allowance,
// and one reads through no Index Cond. Each scan is held to its own allowance, so a plan in which
// either subquery walks pod_releases_pkey fails on the migrated store as each does in the control.
// The stuck form reads no release, so it holds to the migrated store's rules on both.
func TestTheUnfinishedReadReachesEachIssuesNewestReleaseByAnIndexFrom20261205224500(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Microsecond)
	forms := []struct {
		name     string
		unmarked bool
		bound    time.Time
	}{
		{name: "unfinished", unmarked: false, bound: now},
		{name: "stuck", unmarked: true, bound: now.Add(-10 * time.Minute)},
	}
	for _, schema := range []struct {
		name    string
		indexed bool
		open    func(t *testing.T) *Store
	}{
		{name: "before the migration", open: func(t *testing.T) *Store {
			st := emptyStore(t)
			migrateThrough(t, st, podReleasesIssueSuspendingVersion-1)
			return st
		}},
		{name: "migrated whole", indexed: true, open: migratedStore},
	} {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			st := schema.open(t)
			want, grow := seedUnfinishedReads(t, st, now)
			settleResumeTables(t, st)
			before := map[bool]readMeasure{}
			for _, form := range forms {
				before[form.unmarked] = measureResumesRead(t, st, form.unmarked, form.bound)
			}
			grow()
			settleResumeTables(t, st)
			for _, form := range forms {
				small, large := before[form.unmarked], measureResumesRead(t, st, form.unmarked, form.bound)
				if !slices.Equal(small.ids, want[form.unmarked]) || !slices.Equal(large.ids, want[form.unmarked]) {
					t.Errorf("%s, the %s form answers %v at the base and %v after the growth, want %v at both: the growth holds no row the read judges",
						schema.name, form.name, small.ids, large.ids, want[form.unmarked])
				}
				control := !schema.indexed && !form.unmarked
				if control {
					if !slices.ContainsFunc(large.unbounded(), func(s tableScan) bool { return s.table == "pod_releases" }) {
						t.Errorf("%s, the %s form's plan reads pod_releases only through an Index Cond (%v): the control proves nothing",
							schema.name, form.name, large.scans)
					}
				} else {
					for size, m := range map[string]readMeasure{"at the base": small, "after the growth": large} {
						if unbounded := m.unbounded(); len(unbounded) != 0 || len(m.scans) == 0 {
							t.Errorf("%s, the %s form's plan %s reads %v through no Index Cond, of its scans %v; want every scan of pod_resumes and pod_releases through one",
								schema.name, form.name, size, unbounded, m.scans)
						}
					}
				}
				if !pairs(small.scans, large.scans) {
					t.Errorf("%s, the %s form's plan scans %v at the base and %v after the growth; want the same table, node type and index at each position, without which no scan's growth can be read",
						schema.name, form.name, small.scans, large.scans)
					continue
				}
				for i, scan := range large.scans {
					base, grown := small.scans[i].ownBlocks(), scan.ownBlocks()
					t.Logf("%s, the %s form: %v reads %d blocks of its own at the base, %d after the growth",
						schema.name, form.name, scan, base, grown)
					pastLoops := grown-base > int64(scan.Loops)
					switch {
					case control && scan.table == "pod_releases" && !pastLoops:
						t.Errorf("%s, the %s form's %v reads %d blocks of its own at the base and %d after the growth, within one more for each of its %v loops: the control proves nothing",
							schema.name, form.name, scan, base, grown, scan.Loops)
					case !control && pastLoops:
						t.Errorf("%s, the %s form's %v reads %d blocks of its own at the base and %d after the growth, over rows it does not judge, past one more block for each of its %v loops",
							schema.name, form.name, scan, base, grown, scan.Loops)
					}
				}
			}
		})
	}
}

// Each form of podResumesWithoutAFirstTurn answers the same rows on one database before
// 20261205224500 and after Migrate applies it there, the stuck form through StuckPodResumes and the
// unfinished form through UnfinishedPodResumesTx, each at the bound the daemon gives it: both
// times, each answers the ids the case table says it keeps, and the migration adds an index and
// changes no row. The negative control is in the table: each case a form leaves out is a resume
// that form would answer had it lost the condition the case is for, and the store before the
// migration answers as the release before it answers.
func TestTheStuckAndStrandedReadsAnswerTheSameAcross20261205224500(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := emptyStore(t)
	migrateThrough(t, st, podReleasesIssueSuspendingVersion-1)
	now := time.Now().UTC().Truncate(time.Microsecond)
	unfinishedBound, stuckBound := now, now.Add(-10*time.Minute)
	woke := now.Add(-time.Hour)

	ended := endedPause(t, st, "a pause its held resumes waited out", woke.Add(-time.Hour), woke.Add(-30*time.Minute))
	if _, err := st.Pool().Exec(ctx, `insert into project_pauses (project, began_at, by_kind, reason)
		values ('PAUSED', $1, 'operator', 'a pause that holds its project now')`, woke.Add(-time.Hour)); err != nil {
		t.Fatalf("record the open pause: %v", err)
	}
	for _, release := range []struct {
		id                    int64
		project, issue, roles string
	}{
		{101, "legion", "LEGION-1", "implementer"},
		{102, "legion", "LEGION-1", "implementer"},
		{201, "legion", "LEGION-2", "implementer"},
		{202, "legion", "LEGION-2", ""},
		{301, "legion", "LEGION-3", "implementer"},
		{401, "legion", "LEGION-4", "implementer"},
		{402, "legion", "LEGION-4", "tester"},
		{901, "paused", "PAUSED-1", "implementer"},
	} {
		if _, err := st.Pool().Exec(ctx, `insert into pod_releases (id, project, issue, generation, roles, at) values ($1, $2, $3, 1, $4, $5)`,
			release.id, release.project, release.issue, release.roles, woke.Add(-2*time.Hour)); err != nil {
			t.Fatalf("record release %d: %v", release.id, err)
		}
	}

	// Each case is a resume, and keptUnfinished and keptStuck are whether the stranded read and
	// the stuck read keep it.
	cases := []struct {
		name                      string
		project, issue, role      string
		release, seen             int64
		held                      bool
		closed, firstTurn         bool
		queued, late, stuck       bool
		keptUnfinished, keptStuck bool
		id                        int64
	}{
		{name: "a resume of its issue's newest release", project: "legion", issue: "LEGION-1", role: "implementer",
			release: 102, seen: 102, keptUnfinished: true, keptStuck: true},
		{name: "a resume of an older release of its issue", project: "legion", issue: "LEGION-1", role: "tester",
			release: 101, seen: 102, keptUnfinished: false, keptStuck: true},
		{name: "a resume whose issue's newest release, after its own, suspended no role", project: "legion", issue: "LEGION-2", role: "implementer",
			release: 201, seen: 202, keptUnfinished: true, keptStuck: true},
		{name: "a resume a pause held, with no later release that suspended a role", project: "legion", issue: "LEGION-3", role: "implementer",
			held: true, seen: 301, keptUnfinished: true, keptStuck: true},
		{name: "a resume a pause held, with a later release that suspended a role", project: "legion", issue: "LEGION-4", role: "implementer",
			held: true, seen: 401, keptUnfinished: false, keptStuck: true},
		{name: "a closed resume", project: "legion", issue: "LEGION-1", role: "reviewer",
			release: 102, seen: 102, closed: true},
		{name: "a resume with a first turn", project: "legion", issue: "LEGION-1", role: "planner",
			release: 102, seen: 102, firstTurn: true},
		{name: "a queued resume", project: "legion", issue: "LEGION-1", role: "merger",
			release: 102, seen: 102, queued: true},
		{name: "a resume of a project paused now", project: "paused", issue: "PAUSED-1", role: "implementer",
			release: 901, seen: 901},
		{name: "a resume whose clock started after the bound", project: "legion", issue: "LEGION-1", role: "architect",
			release: 102, seen: 102, late: true},
		{name: "a resume marked stuck", project: "legion", issue: "LEGION-1", role: "designer",
			release: 102, seen: 102, stuck: true, keptUnfinished: true, keptStuck: false},
	}
	for i := range cases {
		c := &cases[i]
		var pause, closedAt, firstTurnAt any
		if c.held {
			pause = ended
		}
		if c.closed {
			closedAt = woke.Add(time.Minute)
		}
		if c.firstTurn {
			firstTurnAt = woke.Add(time.Minute)
		}
		clock := woke
		if c.late {
			clock = now.Add(time.Minute)
		}
		if err := st.Pool().QueryRow(ctx, `insert into pod_resumes (release_id, project, issue, role, kind, at, clock_at, seen_release,
				pause_id, closed_at, first_turn_at, queued, stuck)
			values ($1, $2, $3, $4, 'delivery', $5, $6, $7, $8, $9, $10, $11, $12) returning id`,
			c.release, c.project, c.issue, c.role, woke, clock, c.seen, pause, closedAt, firstTurnAt, c.queued, c.stuck).Scan(&c.id); err != nil {
			t.Fatalf("record %s: %v", c.name, err)
		}
	}
	var wantUnfinished, wantStuck []int64
	for _, c := range cases {
		if c.keptUnfinished {
			wantUnfinished = append(wantUnfinished, c.id)
		}
		if c.keptStuck {
			wantStuck = append(wantStuck, c.id)
		}
	}

	reads := func(when string) {
		t.Helper()
		var unfinished, stuck []int64
		for _, project := range []string{"legion", "paused"} {
			u, err := unfinishedResumes(ctx, st, project, unfinishedBound)
			if err != nil {
				t.Fatalf("%s, the stranded read of %s: %v", when, project, err)
			}
			s, err := st.StuckPodResumes(ctx, project, stuckBound)
			if err != nil {
				t.Fatalf("%s, the stuck read of %s: %v", when, project, err)
			}
			for _, r := range u {
				unfinished = append(unfinished, r.ID)
			}
			for _, r := range s {
				stuck = append(stuck, r.ID)
			}
		}
		slices.Sort(unfinished)
		slices.Sort(stuck)
		for _, form := range []struct {
			name      string
			got, want []int64
		}{
			{"the stranded read", unfinished, wantUnfinished},
			{"the stuck read", stuck, wantStuck},
		} {
			if slices.Equal(form.got, form.want) {
				continue
			}
			var wrong []string
			for _, c := range cases {
				if kept := slices.Contains(form.want, c.id); slices.Contains(form.got, c.id) != kept {
					wrong = append(wrong, fmt.Sprintf("%s (%d, kept %t)", c.name, c.id, kept))
				}
			}
			t.Errorf("%s, %s answers %v, want %v; the cases it answers otherwise than the table: %s",
				when, form.name, form.got, form.want, strings.Join(wrong, "; "))
		}
	}

	const index = `select indexdef from pg_indexes where tablename = 'pod_releases' and indexname = 'pod_releases_issue_suspending'`
	if got := rowsAsText(t, st, index); len(got) != 0 {
		t.Fatalf("pod_releases_issue_suspending before the migration = %v, want none", got)
	}
	reads("before the migration")
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if got := rowsAsText(t, st, index); len(got) != 1 || !strings.Contains(got[0], "USING btree (project, issue, id) WHERE (roles <> ''::text)") {
		t.Fatalf("pod_releases_issue_suspending after the migration = %v, want one btree index on (project, issue, id) where roles <> ''", got)
	}
	reads("after the migration")
}
