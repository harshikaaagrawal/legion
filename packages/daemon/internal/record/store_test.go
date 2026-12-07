package record

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/lockwaittest"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testpg"
	"github.com/sjawhar/legion/daemon/internal/testpg/testdb"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

var _ Store = NewStore()

// emptyStore is a store on an empty, unmigrated database of its own, dropped when the test ends.
// The tests that apply part of the migration set by hand and count what Migrate then applies
// need one. The record has no in-memory implementation — its transaction and locking semantics
// are PostgreSQL's — so without LEGION_TEST_PG_DSN there is nothing to run against and the test
// is skipped (testdb.Database).
func emptyStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), testdb.Database(t, "legion_record_test"))
	if err != nil {
		t.Fatalf("open the test database: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

// migratedStore is a store on a database carrying every migration, cloned from the package's
// template rather than migrated here. emptyStore stays an empty, unmigrated database: the tests
// that apply part of the migration set by hand and count what Migrate then applies need one.
func migratedStore(t *testing.T) *store.Store {
	t.Helper()
	return testpg.CloneStore(t, "legion_record_test")
}

func inTx(t *testing.T, st *store.Store, fn func(pgx.Tx)) {
	t.Helper()
	if err := store.Transact(context.Background(), st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		fn(tx)
		return nil
	}); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func issueFixture(key string) Issue {
	parent := "LEGION-200"
	return Issue{
		Key:             key,
		Tree:            key,
		Project:         "LEGION",
		Title:           "Persist every workflow fact",
		Parent:          &parent,
		Phase:           phase.Implementing,
		Generation:      3,
		Status:          "in_progress",
		Rank:            "00042U",
		HandedOver:      true,
		LastDispatchSeq: 41,
		Repo:            "acme/widgets",
		DefaultBranch:   "release/v7.1",
		GitHubRepo:      "Acme/Widgets",
	}
}

// fixtureRunning is the running steps an issue of issueFixture reads back with while it stands in
// implementing at a generation of no plan rows: the one step of the task default at implementing's
// place on today's line, worked by the implementer, whose claim its role names (RunningOf). PutIssue
// writes nothing of them, and every read of the issue gives them back with it
// (TestAnIssueReadsEachOfItsRunningSteps holds that read), so a round trip of such an issue wants
// them beside the fields PutIssue writes.
var fixtureRunning = []RunningStep{{Task: plan.DefaultTask, Place: TaskPlace{Kind: PlaceStep, Position: 2},
	Role: claim.RoleImplementer, Phase: phase.Implementing, Agent: claim.Agent(claim.RoleImplementer)}}

// readIssue reads the record of key through records, failing where none stands: the read that both
// branch_started_test.go and claim_left_test.go run to watch one column of the issue across writes.
func readIssue(t *testing.T, st *store.Store, records *Postgres, key string) *Issue {
	t.Helper()
	var got *Issue
	inTx(t, st, func(tx pgx.Tx) {
		var err error
		got, err = records.Issue(context.Background(), tx, key)
		must(t, err)
	})
	if got == nil {
		t.Fatalf("issue %s has no record", key)
	}
	return got
}

// written is got with the movement, the stored wait and the tree's run taken off, after holding it
// to what PutIssue promises of that column and of the merge: moved_at is not null and no write of
// the record names it (PutIssue's own carve-out, which keeps a stale copy from writing a movement
// away), so a row read back always carries the moment it was written, which no fixture can name;
// and the merge snapshot is no write of PutIssue's either, so a row PutIssue wrote reads none.
// close_wait is jsonb, so Postgres returns it with its keys reordered, not byte for byte as it was
// written: it is compared on its own, decoded, where a test writes one. So written checks moved_at
// and the merge here, once, and takes off only moved_at, close_wait and tree_generation: every
// comparison below is of the fields PutIssue writes on every write.
func written(t *testing.T, got *Issue) *Issue {
	t.Helper()
	if got == nil {
		return nil
	}
	if got.MovedAt.IsZero() {
		t.Fatalf("issue %s reads back carrying no movement: moved_at is not null and every row is stamped when it is written", got.Key)
	}
	if got.Merge.Merged() {
		t.Fatalf("issue %s reads back with the merge %+v, want none: PutIssue writes none", got.Key, got.Merge)
	}
	// tree_generation is written at the insert, from the record or its generation, and by an update
	// only where it moves the issue to another tree (TestAWholeTreeRerunRaisesTheTreeGeneration and
	// TestARootAHandOverMadeStartsItsTreeGenerationAtItsOwn hold it), so it is left out of the
	// comparisons of the fields PutIssue writes on every write.
	bare := *got
	bare.MovedAt, bare.TreeGeneration = time.Time{}, 0
	bare.CloseWait = nil
	return &bare
}

// writtenAll is written over a list of records.
func writtenAll(t *testing.T, got []Issue) []Issue {
	t.Helper()
	bare := make([]Issue, 0, len(got))
	for _, issue := range got {
		bare = append(bare, *written(t, &issue))
	}
	return bare
}

// An issue's repository, its default branch and GitHub's spelling of the repository are taken
// when the daemon first records the issue: the store refuses a record without any of them, or
// whose GitHub spelling names another repository. A later record of the issue moves none of the
// three, whatever it carries, because PutIssue names them nowhere in its update: a path that
// rebuilt the record from an observation prepared before a correction writes the old repository
// over nothing. CorrectIssueRepository is the one writer that moves an issue onto another
// repository, and the one-time rename pass writes a pair's new name beside it
// (RenameIssueRepository).
func TestPutIssueRefusesAMissingRepositoryAndMovesNoRecordedOne(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	for _, tc := range []struct {
		name   string
		change func(*Issue)
		want   string
	}{
		{"no repository", func(issue *Issue) { issue.Repo = "" }, "record issue LEGION-301: repository is required"},
		{"no default branch", func(issue *Issue) { issue.DefaultBranch = "" }, "record issue LEGION-301: default branch is required"},
		{"no GitHub spelling", func(issue *Issue) { issue.GitHubRepo = "" }, "record issue LEGION-301: GitHub's spelling of its repository is required"},
		{"a GitHub spelling of another repository", func(issue *Issue) { issue.GitHubRepo = "acme/gadgets" },
			"record issue LEGION-301: GitHub's spelling acme/gadgets names another repository than acme/widgets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issue := issueFixture("LEGION-301")
			tc.change(&issue)
			err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error { return records.PutIssue(ctx, tx, issue) })
			if err == nil || err.Error() != tc.want {
				t.Fatalf("PutIssue = %v, want %q", err, tc.want)
			}
		})
	}

	recorded := issueFixture("LEGION-302")
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, recorded)) })
	for _, tc := range []struct {
		name   string
		change func(*Issue)
	}{
		{"another repository", func(issue *Issue) { issue.Repo, issue.GitHubRepo = "acme/gadgets", "acme/gadgets" }},
		{"another default branch", func(issue *Issue) { issue.DefaultBranch = "main" }},
		{"another GitHub spelling", func(issue *Issue) { issue.GitHubRepo = "ACME/WIDGETS" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			moved := recorded
			tc.change(&moved)
			if err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error { return records.PutIssue(ctx, tx, moved) }); err != nil {
				t.Fatalf("PutIssue carrying %s = %v, want it recorded: no write of an issue is refused for its repository", tc.name, err)
			}
		})
	}
	standing := recorded
	standing.Running = fixtureRunning
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.Issue(ctx, tx, recorded.Key)
		must(t, err)
		if !reflect.DeepEqual(written(t, got), &standing) {
			t.Fatalf("issue after writes carrying another repository = %#v, want the recorded one standing: %#v", got, standing)
		}
	})
}

// Dispatch owns an issue's repository, so a correction of it reaches the record:
// one statement writes the new repository, its default branch and GitHub's spelling of it, and
// keeps the repository the record held with the moment the daemon applied it, which is what lets
// the worker's next task name both and what says that work saved before that moment is of the
// repository the issue has left. The statement matches only a record on another repository, so a
// second pass reading the same correction writes nothing, answers that it wrote nothing, and
// leaves the first correction's two marks where they are. It refuses an incomplete repository and
// a GitHub spelling of another repository as FillIssueRepository does, since the record's two
// repository columns must name one repository whoever writes them.
func TestCorrectIssueRepositoryWritesTheCorrectionAndKeepsTheRepositoryTheIssueLeft(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 12, 1, 21, 23, 0, time.UTC)
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-601"))) })
	inTx(t, st, func(tx pgx.Tx) {
		corrected, err := records.CorrectIssueRepository(ctx, tx, "LEGION-601", "zeta/tools", "main", "Zeta/Tools", at)
		must(t, err)
		if !corrected {
			t.Fatal("CorrectIssueRepository = false, want true: the record was on another repository")
		}
		got, err := records.Issue(ctx, tx, "LEGION-601")
		must(t, err)
		if got.Repo != "zeta/tools" || got.DefaultBranch != "main" || got.GitHubRepo != "Zeta/Tools" {
			t.Fatalf("corrected issue = %s@%s (GitHub's %s), want zeta/tools@main (GitHub's Zeta/Tools)", got.Repo, got.DefaultBranch, got.GitHubRepo)
		}
		if c := got.RepoCorrection; c == nil || c.Before != "acme/widgets" || !c.At.Equal(at) {
			t.Fatalf("the correction = %+v, want acme/widgets left at %v: the repository the issue left, at the moment of the correction", c, at)
		}

		again, err := records.CorrectIssueRepository(ctx, tx, "LEGION-601", "zeta/tools", "release/v9", "Zeta/Tools", at.Add(time.Hour))
		must(t, err)
		if again {
			t.Fatal("a second correction onto the same repository = true, want false: there was nothing to correct")
		}
		unmoved, err := records.Issue(ctx, tx, "LEGION-601")
		must(t, err)
		if !reflect.DeepEqual(unmoved, got) {
			t.Fatalf("issue after the repeated correction = %#v, want it unmoved: %#v", unmoved, got)
		}
	})
	for _, tc := range []struct {
		name, repo, branch, github, want string
	}{
		{"no repository", "", "main", "Zeta/Tools",
			"correct the repository of LEGION-601: the repository, its default branch and GitHub's spelling of it are required"},
		{"no default branch", "zeta/tools", "", "Zeta/Tools",
			"correct the repository of LEGION-601: the repository, its default branch and GitHub's spelling of it are required"},
		{"no GitHub spelling", "zeta/tools", "main", "",
			"correct the repository of LEGION-601: the repository, its default branch and GitHub's spelling of it are required"},
		{"a GitHub spelling of another repository", "zeta/tools", "main", "acme/gadgets",
			"correct the repository of LEGION-601: GitHub's spelling acme/gadgets names another repository than zeta/tools"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inTx(t, st, func(tx pgx.Tx) {
				corrected, err := records.CorrectIssueRepository(ctx, tx, "LEGION-601", tc.repo, tc.branch, tc.github, at)
				if err == nil || err.Error() != tc.want {
					t.Fatalf("CorrectIssueRepository = %v, want %q", err, tc.want)
				}
				if corrected {
					t.Fatal("a refused correction answers true, want false: it wrote nothing")
				}
			})
		})
	}
}

// A record that holds no repository (Issue.Unfilled) is the backfill's to fill, and the
// correction's statement writes nothing on it: it answers false, and the record stands as it was,
// with no repository, no repository it left, no moment of a correction and nothing waiting. The
// daemon asks for no such correction, so the statement is driven here by hand over a record
// emptied as the migration that added the repository columns left every earlier row.
func TestCorrectIssueRepositoryWritesNothingOnARecordWithNoRepository(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 12, 1, 21, 23, 0, time.UTC)
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-605"))) })
	inTx(t, st, func(tx pgx.Tx) {
		if _, err := tx.Exec(ctx, "update issues set repo = '', default_branch = '', github_repo = '' where key = $1", "LEGION-605"); err != nil {
			t.Fatal(err)
		}
		unfilled, err := records.Issue(ctx, tx, "LEGION-605")
		must(t, err)
		corrected, err := records.CorrectIssueRepository(ctx, tx, "LEGION-605", "zeta/tools", "main", "Zeta/Tools", at)
		must(t, err)
		if corrected {
			t.Fatal("CorrectIssueRepository = true, want false: a record with no repository is the backfill's to fill")
		}
		got, err := records.Issue(ctx, tx, "LEGION-605")
		must(t, err)
		if got.Repo != "" || got.RepoCorrection != nil || !reflect.DeepEqual(got, unfilled) {
			t.Fatalf("the record after the correction = %#v, want it as it was, with no repository and no correction: %#v", got, unfilled)
		}
	})
}

// A copy of the issue read before a correction is acted on after it — every observation the
// daemon prepares is one — and the pass that records it must neither be refused nor undo the
// correction. So the write goes through, everything it carries but the repository is recorded,
// and the corrected repository stands with the marks of its correction. A refusal of this write
// would keep a repository a person corrected in Dispatch from ever reaching a running tree.
func TestPutIssueCarryingTheOldRepositoryLeavesTheCorrectedRepositoryStanding(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 12, 1, 21, 23, 0, time.UTC)
	stale := issueFixture("LEGION-602")
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, stale)) })
	inTx(t, st, func(tx pgx.Tx) {
		corrected, err := records.CorrectIssueRepository(ctx, tx, "LEGION-602", "zeta/tools", "main", "Zeta/Tools", at)
		must(t, err)
		if !corrected {
			t.Fatal("CorrectIssueRepository = false, want true")
		}
	})
	stale.Title, stale.LastDispatchSeq = "Persist every workflow fact, corrected", 42
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, stale)) })
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.Issue(ctx, tx, "LEGION-602")
		must(t, err)
		if got.Repo != "zeta/tools" || got.DefaultBranch != "main" || got.GitHubRepo != "Zeta/Tools" {
			t.Fatalf("issue after a stale write = %s@%s (GitHub's %s), want the corrected zeta/tools@main (GitHub's Zeta/Tools)", got.Repo, got.DefaultBranch, got.GitHubRepo)
		}
		if c := got.RepoCorrection; c == nil || c.Before != "acme/widgets" || !c.At.Equal(at) {
			t.Fatalf("the correction after a stale write = %+v, want acme/widgets left at %v", c, at)
		}
		if got.Title != stale.Title || got.LastDispatchSeq != stale.LastDispatchSeq {
			t.Fatalf("issue after a stale write = %q at seq %d, want the write's own %q at seq %d: only the repository is kept from it", got.Title, got.LastDispatchSeq, stale.Title, stale.LastDispatchSeq)
		}
	})
}

// A repository Dispatch names that the daemon has not applied is written on the record with the
// reason it waits, so the next pass and a person reading the record see what is pending rather
// than silence. The note writes that change and nothing else — the recorded repository is the
// one the issue still runs on until a correction moves it — and nil clears it, which is how a
// pass that finds the change gone says so.
func TestNoteIssueRepositoryChangeWritesTheWaitingChangeAndClearsIt(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	waiting := RepositoryChange{Pending: "zeta/tools", Reason: "GitHub has not answered for zeta/tools yet"}
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-603"))) })
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.NoteIssueRepositoryChange(ctx, tx, "LEGION-603", &waiting))
		got, err := records.Issue(ctx, tx, "LEGION-603")
		must(t, err)
		if got.RepoChange == nil || *got.RepoChange != waiting {
			t.Fatalf("the waiting change = %+v, want %+v", got.RepoChange, waiting)
		}
		if got.Repo != "acme/widgets" || got.RepoCorrection != nil {
			t.Fatalf("the record after a note = %s, corrected %+v, want the recorded repository and no correction: a note applies nothing", got.Repo, got.RepoCorrection)
		}
		must(t, records.NoteIssueRepositoryChange(ctx, tx, "LEGION-603", nil))
		cleared, err := records.Issue(ctx, tx, "LEGION-603")
		must(t, err)
		if cleared.RepoChange != nil {
			t.Fatalf("the change after a clear = %+v, want none", cleared.RepoChange)
		}
	})
}

// The correction clears the change it applies, in the one statement that applies it: a change
// still noted beside a record already on that repository would be read by the next pass as work
// to do, and it would correct nothing for ever.
func TestCorrectIssueRepositoryClearsTheWaitingRepositoryChange(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 12, 1, 21, 23, 0, time.UTC)
	inTx(t, st, func(tx pgx.Tx) { must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-604"))) })
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.NoteIssueRepositoryChange(ctx, tx, "LEGION-604", &RepositoryChange{Pending: "zeta/tools", Reason: "GitHub has not answered for zeta/tools yet"}))
		corrected, err := records.CorrectIssueRepository(ctx, tx, "LEGION-604", "zeta/tools", "main", "Zeta/Tools", at)
		must(t, err)
		if !corrected {
			t.Fatal("CorrectIssueRepository = false, want true")
		}
		got, err := records.Issue(ctx, tx, "LEGION-604")
		must(t, err)
		if got.RepoChange != nil {
			t.Fatalf("the change after the correction = %+v, want none: the correction applied it", got.RepoChange)
		}
		if got.Repo != "zeta/tools" || got.RepoCorrection == nil || got.RepoCorrection.Before != "acme/widgets" {
			t.Fatalf("the corrected record = %s, corrected %+v, want zeta/tools after acme/widgets", got.Repo, got.RepoCorrection)
		}
	})
}

// QueuedRootsUnder lists, by key, exactly the labelled todo roots whose Ancestry holds the key,
// whatever their parent: not a root whose chain holds another key, an unlabelled one, one in
// another status, nor a child in a tree. A root's Ancestry reads back as it was written.
func TestQueuedRootsUnderListsTheLabelledTodoRootsWhoseChainHoldsTheKey(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := func(key, tree, status string, handed bool, ancestry ...string) Issue {
		issue := issueFixture(key)
		issue.Tree, issue.Status, issue.HandedOver, issue.Ancestry = tree, status, handed, ancestry
		if len(ancestry) != 0 {
			issue.Parent = ParentOf(ancestry[0])
		}
		return issue
	}
	inTx(t, st, func(tx pgx.Tx) {
		for _, recorded := range []Issue{
			issue("LEGION-300", "LEGION-300", "in_progress", true),
			issue("LEGION-302", "LEGION-302", "todo", true, "LEGION-401", "LEGION-400", "LEGION-300"),
			issue("LEGION-301", "LEGION-301", "todo", true, "LEGION-400", "LEGION-300"),
			issue("LEGION-303", "LEGION-303", "todo", true, "LEGION-300"),
			issue("LEGION-304", "LEGION-304", "todo", false, "LEGION-400"),
			issue("LEGION-305", "LEGION-305", "backlog", true, "LEGION-400"),
			issue("LEGION-306", "LEGION-300", "todo", true, "LEGION-400"),
			issue("LEGION-307", "LEGION-307", "todo", true),
		} {
			must(t, records.PutIssue(ctx, tx, recorded))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		roots, err := records.QueuedRootsUnder(ctx, tx, "LEGION-400")
		must(t, err)
		var keys []string
		for _, root := range roots {
			keys = append(keys, root.Key)
		}
		if !reflect.DeepEqual(keys, []string{"LEGION-301", "LEGION-302"}) {
			t.Fatalf("QueuedRootsUnder(LEGION-400) = %v, want LEGION-301 and LEGION-302", keys)
		}
		if !reflect.DeepEqual(roots[1].Ancestry, []string{"LEGION-401", "LEGION-400", "LEGION-300"}) || roots[1].Status != "todo" {
			t.Fatalf("QueuedRootsUnder(LEGION-400)[1] = %#v, want the whole record of LEGION-302", roots[1])
		}
		none, err := records.Issue(ctx, tx, "LEGION-307")
		must(t, err)
		if none.Ancestry != nil {
			t.Fatalf("LEGION-307 reads back with Ancestry %#v, want nil as written", none.Ancestry)
		}
	})
}

// A record written before the schema carried the issue's repository has none, and the boot fills
// it (daemon's backfillRepositories): UnfilledIssues lists one project's unfilled records, and
// FillIssueRepository fills one, once, with GitHub's spelling beside the record's own.
func TestUnfilledIssuesAndFillIssueRepository(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-401")))
		for _, key := range []string{"LEGION-402", "LEGION-403", "OTHER-404"} {
			if _, err := tx.Exec(ctx, `insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
				values ($1, $1, split_part($1, '-', 1), $1, 'planning', 1, 'in_progress', 'A', 1)`, key); err != nil {
				t.Fatal(err)
			}
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		unfilled, err := records.UnfilledIssues(ctx, tx, "LEGION")
		must(t, err)
		var keys []string
		for _, issue := range unfilled {
			keys = append(keys, issue.Key)
		}
		if !reflect.DeepEqual(keys, []string{"LEGION-402", "LEGION-403"}) {
			t.Fatalf("UnfilledIssues(LEGION) = %v, want LEGION-402 and LEGION-403", keys)
		}
		must(t, records.FillIssueRepository(ctx, tx, "LEGION-402", "acme/widgets", "release/v7.1", "Acme/Widgets"))
		got, err := records.Issue(ctx, tx, "LEGION-402")
		must(t, err)
		if got.Repo != "acme/widgets" || got.DefaultBranch != "release/v7.1" || got.GitHubRepo != "Acme/Widgets" {
			t.Fatalf("filled issue = %s@%s (GitHub's %s), want acme/widgets@release/v7.1 (GitHub's Acme/Widgets)", got.Repo, got.DefaultBranch, got.GitHubRepo)
		}
		if err := records.FillIssueRepository(ctx, tx, "LEGION-402", "acme/gadgets", "main", "acme/gadgets"); err == nil ||
			err.Error() != "fill the repository of LEGION-402: it has no unfilled record" {
			t.Fatalf("a second fill = %v, want it refused", err)
		}
		unfilled, err = records.UnfilledIssues(ctx, tx, "LEGION")
		must(t, err)
		if len(unfilled) != 1 || unfilled[0].Key != "LEGION-403" {
			t.Fatalf("UnfilledIssues after one fill = %#v, want LEGION-403 alone", unfilled)
		}
	})
}

// A record written before the schema carried GitHub's spelling of its repository has its own
// spelling and no GitHub one, and the boot names it (daemon's backfillRepositories):
// UnnamedIssues lists one project's such records, and NameIssueRepository names one, once, with a
// spelling of the record's own repository alone, refusing another repository as
// FillIssueRepository does.
func TestUnnamedIssuesAndNameIssueRepository(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-501")))
		for _, key := range []string{"LEGION-502", "OTHER-503"} {
			if _, err := tx.Exec(ctx, `insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq, repo, default_branch)
				values ($1, $1, split_part($1, '-', 1), $1, 'planning', 1, 'in_progress', 'A', 1, 'acme/widgets', 'main')`, key); err != nil {
				t.Fatal(err)
			}
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		unnamed, err := records.UnnamedIssues(ctx, tx, "LEGION")
		must(t, err)
		if len(unnamed) != 1 || unnamed[0].Key != "LEGION-502" {
			t.Fatalf("UnnamedIssues(LEGION) = %#v, want LEGION-502 alone", unnamed)
		}
		if err := records.NameIssueRepository(ctx, tx, "LEGION-502", "acme/widgets", "Acme/Gadgets"); err == nil ||
			err.Error() != "name the repository of LEGION-502: GitHub's spelling Acme/Gadgets names another repository than acme/widgets" {
			t.Fatalf("naming another repository = %v, want it refused", err)
		}
		if err := records.NameIssueRepository(ctx, tx, "LEGION-502", "zeta/tools", "Zeta/Tools"); err == nil ||
			err.Error() != "name the repository of LEGION-502: it has no record on zeta/tools without GitHub's spelling" {
			t.Fatalf("naming a record on another repository = %v, want it refused", err)
		}
		must(t, records.NameIssueRepository(ctx, tx, "LEGION-502", "acme/widgets", "Acme/Widgets"))
		got, err := records.Issue(ctx, tx, "LEGION-502")
		must(t, err)
		if got.Repo != "acme/widgets" || got.GitHubRepo != "Acme/Widgets" {
			t.Fatalf("named issue = %s (GitHub's %s), want acme/widgets (GitHub's Acme/Widgets)", got.Repo, got.GitHubRepo)
		}
		if err := records.NameIssueRepository(ctx, tx, "LEGION-502", "acme/widgets", "Acme/Widgets"); err == nil ||
			err.Error() != "name the repository of LEGION-502: it has no record on acme/widgets without GitHub's spelling" {
			t.Fatalf("a second naming = %v, want it refused", err)
		}
	})
}

// What the daemon last said on a Dispatch issue about its repository is kept per issue, so a
// repeated event says nothing again.
func TestRepoNoteRoundTrips(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	posted := time.Date(2026, 10, 16, 18, 0, 0, 0, time.UTC)
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.RepoNote(ctx, tx, "LEGION-501")
		must(t, err)
		if got != nil {
			t.Fatalf("RepoNote before any = %#v, want none", got)
		}
		first := RepoNote{Issue: "LEGION-501", ResolvedRepo: "", Note: "no repository", PostedAt: posted}
		must(t, records.PutRepoNote(ctx, tx, first))
		second := RepoNote{Issue: "LEGION-501", ResolvedRepo: "acme/gadgets", Note: "the review App is not installed", PostedAt: posted.Add(time.Minute)}
		must(t, records.PutRepoNote(ctx, tx, second))
		got, err = records.RepoNote(ctx, tx, "LEGION-501")
		must(t, err)
		if got == nil || got.Issue != second.Issue || got.ResolvedRepo != second.ResolvedRepo || got.Note != second.Note || !got.PostedAt.Equal(second.PostedAt) {
			t.Fatalf("RepoNote = %#v, want %#v", got, second)
		}
	})
}

func TestStackedCheckWaitsReadOnlyTheProjectsWaits(t *testing.T) {
	ctx := t.Context()
	st := migratedStore(t)
	records := NewStore()
	after := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	const base, repo = "legion/LEGION-200", "acme/widgets"
	inTx(t, st, func(tx pgx.Tx) {
		for _, issue := range []Issue{issueFixture("LEGION-208"), {Key: "OTHER-1", Tree: "OTHER-1", Project: "OTHER",
			Repo: repo, GitHubRepo: repo, DefaultBranch: "main", Title: "another project",
			Phase: phase.Done, Generation: 1, Status: DoneStatus, Rank: "A"}} {
			must(t, records.PutIssue(ctx, tx, issue))
			must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: issue.Key, Repo: repo, Number: 43,
				Branch: "legion/" + issue.Key, Base: base, State: PullRequestMerged, MergedAt: after}))
			must(t, records.SetStackedCheckWait(ctx, tx, issue.Key, "legion/"+issue.Key, base, after))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		for project, key := range map[string]string{"LEGION": "LEGION-208", "OTHER": "OTHER-1"} {
			waits, err := records.StackedCheckWaits(ctx, tx, project, "Acme/Widgets", base)
			must(t, err)
			if len(waits) != 1 || waits[0].Issue != key || !waits[0].After.Equal(after) {
				t.Errorf("%s's waits on %s = %+v, want only %s after %s", project, base, waits, key, after)
			}
		}
	})
}

func TestStoreRoundTripsEveryRecord(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-208")
	issue.Tree = "LEGION-200"
	updatedAt := time.Date(2026, 9, 22, 14, 12, 13, 456000000, time.UTC)
	// The close's new columns: close_wait_since and closed_on_checks_at are two neighbouring
	// timestamps, next_change_follows and next_changes two neighbouring integers, so each pair is
	// given values apart from the other's, and the wait (close_wait) its own stored object. A swap
	// of either pair in issueColumns or scanIssue reads this record back wrong.
	waitSince := updatedAt.Add(-time.Hour)
	closedOnChecks := updatedAt.Add(-30 * time.Minute)
	standingTold := updatedAt.Add(-15 * time.Minute)
	wait := StoredWait{Entered: updatedAt.Add(-2 * time.Hour),
		Withdrawn: []WaitWithdrawal{{ID: 7, Text: "a withdrawn defect", Reason: "the architect withdrew it", At: updatedAt.Add(-45 * time.Minute)}}}
	encodedWait, err := json.Marshal(wait)
	must(t, err)
	issue.CloseWaitSince = &waitSince
	issue.CloseWait = encodedWait
	issue.ClosedOnChecksAt = &closedOnChecks
	issue.NextChange = 5
	issue.NextChangeFollows = 11
	issue.NextChanges = 13
	issue.MergerCompletionOwed = true
	issue.StandingToldAt = &standingTold
	approved := 7
	pushes := []ClassifiedPush{
		{SHA: "b1c2d3", Before: "a0b1c2", ByReviewApp: true},
		{SHA: "c2d3e4", Before: "b1c2d3"},
	}
	pr := PullRequest{
		Issue: issue.Key, Repo: "sjawhar/legion", Number: 1243, Branch: "legion/LEGION-208",
		HeadSHA: "b1c2d3", HeadUpdatedAt: updatedAt,
		Failing: []string{"unit"}, Cancelled: []string{"e2e"}, CheckedHead: "b1c2d3",
		CheckRuns: []AttemptRun{{Name: "unit", ID: 91}, {Name: "lint", ID: 92}}, Generation: 4,
		// The commit statuses of the checked head read back in their order, each with its
		// created_at to the millisecond and the head it was stamped with; the run's anchor and its
		// settlement step carry theirs through the JSON of the head run.
		Statuses: []CommitStatus{{Context: "ci/license", State: CommitStatusError, CreatedAt: updatedAt.Add(-time.Minute), Head: "b1c2d3"},
			{Context: "test", State: CommitStatusSuccess, CreatedAt: updatedAt.Add(-2 * time.Minute), Head: "b1c2d3"}},
		Snapshot: "snapshot-4", Pushes: pushes, Moves: []Move{{Before: "9f8e7d", SHA: "a0b1c2"},
			{Before: "a0b1c2", SHA: "b1c2d3", Pushed: true, Repeats: []ClassifiedPush{{SHA: "b1c2d3", Before: "a0b1c2", ByReviewApp: true}, {SHA: "b1c2d3", Before: "a0b1c2", Sender: "legion-implement[bot]"}}}},
		State: PullRequestMerged, MergeSHA: "d4e5f6", MergedAt: updatedAt.Add(time.Minute), MergedIntoIssueBase: true,
		// Every column pullRequestColumns selects is written here and compared by
		// samePullRequest: a field the store persists and the comparison passes over is a field
		// this test cannot fail for, whatever the store does with it. The base and the push onto
		// it, the newest deciding review, GitHub's two verdicts on merging the head and the head
		// held conflicting are the six that were in that position.
		Base: "main", BaseMoved: "f0e1d2",
		ReviewSeen:   ReviewOrder{ID: 4411, SubmittedAt: updatedAt.Add(-2 * time.Hour)},
		Mergeability: MergeabilityMergeable,
		MergeState:   MergeStateClean,
		// The review requests GitHub holds open, the head's rollup, the null reads of `mergeable`
		// and the read time of the read that wrote them, read back as written beside the merge state.
		ReviewsRequested:   new(2),
		HeadChecks:         HeadChecksRunning,
		NullMergeableReads: 2,
		NullMergeableSince: updatedAt.Add(-3 * time.Minute),
		EvidenceReadAt:     updatedAt.Add(-time.Minute),
		ConflictingHead:    "a0b1c2",
		// The first conflicting read still waiting for its second and the ask to merge forward,
		// each a jsonb column of its own, read back with every field and time as written, the
		// merge forwards that landed before the ask among them.
		ConflictRead: &ConflictRead{Head: "b1c2d3", Base: "main", At: updatedAt.Add(2 * time.Minute)},
		MergeForward: &MergeForward{Head: "a0b1c2", Base: "main", Phase: phase.Accepting, Why: ConflictCheckNotGreen,
			AskedAt: updatedAt.Add(-time.Hour), Landed: "b1c2d3", Earlier: []LandedMergeForward{{Head: "8e7d6c", Landed: "9f8e7d"}}},
		ConflictNotice: &ConflictNoticeState{Head: "b1c2d3", Generation: 1, Phase: phase.Reviewing,
			Owner: "legion-legion-208-reviewer", Delivered: true, SentLaunch: 4},
		// The moment of the last read that answered is read back as it was written, so the column
		// the daemon tells a head read a minute ago from one nothing has read for a day by is
		// carried by the write and the read rather than lost between them.
		StateReadAt: updatedAt.Add(3 * time.Minute),
		// What the pull request remembers of each settled head reads back whole, in its order - each
		// head's runs, failing and cancelled checks, numbering and commit statuses - and so does what
		// the head run was anchored with, both from pull_request_settled_heads and through each of
		// the three reads of one pull request.
		SettledHeads: []Settlement{
			{Head: "a0b1c2", CheckRuns: []AttemptRun{{Name: "unit", ID: 90, Head: "a0b1c2", Conclusion: RunFailed}}, Failing: []string{"unit"},
				Generation: 3, Snapshot: "snapshot-3",
				Statuses: []CommitStatus{{Context: "test", State: CommitStatusFailure, CreatedAt: updatedAt.Add(-3 * time.Minute), Head: "a0b1c2"}}},
			{Head: "b1c2d3", CheckRuns: []AttemptRun{{Name: "lint", ID: 92, Head: "b1c2d3", Conclusion: RunSucceeded},
				{Name: "unit", ID: 91, Head: "b1c2d3", Conclusion: RunFailed}}, Failing: []string{"unit"}, Cancelled: []string{"e2e"},
				Generation: 4, Snapshot: "snapshot-4"},
		},
		// A run's anchor keeps a settlement never made apart from an empty one, and so do its steps.
		Run: &HeadRun{
			Anchor: Judgement{HeadSHA: "a0b1c2", CheckedHead: "a0b1c2", Failing: []string{"unit"},
				CheckRuns: []AttemptRun{{Name: "unit", ID: 90}}, Generation: 3, Snapshot: "snapshot-3",
				Statuses: []CommitStatus{{Context: "test", State: CommitStatusFailure, CreatedAt: updatedAt.Add(-3 * time.Minute), Head: "a0b1c2"}}},
			Pushes: pushes[:1],
			Settled: []Settlement{{Head: "a0b1c2", CheckRuns: []AttemptRun{{Name: "unit", ID: 90, Head: "a0b1c2", Conclusion: RunFailed}},
				Failing: []string{"unit"}, Generation: 3, Snapshot: "snapshot-3",
				Statuses: []CommitStatus{{Context: "test", State: CommitStatusFailure, CreatedAt: updatedAt.Add(-3 * time.Minute), Head: "a0b1c2"}}}},
			Steps: []RunStep{{Head: "b1c2d3", Before: "a0b1c2"}, {Settlement: &Settlement{Head: "b1c2d3", CheckRuns: []AttemptRun{{Name: "unit", ID: 91}}, Generation: 4,
				Snapshot: "snapshot-4", Failing: []string{"unit"}, Cancelled: []string{"e2e"},
				Statuses: []CommitStatus{{Context: "ci/license", State: CommitStatusError, CreatedAt: updatedAt.Add(-time.Minute)},
					{Context: "test", State: CommitStatusSuccess, CreatedAt: updatedAt.Add(-2 * time.Minute)}}}},
				{Reopened: true}},
		},
	}
	phase := PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "legion-208-implementer", HandoffCommit: "aabbcc",
		HandoffRecord: "6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b", HandoffVersion: 3, Pass: 3, Rounds: 2, Verdict: "pass",
		// The counts of two kinds of move and the cap the row told for read back as they were
		// written: the map keeps a count for each pair it holds, and nothing of either is lost to
		// the column the other rides in.
		BackwardMoves: map[string]int{"testing-implementing": 2, "reviewing-implementing": 1}, CapTold: 3, StepTask: "a", StepPlace: 2}
	gate := DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-208", LatestVersion: 7, ApprovedVersion: &approved}
	slot := Slot{Issue: issue.Key, Index: 0, AdmittedAt: updatedAt}

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPhase(ctx, tx, phase))
		must(t, records.PutPullRequest(ctx, tx, pr))
		must(t, records.PutGate(ctx, tx, gate))
		must(t, records.PutSlot(ctx, tx, slot))
	})

	// close_wait is jsonb, read back with its keys reordered, so `written` takes it off the record
	// the struct comparisons check: take it off the fixture too, and compare the wait decoded.
	issue.CloseWait = nil
	// Every read of the issue gives it back with the running step of its phase, which PutIssue
	// writes nothing of (fixtureRunning).
	want := issue
	want.Running = fixtureRunning

	inTx(t, st, func(tx pgx.Tx) {
		gotIssue, err := records.Issue(ctx, tx, issue.Key)
		must(t, err)
		var gotWait StoredWait
		must(t, json.Unmarshal(gotIssue.CloseWait, &gotWait))
		if !gotWait.Entered.Equal(wait.Entered) || len(gotWait.Withdrawn) != len(wait.Withdrawn) ||
			gotWait.Withdrawn[0].ID != wait.Withdrawn[0].ID || gotWait.Withdrawn[0].Text != wait.Withdrawn[0].Text ||
			gotWait.Withdrawn[0].Reason != wait.Withdrawn[0].Reason || !gotWait.Withdrawn[0].At.Equal(wait.Withdrawn[0].At) {
			t.Fatalf("the stored wait = %+v, want %+v: close_wait reads back the object PutIssue wrote", gotWait, wait)
		}
		if !reflect.DeepEqual(written(t, gotIssue), &want) {
			t.Fatalf("issue = %#v, want %#v", gotIssue, want)
		}
		issues, err := records.Issues(ctx, tx)
		must(t, err)
		if !reflect.DeepEqual(writtenAll(t, issues), []Issue{want}) {
			t.Fatalf("issues = %#v, want %#v", issues, []Issue{want})
		}
		phases, err := records.Phases(ctx, tx, issue.Key)
		must(t, err)
		if !reflect.DeepEqual(phases, []PhaseRow{phase}) {
			t.Fatalf("phases = %#v, want %#v", phases, []PhaseRow{phase})
		}
		gotPR, err := records.PullRequest(ctx, tx, issue.Key)
		must(t, err)
		if !samePullRequest(*gotPR, pr) {
			t.Fatalf("pull request = %#v, want %#v", gotPR, pr)
		}
		byBranch, err := records.PullRequestByBranch(ctx, tx, pr.Repo, pr.Branch)
		must(t, err)
		if !samePullRequest(*byBranch, pr) {
			t.Fatalf("pull request by branch = %#v, want %#v", byBranch, pr)
		}
		byNumber, err := records.PullRequestByNumber(ctx, tx, pr.Repo, pr.Number)
		must(t, err)
		if !samePullRequest(*byNumber, pr) {
			t.Fatalf("pull request by number = %#v, want %#v", byNumber, pr)
		}
		gotGate, err := records.GatesOf(ctx, tx, issue.Key)
		must(t, err)
		// The approval this gate carries is an opening, which PutGate lights on the row itself, so
		// the gate reads back with EverOpened set whatever the written value held.
		wantGate := gate
		wantGate.Step, wantGate.EverOpened = DesignStepSpec, true
		if !reflect.DeepEqual(gotGate, map[DesignStep]DesignGate{DesignStepSpec: wantGate}) {
			t.Fatalf("gates = %#v, want %#v", gotGate, wantGate)
		}

		slots, err := records.Slots(ctx, tx)
		must(t, err)
		if len(slots) != 1 || slots[0].Issue != slot.Issue || slots[0].Index != slot.Index || !slots[0].AdmittedAt.Equal(slot.AdmittedAt) {
			t.Fatalf("slots = %#v, want %#v", slots, slot)
		}
		// The slotted read admission makes on every pass (the pass rule on admit's
		// Admission.Apply) returns the whole issue record, every column the issue read returns, so
		// a column added to the issue is never left out of it.
		slotted, err := records.SlottedIssues(ctx, tx, issue.Project)
		must(t, err)
		if !reflect.DeepEqual(writtenAll(t, slotted), []Issue{want}) {
			t.Fatalf("slotted issues = %#v, want %#v", slotted, []Issue{want})
		}
		other, err := records.SlottedIssues(ctx, tx, "OTHER")
		must(t, err)
		if len(other) != 0 {
			t.Fatalf("slotted issues of another project = %#v, want none", other)
		}
	})

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.ReleaseSlot(ctx, tx, issue.Key))
		slots, err := records.Slots(ctx, tx)
		must(t, err)
		if len(slots) != 0 {
			t.Fatalf("slots after release = %#v, want no rows", slots)
		}
	})

	// PutIssue names none of the merge_* columns, so a merge snapshot written onto the row by hand
	// survives a whole new record of the issue and reads back through scanIssue. Write the six
	// columns by raw SQL, each of the four text ones apart, and read the snapshot back: a swap of
	// two of them (merge_head, merge_sha, merge_base, merge_repo) in issueColumns or scanIssue
	// would read it back wrong.
	merged := updatedAt.Add(-3 * time.Hour)
	inTx(t, st, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `update issues set merge_number = $2, merge_head = $3, merge_sha = $4,
			merge_base = $5, merge_repo = $6, merged_at = $7 where key = $1`,
			issue.Key, 1243, "headcommit", "mergecommit", "basebranch", "acme/widgets", merged)
		must(t, err)
	})
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.Issue(ctx, tx, issue.Key)
		must(t, err)
		want := Merge{Number: 1243, Head: "headcommit", SHA: "mergecommit", Base: "basebranch", Repo: "acme/widgets", MergedAt: merged}
		if got.Merge.Number != want.Number || got.Merge.Head != want.Head || got.Merge.SHA != want.SHA ||
			got.Merge.Base != want.Base || got.Merge.Repo != want.Repo || !got.Merge.MergedAt.Equal(want.MergedAt) {
			t.Fatalf("the merge snapshot = %+v, want %+v: each merge_* column reads into its own field", got.Merge, want)
		}
	})
}

// A row the release before this one wrote holds its moves as their two heads alone, in head_moves
// and in its head run's anchor, and its head steps with no before. It reads back as moves not
// pushed, with no repeats, and steps that name no move, so the next push of each move's two heads
// is taken as its own and no arrival takes a repeat (classify.arrivalPushes), as before.
func TestARowFromBeforeRepeatsReadsAsMovesNotPushed(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-208")
	pr := PullRequest{Issue: issue.Key, Repo: "sjawhar/legion", Number: 1243, Branch: "legion/LEGION-208", HeadSHA: "b1", State: PullRequestOpen,
		Failing: []string{}, Cancelled: []string{}, Run: &HeadRun{Anchor: Judgement{HeadSHA: "a0"}, Steps: []RunStep{{Head: "b1"}}}}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPullRequest(ctx, tx, pr))
		_, err := tx.Exec(ctx, `update pull_requests set head_moves = '[{"before":"9f","sha":"a0"},{"before":"a0","sha":"b1"}]'::jsonb,
			head_run = '{"anchor":{"headSha":"a0","failing":[],"cancelled":[],"checkRuns":null,"required":null,"workflows":null,"moves":[{"before":"9f","sha":"a0"}]},"pushes":[],"steps":[{"head":"b1"}]}'::jsonb
			where issue = $1`, issue.Key)
		must(t, err)
	})
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.PullRequest(ctx, tx, issue.Key)
		must(t, err)
		if want := []Move{{Before: "9f", SHA: "a0"}, {Before: "a0", SHA: "b1"}}; !reflect.DeepEqual(got.Moves, want) {
			t.Fatalf("moves = %#v, want %#v", got.Moves, want)
		}
		if got.Run == nil || !reflect.DeepEqual(got.Run.Anchor.Moves, []Move{{Before: "9f", SHA: "a0"}}) || !reflect.DeepEqual(got.Run.Steps, []RunStep{{Head: "b1"}}) {
			t.Fatalf("head run = %#v, want its anchor's one move not pushed and one head step naming no move", got.Run)
		}
	})
}

// A run the settlement's skipped group named is kept skipped with the word GitHub gave it, skipped,
// beside a run that succeeded with its word, success: the pull request reads back whole, both in
// its fence (check_runs) and in its head run's settlement step, which holds the settlement's runs
// as the decoder gave them. A row written before either was kept holds each run as its name, id,
// head and conclusion alone, a skipped run written as succeeded, and a step's runs as their name
// and id: it reads back with no word and no run skipped, as it did.
func TestAPullRequestKeepsASkippedRunAndItsWordThroughTheStore(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-208")
	pr := PullRequest{Issue: issue.Key, Repo: "sjawhar/legion", Number: 1243, Branch: "legion/LEGION-208", HeadSHA: "b1", CheckedHead: "b1",
		State: PullRequestOpen, Failing: []string{}, Cancelled: []string{}, Generation: 2, Snapshot: "snapshot-2",
		Statuses: []CommitStatus{}, Pushes: []ClassifiedPush{}, Moves: []Move{},
		CheckRuns: []AttemptRun{
			{Name: "docs", ID: 117, Head: "b1", Conclusion: RunSkipped, GitHubConclusion: "skipped"},
			{Name: "lint", ID: 110, Head: "b1", Conclusion: RunSucceeded, GitHubConclusion: "success"},
		},
		Run: &HeadRun{Anchor: Judgement{HeadSHA: "a0"}, Steps: []RunStep{{Head: "b1", Before: "a0"},
			{Settlement: &Settlement{Head: "b1", Generation: 2, Snapshot: "snapshot-2", Failing: []string{}, Cancelled: []string{},
				CheckRuns: []AttemptRun{
					{Name: "docs", ID: 117, Conclusion: RunSkipped, GitHubConclusion: "skipped"},
					{Name: "lint", ID: 110, GitHubConclusion: "success"},
				}}}}}}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPullRequest(ctx, tx, pr))
	})
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.PullRequest(ctx, tx, issue.Key)
		must(t, err)
		if got == nil || !samePullRequest(*got, pr) {
			t.Fatalf("pull request = %#v, want %#v: the skipped run and each word read back whole", got, pr)
		}
	})

	inTx(t, st, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `update pull_requests set
			check_runs = '[{"name":"docs","id":117,"head":"b1","conclusion":"succeeded"},{"name":"lint","id":110,"head":"b1","conclusion":"succeeded"}]'::jsonb,
			head_run = '{"anchor":{"headSha":"a0","failing":null,"cancelled":null,"checkRuns":null},"pushes":null,"steps":[{"head":"b1","before":"a0"},{"settlement":{"head":"b1","checkRuns":[{"name":"docs","id":117},{"name":"lint","id":110}],"generation":2,"snapshot":"snapshot-2","failing":[],"cancelled":[]}}]}'::jsonb
			where issue = $1`, issue.Key)
		must(t, err)
	})
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.PullRequest(ctx, tx, issue.Key)
		must(t, err)
		want := pr
		want.CheckRuns = []AttemptRun{{Name: "docs", ID: 117, Head: "b1", Conclusion: RunSucceeded}, {Name: "lint", ID: 110, Head: "b1", Conclusion: RunSucceeded}}
		want.Run = &HeadRun{Anchor: Judgement{HeadSHA: "a0"}, Steps: []RunStep{{Head: "b1", Before: "a0"},
			{Settlement: &Settlement{Head: "b1", Generation: 2, Snapshot: "snapshot-2", Failing: []string{}, Cancelled: []string{},
				CheckRuns: []AttemptRun{{Name: "docs", ID: 117}, {Name: "lint", ID: 110}}}}}}
		if got == nil || !samePullRequest(*got, want) {
			t.Fatalf("pull request written before the word = %#v, want %#v: no word and no run skipped", got, want)
		}
	})
}

// The mark that an issue has stood in a phase of its own is what promotion reads when a tree that
// ran comes up again on a later pass, long after its run, so it has to survive the write: PutIssue
// stores it and Issue, like every read behind issueColumns, gives it back. The store keeps
// whatever the record says, both ways — the workflow never clears the mark, but a record written
// without it, as every issue that never ran is, must read back without it.
func TestStoreRoundTripsATreeTakenBack(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	taken := issueFixture("LEGION-215")
	taken.Phase, taken.Status, taken.TakenBack = phase.Admitted, "todo", true

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, taken))
		got, err := records.Issue(ctx, tx, taken.Key)
		must(t, err)
		if !reflect.DeepEqual(written(t, got), &taken) {
			t.Fatalf("taken-back issue = %#v, want %#v", got, taken)
		}
		issues, err := records.Issues(ctx, tx)
		must(t, err)
		if !reflect.DeepEqual(writtenAll(t, issues), []Issue{taken}) {
			t.Fatalf("listed issues = %#v, want %#v", issues, []Issue{taken})
		}
	})

	cleared := taken
	cleared.TakenBack = false
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, cleared))
		got, err := records.Issue(ctx, tx, cleared.Key)
		must(t, err)
		if !reflect.DeepEqual(written(t, got), &cleared) {
			t.Fatalf("issue after a write that carries no mark = %#v, want %#v", got, cleared)
		}
	})
}

// The tree a root left is what keeps it its own tree on every later pass of the admission sweep
// and every release of children (workflow's RanAsRoot), so PutIssue stores it and every read
// behind issueColumns gives it back.
func TestStoreRoundTripsTheTreeARootLeft(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	left := issueFixture("LEGION-216")
	left.Phase, left.Status, left.HandedOverFrom = phase.Admitted, "todo", "LEGION-200"

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, left))
		got, err := records.Issue(ctx, tx, left.Key)
		must(t, err)
		if !reflect.DeepEqual(written(t, got), &left) {
			t.Fatalf("handed-over root = %#v, want %#v", got, left)
		}
		issues, err := records.TreeIssues(ctx, tx, left.Key)
		must(t, err)
		if !reflect.DeepEqual(writtenAll(t, issues), []Issue{left}) {
			t.Fatalf("tree issues = %#v, want %#v", issues, []Issue{left})
		}
	})
}

// A gate records the changes request the architect was told of, its version, the reviewer's
// reason and the review's place in the issue's Dispatch event log, so a registration or a gate seed
// that re-reads the same review from Dispatch knows it was told, and where Dispatch recorded the
// approval it holds. An approval of that version clears the record. The store keeps the shape
// itself: a mark or a reason is written only with its version, and a row an older daemon left with
// a version cleared and its mark still set reads back with no mark.
func TestGateRoundTripsTheReviewsItRecords(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 10, 23, 17, 0, 0, 123456000, time.UTC)
	issue := Issue{Key: "LEGION-209", Repo: "sjawhar/legion", DefaultBranch: "main", GitHubRepo: "sjawhar/legion",
		Tree: "LEGION-209", Project: "LEGION", Title: "gate", Phase: phase.Admitted, Generation: 1, Status: "in_progress", Rank: "U"}
	told := 4
	closed := DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-209", LatestVersion: 4, ToldChangesVersion: &told, ToldChangesReason: "name the rollback path",
		ToldChangesMark: EventMark{Seq: 12, At: at}}
	timeOnly := closed
	timeOnly.ToldChangesMark = EventMark{At: at}
	approved := 4
	opened := DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-209", LatestVersion: 4, ApprovedVersion: &approved, ApprovedMark: EventMark{Seq: 14, At: at.Add(time.Minute)}}
	stray := DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-209", LatestVersion: 5, ApprovedMark: EventMark{Seq: 15}, ToldChangesReason: "no version", ToldChangesMark: EventMark{Seq: 16}}

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		read := func() *DesignGate {
			t.Helper()
			got, err := records.GatesOf(ctx, tx, issue.Key)
			must(t, err)
			return SpecGate(got)
		}
		must(t, records.PutGate(ctx, tx, closed))
		if got := read(); !reflect.DeepEqual(got, &closed) {
			t.Fatalf("gate = %#v, want %#v", got, closed)
		}
		forArtifact, err := records.GatesForArtifact(ctx, tx, closed.ArtifactID)
		must(t, err)
		if !reflect.DeepEqual(forArtifact, []DesignGate{closed}) {
			t.Fatalf("gates for artifact = %#v, want %#v", forArtifact, []DesignGate{closed})
		}
		must(t, records.PutGate(ctx, tx, timeOnly))
		if got := read(); !reflect.DeepEqual(got, &timeOnly) {
			t.Fatalf("gate told of a review with no sequence = %#v, want %#v", got, timeOnly)
		}
		// An approval of the current version lights EverOpened, and nothing puts it out again: the
		// stray write below clears the approval, and the older daemon's clear further down nulls
		// the version behind PutGate's back, and the gate still reads back as one that opened.
		must(t, records.PutGate(ctx, tx, opened))
		openedBack := opened
		openedBack.EverOpened = true
		if got := read(); !reflect.DeepEqual(got, &openedBack) {
			t.Fatalf("gate after an approval = %#v, want %#v with the changes request cleared", got, openedBack)
		}
		must(t, records.PutGate(ctx, tx, stray))
		if got, want := read(), (DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-209", LatestVersion: 5, EverOpened: true}); !reflect.DeepEqual(got, &want) {
			t.Fatalf("gate written with marks and a reason but no versions = %#v, want %#v", got, want)
		}
		// What an older daemon writes: approved_version cleared, approved_seq and approved_at left.
		must(t, records.PutGate(ctx, tx, opened))
		if _, err := tx.Exec(ctx, `update design_gates set approved_version = null where issue = $1`, issue.Key); err != nil {
			t.Fatalf("clear the approval as an older daemon does: %v", err)
		}
		if got, want := read(), (DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "artifact-209", LatestVersion: 4, EverOpened: true}); !reflect.DeepEqual(got, &want) {
			t.Fatalf("gate whose approval an older daemon cleared = %#v, want %#v with no mark", got, want)
		}
	})
}

// ClaimSession is the session claims records for the token (the workflow reads it for the
// reviewer's claim to tell the reviewer's own review-App session from another's by the Legion
// footer each carries). An unknown token answers "" and no error.
func TestClaimSessionAnswersTheSeededSessionOrEmpty(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	inTx(t, st, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `insert into claims (token, project, tree, issue, role, generation, session, session_file,
			state, launch_failures, prompt_failures, prompt_retires, uncertain_streak)
			values ($1, $2, $3, $4, $5, 0, $6, '', $7, 0, 0, 0, 0)`,
			"review-claim", "LEGION", "LEGION-208", "LEGION-208", string(claim.RoleReviewer), "ses-reviewer", string(supervise.StateWorking))
		must(t, err)
	})
	inTx(t, st, func(tx pgx.Tx) {
		got, err := records.ClaimSession(ctx, tx, "review-claim")
		must(t, err)
		if got != "ses-reviewer" {
			t.Fatalf("ClaimSession(review-claim) = %q, want ses-reviewer", got)
		}
		got, err = records.ClaimSession(ctx, tx, "no-such-claim")
		must(t, err)
		if got != "" {
			t.Fatalf("ClaimSession(no-such-claim) = %q, want \"\"", got)
		}
	})
}

// SessionOfTree and SessionClaim together separate the answers a claim release stands on (the
// outbox's releaseClaim), which a root waiting on a person reads too (workflow.Unresumable): a
// session a claim of the asked tree names now; one a claim of that tree recorded and left behind,
// which claim_sessions still holds for it; the same two of another tree's claim and of the project
// controller's, which own no issue of this tree; and a name the daemon cannot attribute to any
// claim: one claim_sessions holds for no claim (a name two claims recorded, which the boot logs),
// one only another project's claim holds, and one nobody holds. SessionClaim names the claim with
// the session it names now, so a caller tells a left session from a current one. SessionClaimsTree
// reads claims.session alone, so it finds the current session of the asked tree and no left one.
func TestSessionClaimsSeparateTheAskedTreeFromAnotherAndFromNoClaimAtAll(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	controller := string(claim.ControllerToken("legion"))
	// seed records a claim of project in tree (the controller's on none), naming session now, and
	// holds each of held for it in claim_sessions, as supervise's holdRecorded does at each
	// registration.
	seed := func(tx pgx.Tx, project, token, tree string, role claim.Role, session string, held ...string) {
		t.Helper()
		_, err := tx.Exec(ctx, `insert into claims (token, project, tree, issue, role, generation, session, session_file,
			state, launch_failures, prompt_failures, prompt_retires, uncertain_streak)
			values ($1, $2, $3, $3, $4, 0, $5, '', $6, 0, 0, 0, 0)`,
			token, project, tree, string(role), session, string(supervise.StateWorking))
		must(t, err)
		for _, name := range held {
			_, err := tx.Exec(ctx, `insert into claim_sessions (project, kind, name, claim) values ($1, 'session', $2, $3)`,
				project, name, token)
			must(t, err)
		}
	}
	inTx(t, st, func(tx pgx.Tx) {
		seed(tx, "LEGION", "here", "LEGION-208", claim.RoleArchitect, "ses-here", "ses-here", "ses-here-left")
		seed(tx, "LEGION", "elsewhere", "LEGION-209", claim.RoleArchitect, "ses-elsewhere", "ses-elsewhere", "ses-elsewhere-left")
		seed(tx, "LEGION", controller, "", claim.RoleController, "ses-controller", "ses-controller", "ses-controller-left")
		seed(tx, "OTHER", "theirs", "OTHER-5", claim.RoleArchitect, "ses-theirs", "ses-theirs")
		_, err := tx.Exec(ctx, `insert into claim_sessions (project, kind, name, claim) values ('LEGION', 'session', 'ses-conflict', '')`)
		must(t, err)
	})
	here := SessionClaim{Token: "here", Tree: "LEGION-208", Issue: "LEGION-208", Role: claim.RoleArchitect, Session: "ses-here"}
	elsewhere := SessionClaim{Token: "elsewhere", Tree: "LEGION-209", Issue: "LEGION-209", Role: claim.RoleArchitect, Session: "ses-elsewhere"}
	controlling := SessionClaim{Token: controller, Role: claim.RoleController, Session: "ses-controller"}
	for _, tc := range []struct {
		name    string
		session string
		// inTree is SessionClaimsTree's answer, ofTree SessionOfTree's, both for LEGION-208.
		inTree bool
		ofTree bool
		// claimed is the claim SessionClaim finds in project LEGION, and found whether it finds one.
		claimed SessionClaim
		found   bool
	}{
		{name: "the current session of the asked tree", session: "ses-here", inTree: true, ofTree: true, claimed: here, found: true},
		{name: "a session the asked tree left behind", session: "ses-here-left", ofTree: true, claimed: here, found: true},
		{name: "the current session of another tree", session: "ses-elsewhere", claimed: elsewhere, found: true},
		{name: "a session another tree left behind", session: "ses-elsewhere-left", claimed: elsewhere, found: true},
		{name: "the project controller's session", session: "ses-controller", claimed: controlling, found: true},
		{name: "a session the project controller left behind", session: "ses-controller-left", claimed: controlling, found: true},
		{name: "a name held for no claim", session: "ses-conflict"},
		{name: "a name only another project's claim holds", session: "ses-theirs"},
		{name: "a name nobody holds", session: "ses-unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inTx(t, st, func(tx pgx.Tx) {
				inTree, err := records.SessionClaimsTree(ctx, tx, "LEGION-208", tc.session)
				must(t, err)
				ofTree, err := records.SessionOfTree(ctx, tx, "LEGION-208", tc.session)
				must(t, err)
				claimed, found, err := records.SessionClaim(ctx, tx, "LEGION", tc.session)
				must(t, err)
				if inTree != tc.inTree || ofTree != tc.ofTree {
					t.Fatalf("%s claims LEGION-208 = %t and is one of its sessions = %t, want %t and %t", tc.session, inTree, ofTree, tc.inTree, tc.ofTree)
				}
				if found != tc.found || (found && claimed != tc.claimed) {
					t.Fatalf("SessionClaim(LEGION, %s) = %+v, %t, want %+v, %t", tc.session, claimed, found, tc.claimed, tc.found)
				}
			})
		})
	}
}

func TestStoreRoundTripsLingerStateAndRefusesHeldFromHeld(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	until := time.Date(2026, 9, 24, 10, 0, 0, 0, time.UTC)
	hold := Hold{From: phase.Implementing, Reason: HoldEscalated}
	lingering := issueFixture("LEGION-210")
	lingering.LingerUntil = &until
	lingering.Hold = &hold

	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, lingering))
		got, err := records.Issue(ctx, tx, lingering.Key)
		must(t, err)
		if got == nil || got.LingerUntil == nil || !got.LingerUntil.Equal(until) || got.Hold == nil || *got.Hold != hold {
			t.Fatalf("lingering issue state = %#v, want linger until %s and hold %+v", got, until, hold)
		}
	})

	cleared := lingering
	cleared.LingerUntil = nil
	cleared.Hold = nil
	want := cleared
	want.Running = fixtureRunning
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, cleared))
		got, err := records.Issue(ctx, tx, cleared.Key)
		must(t, err)
		if !reflect.DeepEqual(written(t, got), &want) {
			t.Fatalf("cleared issue = %#v, want %#v", got, want)
		}
	})

	invalid := issueFixture("LEGION-211")
	invalid.Hold = &Hold{From: phase.Held}
	err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return records.PutIssue(ctx, tx, invalid)
	})
	if err == nil {
		t.Fatal("PutIssue accepted held_from=held")
	}
}

// A hold's reason ends with the hold whichever build writes the row: an earlier build's upsert
// names no hold_reason, so ending a hold and holding the issue again there would otherwise leave
// the old escalation on a hold nobody escalated.
func TestAWriteThatEndsAHoldEndsItsReasonWhateverWritesIt(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-212")
	issue.Phase, issue.Hold = phase.Held, &Hold{From: phase.Implementing, Reason: HoldEscalated}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		for _, write := range []string{
			"update issues set phase = 'implementing', held_from = null where key = $1",
			"update issues set phase = 'held', held_from = 'implementing' where key = $1",
		} {
			if _, err := tx.Exec(ctx, write, issue.Key); err != nil {
				t.Fatalf("%s: %v", write, err)
			}
		}
		got, err := records.Issue(ctx, tx, issue.Key)
		must(t, err)
		if want := (Hold{From: phase.Implementing}); got == nil || got.Hold == nil || *got.Hold != want {
			t.Fatalf("hold after it ended and began again without a reason = %+v, want %+v", got.Hold, want)
		}
	})
}

// samePullRequest compares every field pullRequestColumns selects, and what the pull request
// remembers of its settled heads, its own and its head run's, which pull_request_settled_heads
// holds, and nothing else: a field the store writes and reads that this passes over is a field
// TestStoreRoundTripsEveryRecord cannot fail for, however the store treats it. The fields of
// record.PullRequest that no column of that list holds - the attempt counts, the required sets
// and the head's own counted mark, which PutPullRequest writes its own literals for - are left out
// for that same reason: the store round-trips none of them.
func samePullRequest(got, want PullRequest) bool {
	return got.Issue == want.Issue && got.Repo == want.Repo && got.Number == want.Number &&
		got.Branch == want.Branch && got.HeadSHA == want.HeadSHA && got.HeadUpdatedAt.Equal(want.HeadUpdatedAt) &&
		got.Base == want.Base && got.BaseMoved == want.BaseMoved &&
		got.CheckedHead == want.CheckedHead && reflect.DeepEqual(got.Failing, want.Failing) &&
		reflect.DeepEqual(append([]string{}, got.Cancelled...), append([]string{}, want.Cancelled...)) &&
		reflect.DeepEqual(got.CheckRuns, want.CheckRuns) &&
		got.Generation == want.Generation && got.Snapshot == want.Snapshot &&
		reflect.DeepEqual(got.Statuses, want.Statuses) &&
		reflect.DeepEqual(got.Pushes, want.Pushes) && reflect.DeepEqual(got.Moves, want.Moves) &&
		reflect.DeepEqual(got.Run, want.Run) && got.MergeSHA == want.MergeSHA &&
		got.MergedAt.Equal(want.MergedAt) && got.MergedIntoIssueBase == want.MergedIntoIssueBase &&
		got.ReviewSeen.ID == want.ReviewSeen.ID && got.ReviewSeen.SubmittedAt.Equal(want.ReviewSeen.SubmittedAt) &&
		got.State == want.State &&
		got.Mergeability == want.Mergeability && got.MergeState == want.MergeState &&
		reflect.DeepEqual(got.ReviewsRequested, want.ReviewsRequested) && got.HeadChecks == want.HeadChecks &&
		got.NullMergeableReads == want.NullMergeableReads && got.NullMergeableSince.Equal(want.NullMergeableSince) &&
		got.EvidenceReadAt.Equal(want.EvidenceReadAt) &&
		got.ConflictingHead == want.ConflictingHead &&
		got.StateReadAt.Equal(want.StateReadAt) &&
		reflect.DeepEqual(got.ConflictRead, want.ConflictRead) && reflect.DeepEqual(got.MergeForward, want.MergeForward) &&
		reflect.DeepEqual(got.ConflictNotice, want.ConflictNotice) &&
		reflect.DeepEqual(got.SettledHeads, want.SettledHeads)
}

// A production check is one record per closed issue, every field read back as written — the role
// that works it, the wake it named, and the look id of its current look with the look and the
// check instance that id was made for, and the generation it opened in, among them — with its null
// columns (the wake times, the close, the outcome, the look id's and the generation) absent until
// written; it is keyed by its issue, so a second write of the same issue replaces the first. The
// open lists leave a closed check out, OpenProductionChecksOfTree those of other trees too, and
// both order by the open.
func TestStoreRoundTripsProductionChecksAndListsTheOpenOnesByTree(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	opened := time.Date(2026, 10, 19, 8, 0, 0, 0, time.UTC)
	woke, lastWoke, wakeAt, closed := opened.Add(time.Minute), opened.Add(2*time.Hour), opened.Add(4*time.Hour), opened.Add(3*time.Hour)
	root, child, other := issueFixture("LEGION-300"), issueFixture("LEGION-301"), issueFixture("LEGION-310")
	child.Tree, other.Tree = root.Key, other.Key
	// fresh carries no wake: nothing has named one and no look has gone unreported. It opened in
	// its issue's generation 2, and it has no look id yet.
	fresh := ProductionCheck{
		Issue: child.Key, Project: "LEGION", Tree: root.Key, Repo: "sjawhar/legion", Number: 1301, Role: claim.RoleImplementer,
		OpenedAt: opened.Add(time.Hour), BoundAt: opened.Add(337 * time.Hour), OpenedGeneration: 2,
	}
	// woken is at its second look, whose look id it holds for look 2 of this check.
	woken := ProductionCheck{
		Issue: root.Key, Project: "LEGION", Tree: root.Key, Repo: "sjawhar/legion", Number: 1300, MergeSHA: "d4e5f6", Role: claim.RoleTester,
		OpenedAt: opened, BoundAt: opened.Add(336 * time.Hour), Looks: 2, LookOpen: true, LookWakeAt: &woke,
		LastWakeKind: "check wake", LastWakeDetail: "the tester's own wake", LastWakeAt: &lastWoke,
		WakeAt: &wakeAt, Last: true, FailedLooks: 1,
		LookID: "LOOKIDOFLOOKTWOOFTHECHECK", LookIDLook: 2, LookIDOpenedAt: opened, OpenedGeneration: 5,
		// relook_seq and generation are read into their own fields and compared by
		// sameProductionCheck, so each must stand apart from the other and from zero: a swap of the
		// two, here or in scanProductionCheck, reads this check back wrong.
		RelookSeq: 9, Generation: 7,
	}
	done := ProductionCheck{
		Issue: other.Key, Project: "LEGION", Tree: other.Key, Repo: "sjawhar/legion", Number: 1310, MergeSHA: "e5f6a7", Role: claim.RoleImplementer,
		OpenedAt: opened.Add(-time.Hour), BoundAt: opened.Add(335 * time.Hour), Looks: 1,
		LastWakeKind: "merge", LastWakeAt: &opened, ClosedAt: &closed, Outcome: CheckRecorded,
	}
	inTx(t, st, func(tx pgx.Tx) {
		for _, issue := range []Issue{root, child, other} {
			must(t, records.PutIssue(ctx, tx, issue))
		}
		must(t, records.PutProductionCheck(ctx, tx, ProductionCheck{Issue: root.Key, Project: "LEGION", Tree: root.Key, Repo: "sjawhar/legion", Number: 1300, Role: claim.RoleImplementer, OpenedAt: opened, BoundAt: opened,
			LookID: "LOOKIDOFTHEFIRSTWRITE", LookIDLook: 1, LookIDOpenedAt: opened.Add(-time.Hour), OpenedGeneration: 4}))
		for _, check := range []ProductionCheck{fresh, woken, done} {
			must(t, records.PutProductionCheck(ctx, tx, check))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		for _, want := range []ProductionCheck{fresh, woken, done} {
			got, err := records.ProductionCheckAt(ctx, tx, want.Issue, want.OpenedAt)
			must(t, err)
			if !sameProductionCheck(got, want) {
				t.Fatalf("production check of %s = %+v, want %+v", want.Issue, got, want)
			}
		}
		if !fresh.Open() || done.Open() {
			t.Fatalf("Open = %v and %v for a check without and with a close, want true and false", fresh.Open(), done.Open())
		}
		none, err := records.ProductionCheckAt(ctx, tx, "LEGION-999", opened)
		must(t, err)
		if none != nil {
			t.Fatalf("production check of an issue with none = %+v, want nil", none)
		}
		open, err := records.OpenProductionChecks(ctx, tx)
		must(t, err)
		if len(open) != 2 || !sameProductionCheck(&open[0], woken) || !sameProductionCheck(&open[1], fresh) {
			t.Fatalf("open production checks = %+v, want the root's then the child's", open)
		}
		ofTree, err := records.OpenProductionChecksOfTree(ctx, tx, root.Key)
		must(t, err)
		if len(ofTree) != 2 || ofTree[0].Issue != root.Key || ofTree[1].Issue != child.Key {
			t.Fatalf("open production checks of %s = %+v, want the root's then the child's", root.Key, ofTree)
		}
		ofOther, err := records.OpenProductionChecksOfTree(ctx, tx, other.Key)
		must(t, err)
		if len(ofOther) != 0 {
			t.Fatalf("open production checks of %s = %+v, want none: its one check is closed", other.Key, ofOther)
		}
	})
	refused := done
	refused.Outcome = "shrug"
	if err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error { return records.PutProductionCheck(ctx, tx, refused) }); err == nil || !strings.Contains(err.Error(), "check constraint") {
		t.Fatalf("PutProductionCheck with outcome %q = %v, want the check constraint to refuse it", refused.Outcome, err)
	}
}

func sameProductionCheck(got *ProductionCheck, want ProductionCheck) bool {
	return got != nil && got.Issue == want.Issue && got.Project == want.Project && got.Tree == want.Tree && got.Repo == want.Repo &&
		got.Number == want.Number && got.MergeSHA == want.MergeSHA && got.OpenedAt.Equal(want.OpenedAt) && got.BoundAt.Equal(want.BoundAt) &&
		got.Role == want.Role && got.Looks == want.Looks && got.LookOpen == want.LookOpen && sameInstant(got.LookWakeAt, want.LookWakeAt) &&
		got.LastWakeKind == want.LastWakeKind && got.LastWakeDetail == want.LastWakeDetail && sameInstant(got.LastWakeAt, want.LastWakeAt) &&
		sameInstant(got.WakeAt, want.WakeAt) && got.Last == want.Last &&
		sameInstant(got.ClosedAt, want.ClosedAt) && got.Outcome == want.Outcome && got.FailedLooks == want.FailedLooks &&
		got.LookID == want.LookID && got.LookIDLook == want.LookIDLook && got.LookIDOpenedAt.Equal(want.LookIDOpenedAt) &&
		got.OpenedGeneration == want.OpenedGeneration && got.RelookSeq == want.RelookSeq && got.Generation == want.Generation && got.Task == want.Task
}

// sameInstant is whether two optional times are both absent or name the same instant.
func sameInstant(got, want *time.Time) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return got.Equal(*want)
}

// forgetNothing is the forget a clear of a generation is required to be handed (KeptForget),
// for a test whose issues keep no decision and queue no request: it has nothing to delete.
var forgetNothing KeptForget = func(context.Context, pgx.Tx, string, KeptDecisions, []QueuedChanges) error { return nil }

// Each step a role runs has a row of its own: the phases row is keyed by the issue, the role and
// the step, so a later step of the role, or the implementer's retro at place 0, leaves the earlier
// one's report standing. A second write of one step's row updates that row alone. An issue with no
// plan rows keeps one row for each role, at no step.
func TestTwoStepsOfOneRoleKeepTwoRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-292")
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "a", StepTask: "t", StepPlace: 0,
			HandoffCommit: "retro-head", Entry: 3}))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "a", StepTask: "t", StepPlace: 1,
			HandoffRecord: "implement-record-1", HandoffVersion: 1, Entry: 1}))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleReviewer, Claim: "r", StepTask: "t", StepPlace: 2,
			HandoffRecord: "review-record", HandoffVersion: 1, Entry: 2}))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "a", StepTask: "t", StepPlace: 1,
			HandoffRecord: "implement-record-1", HandoffVersion: 1, Entry: 1, Verdict: "pass"}))
	})
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := records.Phases(ctx, tx, issue.Key)
		must(t, err)
		type step struct {
			role    claim.Role
			place   int
			record  string
			commit  string
			verdict string
		}
		var got []step
		for _, row := range rows {
			got = append(got, step{row.Role, row.StepPlace, row.HandoffRecord, row.HandoffCommit, row.Verdict})
		}
		want := []step{{claim.RoleImplementer, 0, "", "retro-head", ""}, {claim.RoleImplementer, 1, "implement-record-1", "", "pass"},
			{claim.RoleReviewer, 2, "review-record", "", ""}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("phases = %+v, want %+v: one row for each step, in the order of role, task and place", got, want)
		}
	})
}

// A new generation clears the step each row ran, so the rows of one role's steps would share one
// key: the clear folds them first, keeping the row PhaseRowOf picks, the highest entry and of two
// on one entry the later step, which holds the number the role's next entry rises above, and then
// clears its step and its report. The other rows are the last generation's steps, whose reports go
// with the generation. A tree's new generation folds the rows of each of its issues the same way.
func TestANewGenerationFoldsTheRowsOfARole(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		key   string
		clear func(tx pgx.Tx, issue Issue) error
	}{
		{"a new generation of the issue", "LEGION-293", func(tx pgx.Tx, issue Issue) error {
			_, err := NewStore().ClearGeneration(ctx, tx, issue, forgetNothing)
			return err
		}},
		{"a new generation of the tree", "LEGION-294", func(tx pgx.Tx, issue Issue) error {
			_, err := NewStore().ClearTreeGeneration(ctx, tx, issue.Tree, issue.Generation, forgetNothing)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := migratedStore(t)
			records := NewStore()
			issue := issueFixture(tc.key)
			inTx(t, st, func(tx pgx.Tx) {
				must(t, records.PutIssue(ctx, tx, issue))
				for _, row := range []PhaseRow{
					{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "a", StepTask: "t", StepPlace: 1, HandoffRecord: "implement-1", Entry: 1},
					{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "a", StepTask: "t", StepPlace: 0, HandoffCommit: "retro", Entry: 3},
					{Issue: issue.Key, Role: claim.RoleReviewer, Claim: "r-2", StepTask: "t", StepPlace: 2, HandoffRecord: "review", Entry: 2},
					{Issue: issue.Key, Role: claim.RoleReviewer, Claim: "r-4", StepTask: "t", StepPlace: 4, HandoffRecord: "review", Entry: 2},
				} {
					must(t, records.PutPhase(ctx, tx, row))
				}
				must(t, tc.clear(tx, issue))
			})
			inTx(t, st, func(tx pgx.Tx) {
				rows, err := records.Phases(ctx, tx, issue.Key)
				must(t, err)
				type kept struct {
					claim claim.Token
					entry int64
				}
				got := map[claim.Role][]kept{}
				for _, row := range rows {
					if row.StepTask != "" || row.StepPlace != 0 || row.Completed() {
						t.Fatalf("the %s row after the clear = %#v, want no step and no report", row.Role, row)
					}
					got[row.Role] = append(got[row.Role], kept{row.Claim, row.Entry})
				}
				want := map[claim.Role][]kept{claim.RoleImplementer: {{"a", 3}}, claim.RoleReviewer: {{"r-4", 2}}}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("the rows after the clear = %v, want %v: one row of each role, the highest entry, then the later step", got, want)
				}
			})
		})
	}
}

// A pass over many issues reads each role's row as PhaseRowOf reads it from one issue's rows, the
// row with the highest entry, whichever row the statement reads last: here the implementer's row
// of step 1, raised above its retro's row by a move back out of the retro, and the claim of the
// role's worker is that row's (WorkerClaimOf).
func TestPhaseEntriesReadARolesRowNow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-295")
	const first, retro claim.Token = "legion-legion-legion-295-implementer", "legion-legion-legion-295-reviewer"
	for _, order := range [][]int{{1, 0}, {0, 1}} {
		inTx(t, st, func(tx pgx.Tx) {
			must(t, records.PutIssue(ctx, tx, issue))
			for _, place := range order {
				row := PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: first, StepTask: "t", StepPlace: 1, Entry: 4}
				if place == 0 {
					row = PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: retro, StepTask: "t", StepPlace: 0, Entry: 3}
				}
				must(t, records.PutPhase(ctx, tx, row))
			}
			entries, err := records.PhaseEntries(ctx, tx, []string{issue.Key})
			must(t, err)
			if got := entries[PhaseRole{Issue: issue.Key, Role: claim.RoleImplementer}]; got.Entry != 4 || got.Claim != first {
				t.Fatalf("written in place order %v, PhaseEntries(implementer) = %+v, want step 1's row at entry 4", order, got)
			}
			if got, err := WorkerClaimOf("legion", issue.Key, claim.RoleImplementer, entries); err != nil || got != first {
				t.Fatalf("written in place order %v, WorkerClaimOf(implementer) = %q, %v, want %q", order, got, err, first)
			}
			_, err = tx.Exec(ctx, "delete from phases where issue = $1", issue.Key)
			must(t, err)
		})
	}
}

// The reviewer's row keeps the commit its newest recorded review read (PhaseRow.ReviewedHead),
// which the task of a later review round names. A row the release before wrote names no such
// column and reads back with none. A new generation clears it with the rest of the generation's
// facts, for one issue (ClearGeneration: the rerun of a child, an adoption) and for a whole tree
// (ClearTreeGeneration: the re-admission of a root), so the first review of a new generation is
// told no commit. The issue keeps no decision, so the forget each clear is required to be handed
// (KeptForget) is run over nothing.
func TestAPhaseRowKeepsTheReviewedCommitUntilANewGeneration(t *testing.T) {
	ctx := context.Background()
	const reviewed = "aaa111"
	reviewerOf := func(t *testing.T, st *store.Store, issue string) PhaseRow {
		t.Helper()
		var row PhaseRow
		inTx(t, st, func(tx pgx.Tx) {
			rows, err := NewStore().Phases(ctx, tx, issue)
			must(t, err)
			row = PhaseRowOf(rows, claim.RoleReviewer)
		})
		if row.Role != claim.RoleReviewer {
			t.Fatalf("%s holds no reviewer's row, want the one the test wrote", issue)
		}
		return row
	}
	writeReviewer := func(t *testing.T, st *store.Store, issue Issue) {
		t.Helper()
		inTx(t, st, func(tx pgx.Tx) {
			must(t, NewStore().PutIssue(ctx, tx, issue))
			must(t, NewStore().PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleReviewer, Claim: "reviewer",
				Decision: &ReviewDecision{State: "changes_requested", Head: reviewed}, ReviewedHead: reviewed}))
		})
	}

	t.Run("a row written with the commit reads it back", func(t *testing.T) {
		st := migratedStore(t)
		issue := issueFixture("LEGION-288")
		writeReviewer(t, st, issue)
		if got := reviewerOf(t, st, issue.Key).ReviewedHead; got != reviewed {
			t.Fatalf("the reviewer's row reads the reviewed commit %q, want %q as it was written", got, reviewed)
		}
	})

	t.Run("a row the release before wrote reads none", func(t *testing.T) {
		st := migratedStore(t)
		issue := issueFixture("LEGION-289")
		inTx(t, st, func(tx pgx.Tx) {
			must(t, NewStore().PutIssue(ctx, tx, issue))
			// The release before names each column it writes, and reviewed_head is none of them.
			_, err := tx.Exec(ctx, `insert into phases (issue, role, claim, handoff_commit, rounds, verdict, decision)
				values ($1, 'reviewer', 'reviewer', '', 0, '', '{"state": "approved", "head": "bbb222"}')`, issue.Key)
			must(t, err)
		})
		row := reviewerOf(t, st, issue.Key)
		if row.Decision == nil || row.Decision.Head != "bbb222" {
			t.Fatalf("the reviewer's row reads the decision %+v, want the one the release before wrote: the read is not of that row", row.Decision)
		}
		if row.ReviewedHead != "" {
			t.Fatalf("the reviewer's row the release before wrote reads the reviewed commit %q, want none", row.ReviewedHead)
		}
	})

	for _, tc := range []struct {
		name  string
		key   string
		clear func(tx pgx.Tx, issue Issue) error
	}{
		{name: "a new generation of the issue clears it", key: "LEGION-290", clear: func(tx pgx.Tx, issue Issue) error {
			_, err := NewStore().ClearGeneration(ctx, tx, issue, forgetNothing)
			return err
		}},
		{name: "a new generation of the tree clears it", key: "LEGION-291", clear: func(tx pgx.Tx, issue Issue) error {
			_, err := NewStore().ClearTreeGeneration(ctx, tx, issue.Tree, issue.Generation, forgetNothing)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := migratedStore(t)
			issue := issueFixture(tc.key)
			writeReviewer(t, st, issue)
			if got := reviewerOf(t, st, issue.Key).ReviewedHead; got != reviewed {
				t.Fatalf("before the clear the reviewer's row reads the reviewed commit %q, want %q: the clear would prove nothing", got, reviewed)
			}
			inTx(t, st, func(tx pgx.Tx) { must(t, tc.clear(tx, issue)) })
			if got := reviewerOf(t, st, issue.Key).ReviewedHead; got != "" {
				t.Fatalf("after the clear the reviewer's row reads the reviewed commit %q, want none: it was the generation's that ended", got)
			}
		})
	}
}

func TestMarkProcessedIsIdempotent(t *testing.T) {
	st := migratedStore(t)
	records := NewStore()

	inTx(t, st, func(tx pgx.Tx) {
		fresh, err := records.MarkProcessed(context.Background(), tx, "dispatch", "event-208")
		must(t, err)
		if !fresh {
			t.Fatal("first event was not fresh")
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		fresh, err := records.MarkProcessed(context.Background(), tx, "dispatch", "event-208")
		must(t, err)
		if fresh {
			t.Fatal("second event was fresh, want deduplicated")
		}
	})
}

// outboxKeys names rows for comparison: `kind:issue`, with a supervise row's op or a status
// write's status after it.
func outboxKeys(rows []OutboxRow) []string {
	keys := []string{}
	for _, row := range rows {
		key := string(row.Kind) + ":" + row.Issue
		var payload struct {
			Op     string `json:"op"`
			Status string `json:"status"`
		}
		if json.Unmarshal(row.Payload, &payload) == nil {
			switch row.Kind {
			case OutboxKindSupervise:
				key += ":" + payload.Op
			case OutboxKindDispatchStatus:
				key += ":" + payload.Status
			}
		}
		keys = append(keys, key)
	}
	return keys
}

// claimEachDue is what a lane does with project's outbox at now: lists the rows it may run and
// claims each by id. It fails the test when a listed row is not claimable, since nothing else ran
// between the list and the claim. It leases every row it lists, so it suits a list with at most one
// lifecycle row per issue: a lifecycle row's lease holds its issue's other lifecycle rows back until
// it settles (outboxLaneFree), which a lane never meets, since it settles each row before it claims
// the next.
func claimEachDue(t *testing.T, records *Postgres, tx pgx.Tx, project string, now time.Time) []OutboxRow {
	t.Helper()
	ctx := context.Background()
	due, err := records.DueRows(ctx, tx, project, "", nil, now)
	must(t, err)
	claimed := []OutboxRow{}
	for _, row := range due {
		leased, ok, err := records.ClaimRow(ctx, tx, row.ID, now, time.Minute)
		must(t, err)
		if !ok {
			t.Fatalf("row %d was listed due but not claimed", row.ID)
		}
		claimed = append(claimed, leased)
	}
	return claimed
}

// A lane claims a due row by one conditional update, so two lanes that both listed it lease it
// exactly once: the first claim takes the lease, and a second begun while the first is uncommitted
// waits on the row and then finds the lease taken. A leased row is listed due to nobody, and a stale
// token neither finishes nor retries it. Once the lease lapses the row is due again and claimable
// under a new token; once finished it is claimable by nobody.
func TestClaimRowLeasesADueRowExactlyOnceUntilItsLeaseLapses(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Date(2026, 9, 22, 16, 0, 0, 0, time.UTC)
	var row OutboxRow
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: "LEGION-208", Payload: json.RawMessage(`{"status":"testing"}`), NextAt: now}))
		due, err := records.DueRows(ctx, tx, "LEGION", "", nil, now)
		must(t, err)
		if len(due) != 1 || due[0].LeaseToken != "" || due[0].LeaseUntil != nil {
			t.Fatalf("due rows = %#v, want the one row, unleased", due)
		}
		row = due[0]
	})

	tx1, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	first, ok, err := records.ClaimRow(ctx, tx1, row.ID, now, time.Minute)
	must(t, err)
	if !ok || first.ID != row.ID || first.LeaseToken == "" || first.LeaseUntil == nil || !first.LeaseUntil.Equal(now.Add(time.Minute)) {
		t.Fatalf("first claim = %#v, %v, want the row leased for a minute", first, ok)
	}
	type attempt struct {
		ok  bool
		err error
	}
	second := make(chan attempt, 1)
	go func() {
		tx2, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			second <- attempt{err: err}
			return
		}
		defer tx2.Rollback(ctx)
		_, ok, err := records.ClaimRow(ctx, tx2, row.ID, now, time.Minute)
		if err == nil {
			err = tx2.Commit(ctx)
		}
		second <- attempt{ok: ok, err: err}
	}()
	must(t, tx1.Commit(ctx))
	if got := <-second; got.err != nil || got.ok {
		t.Fatalf("second claim of the leased row = %+v, want nothing claimed", got)
	}

	inTx(t, st, func(tx pgx.Tx) {
		due, err := records.DueRows(ctx, tx, "LEGION", "", nil, now)
		must(t, err)
		if len(due) != 0 {
			t.Fatalf("due rows while leased = %#v, want none", due)
		}
		must(t, records.FinishOutbox(ctx, tx, row.ID, "stale-lease"))
		must(t, records.RetryOutbox(ctx, tx, row.ID, "stale-lease", now.Add(24*time.Hour), "stale", nil))
	})

	lapsed := now.Add(2 * time.Minute)
	inTx(t, st, func(tx pgx.Tx) {
		due, err := records.DueRows(ctx, tx, "LEGION", "", nil, lapsed)
		must(t, err)
		if len(due) != 1 || due[0].ID != row.ID || due[0].Attempts != 0 {
			t.Fatalf("due rows once the lease lapsed = %#v, want the original row, untouched by the stale retry", due)
		}
		again, ok, err := records.ClaimRow(ctx, tx, row.ID, lapsed, time.Minute)
		must(t, err)
		if !ok || again.LeaseToken == first.LeaseToken || again.LeaseUntil == nil || !again.LeaseUntil.Equal(lapsed.Add(time.Minute)) {
			t.Fatalf("claim once the lease lapsed = %#v, %v, want the row under a new lease", again, ok)
		}
		must(t, records.FinishOutbox(ctx, tx, again.ID, again.LeaseToken))
	})

	inTx(t, st, func(tx pgx.Tx) {
		due, err := records.DueRows(ctx, tx, "LEGION", "", nil, now.Add(3*time.Minute))
		must(t, err)
		if len(due) != 0 {
			t.Fatalf("finished row still due: %#v", due)
		}
		if _, ok, err := records.ClaimRow(ctx, tx, row.ID, now.Add(3*time.Minute), time.Minute); err != nil || ok {
			t.Fatalf("claim of the finished row = %v, %v, want nothing claimed", ok, err)
		}
	})
}

// ClaimRow decides by the row as it is at the claim, not as the lane listed it: a start the branch
// rule holds behind an older issue_branch row of its issue is refused though due and unleased, and
// claimable once the branch row finishes.
func TestClaimRowReEvaluatesTheOrderingRulesAtTheClaim(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	var branch, start OutboxRow
	inTx(t, st, func(tx pgx.Tx) {
		row, err := NewOutboxRow("LEGION-208", IssueBranch{Generation: 1}, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
		row, err = NewOutboxRow("LEGION-208", SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleArchitect, Generation: 1}, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
		rows, err := records.DueRows(ctx, tx, "LEGION", "", nil, now.Add(time.Hour))
		must(t, err)
		if len(rows) != 1 || rows[0].Kind != OutboxKindIssueBranch {
			t.Fatalf("due rows = %v, want the branch row alone", outboxKeys(rows))
		}
		branch = rows[0]
		must(t, tx.QueryRow(ctx, "select id from outbox where kind = $1", string(OutboxKindSupervise)).Scan(&start.ID))
	})
	inTx(t, st, func(tx pgx.Tx) {
		if _, ok, err := records.ClaimRow(ctx, tx, start.ID, now, time.Minute); err != nil || ok {
			t.Fatalf("claim of the start behind its branch row = %v, %v, want refused", ok, err)
		}
		leased, ok, err := records.ClaimRow(ctx, tx, branch.ID, now, time.Minute)
		must(t, err)
		if !ok {
			t.Fatal("the branch row was not claimed")
		}
		must(t, records.FinishOutbox(ctx, tx, leased.ID, leased.LeaseToken))
	})
	inTx(t, st, func(tx pgx.Tx) {
		if _, ok, err := records.ClaimRow(ctx, tx, start.ID, now, time.Minute); err != nil || !ok {
			t.Fatalf("claim of the start once its branch row finished = %v, %v, want claimed", ok, err)
		}
	})
}

// A lease is renewed only by its holder: the right token moves lease_until, a wrong one moves
// nothing and finds the row still there, and a finished row has no lease to renew and is gone.
func TestRenewOutboxLeaseRenewsOnlyUnderItsToken(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Date(2026, 9, 22, 16, 0, 0, 0, time.UTC)
	var leased OutboxRow
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: json.RawMessage(`{"op":"suspend"}`), NextAt: now}))
		claimed := claimEachDue(t, records, tx, "LEGION", now)
		if len(claimed) != 1 {
			t.Fatalf("claimed %v, want the one row", outboxKeys(claimed))
		}
		leased = claimed[0]
	})
	// dueAt is whether the row is due at at: a lease renewed to five minutes keeps it from the two-minute mark.
	dueAt := func(tx pgx.Tx, at time.Time) bool {
		due, err := records.DueRows(ctx, tx, "LEGION", "", nil, at)
		must(t, err)
		return len(due) == 1
	}
	inTx(t, st, func(tx pgx.Tx) {
		renewed, gone, err := records.RenewOutboxLease(ctx, tx, leased.ID, "another-lane", now.Add(5*time.Minute))
		must(t, err)
		if renewed || gone || !dueAt(tx, now.Add(2*time.Minute)) {
			t.Fatalf("renewal under a wrong token = %v, gone %v, and the row due at two minutes = %v, want false, false and true",
				renewed, gone, dueAt(tx, now.Add(2*time.Minute)))
		}
		renewed, gone, err = records.RenewOutboxLease(ctx, tx, leased.ID, leased.LeaseToken, now.Add(5*time.Minute))
		must(t, err)
		if !renewed || gone || dueAt(tx, now.Add(2*time.Minute)) || !dueAt(tx, now.Add(6*time.Minute)) {
			t.Fatalf("renewal under the lease's token = %v, gone %v, want true, false and the row due only after five minutes", renewed, gone)
		}
		must(t, records.FinishOutbox(ctx, tx, leased.ID, leased.LeaseToken))
		renewed, gone, err = records.RenewOutboxLease(ctx, tx, leased.ID, leased.LeaseToken, now.Add(9*time.Minute))
		must(t, err)
		if renewed || !gone {
			t.Fatalf("a finished row's renewal = %v, gone %v, want false and true", renewed, gone)
		}
	})
}

// `legion state` shows a lifecycle row held behind its issue's running one. A due, unleased
// lifecycle row is held when another lifecycle row of its issue is under a live lease, on that
// row; a start the branch rule holds behind an issue_branch row is held on the branch row while it
// runs, and listed by nothing while the branch row waits unleased for its retry. A due lifecycle
// row no sibling is running is not held, a board row is never held, another project's rows are
// never listed, the held rows come by next_at then id with their own next_at, and an issue given
// narrows them to its own.
func TestHeldRowsListsLifecycleRowsBehindTheirIssuesRunningOne(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload, at time.Time) int64 {
		row, err := NewOutboxRow(issue, payload, at)
		must(t, err)
		id, err := records.EnqueueID(ctx, tx, row)
		must(t, err)
		return id
	}
	lease := func(tx pgx.Tx, id int64) {
		if _, ok, err := records.ClaimRow(ctx, tx, id, now, time.Minute); err != nil || !ok {
			t.Fatalf("lease of row %d = %v, %v, want leased", id, ok, err)
		}
	}
	suspend := SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1}
	start := SuperviseRequest{Op: "start", Tree: "LEGION-209", Role: claim.RoleArchitect, Generation: 1}
	var runningSuspend, removal, runningBranch, fencedStart int64
	inTx(t, st, func(tx pgx.Tx) {
		// (a) LEGION-208: a workspace removal and a status write due behind a running suspend.
		runningSuspend = enqueue(tx, "LEGION-208", suspend, now)
		removal = enqueue(tx, "LEGION-208", WorkspaceRemove{Linger: 1}, now)
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("done", "in_progress", ""), now)
		// (b) LEGION-209: a start due behind its branch row, which is running; due a minute before 208's.
		runningBranch = enqueue(tx, "LEGION-209", IssueBranch{Generation: 1}, now)
		fencedStart = enqueue(tx, "LEGION-209", start, now.Add(-time.Minute))
		// (c) LEGION-210: a start behind a branch row on its backoff, which nobody runs.
		enqueue(tx, "LEGION-210", IssueBranch{Generation: 1}, now.Add(time.Minute))
		enqueue(tx, "LEGION-210", SuperviseRequest{Op: "start", Tree: "LEGION-210", Role: claim.RoleArchitect, Generation: 1}, now)
		// (d) LEGION-211: a due linger close with nothing of its issue running.
		enqueue(tx, "LEGION-211", LingerClose{Generation: 1}, now)
		// OTHER-7: shape (a) in another project.
		otherSuspend := enqueue(tx, "OTHER-7", SuperviseRequest{Op: "suspend", Tree: "OTHER-7", Role: claim.RolePlanner, Generation: 1}, now)
		enqueue(tx, "OTHER-7", WorkspaceRemove{Linger: 1}, now)
		lease(tx, runningSuspend)
		lease(tx, runningBranch)
		lease(tx, otherSuspend)
	})
	inTx(t, st, func(tx pgx.Tx) {
		held, err := records.HeldRows(ctx, tx, "LEGION", "", now)
		must(t, err)
		if len(held) != 2 {
			t.Fatalf("held rows = %+v, want LEGION-209's start then LEGION-208's workspace removal", held)
		}
		if held[0].ID != fencedStart || held[0].WaitsOn != runningBranch || !held[0].NextAt.Equal(now.Add(-time.Minute)) {
			t.Errorf("first held row = %+v, want the start %d, due at %s, waiting on its branch row %d", held[0], fencedStart, now.Add(-time.Minute), runningBranch)
		}
		if held[1].ID != removal || held[1].WaitsOn != runningSuspend || !held[1].NextAt.Equal(now) {
			t.Errorf("second held row = %+v, want the workspace removal %d, due at %s, waiting on the suspend %d", held[1], removal, now, runningSuspend)
		}
		other, err := records.HeldRows(ctx, tx, "OTHER", "", now)
		must(t, err)
		if len(other) != 1 || other[0].Issue != "OTHER-7" || other[0].Kind != OutboxKindWorkspaceRemove {
			t.Errorf("OTHER's held rows = %+v, want its workspace removal alone", other)
		}
		ofIssue, err := records.HeldRows(ctx, tx, "LEGION", "LEGION-208", now)
		must(t, err)
		if len(ofIssue) != 1 || ofIssue[0].ID != removal || ofIssue[0].WaitsOn != runningSuspend {
			t.Errorf("LEGION-208's held rows = %+v, want its workspace removal %d alone, waiting on the suspend %d", ofIssue, removal, runningSuspend)
		}
	})
	// Once the running rows finish, nothing of LEGION is held: 208's removal and 211's close are
	// due to run, 209's start is due behind no running row, and 210's start waits on its backoff.
	inTx(t, st, func(tx pgx.Tx) {
		var token string
		for _, id := range []int64{runningSuspend, runningBranch} {
			must(t, tx.QueryRow(ctx, "select lease_token from outbox where id = $1", id).Scan(&token))
			must(t, records.FinishOutbox(ctx, tx, id, token))
		}
		held, err := records.HeldRows(ctx, tx, "LEGION", "", now)
		must(t, err)
		if len(held) != 0 {
			t.Fatalf("held rows with nothing running = %+v, want none", held)
		}
	})
}

// UnfinishedLanes names each lane with a row left, once, by issue then lane, for the project alone:
// an issue with a status write, a start and a hook prompt has all three lanes, one with two
// board rows has the board lane once, and a project with no rows has none.
func TestUnfinishedLanesNamesEachLaneWithARowLeft(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	inTx(t, st, func(tx pgx.Tx) {
		for _, row := range []OutboxRow{
			{Kind: OutboxKindDispatchStatus, Issue: "LEGION-208", Payload: json.RawMessage(`{"status":"testing"}`)},
			{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: json.RawMessage(`{"op":"start"}`)},
			{Kind: OutboxKindNotice, Issue: "LEGION-209", Payload: json.RawMessage(`{"kind":"phase-finished"}`)},
			{Kind: OutboxKindHookPrompt, Issue: "LEGION-208", Payload: json.RawMessage(`{"hook":"back-to-implementing","role":"implementer","from":"reviewing","to":"implementing","count":1,"counts":{"reviewing-implementing":1},"prompt":"Read the thread."}`)},
			{Kind: OutboxKindDispatchMessage, Issue: "LEGION-209", Payload: json.RawMessage(`{"body":"Done."}`)},
			{Kind: OutboxKindSupervise, Issue: "OTHER-7", Payload: json.RawMessage(`{"op":"start"}`)},
		} {
			row.NextAt = now
			must(t, records.Enqueue(ctx, tx, row))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		lanes, err := records.UnfinishedLanes(ctx, tx, "LEGION")
		must(t, err)
		want := []LaneKey{{Issue: "LEGION-208", Lane: LaneBoard}, {Issue: "LEGION-208", Lane: LaneLifecycle}, {Issue: "LEGION-208", Lane: LaneRoleMessage},
			{Issue: "LEGION-209", Lane: LaneBoard}}
		if !reflect.DeepEqual(lanes, want) {
			t.Errorf("LEGION's unfinished lanes = %v, want %v", lanes, want)
		}
		none, err := records.UnfinishedLanes(ctx, tx, "NOBODY")
		must(t, err)
		if none == nil || len(none) != 0 {
			t.Errorf("a project with no rows has lanes %#v, want an empty list", none)
		}
	})
}

// NextDue is when a lane with nothing to run next has something: the earliest next_at after now
// among the issue's rows of its kinds that no live lease holds. A row due already is not it, nor one
// under a live lease, nor another issue's or another lane's row; a lapsed lease does not hide a row.
func TestNextDueIsTheEarliestLaterMomentAnUnleasedRowComesDue(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	start := json.RawMessage(`{"op":"start"}`)
	live, lapsed := now.Add(10*time.Minute), now.Add(-time.Minute)
	inTx(t, st, func(tx pgx.Tx) {
		for _, row := range []OutboxRow{
			{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: start, NextAt: now},
			{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: start, NextAt: now.Add(2 * time.Minute), LeaseToken: "running", LeaseUntil: &live},
			{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: start, NextAt: now.Add(4 * time.Minute), LeaseToken: "gone", LeaseUntil: &lapsed},
			{Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: start, NextAt: now.Add(5 * time.Minute)},
			{Kind: OutboxKindNotice, Issue: "LEGION-208", Payload: json.RawMessage(`{"kind":"phase-finished"}`), NextAt: now.Add(3 * time.Minute)},
			{Kind: OutboxKindSupervise, Issue: "LEGION-209", Payload: start, NextAt: now.Add(time.Minute)},
		} {
			must(t, records.Enqueue(ctx, tx, row))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		next, ok, err := records.NextDue(ctx, tx, "LEGION-208", LaneKinds(LaneLifecycle), now)
		must(t, err)
		if !ok || !next.Equal(now.Add(4*time.Minute)) {
			t.Errorf("LEGION-208's lifecycle lane is next due at %s, %v, want %s: the row whose lease lapsed", next, ok, now.Add(4*time.Minute))
		}
		next, ok, err = records.NextDue(ctx, tx, "LEGION-208", nil, now)
		must(t, err)
		if !ok || !next.Equal(now.Add(3*time.Minute)) {
			t.Errorf("LEGION-208 is next due at %s, %v, want %s: its notice", next, ok, now.Add(3*time.Minute))
		}
		if next, ok, err := records.NextDue(ctx, tx, "LEGION-208", LaneKinds(LaneLifecycle), now.Add(5*time.Minute)); err != nil || ok {
			t.Errorf("LEGION-208's lifecycle lane once every row is due = %s, %v, %v, want nothing later", next, ok, err)
		}
		if next, ok, err := records.NextDue(ctx, tx, "LEGION-210", nil, now); err != nil || ok {
			t.Errorf("an issue with no rows is next due at %s, %v, %v, want never", next, ok, err)
		}
	})
}

// Migration 0046 indexes the outbox by issue, then id, for the reads each issue's lanes make.
func TestRecordMigrationCreatesTheOutboxIssueIndex(t *testing.T) {
	st := migratedStore(t)
	inTx(t, st, func(tx pgx.Tx) {
		var definition string
		must(t, tx.QueryRow(context.Background(), "select indexdef from pg_indexes where tablename = 'outbox' and indexname = 'outbox_issue'").Scan(&definition))
		if !strings.HasSuffix(definition, "(issue, id)") {
			t.Fatalf("outbox_issue = %q, want an index on (issue, id)", definition)
		}
	})
}

// Daemons of different projects share one database, and each runs only its own project's outbox:
// a daemon lists and leases no row of another project's issue, which stays due for its own daemon,
// and the pending status writes list none of them. A project whose key another begins with is
// another.
func TestTheOutboxIsEachProjectsOwn(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	status := json.RawMessage(`{"status":"in_progress"}`)
	inTx(t, st, func(tx pgx.Tx) {
		for _, issue := range []string{"LEGION-208", "OTHER-7", "LEGION2-5"} {
			must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: issue, Payload: status, NextAt: now}))
		}
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindNotice, Issue: "OTHER-7", Payload: json.RawMessage(`{"kind":"phase-finished"}`), NextAt: now}))
	})
	inTx(t, st, func(tx pgx.Tx) {
		claimed := claimEachDue(t, records, tx, "LEGION", now)
		if got := outboxKeys(claimed); !reflect.DeepEqual(got, []string{"dispatch_status:LEGION-208:in_progress"}) {
			t.Errorf("LEGION's claim = %v, want its own status row alone", got)
		}
		pending, err := records.PendingStatusWrites(ctx, tx, "LEGION")
		must(t, err)
		if got := outboxKeys(pending); !reflect.DeepEqual(got, []string{"dispatch_status:LEGION-208:in_progress"}) {
			t.Errorf("LEGION's pending status writes = %v, want its own alone", got)
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		claimed := claimEachDue(t, records, tx, "OTHER", now)
		if got := outboxKeys(claimed); !reflect.DeepEqual(got, []string{"dispatch_status:OTHER-7:in_progress", "notice:OTHER-7"}) {
			t.Errorf("OTHER's claim after LEGION's = %v, want both of its rows, due and unleased", got)
		}
	})
}

// DueRows lists what a lane may run now and nothing it may not: a newer status write of an issue
// waits unlisted while an older one is unfinished and is listed once it is, a start waits unlisted
// while an older issue_branch row of its issue exists, and a kinds or issue filter narrows the list
// to those kinds or that issue.
func TestDueRowsListsOnlyTheRowsALaneMayRunNow(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload) {
		row, err := NewOutboxRow(issue, payload, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
	}
	inTx(t, st, func(tx pgx.Tx) {
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("testing", "in_progress", ""))
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("retro", "testing", ""))
		enqueue(tx, "LEGION-208", IssueBranch{Generation: 1})
		enqueue(tx, "LEGION-208", SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleArchitect, Generation: 1})
		enqueue(tx, "LEGION-209", Notice{Kind: "phase-finished", Role: claim.RoleTester, Summary: "Tests passed"})
	})
	due := func(tx pgx.Tx, issue string, kinds []OutboxKind) []string {
		rows, err := records.DueRows(ctx, tx, "LEGION", issue, kinds, now)
		must(t, err)
		return outboxKeys(rows)
	}
	inTx(t, st, func(tx pgx.Tx) {
		if got, want := due(tx, "", nil), []string{"dispatch_status:LEGION-208:testing", "issue_branch:LEGION-208", "notice:LEGION-209"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows = %v, want %v: the newer status and the start behind their older rows", got, want)
		}
		if got, want := due(tx, "LEGION-209", nil), []string{"notice:LEGION-209"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows of LEGION-209 = %v, want %v", got, want)
		}
		if got, want := due(tx, "", []OutboxKind{OutboxKindIssueBranch, OutboxKindNotice}), []string{"issue_branch:LEGION-208", "notice:LEGION-209"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due branch and notice rows = %v, want %v", got, want)
		}
		if got, want := due(tx, "LEGION-208", LaneKinds(LaneBoard)), []string{"dispatch_status:LEGION-208:testing"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due board rows of LEGION-208 = %v, want %v", got, want)
		}
		for _, row := range claimEachDue(t, records, tx, "LEGION", now) {
			must(t, records.FinishOutbox(ctx, tx, row.ID, row.LeaseToken))
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		if got, want := due(tx, "", nil), []string{"dispatch_status:LEGION-208:retro", "supervise:LEGION-208:start"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows once the older ones finished = %v, want %v", got, want)
		}
	})
}

// A status write waits while an older close_wait_publish row of its issue is unfinished: the close
// on the checks queues close-wait.md's last version before the done, and Dispatch refuses an upload
// to a closed issue. So a publish whose first try failed, and which waits for its retry, still runs
// before the done. A status write older than the publish, the publish itself and another issue's
// status write run as they come due, and the done runs once the publish finished.
func TestAStatusWriteWaitsBehindItsIssuesOlderCloseWaitPublish(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload) {
		row, err := NewOutboxRow(issue, payload, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
	}
	due := func(tx pgx.Tx, at time.Time) []OutboxRow {
		rows, err := records.DueRows(ctx, tx, "LEGION", "", nil, at)
		must(t, err)
		return rows
	}
	inTx(t, st, func(tx pgx.Tx) {
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("testing", "retro", ""))
		enqueue(tx, "LEGION-208", CloseWaitPublish{Generation: 3})
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("done", "testing", ""))
		enqueue(tx, "LEGION-209", OrdinaryStatusWrite("done", "testing", ""))
	})
	inTx(t, st, func(tx pgx.Tx) {
		if got, want := outboxKeys(due(tx, now)), []string{"dispatch_status:LEGION-208:testing", "close_wait_publish:LEGION-208", "dispatch_status:LEGION-209:done"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows = %v, want %v: 208's done behind its older status write and its publish", got, want)
		}
		for _, row := range claimEachDue(t, records, tx, "LEGION", now) {
			switch row.Kind {
			case OutboxKindCloseWaitPublish:
				must(t, records.RetryOutbox(ctx, tx, row.ID, row.LeaseToken, now.Add(time.Minute), "Dispatch unavailable", nil))
			default:
				must(t, records.FinishOutbox(ctx, tx, row.ID, row.LeaseToken))
			}
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		if got := outboxKeys(due(tx, now)); len(got) != 0 {
			t.Fatalf("due rows while the publish waits for its retry = %v, want none: 208's done waits behind it", got)
		}
		later := now.Add(time.Minute)
		if got, want := outboxKeys(due(tx, later)), []string{"close_wait_publish:LEGION-208"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows at the publish's retry = %v, want %v", got, want)
		}
		for _, row := range claimEachDue(t, records, tx, "LEGION", later) {
			must(t, records.FinishOutbox(ctx, tx, row.ID, row.LeaseToken))
		}
		if got, want := outboxKeys(due(tx, later)), []string{"dispatch_status:LEGION-208:done"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows once the publish finished = %v, want %v", got, want)
		}
	})
}

// An issue's lifecycle rows run one at a time, and the store says so, not the lane alone: while one
// lifecycle row of an issue is under a live lease — a lane of this daemon's, or of another daemon's:
// a daemon of an earlier release during an upgrade, which takes no project hold, or a stopped
// daemon whose lease has not lapsed — a due lifecycle row of the issue is listed by nobody and
// ClaimRow refuses it, while a due board row of the same issue and another issue's lifecycle row
// are listed and run. Once the leased row finishes, the row is listed and claimable.
func TestADueLifecycleRowWaitsWhileItsIssuesLifecycleRowRuns(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload) int64 {
		row, err := NewOutboxRow(issue, payload, now)
		must(t, err)
		id, err := records.EnqueueID(ctx, tx, row)
		must(t, err)
		return id
	}
	due := func(tx pgx.Tx, issue string, kinds []OutboxKind) []string {
		rows, err := records.DueRows(ctx, tx, "LEGION", issue, kinds, now)
		must(t, err)
		return outboxKeys(rows)
	}
	var suspend, removal OutboxRow
	var removalID int64
	inTx(t, st, func(tx pgx.Tx) {
		enqueue(tx, "LEGION-208", SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1})
		removalID = enqueue(tx, "LEGION-208", WorkspaceRemove{Linger: 1})
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("done", "in_progress", ""))
		enqueue(tx, "LEGION-209", LingerClose{Generation: 1})
		all := []string{"supervise:LEGION-208:suspend", "workspace_remove:LEGION-208", "dispatch_status:LEGION-208:done", "linger_close:LEGION-209"}
		if got := due(tx, "", nil); !reflect.DeepEqual(got, all) {
			t.Fatalf("due rows with nothing leased = %v, want %v", got, all)
		}
		rows, err := records.DueRows(ctx, tx, "LEGION", "LEGION-208", LaneKinds(LaneLifecycle), now)
		must(t, err)
		leased, ok, err := records.ClaimRow(ctx, tx, rows[0].ID, now, time.Minute)
		must(t, err)
		if !ok || leased.Kind != OutboxKindSupervise {
			t.Fatalf("claim of the suspend = %v, %v, want it leased", outboxKeys([]OutboxRow{leased}), ok)
		}
		suspend = leased
	})
	// Another daemon's lane holds the suspend (an earlier release's daemon, or a stopped daemon's
	// lease): this one lists and claims nothing of 208's lifecycle.
	inTx(t, st, func(tx pgx.Tx) {
		if got, want := due(tx, "", nil), []string{"dispatch_status:LEGION-208:done", "linger_close:LEGION-209"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows while the suspend runs = %v, want %v: 208's board row and 209's close, not 208's removal", got, want)
		}
		if got := due(tx, "LEGION-208", LaneKinds(LaneLifecycle)); len(got) != 0 {
			t.Fatalf("due lifecycle rows of LEGION-208 while its suspend runs = %v, want none", got)
		}
		if got, want := due(tx, "LEGION-208", LaneKinds(LaneBoard)), []string{"dispatch_status:LEGION-208:done"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due board rows of LEGION-208 while its suspend runs = %v, want %v", got, want)
		}
		if _, ok, err := records.ClaimRow(ctx, tx, removalID, now, time.Minute); err != nil || ok {
			t.Fatalf("claim of the removal while the suspend runs = %v, %v, want refused", ok, err)
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.FinishOutbox(ctx, tx, suspend.ID, suspend.LeaseToken))
		if got, want := due(tx, "", nil), []string{"workspace_remove:LEGION-208", "dispatch_status:LEGION-208:done", "linger_close:LEGION-209"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("due rows once the suspend finished = %v, want %v", got, want)
		}
		var ok bool
		var err error
		removal, ok, err = records.ClaimRow(ctx, tx, removalID, now, time.Minute)
		must(t, err)
		if !ok || removal.ID != removalID || removal.LeaseToken == "" {
			t.Fatalf("claim of the removal once the suspend finished = %#v, %v, want it leased", removal, ok)
		}
	})
}

// Two daemons' lanes claim different lifecycle rows of one issue at the same moment, as a daemon of
// an earlier release, which takes no project hold, and this one can during an upgrade: the first
// daemon's claim of the suspend is still uncommitted when the second daemon's claim of the removal
// runs. The rule outboxLaneFree states — no lifecycle row of an issue runs while another of its
// lifecycle rows is under a live lease, across daemons — holds only if at most one of the two is
// leased once both have committed: the second claim must see the first's lease, or wait for it,
// rather than read a snapshot from before it and lease a second row beside it.
func TestTwoDaemonsClaimingDifferentLifecycleRowsOfOneIssueAtOnceLeaseOnlyOne(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	var suspendID, removalID int64
	inTx(t, st, func(tx pgx.Tx) {
		for _, payload := range []OutboxPayload{
			SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1},
			WorkspaceRemove{Linger: 1},
		} {
			row, err := NewOutboxRow("LEGION-208", payload, now)
			must(t, err)
			must(t, records.Enqueue(ctx, tx, row))
		}
		must(t, tx.QueryRow(ctx, "select min(id), max(id) from outbox where issue = 'LEGION-208'").Scan(&suspendID, &removalID))
	})

	// Daemon A's lane claims the suspend and is a moment from committing.
	txA, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	_, okA, err := records.ClaimRow(ctx, txA, suspendID, now, time.Minute)
	must(t, err)
	if !okA {
		t.Fatal("the first daemon's claim of the suspend was refused with nothing leased")
	}
	// Daemon B's lane, whose list also showed both rows, claims the removal in that moment. Its
	// claim either returns — before A commits, it must then have leased nothing — or waits on A's
	// transaction, which commits once B is seen waiting. A claim refused by an error of its own
	// (a serialization failure at commit) leased nothing either; the test checks what is leased.
	type attempt struct {
		ok  bool
		err error
	}
	second := make(chan attempt, 1)
	go func() {
		txB, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			second <- attempt{err: err}
			return
		}
		defer txB.Rollback(ctx)
		_, ok, err := records.ClaimRow(ctx, txB, removalID, now, time.Minute)
		if err == nil {
			err = txB.Commit(ctx)
		}
		second <- attempt{ok: ok && err == nil, err: err}
	}()
	var got attempt
	returned := false
	testwait.Eventually(t, "the second daemon's claim to return or to wait on the first's transaction", func() bool {
		select {
		case got = <-second:
			returned = true
			return true
		default:
		}
		var waiting int
		err := st.Pool().QueryRow(ctx, `select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.Waiting).Scan(&waiting)
		return err == nil && waiting > 0
	})
	must(t, txA.Commit(ctx))
	if !returned {
		got = <-second
	}
	if got.err != nil {
		t.Logf("the second daemon's claim was refused by an error: %v", got.err)
	}

	var leased []string
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := tx.Query(ctx, "select kind from outbox where issue = 'LEGION-208' and lease_until > $1 order by id", now)
		must(t, err)
		defer rows.Close()
		for rows.Next() {
			var kind string
			must(t, rows.Scan(&kind))
			leased = append(leased, kind)
		}
		must(t, rows.Err())
	})
	if got.ok || len(leased) != 1 {
		t.Fatalf("second daemon's claim of the removal = %v and the issue's lifecycle rows under a live lease = %v; want the claim refused and the suspend leased alone", got.ok, leased)
	}
}

// The lock a lifecycle claim takes on its issue is the lifecycle lane's alone: a board row of the
// issue, claimed while the lifecycle claim is still uncommitted, is leased at once rather than
// waiting on it. Board rows are not under the lane rule, and an issue's board lane never waits on
// its lifecycle claim.
func TestABoardRowClaimedWhileItsIssuesLifecycleClaimIsUncommittedIsLeasedAtOnce(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	var suspendID, statusID int64
	inTx(t, st, func(tx pgx.Tx) {
		for _, payload := range []OutboxPayload{
			SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1},
			OrdinaryStatusWrite("done", "in_progress", ""),
		} {
			row, err := NewOutboxRow("LEGION-208", payload, now)
			must(t, err)
			must(t, records.Enqueue(ctx, tx, row))
		}
		must(t, tx.QueryRow(ctx, "select min(id), max(id) from outbox where issue = 'LEGION-208'").Scan(&suspendID, &statusID))
	})

	// Daemon A's lifecycle lane claims the suspend and is a moment from committing.
	txA, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	_, okA, err := records.ClaimRow(ctx, txA, suspendID, now, time.Minute)
	must(t, err)
	if !okA {
		t.Fatal("the lifecycle lane's claim of the suspend was refused with nothing leased")
	}
	// The board lane claims the status row in that moment. The claim runs apart so a claim that
	// waits on A's transaction is reported as the failure it is, rather than hanging the test: the
	// wait shows in pg_stat_activity, and A commits nothing until the claim has returned.
	type attempt struct {
		ok  bool
		err error
	}
	second := make(chan attempt, 1)
	go func() {
		txB, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			second <- attempt{err: err}
			return
		}
		defer txB.Rollback(ctx)
		_, ok, err := records.ClaimRow(ctx, txB, statusID, now, time.Minute)
		if err == nil {
			err = txB.Commit(ctx)
		}
		second <- attempt{ok: ok && err == nil, err: err}
	}()
	var got attempt
	returned := false
	testwait.Eventually(t, "the board lane's claim to return or to wait on the lifecycle claim's transaction", func() bool {
		select {
		case got = <-second:
			returned = true
			return true
		default:
		}
		var waiting int
		err := st.Pool().QueryRow(ctx, `select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.Waiting).Scan(&waiting)
		return err == nil && waiting > 0
	})
	if !returned {
		must(t, txA.Rollback(ctx))
		t.Fatal("the board lane's claim of the status row waited on a lock while the lifecycle claim was uncommitted; want it leased at once")
	}
	if got.err != nil || !got.ok {
		t.Fatalf("the board lane's claim of the status row = %v, %v; want it leased while the lifecycle claim is uncommitted", got.ok, got.err)
	}
	must(t, txA.Commit(ctx))

	var leased []string
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := tx.Query(ctx, "select kind from outbox where issue = 'LEGION-208' and lease_until > $1 order by id", now)
		must(t, err)
		defer rows.Close()
		for rows.Next() {
			var kind string
			must(t, rows.Scan(&kind))
			leased = append(leased, kind)
		}
		must(t, rows.Err())
	})
	if want := []string{"supervise", "dispatch_status"}; !reflect.DeepEqual(leased, want) {
		t.Fatalf("the issue's rows under a live lease = %v, want %v: the lifecycle lane's suspend and the board lane's status write both leased", leased, want)
	}
}

// A lane's claim of a catch-up and a ready's drop of the root's queued catch-ups (DropCatchUps)
// meet on the row. The drop keeps a catch-up that carries kept decisions while a row of its telling
// holds a claim, but that check is a subquery over the outbox: Postgres rechecks a concurrently
// updated row's new version against the where clause, never a subquery over other rows, so a drop
// whose delete read the row before the claim committed would delete it after. The lane then
// publishes the row from memory, its re-hold copies the text naming the decisions the drop
// released, and the fresh catch-up the drop's transaction wrote names them too: told twice (the
// kept-decision model's seed 262). So a claim of one of the issue's catch-ups and the drop take
// one advisory lock, keyed by the issue: a claim a moment from committing is waited for and seen,
// and a claim taken after the lock waits for the drop and claims nothing when its row is gone.
func TestDroppingCatchUpsLeavesTheRowALaneIsLeasing(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	ref := "dispatch://LEGION-1/ask/ask-1"
	kept := KeptDecisions{Decisions: []DecisionMark{{Ref: ref, At: at, Issue: "LEGION-1"}}}
	var catchUp int64
	inTx(t, st, func(tx pgx.Tx) {
		putRoot(t, ctx, records, tx, "LEGION-1")
		must(t, records.AddParkedDecision(ctx, tx, ParkedDecision{Issue: "LEGION-1", Ref: ref, Decision: DecisionAskAnswered,
			Actor: "user:alice", At: at}))
		row, err := NewOutboxRow("LEGION-1", Notice{Kind: "catch-up", Role: claim.RoleArchitect, Reason: "the tree of LEGION-1",
			CatchUp: &CatchUp{Generation: 1, Launch: 1, Decided: ref, Kept: &kept}}, now)
		must(t, err)
		catchUp, err = records.EnqueueID(ctx, tx, row)
		must(t, err)
		must(t, records.ClaimKeptDecisions(ctx, tx, "LEGION-1", kept, catchUp))
	})

	// The lane's lease of the catch-up, a moment from committing.
	txLane, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	defer func() { _ = txLane.Rollback(ctx) }()
	if _, leased, err := records.ClaimRow(ctx, txLane, catchUp, now, time.Minute); err != nil || !leased {
		t.Fatalf("the lane's claim of the catch-up = %v, %v; want it leased", leased, err)
	}
	// The ready's drop in that moment. It runs apart: it waits on the lock the lane's claim holds
	// until the lease commits, which the test does once that wait shows in pg_stat_activity, and a
	// drop that returned before then read the row without waiting on the lane at all.
	dropped := make(chan error, 1)
	go func() {
		dropped <- store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			_, err := records.DropCatchUps(ctx, tx, "LEGION-1")
			return err
		})
	}()
	returned := false
	testwait.Eventually(t, "the drop to wait on the lane's lease or to return", func() bool {
		select {
		case err = <-dropped:
			returned = true
			return true
		default:
		}
		var waiting int
		err := st.Pool().QueryRow(ctx, `select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.WaitingOn("advisory")).Scan(&waiting)
		return err == nil && waiting > 0
	})
	must(t, txLane.Commit(ctx))
	if !returned {
		err = <-dropped
	}
	must(t, err)

	var left int
	var claimedBy int64
	inTx(t, st, func(tx pgx.Tx) {
		must(t, tx.QueryRow(ctx, "select count(*) from outbox where id = $1 and lease_until > $2", catchUp, now).Scan(&left))
		must(t, tx.QueryRow(ctx, "select coalesce(claimed_by, 0) from parked_decisions where issue = 'LEGION-1' and ref = $1", ref).Scan(&claimedBy))
	})
	if left != 1 || claimedBy != catchUp {
		t.Fatalf("after the drop the leased catch-up %d is in the outbox %d times and %s is claimed by row %d; want the row kept under its "+
			"lease and the decision still its to tell: the lane publishes the row it leased, and a drop of it would name the decision again",
			catchUp, left, ref, claimedBy)
	}
}

// A lane finishing a catch-up and a transaction that locked the tree's decisions and then drops the
// root's catch-ups (workflow.Adopt and spentKept, which lock them through UnclaimedKept before they
// queue a catch-up) would take the same two locks in opposite orders if the drop locked the rows.
// The finish deletes its row and then sets the decisions it claimed back to unclaimed (the foreign
// key's on delete set null), which waits on the decisions the other transaction locked; a drop that
// locked every catch-up of the issue, the finishing one included, would wait on the finish, and
// Postgres would abort one of the two as a deadlock. The drop takes an advisory lock and no row, so
// both commit.
func TestDroppingCatchUpsWaitsOnNoRowAFinishIsDeleting(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	ref := "dispatch://LEGION-1/ask/ask-1"
	kept := KeptDecisions{Decisions: []DecisionMark{{Ref: ref, At: at, Issue: "LEGION-1"}}}
	var catchUp int64
	inTx(t, st, func(tx pgx.Tx) {
		putRoot(t, ctx, records, tx, "LEGION-1")
		must(t, records.AddParkedDecision(ctx, tx, ParkedDecision{Issue: "LEGION-1", Ref: ref, Decision: DecisionAskAnswered,
			Actor: "user:alice", At: at}))
		row, err := NewOutboxRow("LEGION-1", Notice{Kind: "catch-up", Role: claim.RoleArchitect, Reason: "the tree of LEGION-1",
			CatchUp: &CatchUp{Generation: 1, Launch: 1, Decided: ref, Kept: &kept}}, now)
		must(t, err)
		catchUp, err = records.EnqueueID(ctx, tx, row)
		must(t, err)
		must(t, records.ClaimKeptDecisions(ctx, tx, "LEGION-1", kept, catchUp))
	})
	var leased OutboxRow
	inTx(t, st, func(tx pgx.Tx) {
		var ok bool
		var err error
		if leased, ok, err = records.ClaimRow(ctx, tx, catchUp, now, time.Minute); err != nil || !ok {
			t.Fatalf("the lane's claim of the catch-up = %v, %v; want it leased", ok, err)
		}
	})

	// The adoption's transaction locks the tree's decisions.
	txAdopt, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	defer func() { _ = txAdopt.Rollback(ctx) }()
	if _, _, err := records.UnclaimedKept(ctx, txAdopt, "LEGION-1"); err != nil {
		t.Fatalf("lock the decisions owed to LEGION-1: %v", err)
	}
	// The lane's finish deletes the row and waits on those decisions.
	finished := make(chan error, 1)
	go func() {
		finished <- store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			return records.FinishOutbox(ctx, tx, leased.ID, leased.LeaseToken)
		})
	}()
	testwait.Eventually(t, "the finish to wait on the decisions the adoption locked", func() bool {
		var waiting int
		err := st.Pool().QueryRow(ctx, `select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.Waiting).Scan(&waiting)
		return err == nil && waiting > 0
	})
	select {
	case err := <-finished:
		t.Fatalf("the finish returned (%v) while the adoption held the decisions it claimed; want it waiting on them", err)
	default:
	}

	// The adoption then drops the root's catch-ups, and both commit.
	if _, err := records.DropCatchUps(ctx, txAdopt, "LEGION-1"); err != nil {
		t.Fatalf("drop the catch-ups of LEGION-1 while a lane finishes one: %v; want no wait on the finishing row", err)
	}
	must(t, txAdopt.Commit(ctx))
	if err := <-finished; err != nil {
		t.Fatalf("finish the catch-up once the adoption committed: %v", err)
	}

	var left int
	var claimedBy int64
	inTx(t, st, func(tx pgx.Tx) {
		must(t, tx.QueryRow(ctx, "select count(*) from outbox where id = $1", catchUp).Scan(&left))
		must(t, tx.QueryRow(ctx, "select coalesce(claimed_by, 0) from parked_decisions where issue = 'LEGION-1' and ref = $1", ref).Scan(&claimedBy))
	})
	if left != 0 || claimedBy != 0 {
		t.Fatalf("after both committed the catch-up %d is in the outbox %d times and %s is claimed by row %d; want the finished row gone "+
			"and the decision unclaimed", catchUp, left, ref, claimedBy)
	}
}

// A re-hold queues a copy of a catch-up and moves the row's claims onto it (reholdNotice,
// MoveKeptClaims) while a drop of the root's catch-ups runs, and a lane then claims that copy. The
// drop's claim check reads the outbox in a subquery, which its delete does not recheck against a
// lease committed after the statement began, so a claim of a copy made after the drop's own reads
// would leave the copy deleted and its lane publishing it from memory, beside the fresh catch-up
// naming the decisions the deletion released: told twice. The claim takes the drop's advisory lock,
// so it waits for the drop and claims nothing of a row the drop took.
func TestDroppingCatchUpsWaitsForTheClaimOfACopyAReholdQueued(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	ref := "dispatch://LEGION-1/ask/ask-1"
	kept := KeptDecisions{Decisions: []DecisionMark{{Ref: ref, At: at, Issue: "LEGION-1"}}}
	var catchUp int64
	inTx(t, st, func(tx pgx.Tx) {
		putRoot(t, ctx, records, tx, "LEGION-1")
		must(t, records.AddParkedDecision(ctx, tx, ParkedDecision{Issue: "LEGION-1", Ref: ref, Decision: DecisionAskAnswered,
			Actor: "user:alice", At: at}))
		row, err := NewOutboxRow("LEGION-1", Notice{Kind: "catch-up", Role: claim.RoleArchitect, Reason: "the tree of LEGION-1",
			CatchUp: &CatchUp{Generation: 1, Launch: 1, Decided: ref, Kept: &kept}}, now)
		must(t, err)
		catchUp, err = records.EnqueueID(ctx, tx, row)
		must(t, err)
		must(t, records.ClaimKeptDecisions(ctx, tx, "LEGION-1", kept, catchUp))
	})

	// The re-hold's copy, queued in a transaction of its own and carrying the row's claims.
	var copyID int64
	inTx(t, st, func(tx pgx.Tx) {
		row, err := NewOutboxRow("LEGION-1", Notice{Kind: "catch-up", Role: claim.RoleArchitect, Reason: "the tree of LEGION-1",
			Resends: 1, ResendOf: catchUp, CatchUp: &CatchUp{Generation: 1, Launch: 1, Decided: ref, Kept: &kept}}, now)
		must(t, err)
		copyID, err = records.EnqueueID(ctx, tx, row)
		must(t, err)
		must(t, records.MoveKeptClaims(ctx, tx, catchUp, copyID))
	})

	// The drop, which takes both rows and holds its lock from here until it commits.
	txDrop, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	must(t, err)
	defer func() { _ = txDrop.Rollback(ctx) }()
	_, err = records.DropCatchUps(ctx, txDrop, "LEGION-1")
	must(t, err)

	// The lane's claim of the copy, which must wait for the drop and take nothing.
	claimed := make(chan error, 1)
	leased := make(chan bool, 1)
	go func() {
		claimed <- store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			_, ok, err := records.ClaimRow(ctx, tx, copyID, now, time.Minute)
			leased <- ok
			return err
		})
	}()
	// The claim must wait on the drop's advisory lock, not on the deleted row: the row wait alone is
	// what a drop with no lock leaves, and it holds a claim back only while a row the delete took is
	// still there. A copy the re-hold queues after that delete has no such row to wait on.
	testwait.Eventually(t, "the claim of the copy to wait on the drop's lock", func() bool {
		select {
		case err := <-claimed:
			t.Fatalf("the claim of the copy returned (%v) while the drop ran; want it waiting on the drop's lock", err)
		default:
		}
		var waiting int
		err := st.Pool().QueryRow(ctx, `select count(*) from pg_stat_activity
			where datname = current_database() and `+lockwaittest.WaitingOn("advisory")).Scan(&waiting)
		return err == nil && waiting > 0
	})
	must(t, txDrop.Commit(ctx))
	must(t, <-claimed)
	if took := <-leased; took {
		t.Fatalf("the lane leased the copy %d the drop had deleted; want it to claim nothing, since its publish would name "+
			"the decisions the deletion released and the fresh catch-up names them", copyID)
	}

	var left int
	var claimedBy int64
	inTx(t, st, func(tx pgx.Tx) {
		must(t, tx.QueryRow(ctx, "select count(*) from outbox where id in ($1, $2)", catchUp, copyID).Scan(&left))
		must(t, tx.QueryRow(ctx, "select coalesce(claimed_by, 0) from parked_decisions where issue = 'LEGION-1' and ref = $1", ref).Scan(&claimedBy))
	})
	if left != 0 || claimedBy != 0 {
		t.Fatalf("after the drop %d of the catch-up and its copy are in the outbox and %s is claimed by row %d; want both gone and the "+
			"decision unclaimed, for the fresh catch-up to name", left, ref, claimedBy)
	}
}

// catchUpDrop is the catch-ups of LEGION-1, the root that keeps one decision, as a drop of them
// meets them: each row a case queues is written at claimedAt, and each claim it takes is taken
// then, for lease.
type catchUpDrop struct {
	t         *testing.T
	st        *store.Store
	records   *Postgres
	kept      KeptDecisions
	claimedAt time.Time
	lease     time.Duration
}

// catchUp queues a catch-up of LEGION-1 and answers its row: one that names the kept decision and
// claims it when kept is true, one that names none otherwise, and, when copies is not 0, a re-held
// copy of row copies, which claims nothing itself (moveClaims carries the original's claims onto
// it).
func (r *catchUpDrop) catchUp(kept bool, copies int64) int64 {
	r.t.Helper()
	ctx := context.Background()
	catchUp := &CatchUp{Generation: 1, Launch: 1}
	if kept {
		catchUp.Decided, catchUp.Kept = r.kept.Decisions[0].Ref, &r.kept
	}
	notice := Notice{Kind: "catch-up", Role: claim.RoleArchitect, Reason: "the tree of LEGION-1", CatchUp: catchUp}
	if copies != 0 {
		notice.Resends, notice.ResendOf = 1, copies
	}
	var id int64
	inTx(r.t, r.st, func(tx pgx.Tx) {
		row, err := NewOutboxRow("LEGION-1", notice, r.claimedAt)
		must(r.t, err)
		id, err = r.records.EnqueueID(ctx, tx, row)
		must(r.t, err)
		if kept && copies == 0 {
			must(r.t, r.records.ClaimKeptDecisions(ctx, tx, "LEGION-1", r.kept, id))
		}
	})
	return id
}

// claim takes row id's claim as a lane does before it runs the row (ClaimRow).
func (r *catchUpDrop) claim(id int64) OutboxRow {
	r.t.Helper()
	var leased OutboxRow
	inTx(r.t, r.st, func(tx pgx.Tx) {
		var ok bool
		var err error
		if leased, ok, err = r.records.ClaimRow(context.Background(), tx, id, r.claimedAt, r.lease); err != nil || !ok {
			r.t.Fatalf("the lane's claim of the catch-up %d = %v, %v; want it leased", id, ok, err)
		}
	})
	return leased
}

// retry records the claimed row's run as retried (RetryOutbox), which clears its claim.
func (r *catchUpDrop) retry(row OutboxRow) {
	r.t.Helper()
	inTx(r.t, r.st, func(tx pgx.Tx) {
		must(r.t, r.records.RetryOutbox(context.Background(), tx, row.ID, row.LeaseToken, r.claimedAt, "the listener did not answer", nil))
	})
}

// moveClaims carries the claims of row from onto row to, as a re-hold does for the copy it queues.
func (r *catchUpDrop) moveClaims(from, to int64) {
	r.t.Helper()
	inTx(r.t, r.st, func(tx pgx.Tx) {
		must(r.t, r.records.MoveKeptClaims(context.Background(), tx, from, to))
	})
}

// told marks row id's telling told, as a publish of it does (KeptToldSource, under its key).
func (r *catchUpDrop) told(id int64) {
	r.t.Helper()
	inTx(r.t, r.st, func(tx pgx.Tx) {
		_, err := r.records.MarkProcessed(context.Background(), tx, KeptToldSource, OutboxKey(id))
		must(r.t, err)
	})
}

// A drop of the root's queued catch-ups (DropCatchUps) keeps a catch-up that carries kept decisions
// while any row of its telling — itself, the row it copies, or a copy of either — holds a claim,
// whatever the clock says: a lane runs the row it claimed to its settle, past its lease or not, and
// what that row tells is its to settle, so a drop after the lapse that deleted it would release the
// decisions to the fresh catch-up the drop's transaction writes, which would tell them again. A
// copy a re-hold queued and moved the claims onto (MoveKeptClaims) is kept beside its claimed
// original. A catch-up on which no row of its telling holds a claim is dropped, and its
// decisions released: its run was retried (RetryOutbox clears the claim), it was never claimed, or
// it carries no kept decision. A telling already told is kept by its told mark. Every claim is
// taken an hour before the drop, with a lease of a minute, so the drop meets each claim with its
// lease lapsed by the clock of the daemon and of the database alike.
func TestDroppingCatchUpsKeepsATellingWhileARowOfItHoldsAClaim(t *testing.T) {
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	ref := "dispatch://LEGION-1/ask/ask-1"
	for _, tc := range []struct {
		name string
		// queue writes the case's catch-ups and claims, and answers the catch-ups the drop keeps,
		// oldest first, and the row that still claims the decision after it (0 for none).
		queue func(r *catchUpDrop) (keeps []int64, claimedBy int64)
	}{
		{name: "its own row claimed and lapsed: kept", queue: func(r *catchUpDrop) ([]int64, int64) {
			row := r.catchUp(true, 0)
			r.claim(row)
			return []int64{row}, row
		}},
		{name: "an unclaimed copy beside its claimed and lapsed original: both kept", queue: func(r *catchUpDrop) ([]int64, int64) {
			original := r.catchUp(true, 0)
			r.claim(original)
			copied := r.catchUp(true, original)
			r.moveClaims(original, copied)
			return []int64{original, copied}, copied
		}},
		{name: "its row retried: dropped", queue: func(r *catchUpDrop) ([]int64, int64) {
			r.retry(r.claim(r.catchUp(true, 0)))
			return nil, 0
		}},
		{name: "claimed and lapsed with no kept decisions: dropped", queue: func(r *catchUpDrop) ([]int64, int64) {
			r.claim(r.catchUp(false, 0))
			return nil, 0
		}},
		{name: "unclaimed, with no claim on any row of its telling: dropped", queue: func(r *catchUpDrop) ([]int64, int64) {
			r.catchUp(true, 0)
			return nil, 0
		}},
		{name: "told: kept", queue: func(r *catchUpDrop) ([]int64, int64) {
			row := r.catchUp(true, 0)
			r.told(row)
			return []int64{row}, row
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st := migratedStore(t)
			records := NewStore()
			r := &catchUpDrop{t: t, st: st, records: records, kept: KeptDecisions{Decisions: []DecisionMark{{Ref: ref, At: at, Issue: "LEGION-1"}}},
				claimedAt: time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond), lease: time.Minute}
			inTx(t, st, func(tx pgx.Tx) {
				putRoot(t, ctx, records, tx, "LEGION-1")
				must(t, records.AddParkedDecision(ctx, tx, ParkedDecision{Issue: "LEGION-1", Ref: ref, Decision: DecisionAskAnswered,
					Actor: "user:alice", At: at}))
			})
			keeps, claimedBy := tc.queue(r)

			inTx(t, st, func(tx pgx.Tx) {
				_, err := records.DropCatchUps(ctx, tx, "LEGION-1")
				must(t, err)
			})

			var left []int64
			var claimed int64
			inTx(t, st, func(tx pgx.Tx) {
				rows, err := tx.Query(ctx, "select id from outbox where kind = 'notice' and issue = 'LEGION-1' order by id")
				must(t, err)
				left, err = pgx.CollectRows(rows, pgx.RowTo[int64])
				must(t, err)
				must(t, tx.QueryRow(ctx, "select coalesce(claimed_by, 0) from parked_decisions where issue = 'LEGION-1' and ref = $1", ref).Scan(&claimed))
			})
			if !slices.Equal(left, keeps) || claimed != claimedBy {
				t.Fatalf("after a drop past the lease of each claim taken at %s, the catch-ups %v are in the outbox and %s is "+
					"claimed by row %d; want %v kept and the decision claimed by row %d",
					r.claimedAt.Format(time.RFC3339Nano), left, ref, claimed, keeps, claimedBy)
			}
		})
	}
}

// A start of an issue's role waits while an older issue_branch row of the issue is unfinished, so no
// role starts before its branch exists on GitHub. Nothing else waits on it: a suspend of the same
// issue, a start queued before the row, and another issue's start are each due.
func TestAStartWaitsForItsIssuesBranch(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload) {
		row, err := NewOutboxRow(issue, payload, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
	}
	start := SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleArchitect, Generation: 1}
	inTx(t, st, func(tx pgx.Tx) {
		enqueue(tx, "LEGION-208", start)
		enqueue(tx, "LEGION-208", IssueBranch{Generation: 1})
		enqueue(tx, "LEGION-208", start)
		enqueue(tx, "LEGION-208", SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1})
		enqueue(tx, "LEGION-209", SuperviseRequest{Op: "start", Tree: "LEGION-209", Role: claim.RoleArchitect, Generation: 1})
	})
	// claimed is every row due at at, in claim order, each claimed and finished before the next is
	// claimed, as a lane runs its rows: a lifecycle row's lease holds its issue's other lifecycle rows
	// back until it settles.
	claimed := func(at time.Time) []string {
		var keys []string
		inTx(t, st, func(tx pgx.Tx) {
			rows, err := records.DueRows(ctx, tx, "LEGION", "", nil, at)
			must(t, err)
			keys = outboxKeys(rows)
			for _, row := range rows {
				leased, ok, err := records.ClaimRow(ctx, tx, row.ID, at, time.Minute)
				must(t, err)
				if !ok {
					t.Fatalf("row %d was listed due but not claimed", row.ID)
				}
				must(t, records.FinishOutbox(ctx, tx, leased.ID, leased.LeaseToken))
			}
		})
		return keys
	}

	if got, want := claimed(now), []string{"supervise:LEGION-208:start", "issue_branch:LEGION-208", "supervise:LEGION-208:suspend", "supervise:LEGION-209:start"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("claimed with the branch unfinished = %v, want %v", got, want)
	}
	if got, want := claimed(now.Add(2*time.Minute)), []string{"supervise:LEGION-208:start"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("claimed once the branch finished = %v, want the start that waited for it alone", got)
	}
}

// A start of an issue's role waits while an older issue_release row of the issue is in the
// outbox, so no role starts in the pod the release's teardown is about to take: a wake taken after
// the release recorded its role starts that role in the pod that comes back. Nothing else waits
// on the teardown: a start queued before it, the release's own role stop (a supervise row of op
// `release`), a suspend of the same issue, a row of another kind and another issue's start are
// each due.
func TestAStartWaitsForItsIssuesReleaseTeardown(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	enqueue := func(tx pgx.Tx, issue string, payload OutboxPayload) {
		row, err := NewOutboxRow(issue, payload, now)
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
	}
	start := SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleImplementer, Generation: 1}
	inTx(t, st, func(tx pgx.Tx) {
		enqueue(tx, "LEGION-208", start)
		enqueue(tx, "LEGION-208", SuperviseRequest{Op: "release", Tree: "LEGION-208", Role: claim.RoleImplementer, Generation: 1})
		enqueue(tx, "LEGION-208", IssueRelease{Tree: "LEGION-208", Generation: 1, TreeGeneration: 1})
		enqueue(tx, "LEGION-208", start)
		enqueue(tx, "LEGION-208", SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1})
		enqueue(tx, "LEGION-208", OrdinaryStatusWrite("testing", "in_progress", ""))
		enqueue(tx, "LEGION-209", SuperviseRequest{Op: "start", Tree: "LEGION-209", Role: claim.RoleArchitect, Generation: 1})
	})
	// claimed is every row due at at, in claim order, each claimed and finished before the next is
	// claimed, as a lane runs its rows.
	claimed := func(at time.Time) []string {
		var keys []string
		inTx(t, st, func(tx pgx.Tx) {
			rows, err := records.DueRows(ctx, tx, "LEGION", "", nil, at)
			must(t, err)
			keys = outboxKeys(rows)
			for _, row := range rows {
				leased, ok, err := records.ClaimRow(ctx, tx, row.ID, at, time.Minute)
				must(t, err)
				if !ok {
					t.Fatalf("row %d was listed due but not claimed", row.ID)
				}
				must(t, records.FinishOutbox(ctx, tx, leased.ID, leased.LeaseToken))
			}
		})
		return keys
	}

	if got, want := claimed(now), []string{"supervise:LEGION-208:start", "supervise:LEGION-208:release", "issue_release:LEGION-208",
		"supervise:LEGION-208:suspend", "dispatch_status:LEGION-208:testing", "supervise:LEGION-209:start"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("claimed with the teardown in the outbox = %v, want %v", got, want)
	}
	if got, want := claimed(now.Add(2*time.Minute)), []string{"supervise:LEGION-208:start"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("claimed once the teardown finished = %v, want the start that waited for it alone", got)
	}
}

// A status write the outbox failed and pushed back is still unwritten, so it stays listed through its
// backoff; a finished one is deleted and gone, and a row of another kind is never listed. The list
// runs oldest first, the order an issue's statuses run in, so a newer write queued behind a
// backing-off one is listed after it rather than ahead of it as a due write.
func TestPendingStatusWritesListsEveryUnfinishedStatusEffect(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	now := time.Now().UTC().Truncate(time.Microsecond)
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: "LEGION-208", Payload: json.RawMessage(`{"status":"testing"}`), NextAt: now}))
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: "LEGION-209", Payload: json.RawMessage(`{"status":"retro"}`), NextAt: now}))
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindNotice, Issue: "LEGION-208", Payload: json.RawMessage(`{"kind":"phase-finished"}`), NextAt: now}))
	})

	// LEGION-208's write fails and backs off a minute, as outbox.retry records it; LEGION-209's lands.
	backoffUntil := now.Add(time.Minute)
	inTx(t, st, func(tx pgx.Tx) {
		rows := claimEachDue(t, records, tx, "LEGION", now)
		if len(rows) != 3 {
			t.Fatalf("claimed %#v, want all three rows", rows)
		}
		// Leased for an attempt in flight, both status writes are still unfinished.
		leased, err := records.PendingStatusWrites(ctx, tx, "LEGION")
		must(t, err)
		if len(leased) != 2 || leased[0].Issue != "LEGION-208" || leased[1].Issue != "LEGION-209" {
			t.Fatalf("pending status writes while leased = %#v, want the LEGION-208 and LEGION-209 status rows", leased)
		}
		for _, row := range rows {
			switch {
			case row.Kind != OutboxKindDispatchStatus:
			case row.Issue == "LEGION-208":
				must(t, records.RetryOutbox(ctx, tx, row.ID, row.LeaseToken, backoffUntil, "Dispatch unavailable", nil))
			default:
				must(t, records.FinishOutbox(ctx, tx, row.ID, row.LeaseToken))
			}
		}
	})
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: "LEGION-210", Payload: json.RawMessage(`{"status":"in_progress"}`), NextAt: now}))
		must(t, records.Enqueue(ctx, tx, OutboxRow{Kind: OutboxKindDispatchStatus, Issue: "LEGION-208", Payload: json.RawMessage(`{"status":"needs_review"}`), NextAt: now}))
	})

	var pending []OutboxRow
	inTx(t, st, func(tx pgx.Tx) {
		var err error
		pending, err = records.PendingStatusWrites(ctx, tx, "LEGION")
		must(t, err)
	})
	if len(pending) != 3 {
		t.Fatalf("pending status writes = %#v, want LEGION-208's backing-off write, LEGION-210's, then LEGION-208's queued write", pending)
	}
	if backingOff := pending[0]; backingOff.Issue != "LEGION-208" || backingOff.Kind != OutboxKindDispatchStatus ||
		backingOff.Attempts != 1 || backingOff.LastError != "Dispatch unavailable" || !backingOff.NextAt.Equal(backoffUntil) {
		t.Fatalf("first pending status write = %#v, want LEGION-208 after one failed attempt, next at %s", backingOff, backoffUntil)
	}
	if due := pending[1]; due.Issue != "LEGION-210" || due.Attempts != 0 || !due.NextAt.Equal(now) {
		t.Fatalf("second pending status write = %#v, want LEGION-210 due now and never attempted", due)
	}
	queued := pending[2]
	var queuedWrite StatusWrite
	must(t, json.Unmarshal(queued.Payload, &queuedWrite))
	if queued.Issue != "LEGION-208" || queued.Attempts != 0 || queuedWrite.Status != "needs_review" {
		t.Fatalf("third pending status write = %#v, want LEGION-208's needs_review write, queued behind its testing write", queued)
	}
}

// Waiting gathers the eligible todo roots and orphans. Their keys give a deterministic order
// until Dispatch places them. A root in todo without the label waits for nothing.
func TestWaitingIncludesOnlySlotlessHandedOverTodoRootsAndOrphansInKeyOrder(t *testing.T) {
	issues := []Issue{
		{Key: "LEGION-210", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-210", Phase: phase.Done, Status: "done", Rank: "00000", HandedOver: true},
		{Key: "LEGION-211", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-211", Phase: phase.Admitted, Status: "backlog", Rank: "00001", HandedOver: true},
		{Key: "LEGION-212", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-212", Phase: phase.Admitted, Status: "todo", Rank: "00004", LastDispatchSeq: 1, HandedOver: true},
		{Key: "LEGION-213", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-213", Phase: phase.Admitted, Status: "todo", Rank: "00003", LastDispatchSeq: 10, HandedOver: true},
		{Key: "LEGION-214", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-212", Phase: phase.Admitted, Status: "todo", Rank: "00002"},
		{Key: "LEGION-215", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-215", Phase: phase.Admitted, Status: "todo", Rank: "00000"},
	}
	line, _ := Waiting(issues, nil, LineFacts{})
	got := WaitingIssues(line)
	want := []Issue{issues[2], issues[3]}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Waiting = %#v, want %#v", got, want)
	}
}

func TestRecordMigrationAppliesOverAPopulatedStageTwoDatabase(t *testing.T) {
	ctx := context.Background()
	st := emptyStore(t)
	all, err := migrations.All()
	must(t, err)
	if len(all) < 6 {
		t.Fatalf("migrations = %d, want at least the three Stage 2 migrations and 0004 through 0006", len(all))
	}
	for _, migration := range all[:3] {
		inTx(t, st, func(tx pgx.Tx) {
			must(t, func() error {
				if _, err := tx.Exec(ctx, migration.SQL); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "insert into schema_version (version) values ($1)", migration.Version)
				return err
			}())
		})
	}
	// The claim is written in the Stage 2 schema's own columns: the store's PutClaim writes the
	// latest schema's, which a Stage 2 database does not have yet.
	stageTwo := supervise.Claim{Token: "legion-208-architect", Project: "LEGION", Tree: "LEGION-208", Issue: "LEGION-208", Role: claim.RoleArchitect, State: supervise.StateSuspended}
	inTx(t, st, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `insert into claims (token, project, tree, issue, role, generation, session, session_file,
			state, launch_failures, prompt_failures, prompt_retires, uncertain_streak)
			values ($1, $2, $3, $4, $5, 0, '', '', $6, 0, 0, 0, 0)`,
			string(stageTwo.Token), stageTwo.Project, stageTwo.Tree, stageTwo.Issue, string(stageTwo.Role), string(stageTwo.State))
		must(t, err)
	})

	applied, err := st.Migrate(ctx)
	must(t, err)
	if applied != len(all)-3 {
		t.Fatalf("migrations applied = %d, want every one after the Stage 2 three (%d)", applied, len(all)-3)
	}
	claims, err := st.Claims(ctx)
	must(t, err)
	if len(claims) != 1 || claims[0].Token != stageTwo.Token {
		t.Fatalf("Stage 2 claim after record migration = %#v, want %#v", claims, stageTwo)
	}
}

func TestRecordMigrationCreatesTheRequiredColumns(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	want := map[string][]string{
		"issues": {"key", "tree", "project", "title", "parent", "phase", "generation", "status", "rank", "handed_over", "taken_back",
			"linger_until", "held_from", "last_dispatch_seq", "ready_pending_version", "ready_pending_step", "hold_reason", "dispatch_status", "repo",
			"default_branch", "github_repo", "repo_before", "repo_corrected_at", "repo_change_pending", "repo_change_reason",
			"awaiting_ask", "awaiting_gate_version", "awaiting_artifact", "awaiting_answered_at", "awaiting_answered_by",
			"awaiting_answered_detail", "awaiting_answered_version", "awaiting_answered_document_at", "awaiting_answered_artifact",
			"awaiting_answered_step", "awaiting_since_seq", "awaiting_since",
			"handout_seq", "declared_seq", "declared_at", "caught_up_seq",
			"ancestry", "handed_over_from", "told_parent", "memory_group", "memory_draw_mode", "memory_drawn_at", "memory_carried",
			"moved_at", "tree_stalled_told_at", "released_for_wait_at", "view_of",
			"children_wait_start", "children_wait_task", "children_wait_reason", "children_wait_since", "children_wait_children", "children_waited_at",
			"members_owed", "priority", "resolved_known", "resolved_priority", "priority_from",
			"merge_number", "merge_head", "merge_sha", "merge_base", "merge_repo", "merged_at", "close_wait_since",
			"close_wait", "closed_on_checks_at", "next_change", "next_change_follows", "branch_started_generation", "next_changes", "merger_completion_owed", "standing_told_at", "tree_generation",
			"never_merged_confirmed", "claim_left", "observed_step_role", "readmitted_generation", "readmitted_seq", "children_wait_readmission",
			"slot_binding_tree", "slot_binding_generation", "slot_binding_task", "slot_binding_pr", "slot_binding_entry",
			"slot_binding_head", "slot_binding_at", "slot_binding_owed"},
		"phases":            {"issue", "role", "claim", "handoff_commit", "pass", "rounds", "conflict_rounds", "backward_moves", "cap_told", "verdict", "summary", "last_handoff", "decision", "completed_at", "merge_note", "entry", "entry_task", "entry_awaiting", "entry_raised_at", "entry_moved_back", "entry_from", "entry_given_task", "entry_given_entry", "entry_given_generation", "handoff_record", "handoff_version", "reviewed_head", "step_task", "step_place"},
		"pull_requests":     {"issue", "repo", "number", "branch", "base", "base_moved", "head_sha", "head_updated_at", "failing", "cancelled", "fix_attempts", "blocked_attempts", "check_runs", "generation", "snapshot", "statuses", "pushes", "head_moves", "head_counted", "head_run", "planned_red", "review_seen", "review_seen_at", "state", "checked_head", "required", "required_workflows", "required_workflows_head", "mergeability", "merge_state", "reviews_requested", "head_checks", "null_mergeable_reads", "null_mergeable_since", "evidence_read_at", "state_read_at", "conflicting_head", "merge_sha", "conflict_read", "merge_forward", "conflict_notice", "merged_at", "merged_into_issue_base", "stacked_check_base", "stacked_check_after"},
		"issue_plans":       {"issue", "generation", "version", "source", "artifact_id", "given_by", "given_at", "earlier_givers"},
		"plan_tasks":        {"issue", "generation", "task", "plan_version", "block_text", "needs", "part_of", "parent_ref", "owner_role", "merges", "steps_by_default", "state", "stopped_reason", "running_kind", "position", "pass", "rounds", "conflict_rounds", "backward_moves", "cap_told", "branch", "join_conflicts", "hold_reason", "children_wait_start", "children_wait_task", "children_wait_reason", "step_wait", "step_wait_since", "start_reason", "step_wait_from", "start_report", "start_task", "start_moved_back", "children_wait_readmission", "start_readmission"},
		"plan_steps":        {"issue", "generation", "task", "position", "role", "type", "agent_key", "agent"},
		"production_checks": {"issue", "project", "tree", "repo", "pr_number", "merge_sha", "opened_at", "bound_at", "role", "looks", "look_open", "look_wake_at", "last_wake_kind", "last_wake_detail", "last_wake_at", "wake_at", "last", "closed_at", "outcome", "failed_looks", "look_id", "look_id_look", "look_id_opened_at", "opened_generation", "relook_seq", "generation", "task"},
		"defects": {"id", "issue", "generation", "kind", "text", "role", "head", "check_block", "result_id", "reported_at", "carried_by", "merged_at",
			"withdrawn_at", "withdraw_reason"},
		"close_reads":  {"issue", "generation", "read_at", "failure", "answer", "recorded_at"},
		"design_gates": {"issue", "step", "artifact_id", "latest_version", "approved_version", "approved_seq", "approved_at", "told_changes_version", "told_changes_reason", "told_changes_seq", "told_changes_at", "ever_opened", "basis_issue", "basis_artifact_id", "basis_version", "basis_approved_seq", "basis_approved_at", "basis_approver", "basis_serves", "basis_reason", "basis_session", "basis_registered_at", "basis_pending_ask", "kept_person_version", "kept_person_seq", "kept_person_at", "rests_on", "basis_moves", "latest_digest_version", "approval_current", "latest_digest", "latest_digest_seq", "latest_digest_at", "approved_digest", "digest_owed", "told_open", "basis_root_version", "carried"},
		"root_asks":    {"issue", "ask", "kind", "artifact", "open", "seq", "waiting_on", "waiting_on_seq", "closed_by", "closed_seq", "by_tree", "person_seq", "person_answer_seq", "declined", "declined_note", "declined_words"},
		"dispatch_issues": {"key", "project", "status", "blockers", "dispatch_seq", "parent", "labels", "rank",
			"status_seq", "parent_seq", "blockers_seq", "labels_seq", "rank_seq", "applied_seq"},
		"dispatch_issue_refills": {"project", "marked_at", "refilled_at"},
		"dispatch_claims":        {"key", "claimed_by", "claim_seq"},
		"slots":                  {"issue", "index", "admitted_at"},
		"processed_events":       {"source", "event_id", "processed_at"},
		"outbox":                 {"id", "kind", "issue", "payload", "attempts", "next_at", "last_error", "created_at", "lease_token", "lease_until", "write_mark", "held_by_pause", "state_seq", "state_at", "state_tx", "awaits_pod_since"},
		"intake_failures": {"id", "project", "consumer", "subject", "stream_seq", "stored_at", "headers", "payload", "event_source", "event_id",
			"first_failed_at", "updated_at", "deliveries", "ended_delivery", "last_error", "given_up_at", "give_up_reason", "notice_id",
			"replay_claimed_at", "closed_at", "closed_how", "closed_by", "discarded_at", "discarded_by", "discard_reason"},
		"cleared_pull_requests":      {"repo", "number", "issue", "head_updated_at", "cleared_at"},
		"branch_refusals":            {"issue", "generation", "row_id", "branch_write", "kind", "reason", "refused_at"},
		"pull_request_settled_heads": {"issue", "branch", "kind", "position", "head", "fence"},
	}
	inTx(t, st, func(tx pgx.Tx) {
		for table, expected := range want {
			rows, err := tx.Query(ctx, `select column_name from information_schema.columns where table_schema = 'public' and table_name = $1`, table)
			must(t, err)
			var got []string
			for rows.Next() {
				var name string
				must(t, rows.Scan(&name))
				got = append(got, name)
			}
			must(t, rows.Err())
			rows.Close()
			sort.Strings(got)
			sort.Strings(expected)
			if !reflect.DeepEqual(got, expected) {
				t.Fatalf("%s columns = %v, want %v", table, got, expected)
			}
		}
	})
}

// Migration 0019 moves the newest deciding review off the reviewer's phase row onto the pull
// request, so a database the daemon ran on before it keeps ordering the reviews it has seen, and
// the round's decision keeps what it decided without the id it no longer carries.
func TestReviewOrderMigrationCarriesTheReviewersMarkToThePullRequest(t *testing.T) {
	ctx := context.Background()
	st := emptyStore(t)
	all, err := migrations.All()
	must(t, err)
	for _, migration := range all {
		if migration.Version >= 19 {
			break
		}
		inTx(t, st, func(tx pgx.Tx) {
			must(t, func() error {
				if _, err := tx.Exec(ctx, migration.SQL); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "insert into schema_version (version) values ($1)", migration.Version)
				return err
			}())
		})
	}
	inTx(t, st, func(tx pgx.Tx) {
		for _, statement := range []string{
			`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
				values ('LEGION-208', 'LEGION-208', 'LEGION', 'the issue', 'reviewing', 1, 'needs_review', 'U', 0)`,
			`insert into pull_requests (issue, repo, number, branch, head_sha, head_updated_at, head_updated_at_source,
				verdict, failing, failing_statuses, fix_attempts, blocked_attempts, check_runs, generation, snapshot,
				reconciled, pushes, head_counted, planned_red, state)
				values ('LEGION-208', 'sjawhar/legion', 42, 'legion/LEGION-208', 'head', now(), 'webhook', '', '[]', '[]',
				0, 0, '[]', 0, '', false, '[]', '', false, 'open')`,
			`insert into phases (issue, role, claim, handoff_commit, rounds, verdict, last_handoff, decision, review_seen)
				values ('LEGION-208', 'reviewer', 'review-claim', '', 0, '', '',
				'{"state": "approved", "body": "ship it", "head": "head", "id": 12}', 12)`,
		} {
			_, err := tx.Exec(ctx, statement)
			must(t, err)
		}
	})

	_, err = st.Migrate(ctx)
	must(t, err)
	records := NewStore()
	inTx(t, st, func(tx pgx.Tx) {
		pr, err := records.PullRequest(ctx, tx, "LEGION-208")
		must(t, err)
		if pr == nil || pr.ReviewSeen.ID != 12 || !pr.ReviewSeen.SubmittedAt.IsZero() {
			t.Fatalf("pull request after 0019 = %+v, want the reviewer's mark 12 with no submission time", pr)
		}
		phases, err := records.Phases(ctx, tx, "LEGION-208")
		must(t, err)
		want := &ReviewDecision{State: "approved", Body: "ship it", Head: "head"}
		if len(phases) != 1 || !reflect.DeepEqual(phases[0].Decision, want) {
			t.Fatalf("reviewer phase after 0019 = %+v, want the decision %+v", phases, want)
		}
		var keepsID bool
		must(t, tx.QueryRow(ctx, `select decision ? 'id' from phases where issue = 'LEGION-208'`).Scan(&keepsID))
		if keepsID {
			t.Fatal("the stored decision still carries its review id")
		}
	})
}

// Migration 0024 records whose settlement a pull request's verdict is. A row recorded before it
// held its own head's settlement, since a new head cleared the verdict, so its checked head is its
// head: a settlement recorded before the upgrade keeps standing for the head it settled. Migration
// 0028 then keeps a checked head only where a verdict was recorded, since a checked head now means
// a settlement stands: a row 0024 gave its own head with nothing settled has none.
func TestCheckedHeadMigrationKeepsARecordedVerdictStandingForItsHead(t *testing.T) {
	ctx := context.Background()
	st := emptyStore(t)
	all, err := migrations.All()
	must(t, err)
	for _, migration := range all {
		if migration.Version >= 24 {
			break
		}
		inTx(t, st, func(tx pgx.Tx) {
			must(t, func() error {
				if _, err := tx.Exec(ctx, migration.SQL); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "insert into schema_version (version) values ($1)", migration.Version)
				return err
			}())
		})
	}
	inTx(t, st, func(tx pgx.Tx) {
		for _, statement := range []string{
			`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
				values ('LEGION-208', 'LEGION-208', 'LEGION', 'the issue', 'reviewing', 1, 'needs_review', 'U', 0)`,
			`insert into pull_requests (issue, repo, number, branch, head_sha, head_updated_at, head_updated_at_source,
				verdict, failing, failing_statuses, fix_attempts, blocked_attempts, check_runs, generation, snapshot,
				reconciled, pushes, head_counted, planned_red, state)
				values ('LEGION-208', 'sjawhar/legion', 42, 'legion/LEGION-208', 'head', now(), 'webhook', 'green', '[]', '[]',
				0, 0, '[{"name": "ci", "id": 7}]', 1, 'green-head', false, '[]', '', false, 'open')`,
			`insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
				values ('LEGION-209', 'LEGION-209', 'LEGION', 'unsettled', 'testing', 1, 'testing', 'U', 0)`,
			`insert into pull_requests (issue, repo, number, branch, head_sha, head_updated_at, head_updated_at_source,
				verdict, failing, failing_statuses, fix_attempts, blocked_attempts, check_runs, generation, snapshot,
				reconciled, pushes, head_counted, planned_red, state)
				values ('LEGION-209', 'sjawhar/legion', 43, 'legion/LEGION-209', 'fresh', now(), 'webhook', '', '[]', '[]',
				0, 0, '[]', 0, '', false, '[]', '', false, 'open')`,
		} {
			_, err := tx.Exec(ctx, statement)
			must(t, err)
		}
	})

	_, err = st.Migrate(ctx)
	must(t, err)
	inTx(t, st, func(tx pgx.Tx) {
		pr, err := NewStore().PullRequest(ctx, tx, "LEGION-208")
		must(t, err)
		if pr == nil || pr.CheckedHead != "head" || len(pr.CheckRuns) != 1 {
			t.Fatalf("pull request after 0028 = %+v, want checked head \"head\" with its settlement", pr)
		}
		unsettled, err := NewStore().PullRequest(ctx, tx, "LEGION-209")
		must(t, err)
		if unsettled == nil || unsettled.CheckedHead != "" {
			t.Fatalf("never-settled pull request after 0028 = %+v, want no checked head", unsettled)
		}
	})
}

// Migration 0035 ends phase-end suspension. A transition's suspend queued before it named the phase
// it ended ("leaves"); the field is gone, and the outbox decodes rows strictly, so each such row is
// deleted rather than left to fail on every attempt or, read without the field, stop a role its
// issue still needs. Every other supervise row stays queued and decodes: a close's suspend, a start
// and a tree close.
func TestResidentRolesMigrationDropsOnlyTheQueuedPhaseEndSuspends(t *testing.T) {
	ctx := context.Background()
	st := emptyStore(t)
	all, err := migrations.All()
	must(t, err)
	for _, migration := range all {
		if migration.Version >= 35 {
			break
		}
		inTx(t, st, func(tx pgx.Tx) {
			must(t, func() error {
				if _, err := tx.Exec(ctx, migration.SQL); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "insert into schema_version (version) values ($1)", migration.Version)
				return err
			}())
		})
	}
	queued := map[string]string{
		"phase-end suspend": `{"op": "suspend", "tree": "LEGION-208", "role": "planner", "generation": 1, "leaves": "planning", "reason": "LEGION-208 left planning"}`,
		"close suspend":     `{"op": "suspend", "tree": "LEGION-208", "role": "implementer", "generation": 1, "reason": "the tree of LEGION-208 lingers"}`,
		"start":             `{"op": "start", "tree": "LEGION-208", "role": "implementer", "generation": 1, "phase": "implementing", "task": "Continue Workflow."}`,
		"tree close":        `{"op": "tree_close", "tree": "LEGION-208", "role": "tester", "generation": 1, "linger": 1}`,
	}
	inTx(t, st, func(tx pgx.Tx) {
		for name, payload := range queued {
			_, err := tx.Exec(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error) values ('supervise', 'LEGION-208', $1, 1, now(), $2)`, payload, name)
			must(t, err)
		}
	})

	_, err = st.Migrate(ctx)
	must(t, err)
	inTx(t, st, func(tx pgx.Tx) {
		rows, err := NewStore().DueRows(ctx, tx, "LEGION", "", nil, time.Now().Add(time.Hour))
		must(t, err)
		kept := map[string]SuperviseRequest{}
		for _, row := range rows {
			payload, err := DecodeOutboxPayload(row)
			if err != nil {
				t.Fatalf("the %s row after 0035 does not decode: %v", row.LastError, err)
			}
			kept[row.LastError] = payload.(SuperviseRequest)
		}
		want := map[string]SuperviseRequest{
			"close suspend": {Op: "suspend", Tree: "LEGION-208", Role: claim.RoleImplementer, Generation: 1, Reason: "the tree of LEGION-208 lingers"},
			"start":         {Op: "start", Tree: "LEGION-208", Role: claim.RoleImplementer, Generation: 1, Phase: phase.Implementing, Task: "Continue Workflow."},
			"tree close":    {Op: "tree_close", Tree: "LEGION-208", Role: claim.RoleTester, Generation: 1, Linger: 1},
		}
		if !reflect.DeepEqual(kept, want) {
			t.Fatalf("supervise rows after 0035 = %+v, want %+v: the phase-end suspend deleted and every other row kept", kept, want)
		}
	})
}

// A queued supervise row that does not decode belongs to one role's run. Reading another role's run
// of the same issue — what the state route's report does for every candidate — skips it before
// decoding, so one bad row fails only its own role, never the state of the whole issue.
func TestRoleRunsSkipsAnotherRolesUndecodableRow(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	start := SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RolePlanner, Generation: 1, Phase: phase.Planning}
	inTx(t, st, func(tx pgx.Tx) {
		row, err := NewOutboxRow("LEGION-208", start, time.Now())
		must(t, err)
		must(t, records.Enqueue(ctx, tx, row))
		_, err = tx.Exec(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('supervise', 'LEGION-208', '{"op": "bogus", "tree": "LEGION-208", "role": "tester", "generation": 1}', 0, now(), '')`)
		must(t, err)
	})
	issue := Issue{Key: "LEGION-208", Tree: "LEGION-208", Generation: 1}
	planner := RunKey("legion-legion-legion-208-planner", issue, claim.RolePlanner)
	tester := RunKey("legion-legion-legion-208-tester", issue, claim.RoleTester)
	inTx(t, st, func(tx pgx.Tx) {
		runs, err := records.RoleRuns(ctx, tx, []RoleRunKey{planner})
		if err != nil {
			t.Fatalf("the planner's run beside the tester's undecodable row = %v, want it read", err)
		}
		if queued := runs[planner.Token()].Queued; len(queued) != 1 || queued[0].Request != start {
			t.Fatalf("the planner's queued rows = %+v, want its one start", queued)
		}
		if _, err := records.RoleRuns(ctx, tx, []RoleRunKey{tester}); err == nil {
			t.Fatal("the tester's run read its own undecodable row without an error")
		}
	})
}

// RoleClaims reads the claims of the tokens it is given and nothing else: RoleRuns' second
// statement without its first. The undecodable supervise row of the same issue is the witness
// that no row is read at all — RoleRuns fails that very role's run on it — and a token no claim
// stands under is absent from the answer, which is the nil claim RoleRuns reports for it. The
// task a claim holds comes with it, as it does through RoleRuns, and so do the update round
// the claim is in (RoleClaim.UpdateRound), the record of its agent's last step
// (RoleClaim.Step) and what its own session last reported it was doing (RoleClaim.ActivityAt,
// ActivityBackground, ActivityNextReminderAt), which a rule over a run reads to tell a worker
// whose round prompts it, whose agent is still moving, or whose own process will prompt it,
// from one nothing will prompt (workflow.SilentPhaseWorker).
func TestRoleClaimsReadsTheClaimsAloneOfTheTokensItIsGiven(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	tester := claim.Token("legion-legion-legion-208-tester")
	held := supervise.Claim{Token: tester, Project: "legion", Tree: "LEGION-208", Issue: "LEGION-208", Role: claim.RoleTester,
		Generation: 1, State: supervise.StateRetired, LastStartRow: 17, Session: "ses_tester", SessionFile: "/tmp/tester.jsonl",
		UpdateRound: supervise.PodRound("a-pod-uid")}
	task := supervise.Delivery{ID: "outbox:17", Task: "Test it.", Generation: 1, Phase: phase.Testing,
		QueuedAt: time.Now(), DeliveredAt: time.Now(), ConfirmedAt: time.Now()}
	if err := st.PutClaimAndDelivery(ctx, held, task); err != nil {
		t.Fatalf("record the tester's claim and the task it holds: %v", err)
	}
	// The step columns are written by this call alone (store's PutClaimStep), never by a write
	// of the whole claim, so the fixture writes them as the daemon does: a step seen at stepped
	// inside a turn that began before it.
	turnStarted := time.Date(2026, 11, 12, 7, 0, 0, 0, time.UTC)
	stepped := turnStarted.Add(30 * time.Minute)
	if known, err := st.PutClaimStep(ctx, tester, supervise.StepRecord{At: stepped, TurnStartedAt: turnStarted}); err != nil || !known {
		t.Fatalf("record the step of the tester's claim = %t, %v", known, err)
	}
	// The activity columns are written by their own call too (store's PutClaimActivity), and a
	// report dated ahead of the daemon's clock is bounded to it, so the fixture reports in the
	// past: a session that found background work running with its phase reminder armed.
	reported := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	reminder := reported.Add(10 * time.Minute)
	if known, err := st.PutClaimActivity(ctx, tester, held.Generation, claim.SessionActivity{At: reported,
		BackgroundWork: claim.BackgroundWork{Running: true, Kinds: []string{"async-job"}},
		Phase:          claim.PhaseActivity{NextReminderAt: &reminder},
	}); err != nil || !known {
		t.Fatalf("record the activity of the tester's claim = %t, %v", known, err)
	}
	inTx(t, st, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
			values ('supervise', 'LEGION-208', '{"op": "bogus", "tree": "LEGION-208", "role": "tester", "generation": 1}', 0, now(), '')`)
		must(t, err)
	})
	merger := claim.Token("legion-legion-legion-208-merger")
	inTx(t, st, func(tx pgx.Tx) {
		claims, err := records.RoleClaims(ctx, tx, []claim.Token{tester, merger})
		if err != nil {
			t.Fatalf("read the claims of the tester and of a role with none = %v, want the tester's own undecodable row never read", err)
		}
		read := claims[tester]
		if read == nil || read.State != supervise.StateRetired || read.Tree != "LEGION-208" || read.LastStartRow != 17 {
			t.Fatalf("the tester's claim = %+v, want the retired claim the fixture wrote, with the newest start run against it", read)
		}
		if read.Pending == nil || read.Pending.Generation != 1 || read.Pending.Phase != phase.Testing || read.Pending.ConfirmedAt.IsZero() {
			t.Fatalf("the task on the tester's claim = %+v, want the confirmed delivery the fixture wrote", read.Pending)
		}
		if read.UpdateRound != supervise.PodRound("a-pod-uid") {
			t.Fatalf("the round the tester's claim is in = %q, want the pod round the fixture wrote", read.UpdateRound)
		}
		if !read.Step.At.Equal(stepped) || !read.Step.TurnStartedAt.Equal(turnStarted) || !read.Step.LastStep().Equal(stepped) {
			t.Fatalf("the step record of the tester's claim = %+v, want the step at %s inside the turn begun at %s the fixture wrote",
				read.Step, stepped, turnStarted)
		}
		if !read.ActivityAt.Equal(reported) || !read.ActivityBackground || !read.ActivityNextReminderAt.Equal(reminder) {
			t.Fatalf("the activity of the tester's claim = %s, background %v, reminder %s, want the report of background work at %s with its reminder due at %s",
				read.ActivityAt, read.ActivityBackground, read.ActivityNextReminderAt, reported, reminder)
		}
		if _, found := claims[merger]; found {
			t.Fatalf("the answer holds %s, a role the store has no claim of", merger)
		}
	})
}

// A root keeps one relayed decision per Dispatch reference, the newest by its time: a later one
// replaces it (an approval after a changes request of the same spec), an older one arriving late
// does not. A read names them all, newest first and ties by reference, each with Dispatch's mark
// of it, the document reviewed and its version, and leaves them; the forget of what a delivered
// start named deletes exactly those, so a decision kept on a named reference since stays for the
// next start to name, with the document and the version it was kept with, none where it was kept
// with none.
func TestAParkedDecisionKeepsTheNewestPerRefAndIsForgottenOnlyWhereItWasNamed(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	t0 := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	spec, ask := "dispatch://LEGION-210/spec", "dispatch://LEGION-210/ask/a"
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-210")))
	})
	for _, decision := range []ParkedDecision{
		{Issue: "LEGION-210", Ref: ask, Decision: DecisionAskAnswered, Actor: "user:alice", At: t0},
		{Issue: "LEGION-210", Ref: spec, Decision: DecisionDesignChangesRequested, Actor: "user:alice", At: t0},
		{Issue: "LEGION-210", Ref: spec, Decision: DecisionDesignApproved, Actor: "user:alice", At: t0.Add(2 * time.Second), Seq: 12,
			Artifact: "artifact-210", Version: 3},
		{Issue: "LEGION-210", Ref: ask, Decision: DecisionAskResolved, Actor: "user:bob", At: t0.Add(time.Second)},
		{Issue: "LEGION-210", Ref: ask, Decision: DecisionAskAnswered, Actor: "user:carol", At: t0.Add(-time.Second)},
	} {
		inTx(t, st, func(tx pgx.Tx) {
			must(t, records.AddParkedDecision(ctx, tx, decision))
		})
	}
	var named []ParkedDecision
	inTx(t, st, func(tx pgx.Tx) {
		var err error
		named, err = records.ParkedDecisions(ctx, tx, "LEGION-210")
		must(t, err)
	})
	want := []ParkedDecision{
		{Issue: "LEGION-210", Ref: spec, Decision: DecisionDesignApproved, Actor: "user:alice", At: t0.Add(2 * time.Second), Seq: 12,
			Artifact: "artifact-210", Version: 3},
		{Issue: "LEGION-210", Ref: ask, Decision: DecisionAskResolved, Actor: "user:bob", At: t0.Add(time.Second)},
	}
	if len(named) != len(want) {
		t.Fatalf("read %#v, want %#v", named, want)
	}
	for i := range want {
		got := named[i]
		if got.Issue != want[i].Issue || got.Ref != want[i].Ref ||
			got.Decision != want[i].Decision || got.Actor != want[i].Actor ||
			!got.At.Equal(want[i].At) || got.Seq != want[i].Seq || got.Artifact != want[i].Artifact ||
			got.Version != want[i].Version {
			t.Fatalf("read[%d] = %#v, want %#v: each ref keeps its newest decision", i, got, want[i])
		}
	}
	inTx(t, st, func(tx pgx.Tx) {
		again, err := records.ParkedDecisions(ctx, tx, "LEGION-210")
		must(t, err)
		if len(again) != len(want) {
			t.Fatalf("a second read = %#v, want the rows still kept: only a delivery forgets them", again)
		}
	})
	// A person decides again on a reference the start named, before that start is delivered.
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.AddParkedDecision(ctx, tx, ParkedDecision{Issue: "LEGION-210", Ref: spec,
			Decision: DecisionDesignChangesRequested, Actor: "user:carol", At: t0.Add(time.Hour)}))
		must(t, records.ForgetKeptDecisions(ctx, tx, "LEGION-210", KeptDecisions{Decisions: []DecisionMark{
			{Ref: spec, At: t0.Add(2 * time.Second)}, {Ref: ask, At: t0.Add(time.Second)}}}, 0))
	})
	inTx(t, st, func(tx pgx.Tx) {
		left, err := records.ParkedDecisions(ctx, tx, "LEGION-210")
		must(t, err)
		if len(left) != 1 || left[0].Ref != spec || left[0].Decision != DecisionDesignChangesRequested || left[0].Actor != "user:carol" ||
			left[0].Artifact != "" || left[0].Version != 0 {
			t.Fatalf("after the forget %#v, want only the decision kept since it was named, with no document and no version, "+
				"as it was kept", left)
		}
	})
}

// A root keeps one approval below its spec's latest version for its next architect's start, the
// newest kept replacing an older one. The start reads it and leaves it; the forget of what the
// delivered start named deletes exactly that pair, and leaves a pair a later re-admission kept.
func TestAReadmittedApprovalIsKeptUntilTheStartThatNamedItIsDelivered(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issueFixture("LEGION-211")))
		approved, latest, err := records.ReadmittedApproval(ctx, tx, "LEGION-211")
		must(t, err)
		if approved != 0 || latest != 0 {
			t.Fatalf("a read with nothing kept = %d, %d, want zeros", approved, latest)
		}
		must(t, records.KeepReadmittedApproval(ctx, tx, "LEGION-211", KeptApproval{Step: DesignStepSpec, Approved: 2, Latest: 3}))
		must(t, records.KeepReadmittedApproval(ctx, tx, "LEGION-211", KeptApproval{Step: DesignStepSpec, Approved: 3, Latest: 4}))
	})
	inTx(t, st, func(tx pgx.Tx) {
		approved, latest, err := records.ReadmittedApproval(ctx, tx, "LEGION-211")
		must(t, err)
		if approved != 3 || latest != 4 {
			t.Fatalf("read = %d, %d, want the newest kept, 3 and 4", approved, latest)
		}
		again, _, err := records.ReadmittedApproval(ctx, tx, "LEGION-211")
		must(t, err)
		if again != 3 {
			t.Fatalf("a second read = %d, want 3: only a delivery forgets it", again)
		}
	})
	// A re-admission since the start named the pair kept a newer one, which the forget leaves.
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.KeepReadmittedApproval(ctx, tx, "LEGION-211", KeptApproval{Step: DesignStepSpec, Approved: 4, Latest: 5}))
		must(t, records.ForgetKeptDecisions(ctx, tx, "LEGION-211", KeptDecisions{KeptApproval: KeptApproval{Approved: 3, Latest: 4}}, 0))
		approved, latest, err := records.ReadmittedApproval(ctx, tx, "LEGION-211")
		must(t, err)
		if approved != 4 || latest != 5 {
			t.Fatalf("after the forget = %d, %d, want the pair kept since, 4 and 5", approved, latest)
		}
		must(t, records.ForgetKeptDecisions(ctx, tx, "LEGION-211", KeptDecisions{KeptApproval: KeptApproval{Approved: 4, Latest: 5}}, 0))
		if approved, _, err := records.ReadmittedApproval(ctx, tx, "LEGION-211"); err != nil || approved != 0 {
			t.Fatalf("after the forget of the pair it named = %d, %v, want zero", approved, err)
		}
	})
}

// The three reads keyed by a pull request's repository find the row whatever the case the name is
// spelled in: the row carries the spelling of the fact that opened the pull request, while a
// later fact — an event under GitHub's own spelling of the other name of a configured rename,
// say — names the same repository in another case. A name that is another repository still finds
// nothing.
func TestThePullRequestReadsFindTheRowInAnySpelling(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-303")
	issue.Repo, issue.GitHubRepo = "sjawhar/legion", "sjawhar/legion"
	pr := PullRequest{Issue: issue.Key, Repo: "sjawhar/legion", Number: 1243, Branch: "legion/LEGION-303",
		HeadSHA: "b1c2d3", HeadUpdatedAt: time.Date(2026, 9, 22, 14, 12, 13, 0, time.UTC),
		Generation: int64(issue.Generation), State: PullRequestOpen}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPullRequest(ctx, tx, pr))
	})
	for _, name := range []string{"sjawhar/legion", "SJAWHAR/Legion", "sjawhar/LEGION"} {
		inTx(t, st, func(tx pgx.Tx) {
			byNumber, err := records.PullRequestByNumber(ctx, tx, name, pr.Number)
			must(t, err)
			if byNumber == nil || byNumber.Issue != pr.Issue {
				t.Fatalf("PullRequestByNumber(%q, %d) = %#v, want the row of %s", name, pr.Number, byNumber, pr.Issue)
			}
			byBranch, err := records.PullRequestByBranch(ctx, tx, name, pr.Branch)
			must(t, err)
			if byBranch == nil || byBranch.Issue != pr.Issue {
				t.Fatalf("PullRequestByBranch(%q, %q) = %#v, want the row of %s", name, pr.Branch, byBranch, pr.Issue)
			}
			recorded, err := PullRequestRecorded(ctx, tx, name, pr.Number)
			must(t, err)
			if !recorded {
				t.Fatalf("PullRequestRecorded(%q, %d) = false, want the row of %s", name, pr.Number, pr.Issue)
			}
		})
	}
	inTx(t, st, func(tx pgx.Tx) {
		other := "cybermonklabs/legion"
		byNumber, err := records.PullRequestByNumber(ctx, tx, other, pr.Number)
		must(t, err)
		byBranch, err := records.PullRequestByBranch(ctx, tx, other, pr.Branch)
		must(t, err)
		recorded, err := PullRequestRecorded(ctx, tx, other, pr.Number)
		must(t, err)
		if byNumber != nil || byBranch != nil || recorded {
			t.Fatalf("the reads of %s = %#v, %#v, %v; want nothing: it is another repository", other, byNumber, byBranch, recorded)
		}
	})
}

// rowsText is each row query answers in tx, as text, in the query's order.
func rowsText(t *testing.T, tx pgx.Tx, query string, args ...any) []string {
	t.Helper()
	rows, err := tx.Query(context.Background(), query, args...)
	must(t, err)
	all, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(t, err)
	return all
}

// The merge snapshot is the record of the issue's merge: PutMergeSnapshot writes it (save a
// missing head, which FillMergeHead fills, and the missing fields of an incomplete one, which
// CompleteMergeSnapshot fills), and nothing else of the record moves it. It stands
// after each clear of a generation — the issue's own and its
// tree's — and after a whole new record of the issue, as a re-entry writes one. A snapshot of an
// older merge changes nothing, and a later one replaces it.
func TestEveryClearKeepsTheMergeSnapshot(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	mergedAt := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	issue := issueFixture("ACME-1")
	issue.Parent = nil
	merge := Merge{Number: 41, Head: strings.Repeat("a", 40), SHA: strings.Repeat("b", 40), Base: "main", Repo: issue.Repo, MergedAt: mergedAt}
	read := func() Issue {
		t.Helper()
		var got *Issue
		inTx(t, st, func(tx pgx.Tx) {
			var err error
			got, err = records.Issue(ctx, tx, issue.Key)
			must(t, err)
		})
		return *got
	}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		written, err := records.PutMergeSnapshot(ctx, tx, issue.Key, merge)
		if err != nil || !written {
			t.Fatalf("record the merge = %t, %v, want it written", written, err)
		}
	})
	if got := read(); got.Merge != merge {
		t.Fatalf("the issue after its merge holds %+v, want %+v", got.Merge, merge)
	}
	for _, write := range []struct {
		name  string
		write func(tx pgx.Tx) error
	}{
		{"ClearGeneration", func(tx pgx.Tx) error {
			_, err := records.ClearGeneration(ctx, tx, issue, forgetNothing)
			return err
		}},
		{"ClearTreeGeneration", func(tx pgx.Tx) error {
			_, err := records.ClearTreeGeneration(ctx, tx, issue.Tree, issue.Generation, forgetNothing)
			return err
		}},
		{"ClearChangeGeneration", func(tx pgx.Tx) error { return records.ClearChangeGeneration(ctx, tx, issue.Key, issue.Generation) }},
		{"a PutIssue of a whole new record", func(tx pgx.Tx) error {
			fresh := issueFixture(issue.Key)
			fresh.Parent, fresh.Generation, fresh.Phase, fresh.Status = nil, 9, "admitted", "todo"
			return records.PutIssue(ctx, tx, fresh)
		}},
		{"a PutMergeSnapshot of an older merge", func(tx pgx.Tx) error {
			older := Merge{Number: 40, Head: strings.Repeat("c", 40), SHA: strings.Repeat("d", 40), Base: "main", Repo: issue.Repo,
				MergedAt: mergedAt.Add(-time.Hour)}
			written, err := records.PutMergeSnapshot(ctx, tx, issue.Key, older)
			if err == nil && written {
				t.Errorf("a snapshot of an older merge was written over the newer one")
			}
			return err
		}},
		{"a PutMergeSnapshot of a merge whose time is unknown", func(tx pgx.Tx) error {
			unknown := Merge{Number: 39, SHA: strings.Repeat("e", 40)}
			written, err := records.PutMergeSnapshot(ctx, tx, issue.Key, unknown)
			if err == nil && written {
				t.Errorf("a snapshot of a merge whose time is unknown was written over a known one")
			}
			return err
		}},
	} {
		inTx(t, st, func(tx pgx.Tx) { must(t, write.write(tx)) })
		if got := read(); got.Merge != merge {
			t.Fatalf("the issue after %s holds %+v, want its snapshot %+v", write.name, got.Merge, merge)
		}
	}
	later := Merge{Number: 42, Head: strings.Repeat("f", 40), SHA: strings.Repeat("9", 40), Base: "main", Repo: issue.Repo, MergedAt: mergedAt.Add(time.Hour)}
	inTx(t, st, func(tx pgx.Tx) {
		written, err := records.PutMergeSnapshot(ctx, tx, issue.Key, later)
		if err != nil || !written {
			t.Fatalf("record a later merge = %t, %v, want it written", written, err)
		}
	})
	if got := read(); got.Merge != later {
		t.Fatalf("the issue after a later merge holds %+v, want %+v", got.Merge, later)
	}
}

// The current pull request's merge replaces a snapshot of another pull request whatever its time,
// because only the current generation's pull request has a merged row (PutMergeSnapshot's one
// case). The row is the issue's, the one its number names, on the issue's branch here, so the
// repository the merge names decides nothing: under a configured rename the fact spells the
// repository's new name while the row still holds the old one.
func TestTheCurrentPullRequestsMergeIsTakenUnderARenamedRepository(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	mergedAt := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	issue := issueFixture("ACME-1")
	issue.Parent = nil
	earlier := Merge{Number: 41, Head: strings.Repeat("a", 40), SHA: strings.Repeat("b", 40), Base: "main", Repo: issue.Repo, MergedAt: mergedAt}
	renamed := Merge{Number: 42, Head: strings.Repeat("c", 40), SHA: strings.Repeat("d", 40), Base: "main", Repo: "acme/renamed-widgets"}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		written, err := records.PutMergeSnapshot(ctx, tx, issue.Key, earlier)
		if err != nil || !written {
			t.Fatalf("record the earlier merge = %t, %v, want it written", written, err)
		}
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: issue.Key, Repo: issue.Repo, Number: 42, Branch: "legion/ACME-1",
			HeadSHA: renamed.Head, MergeSHA: renamed.SHA, Base: "main", State: PullRequestMerged}))
		written, err = records.PutMergeSnapshot(ctx, tx, issue.Key, renamed)
		if err != nil || !written {
			t.Fatalf("record the current pull request's merge under the renamed repository = %t, %v, want it written", written, err)
		}
	})
	var got *Issue
	inTx(t, st, func(tx pgx.Tx) {
		var err error
		got, err = records.Issue(ctx, tx, issue.Key)
		must(t, err)
	})
	if got.Merge.Number != 42 || got.Merge.SHA != renamed.SHA {
		t.Fatalf("the issue's snapshot = %+v, want #42 at %s", got.Merge, renamed.SHA)
	}
}

// FillMergeHead fills a missing head on the issue's merge snapshot alone: it sets merge_head where
// the snapshot names that pull request number and no head, leaves every other field of the
// snapshot as it stood and keeps the issue among the transaction's writes (IssuesWritten). Where
// the snapshot names another number, already names a head, or does not stand, it writes nothing,
// answers false and names no issue. An empty head or a number below 1 is refused before anything
// is written.
func TestFillMergeHeadGuardsTheMergeSnapshot(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	mergedAt := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	filledHead := strings.Repeat("a", 40)
	otherHead := strings.Repeat("b", 40)
	sha := strings.Repeat("c", 40)

	// ACME-1 holds a snapshot for #41 with no head; ACME-2 holds no snapshot at all.
	withSnapshot := issueFixture("ACME-1")
	withSnapshot.Parent = nil
	withoutSnapshot := issueFixture("ACME-2")
	withoutSnapshot.Parent = nil
	seed := Merge{Number: 41, SHA: sha, Base: "main", Repo: withSnapshot.Repo, MergedAt: mergedAt}
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, withSnapshot))
		must(t, records.PutIssue(ctx, tx, withoutSnapshot))
		written, err := records.PutMergeSnapshot(ctx, tx, withSnapshot.Key, seed)
		if err != nil || !written {
			t.Fatalf("seed the snapshot = %t, %v, want it written", written, err)
		}
	})

	// An empty head or a number below 1 is refused and writes nothing.
	for _, bad := range []struct {
		name   string
		number int
		head   string
	}{
		{"empty head", 41, ""},
		{"zero number", 0, filledHead},
		{"negative number", -1, filledHead},
	} {
		inTx(t, st, func(tx pgx.Tx) {
			kept := WithIssueWrites(ctx)
			written, err := records.FillMergeHead(kept, tx, withSnapshot.Key, bad.number, bad.head)
			if err == nil || written {
				t.Fatalf("FillMergeHead(%s) = %t, %v, want an error and nothing written", bad.name, written, err)
			}
			if got := IssuesWritten(kept); len(got) != 0 {
				t.Fatalf("FillMergeHead(%s) kept writes %v, want none", bad.name, got)
			}
		})
	}

	// An issue with no snapshot writes nothing and answers false.
	inTx(t, st, func(tx pgx.Tx) {
		kept := WithIssueWrites(ctx)
		written, err := records.FillMergeHead(kept, tx, withoutSnapshot.Key, 41, filledHead)
		if err != nil || written {
			t.Fatalf("FillMergeHead on an issue with no snapshot = %t, %v, want false, nil", written, err)
		}
		if got := IssuesWritten(kept); len(got) != 0 {
			t.Fatalf("FillMergeHead on an issue with no snapshot kept writes %v, want none", got)
		}
	})
	if got := readIssue(t, st, records, withoutSnapshot.Key).Merge; got != (Merge{}) {
		t.Fatalf("the issue with no snapshot holds %+v, want none", got)
	}

	// A snapshot naming another pull request writes nothing and answers false.
	inTx(t, st, func(tx pgx.Tx) {
		kept := WithIssueWrites(ctx)
		written, err := records.FillMergeHead(kept, tx, withSnapshot.Key, 42, filledHead)
		if err != nil || written {
			t.Fatalf("FillMergeHead for another number = %t, %v, want false, nil", written, err)
		}
		if got := IssuesWritten(kept); len(got) != 0 {
			t.Fatalf("FillMergeHead for another number kept writes %v, want none", got)
		}
	})
	if got := readIssue(t, st, records, withSnapshot.Key).Merge; got != seed {
		t.Fatalf("the snapshot after a fill for another number = %+v, want %+v", got, seed)
	}

	// Matching number with no head writes merge_head alone, answers true and notes the issue write.
	inTx(t, st, func(tx pgx.Tx) {
		kept := WithIssueWrites(ctx)
		written, err := records.FillMergeHead(kept, tx, withSnapshot.Key, 41, filledHead)
		if err != nil || !written {
			t.Fatalf("FillMergeHead for #41 = %t, %v, want true, nil", written, err)
		}
		if got := IssuesWritten(kept); len(got) != 1 || got[0] != withSnapshot.Key {
			t.Fatalf("FillMergeHead for #41 kept writes %v, want [%s]", got, withSnapshot.Key)
		}
	})
	want := seed
	want.Head = filledHead
	if got := readIssue(t, st, records, withSnapshot.Key).Merge; got != want {
		t.Fatalf("the snapshot after FillMergeHead = %+v, want %+v", got, want)
	}

	// A snapshot that already names a head keeps it, answers false and notes no issue write.
	inTx(t, st, func(tx pgx.Tx) {
		kept := WithIssueWrites(ctx)
		written, err := records.FillMergeHead(kept, tx, withSnapshot.Key, 41, otherHead)
		if err != nil || written {
			t.Fatalf("FillMergeHead over a standing head = %t, %v, want false, nil", written, err)
		}
		if got := IssuesWritten(kept); len(got) != 0 {
			t.Fatalf("FillMergeHead over a standing head kept writes %v, want none", got)
		}
	})
	if got := readIssue(t, st, records, withSnapshot.Key).Merge; got != want {
		t.Fatalf("the snapshot after a second FillMergeHead = %+v, want %+v", got, want)
	}
}

// CompleteMergeSnapshot fills the fields an incomplete merge snapshot lacks with one pull request's
// merge, and no other: into a snapshot that names no pull request it writes the whole merge, into
// one that names the merge's number it writes each field that names nothing and keeps each that
// names something, and it answers the snapshot as the record holds it after the write and whether
// it wrote, keeping the issue among the transaction's writes (IssuesWritten) where it did. Where
// every field the merge would fill is named already, where the snapshot names another pull
// request, and for an issue with no record, it writes nothing, answers the zero Merge and false and
// names no issue. A number below 1 is refused before anything is written. A write takes a standing
// never-merged confirmation, as PutMergeSnapshot does, and a call that writes nothing leaves it
// standing.
func TestCompleteMergeSnapshotFillsOnlyTheEmptyFields(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	mergedAt := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	head, sha, otherSHA := strings.Repeat("a", 40), strings.Repeat("c", 40), strings.Repeat("d", 40)

	// ACME-1 holds a snapshot for #41 with a merge commit, a base, a repository and a time and no
	// head; ACME-2 and ACME-3 hold no snapshot at all.
	partial, empty, confirmed := issueFixture("ACME-1"), issueFixture("ACME-2"), issueFixture("ACME-3")
	partial.Parent, empty.Parent, confirmed.Parent = nil, nil, nil
	seed := Merge{Number: 41, SHA: sha, Base: "main", Repo: partial.Repo, MergedAt: mergedAt}
	inTx(t, st, func(tx pgx.Tx) {
		for _, issue := range []Issue{partial, empty, confirmed} {
			must(t, records.PutIssue(ctx, tx, issue))
		}
		written, err := records.PutMergeSnapshot(ctx, tx, partial.Key, seed)
		if err != nil || !written {
			t.Fatalf("seed the snapshot = %t, %v, want it written", written, err)
		}
	})
	// complete runs CompleteMergeSnapshot of key with merge, and fails the test unless the snapshot
	// it answers is the one the record holds after a write, and the zero Merge where nothing was
	// written.
	complete := func(t *testing.T, key string, merge Merge) (bool, []string, error) {
		t.Helper()
		var written bool
		var kept []string
		var err error
		inTx(t, st, func(tx pgx.Tx) {
			writes := WithIssueWrites(ctx)
			var answered Merge
			answered, written, err = records.CompleteMergeSnapshot(writes, tx, key, merge)
			kept = IssuesWritten(writes)
			var want Merge
			if written {
				stored, readErr := records.Issue(ctx, tx, key)
				must(t, readErr)
				want = stored.Merge
			}
			if answered != want {
				t.Fatalf("CompleteMergeSnapshot of %s with %+v answered the snapshot %+v, want %+v: the stored snapshot on a write, the zero Merge on none",
					key, merge, answered, want)
			}
		})
		return written, kept, err
	}
	consume := func(t *testing.T, key string) bool {
		t.Helper()
		var taken bool
		inTx(t, st, func(tx pgx.Tx) {
			var err error
			taken, err = records.ConsumeNeverMergedConfirmation(ctx, tx, key)
			must(t, err)
		})
		return taken
	}

	// A number below 1 names no pull request: refused, and nothing is written.
	for _, number := range []int{0, -1} {
		written, kept, err := complete(t, partial.Key, Merge{Number: number, Head: head, SHA: otherSHA, Base: "main", Repo: partial.Repo, MergedAt: mergedAt})
		if err == nil || written || len(kept) != 0 {
			t.Fatalf("CompleteMergeSnapshot of #%d = %t, %v, kept writes %v, want an error, nothing written and no write kept", number, written, err, kept)
		}
	}
	if got := readIssue(t, st, records, partial.Key).Merge; got != seed {
		t.Fatalf("the snapshot after the refused numbers = %+v, want %+v", got, seed)
	}

	// An issue with no record writes nothing and answers false.
	if written, kept, err := complete(t, "ACME-999", Merge{Number: 41, Head: head}); err != nil || written || len(kept) != 0 {
		t.Fatalf("CompleteMergeSnapshot of an issue with no record = %t, %v, kept writes %v, want false, nil and none", written, err, kept)
	}

	// A snapshot of another pull request takes nothing of #42's merge.
	other := Merge{Number: 42, Head: head, SHA: otherSHA, Base: "main", Repo: partial.Repo, MergedAt: mergedAt.Add(time.Hour)}
	if written, kept, err := complete(t, partial.Key, other); err != nil || written || len(kept) != 0 {
		t.Fatalf("CompleteMergeSnapshot of another number = %t, %v, kept writes %v, want false, nil and none", written, err, kept)
	}
	if got := readIssue(t, st, records, partial.Key).Merge; got != seed {
		t.Fatalf("the snapshot after a merge of another number = %+v, want %+v", got, seed)
	}

	// The same pull request's merge fills the head alone: every other field it names differs from
	// the snapshot's, which keeps its own.
	same := Merge{Number: 41, Head: head, SHA: otherSHA, Base: "release/v7.1", Repo: "acme/renamed-widgets", MergedAt: mergedAt.Add(time.Hour)}
	if written, kept, err := complete(t, partial.Key, same); err != nil || !written || len(kept) != 1 || kept[0] != partial.Key {
		t.Fatalf("CompleteMergeSnapshot of #41 = %t, %v, kept writes %v, want true, nil and [%s]", written, err, kept, partial.Key)
	}
	want := seed
	want.Head = head
	if got := readIssue(t, st, records, partial.Key).Merge; got != want {
		t.Fatalf("the snapshot after its completion = %+v, want %+v: only the missing head is filled", got, want)
	}

	// A merge that would change nothing writes nothing.
	if written, kept, err := complete(t, partial.Key, same); err != nil || written || len(kept) != 0 {
		t.Fatalf("CompleteMergeSnapshot of a complete snapshot = %t, %v, kept writes %v, want false, nil and none", written, err, kept)
	}
	if got := readIssue(t, st, records, partial.Key).Merge; got != want {
		t.Fatalf("the snapshot after a completion that changed nothing = %+v, want %+v", got, want)
	}

	// A snapshot that names nothing takes the whole merge, its number included.
	whole := Merge{Number: 7, Head: head, SHA: otherSHA, Base: "main", Repo: empty.Repo, MergedAt: mergedAt}
	if written, kept, err := complete(t, empty.Key, whole); err != nil || !written || len(kept) != 1 || kept[0] != empty.Key {
		t.Fatalf("CompleteMergeSnapshot of an empty snapshot = %t, %v, kept writes %v, want true, nil and [%s]", written, err, kept, empty.Key)
	}
	if got := readIssue(t, st, records, empty.Key).Merge; got != whole {
		t.Fatalf("the empty snapshot after its completion = %+v, want %+v", got, whole)
	}

	// A completion that writes nothing leaves a standing confirmation that the work never merged,
	// and one that writes takes it.
	inTx(t, st, func(tx pgx.Tx) { must(t, records.ConfirmNeverMerged(ctx, tx, empty.Key)) })
	if written, _, err := complete(t, empty.Key, whole); err != nil || written {
		t.Fatalf("CompleteMergeSnapshot over the complete snapshot = %t, %v, want false, nil", written, err)
	}
	if !consume(t, empty.Key) {
		t.Fatalf("the confirmation after a completion that wrote nothing was taken, want it standing")
	}
	inTx(t, st, func(tx pgx.Tx) { must(t, records.ConfirmNeverMerged(ctx, tx, confirmed.Key)) })
	if written, _, err := complete(t, confirmed.Key, whole); err != nil || !written {
		t.Fatalf("CompleteMergeSnapshot of %s's empty snapshot = %t, %v, want true, nil", confirmed.Key, written, err)
	}
	if consume(t, confirmed.Key) {
		t.Fatalf("the confirmation after a completion that wrote stood, want it taken: a merge is positive evidence")
	}
}

// A path that deletes or replaces a merged pull request row saves the row's merge first, so the
// issue's evidence of its merge outlives the row. A closed issue holds a retained merged row and no
// snapshot, as an issue a release before the snapshot merged does. Each clear of a generation, on
// its own copy of that seed, and a write of a later pull request from the same branch, which
// replaces the row, leave the snapshot holding the row's number, repository, merge commit, base,
// final head and merged_at — or no time when the row holds a null merged_at, as a row written
// before the column existed does — and the issue derives ANSWERED. A cleared row that never
// merged saves no snapshot, and its kept clock derives PARTIAL.
func TestAClearKeepsTheMergeOfARowItDeletes(t *testing.T) {
	ctx := context.Background()
	records := NewStore()
	head, sha := strings.Repeat("a", 40), strings.Repeat("b", 40)
	at := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	mergedAt := time.Date(2026, 11, 24, 9, 0, 0, 0, time.UTC)
	seed := func(t *testing.T, state PullRequestState, rowMergedAt time.Time) *store.Store {
		t.Helper()
		st := migratedStore(t)
		inTx(t, st, func(tx pgx.Tx) {
			issue := issueFixture("ACME-1")
			issue.Project, issue.Tree, issue.Parent, issue.Phase, issue.Status, issue.Repo = "ACME", "ACME-1", nil, phase.Done, "done", "acme/widgets"
			must(t, records.PutIssue(ctx, tx, issue))
			must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-1", Repo: "acme/widgets", Number: 41, Branch: "legion/ACME-1", Base: "main",
				HeadSHA: head, HeadUpdatedAt: at, MergeSHA: sha, State: state, MergedAt: rowMergedAt}))
		})
		return st
	}
	read := func(t *testing.T, st *store.Store) (Merge, MergeHistoryClass) {
		t.Helper()
		var (
			merge Merge
			class MergeHistoryClass
		)
		inTx(t, st, func(tx pgx.Tx) {
			issue, err := records.Issue(ctx, tx, "ACME-1")
			must(t, err)
			history, err := records.MergeHistoryOf(ctx, tx, "ACME-1")
			must(t, err)
			merge, class = issue.Merge, history.Class
		})
		return merge, class
	}
	for _, tc := range []struct {
		name  string
		write func(tx pgx.Tx) error
	}{
		{"ClearGeneration", func(tx pgx.Tx) error {
			_, err := records.ClearGeneration(ctx, tx, issueFixture("ACME-1"), forgetNothing)
			return err
		}},
		{"ClearTreeGeneration", func(tx pgx.Tx) error {
			_, err := records.ClearTreeGeneration(ctx, tx, "ACME-1", issueFixture("ACME-1").Generation, forgetNothing)
			return err
		}},
		{"ClearChangeGeneration", func(tx pgx.Tx) error {
			return records.ClearChangeGeneration(ctx, tx, "ACME-1", issueFixture("ACME-1").Generation)
		}},
		{"a PutPullRequest of a later pull request from the branch", func(tx pgx.Tx) error {
			return records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-1", Repo: "acme/widgets", Number: 42, Branch: "legion/ACME-1", Base: "main",
				HeadSHA: strings.Repeat("c", 40), HeadUpdatedAt: at.Add(time.Hour), State: PullRequestOpen})
		}},
	} {
		for _, rowTime := range []struct {
			name string
			at   time.Time
		}{
			{"with merged_at", mergedAt},
			{"with null merged_at", time.Time{}},
		} {
			t.Run(tc.name+"/"+rowTime.name, func(t *testing.T) {
				st := seed(t, PullRequestMerged, rowTime.at)
				inTx(t, st, func(tx pgx.Tx) { must(t, tc.write(tx)) })
				merge, class := read(t, st)
				want := Merge{Number: 41, Head: head, SHA: sha, Base: "main", Repo: "acme/widgets", MergedAt: rowTime.at}
				if merge != want {
					t.Fatalf("the snapshot after %s (%s) = %+v, want the merge of the row it deleted, %+v", tc.name, rowTime.name, merge, want)
				}
				if class != MergeHistoryAnswered {
					t.Fatalf("the class after %s (%s) = %s, want %s", tc.name, rowTime.name, class, MergeHistoryAnswered)
				}
			})
		}
	}
	t.Run("a cleared row that did not merge", func(t *testing.T) {
		st := seed(t, PullRequestClosed, time.Time{})
		inTx(t, st, func(tx pgx.Tx) {
			_, err := records.ClearGeneration(ctx, tx, issueFixture("ACME-1"), forgetNothing)
			must(t, err)
		})
		merge, class := read(t, st)
		if merge.Merged() {
			t.Fatalf("the snapshot after the clear of a closed row = %+v, want none", merge)
		}
		if class != MergeHistoryPartial {
			t.Fatalf("the class after the clear of a closed row = %s, want %s: its kept clock", class, MergeHistoryPartial)
		}
	})
}

// A person's confirmation that an issue's work never merged stands for one take: the first consume
// takes it, and a second answers false. A write of the issue's whole record keeps it. Positive
// merge evidence takes it, a snapshot that stands and an older merge refused beside one alike, and
// so does each clear of a generation. After each of those a new confirmation is taken again, so a
// case that answered false read a flag the write took, not a flag that was never set. A
// confirmation of an issue the record holds no row of is refused.
func TestTheConfirmationIsUsedOnce(t *testing.T) {
	ctx := context.Background()
	st := migratedStore(t)
	records := NewStore()
	at := time.Date(2026, 11, 24, 8, 0, 0, 0, time.UTC)
	merge := Merge{Number: 41, Head: strings.Repeat("a", 40), SHA: strings.Repeat("b", 40), Base: "main", Repo: "acme/widgets", MergedAt: at}
	consume := func(t *testing.T, key string) bool {
		t.Helper()
		var taken bool
		inTx(t, st, func(tx pgx.Tx) {
			var err error
			taken, err = records.ConsumeNeverMergedConfirmation(ctx, tx, key)
			must(t, err)
		})
		return taken
	}
	confirm := func(t *testing.T, key string) {
		t.Helper()
		inTx(t, st, func(tx pgx.Tx) { must(t, records.ConfirmNeverMerged(ctx, tx, key)) })
	}
	for i, tc := range []struct {
		name string
		// seed runs before the confirmation, write after it.
		seed, write func(tx pgx.Tx, issue Issue) error
		kept        bool
	}{
		{name: "no write between", kept: true},
		{name: "a PutIssue of its whole record", kept: true, write: func(tx pgx.Tx, issue Issue) error {
			issue.Rank = "00099U"
			return records.PutIssue(ctx, tx, issue)
		}},
		{name: "a PutMergeSnapshot", write: func(tx pgx.Tx, issue Issue) error {
			_, err := records.PutMergeSnapshot(ctx, tx, issue.Key, merge)
			return err
		}},
		{name: "a PutMergeSnapshot of an older merge beside a snapshot that stands", seed: func(tx pgx.Tx, issue Issue) error {
			_, err := records.PutMergeSnapshot(ctx, tx, issue.Key, merge)
			return err
		}, write: func(tx pgx.Tx, issue Issue) error {
			older := merge
			older.Number, older.MergedAt = 40, at.Add(-time.Hour)
			_, err := records.PutMergeSnapshot(ctx, tx, issue.Key, older)
			return err
		}},
		{name: "ClearGeneration", write: func(tx pgx.Tx, issue Issue) error {
			_, err := records.ClearGeneration(ctx, tx, issue, forgetNothing)
			return err
		}},
		{name: "ClearTreeGeneration", write: func(tx pgx.Tx, issue Issue) error {
			_, err := records.ClearTreeGeneration(ctx, tx, issue.Tree, issue.Generation, forgetNothing)
			return err
		}},
		{name: "ClearChangeGeneration", write: func(tx pgx.Tx, issue Issue) error {
			return records.ClearChangeGeneration(ctx, tx, issue.Key, issue.Generation)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issue := issueFixture(fmt.Sprintf("ACME-%d", i+1))
			issue.Project, issue.Tree, issue.Parent, issue.Phase, issue.Status = "ACME", issue.Key, nil, phase.Done, "done"
			inTx(t, st, func(tx pgx.Tx) {
				must(t, records.PutIssue(ctx, tx, issue))
				if tc.seed != nil {
					must(t, tc.seed(tx, issue))
				}
			})
			confirm(t, issue.Key)
			if tc.write != nil {
				inTx(t, st, func(tx pgx.Tx) { must(t, tc.write(tx, issue)) })
			}
			if got := consume(t, issue.Key); got != tc.kept {
				t.Fatalf("the first consume after %s = %t, want %t", tc.name, got, tc.kept)
			}
			if consume(t, issue.Key) {
				t.Fatalf("a second consume after %s took a confirmation, want none: a confirmation stands for one take", tc.name)
			}
			confirm(t, issue.Key)
			if !consume(t, issue.Key) {
				t.Fatalf("a confirmation after %s was not taken, so the flag is never set", tc.name)
			}
		})
	}
	t.Run("an issue with no record", func(t *testing.T) {
		err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error { return records.ConfirmNeverMerged(ctx, tx, "ACME-999") })
		if err == nil {
			t.Fatal("the confirmation of an issue with no record = nil, want it refused")
		}
	})
}

// changeGenerationSeed records a tree root and its child, each with a merged pull request, an
// implementer's phases row with its handoff and rounds, an architect's phases row, a spec gate,
// and a holder's told row, and the root an architect's told row: what a next change of either
// meets.
func changeGenerationSeed(t *testing.T, tx pgx.Tx, root, child Issue, at time.Time) {
	t.Helper()
	ctx := context.Background()
	records := NewStore()
	for i, issue := range []Issue{root, child} {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: issue.Key, Repo: issue.Repo, Number: 40 + i, Branch: "legion/" + issue.Key,
			HeadSHA: "head-" + issue.Key, HeadUpdatedAt: at.Add(time.Duration(i) * time.Minute), State: PullRequestMerged}))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: claim.Token("implementer-" + issue.Key),
			HandoffCommit: "handoff-" + issue.Key, Pass: 2, Rounds: 3, Verdict: "pass", Summary: "the work"}))
		must(t, records.PutPhase(ctx, tx, PhaseRow{Issue: issue.Key, Role: claim.RoleArchitect, Claim: claim.Token("architect-" + issue.Key),
			Entry: 4, EntryTask: "Decompose the tree. Issue: " + issue.Key + ".", Rounds: 1}))
		must(t, records.PutGate(ctx, tx, DesignGate{Issue: issue.Key, Step: DesignStepSpec, ArtifactID: "doc-" + issue.Key,
			LatestVersion: 3, ApprovedVersion: new(3)}))
		must(t, records.RaiseTold(ctx, tx, issue.Key, AudienceHolder, "", raisedTo(map[DesignStep]int{DesignStepSpec: 3}), at))
	}
	must(t, records.RaiseTold(ctx, tx, root.Key, AudienceArchitect, "", raisedTo(map[DesignStep]int{DesignStepSpec: 3}), at))
}

// A next change of an issue clears the facts of the generation it leaves and keeps the gate:
// the merged pull request goes, with its clock kept in cleared_pull_requests, and the implementer's
// handoff and rounds go, while the design gate's rows and what the holders took of the gate stay,
// so the change asks no person for a new approval and owes nobody news. For a tree root, the tree's
// architect's phases row and its told row stay whole too: the architect runs on the tree's
// generation, which a next change leaves. A child's own architect runs on the child's generation,
// so its row is cleared as the implementer's is. No other issue's row is touched, and no
// publication of the gates is queued.
func TestAChangeGenerationKeepsTheGate(t *testing.T) {
	ctx := context.Background()
	records := NewStore()
	at := time.Date(2026, 11, 24, 9, 0, 0, 0, time.UTC)
	root := issueFixture("ACME-1")
	root.Parent = nil
	child := issueFixture("ACME-2")
	child.Tree = root.Key
	parent := root.Key
	child.Parent = &parent
	const kept = `select table_name || ' ' || row_text from (
			select 'phases' as table_name, issue, row(issue, role, claim, handoff_commit, pass, rounds, verdict, summary, entry, entry_task)::text as row_text from phases
			union all select 'design_gates', issue, row(issue, step, artifact_id, latest_version, approved_version)::text from design_gates
			union all select 'design_news_told', issue, row(issue, audience, versions)::text from design_news_told
			union all select 'pull_requests', issue, row(issue, repo, number, state)::text from pull_requests) facts
		where issue = $1 order by 1`
	for _, tc := range []struct {
		name    string
		cleared Issue
		other   Issue
		// cleared is what of the cleared issue's rows stands after its clear: the gate, the told rows,
		// and for a root the architect's row whole.
		architectKept bool
	}{
		{name: "a tree root", cleared: root, other: child, architectKept: true},
		{name: "a child", cleared: child, other: root},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := migratedStore(t)
			var beforeCleared, beforeOther []string
			inTx(t, st, func(tx pgx.Tx) {
				changeGenerationSeed(t, tx, root, child, at)
				beforeCleared, beforeOther = rowsText(t, tx, kept, tc.cleared.Key), rowsText(t, tx, kept, tc.other.Key)
				_, err := tx.Exec(ctx, "delete from outbox")
				must(t, err)
			})
			inTx(t, st, func(tx pgx.Tx) {
				must(t, records.ClearChangeGeneration(ctx, tx, tc.cleared.Key, tc.cleared.Generation))
			})
			inTx(t, st, func(tx pgx.Tx) {
				if got := rowsText(t, tx, kept, tc.other.Key); !reflect.DeepEqual(got, beforeOther) {
					t.Fatalf("%s's rows after %s's next change = %v, want them as they were: %v", tc.other.Key, tc.cleared.Key, got, beforeOther)
				}
				var want []string
				for _, row := range beforeCleared {
					switch {
					case strings.HasPrefix(row, "pull_requests "):
					case strings.HasPrefix(row, "phases ") && strings.Contains(row, ",implementer,"):
						want = append(want, "phases ("+tc.cleared.Key+`,implementer,implementer-`+tc.cleared.Key+`,"",2,0,"","",0,"")`)
					case strings.HasPrefix(row, "phases ") && strings.Contains(row, ",architect,") && !tc.architectKept:
						want = append(want, "phases ("+tc.cleared.Key+`,architect,architect-`+tc.cleared.Key+`,"",0,0,"","",4,"")`)
					default:
						want = append(want, row)
					}
				}
				if got := rowsText(t, tx, kept, tc.cleared.Key); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s's rows after its next change = %v, want %v: the pull request and the run's handoffs gone, the gate and the told rows kept", tc.cleared.Key, got, want)
				}
				if got := rowsText(t, tx, `select issue || ' ' || number::text || ' ' || head_updated_at::text from cleared_pull_requests order by number`); len(got) != 1 ||
					!strings.HasPrefix(got[0], tc.cleared.Key+" ") {
					t.Fatalf("the cleared pull requests after %s's next change = %v, want its merged pull request's clock alone", tc.cleared.Key, got)
				}
				if got := rowsText(t, tx, `select kind from outbox`); len(got) != 0 {
					t.Fatalf("the outbox after %s's next change = %v, want nothing queued: the gate stays, so Dispatch's set does too", tc.cleared.Key, got)
				}
			})
		})
	}
}

// A next change clears the step each phases row of the issue ran (ClearChangeGeneration), and a
// role keeps a row for each step it ran, the implementer one for its retro beside its step's, so
// the cleared rows of one role would share one key: the clear folds the rows of each role it
// clears first, keeping the row PhaseRowOf picks, the highest entry and of two on one entry the
// later step, and then clears its step and its report, as a new generation's clear does
// (TestANewGenerationFoldsTheRowsOfARole). A tree root's architect runs on the tree's generation,
// which the change leaves, so the clear keeps every row of it as it stands, each with its step
// and its report; a child's own architect runs on the child's generation, and its rows fold as
// the others do. A fold read over every row of the issue rather than over the rows the clear
// clears deletes the root architect's row of its earlier step, and fails the root's case; a clear
// with no fold fails both on the primary key of phases.
func TestANextChangeFoldsTheRowsOfEachRoleItClears(t *testing.T) {
	ctx := context.Background()
	records := NewStore()
	root := issueFixture("ACME-1")
	root.Parent = nil
	child := issueFixture("ACME-2")
	child.Tree = root.Key
	parent := root.Key
	child.Parent = &parent
	type kept struct {
		claim  claim.Token
		task   string
		place  int
		entry  int64
		report bool
	}
	folded := map[claim.Role][]kept{
		claim.RoleImplementer: {{"implementer", "", 0, 3, false}},
		claim.RoleReviewer:    {{"reviewer-4", "", 0, 2, false}},
	}
	for _, tc := range []struct {
		name      string
		cleared   Issue
		architect []kept
	}{
		{name: "a tree root", cleared: root, architect: []kept{{"architect-5", "t", 5, 4, true}, {"architect-6", "t", 6, 5, true}}},
		{name: "a child", cleared: child, architect: []kept{{"architect-6", "", 0, 5, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := migratedStore(t)
			inTx(t, st, func(tx pgx.Tx) {
				must(t, records.PutIssue(ctx, tx, root))
				must(t, records.PutIssue(ctx, tx, child))
				for _, row := range []PhaseRow{
					{Role: claim.RoleImplementer, Claim: "implementer", StepTask: "t", StepPlace: 1, HandoffRecord: "implement-1", Entry: 1},
					{Role: claim.RoleImplementer, Claim: "implementer", StepTask: "t", StepPlace: 0, HandoffCommit: "retro", Entry: 3},
					{Role: claim.RoleReviewer, Claim: "reviewer-2", StepTask: "t", StepPlace: 2, HandoffRecord: "review", Entry: 2},
					{Role: claim.RoleReviewer, Claim: "reviewer-4", StepTask: "t", StepPlace: 4, HandoffRecord: "review", Entry: 2},
					{Role: claim.RoleArchitect, Claim: "architect-5", StepTask: "t", StepPlace: 5, HandoffRecord: "owner-step", Entry: 4},
					{Role: claim.RoleArchitect, Claim: "architect-6", StepTask: "t", StepPlace: 6, HandoffRecord: "owner-step", Entry: 5},
				} {
					row.Issue = tc.cleared.Key
					must(t, records.PutPhase(ctx, tx, row))
				}
				must(t, records.ClearChangeGeneration(ctx, tx, tc.cleared.Key, tc.cleared.Generation))
			})
			inTx(t, st, func(tx pgx.Tx) {
				rows, err := records.Phases(ctx, tx, tc.cleared.Key)
				must(t, err)
				got := map[claim.Role][]kept{}
				for _, row := range rows {
					got[row.Role] = append(got[row.Role], kept{row.Claim, row.StepTask, row.StepPlace, row.Entry, row.Completed()})
				}
				want := map[claim.Role][]kept{claim.RoleArchitect: tc.architect}
				for role, rows := range folded {
					want[role] = rows
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("the rows of %s after its next change = %v, want %v: each cleared role folded to its row now, with no step and no report, and a root's architect's rows whole",
						tc.cleared.Key, got, want)
				}
			})
		})
	}
}

// Every clear deletes the pull requests of the issues it covers that are not open, and records each
// deleted row's clock in cleared_pull_requests the same way. ACME-2 holds only the clock of a
// cleared acme/widgets#42, and ACME-1 a closed row of acme/widgets#42: the issue's own clear, its
// tree's and its next change's of ACME-1 each leave one row of #42, which names ACME-1, keeps the
// later of the two clocks and takes the clear's own time. ACME-3 holds an open row of #43, which
// each clear of ACME-3 keeps, with no clock written. Each clear runs on its own copy of the seed.
//
// The test holds that the clears agree, not that they share one statement: an identical copy of
// the statement passes it too. Its red run declares ClearChangeGeneration with a body that deletes
// the issue's pull requests that are not open and records no clock, so the row the next change's
// clear leaves still names ACME-2. A next change's clear with a clock statement of its own, which
// keeps the existing row's issue on a conflict, fails the same way. A clear whose predicate lacks
// state <> 'open' deletes ACME-3's open row, and its case fails.
func TestEveryClearRecordsTheClockTheSameWay(t *testing.T) {
	ctx := context.Background()
	records := NewStore()
	const repo = "acme/widgets"
	seeded := time.Date(2026, 11, 26, 9, 0, 0, 0, time.UTC)
	// ACME-2's clock is the later of the two, so the row a clear of ACME-1 leaves keeps it. A clear
	// stamps the row it writes with its own transaction's moment (now()), which the case reads back
	// from that transaction, so no time of the test's own is written for it.
	clockOfA, clockOfB := seeded, seeded.Add(time.Hour)
	seed := func(t *testing.T, tx pgx.Tx) {
		for _, key := range []string{"ACME-1", "ACME-2", "ACME-3"} {
			issue := issueFixture(key)
			issue.Parent = nil
			must(t, records.PutIssue(ctx, tx, issue))
		}
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-1", Repo: repo, Number: 42, Branch: "legion/ACME-1",
			HeadSHA: "head-1", HeadUpdatedAt: clockOfA, State: PullRequestClosed}))
		must(t, records.PutPullRequest(ctx, tx, PullRequest{Issue: "ACME-3", Repo: repo, Number: 43, Branch: "legion/ACME-3",
			HeadSHA: "head-3", HeadUpdatedAt: clockOfA, State: PullRequestOpen}))
		_, err := tx.Exec(ctx, `insert into cleared_pull_requests (repo, number, issue, head_updated_at, cleared_at) values ($1, 42, 'ACME-2', $2, $3)`,
			repo, clockOfB, seeded)
		must(t, err)
	}
	clockText := func(repo string, number int, issue string, at, cleared time.Time) string {
		return fmt.Sprintf("%s#%d %s clock %s cleared %s", repo, number, issue, at.UTC().Format(time.RFC3339), cleared.UTC().Format(time.RFC3339))
	}
	clocks := func(t *testing.T, tx pgx.Tx) []string {
		rows, err := tx.Query(ctx, "select repo, number, issue, head_updated_at, cleared_at from cleared_pull_requests order by repo, number")
		must(t, err)
		defer rows.Close()
		var got []string
		for rows.Next() {
			var repo, issue string
			var number int
			var at, cleared time.Time
			must(t, rows.Scan(&repo, &number, &issue, &at, &cleared))
			got = append(got, clockText(repo, number, issue, at, cleared))
		}
		must(t, rows.Err())
		return got
	}
	for _, clear := range []struct {
		name  string
		clear func(tx pgx.Tx, issue string) error
	}{
		{"ClearGeneration", func(tx pgx.Tx, issue string) error {
			_, err := records.ClearGeneration(ctx, tx, issueFixture(issue), forgetNothing)
			return err
		}},
		// Each issue is its own tree's root, so its tree's clear covers it alone.
		{"ClearTreeGeneration", func(tx pgx.Tx, issue string) error {
			_, err := records.ClearTreeGeneration(ctx, tx, issue, issueFixture(issue).Generation, forgetNothing)
			return err
		}},
		{"ClearChangeGeneration", func(tx pgx.Tx, issue string) error {
			return records.ClearChangeGeneration(ctx, tx, issue, issueFixture(issue).Generation)
		}},
	} {
		for _, tc := range []struct {
			issue string
			// clocks is what cleared_pull_requests holds after the clear, as clockText writes each
			// row, given the moment of the clear's own transaction (clearedIn): a row the clear
			// wrote takes it, and a row it left keeps the time it was written with.
			clocks       func(clearedIn time.Time) []string
			pullRequests []string
		}{
			{issue: "ACME-1", clocks: func(clearedIn time.Time) []string {
				return []string{clockText(repo, 42, "ACME-1", clockOfB, clearedIn)}
			}, pullRequests: []string{"ACME-3 43 open"}},
			{issue: "ACME-3", clocks: func(time.Time) []string {
				return []string{clockText(repo, 42, "ACME-2", clockOfB, seeded)}
			}, pullRequests: []string{"ACME-1 42 closed", "ACME-3 43 open"}},
		} {
			t.Run(clear.name+" of "+tc.issue, func(t *testing.T) {
				st := migratedStore(t)
				inTx(t, st, func(tx pgx.Tx) { seed(t, tx) })
				var clearedIn time.Time
				inTx(t, st, func(tx pgx.Tx) {
					must(t, clear.clear(tx, tc.issue))
					// The clear stamps its row with now(), the transaction's own moment, so the
					// case reads that moment from the same transaction rather than naming one.
					must(t, tx.QueryRow(ctx, "select now()").Scan(&clearedIn))
				})
				want := tc.clocks(clearedIn)
				inTx(t, st, func(tx pgx.Tx) {
					if got := clocks(t, tx); !reflect.DeepEqual(got, want) {
						t.Errorf("the cleared pull requests after %s of %s = %v, want %v", clear.name, tc.issue, got, want)
					}
					if got := rowsText(t, tx, `select issue || ' ' || number::text || ' ' || state from pull_requests order by issue`); !reflect.DeepEqual(got, tc.pullRequests) {
						t.Errorf("the pull requests after %s of %s = %v, want %v: a clear deletes only what is not open", clear.name, tc.issue, got, tc.pullRequests)
					}
				})
			})
		}
	}
}
