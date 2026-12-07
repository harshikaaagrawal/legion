package deliveryrank

import (
	"context"
	"errors"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func TestMain(m *testing.M) { os.Exit(storetest.Main(m)) }

func TestLoad(t *testing.T) {
	db := storetest.Open(t)
	seed(t, db, `
		insert into projects (key, name, default_assignee, visibility, last_seq) values
		  ('CORE', 'Core', 'alice', 'public', 50), ('PUB', 'Public', 'alice', 'public', 60),
		  ('PRIV', 'Private', 'alice', 'private', 70);
		insert into issues (key, project_key, number, title, created_by, rank, priority, status, closed_at, last_seq) values
		  ('CORE-1', 'CORE', 1, 'prerequisite', '{"kind":"user","id":"alice"}', 'a', 3, 'todo', null, 11),
		  ('CORE-2', 'CORE', 2, 'middle', '{"kind":"user","id":"alice"}', 'b', 2, 'todo', null, 12),
		  ('CORE-3', 'CORE', 3, 'highest unfinished lender', '{"kind":"user","id":"alice"}', 'c', 1, 'todo', null, 13),
		  ('CORE-4', 'CORE', 4, 'done lender', '{"kind":"user","id":"alice"}', 'd', 0, 'done', now(), 14),
		  ('CORE-5', 'CORE', 5, 'beyond the done lender', '{"kind":"user","id":"alice"}', 'e', 0, 'todo', null, 15),
		  ('CORE-6', 'CORE', 6, 'public borrower', '{"kind":"user","id":"alice"}', 'f', 3, 'todo', null, 16),
		  ('CORE-7', 'CORE', 7, 'private borrower', '{"kind":"user","id":"alice"}', 'g', 3, 'todo', null, 17),
		  ('PUB-1', 'PUB', 1, 'public lender', '{"kind":"user","id":"alice"}', 'a', null, 'todo', null, 31),
		  ('PUB-2', 'PUB', 2, 'public priority source', '{"kind":"user","id":"alice"}', 'b', 1, 'todo', null, 32),
		  ('CORE-8', 'CORE', 8, 'inherits private priority', '{"kind":"user","id":"alice"}', 'h', null, 'todo', null, 18),
		  ('PRIV-1', 'PRIV', 1, 'private lender', '{"kind":"user","id":"alice"}', 'a', 0, 'todo', null, 41);
		update issues set parent_key = 'PUB-2' where key = 'PUB-1';
		update issues set parent_key = 'PRIV-1' where key = 'CORE-8';
		insert into issue_links (issue_key, kind, target_key) values
		  ('CORE-2', 'blocked_by', 'CORE-1'), ('CORE-3', 'blocked_by', 'CORE-2'),
		  ('CORE-4', 'blocked_by', 'CORE-3'), ('CORE-5', 'blocked_by', 'CORE-4'),
		  ('PUB-1', 'blocked_by', 'CORE-6'), ('PRIV-1', 'blocked_by', 'CORE-7');
	`)
	for _, tc := range []struct {
		name, key string
		visible   func(string, bool) bool
		band      Band
		readSet   ReadSet
		hidden    bool
	}{
		{"two unfinished links, stops at done", "CORE-1", nil, P1,
			ReadSet{map[string]int64{"CORE-1": 11, "CORE-2": 12, "CORE-3": 13}, map[string]int64{"CORE": 50}}, false},
		{"public lender and its priority source", "CORE-6", nil, P1,
			ReadSet{map[string]int64{"CORE-6": 16, "PUB-1": 31, "PUB-2": 32}, map[string]int64{"CORE": 50, "PUB": 60}}, false},
		{"hidden private lender still raises band", "CORE-7", func(project string, private bool) bool { return project == "CORE" || !private }, P0,
			ReadSet{map[string]int64{"CORE-7": 17}, map[string]int64{"CORE": 50}}, true},
		{"covered private lender is visible", "CORE-7", func(project string, private bool) bool { return project == "PRIV" && private }, P0,
			ReadSet{map[string]int64{"CORE-7": 17, "PRIV-1": 41}, map[string]int64{"CORE": 50, "PRIV": 70}}, false},
		{"hidden priority source still raises band", "CORE-8", nil, P0,
			ReadSet{map[string]int64{"CORE-8": 18}, map[string]int64{"CORE": 50}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			starting := []string{tc.key}
			loaded, err := Load(t.Context(), snapshot(t, db), "CORE", nil, starting, nil, tc.visible)
			if err != nil || loaded.Unread != nil {
				t.Fatalf("Load: unread = %+v, error = %v", loaded.Unread, err)
			}
			answer := BuildAnswer("CORE", nil, starting, nil, nil, loaded)
			if answer.Setting != PriorityFirst || len(answer.Bands) != 1 || answer.Bands[0].Band != tc.band {
				t.Fatalf("got setting %q and bands %v, want priority_first and %q", answer.Setting, answer.Bands, tc.band)
			}
			if !maps.Equal(answer.ReadSet.Issues, tc.readSet.Issues) || !maps.Equal(answer.ReadSet.Projects, tc.readSet.Projects) || answer.HiddenInputs != tc.hidden {
				t.Fatalf("read set = %+v, hidden = %v, want %+v, hidden = %v", answer.ReadSet, answer.HiddenInputs, tc.readSet, tc.hidden)
			}
		})
	}
	t.Run("wrong project and absent key", func(t *testing.T) {
		returned, starting := []string{"PUB-1", "CORE-1"}, []string{"CORE-999"}
		loaded, err := Load(t.Context(), snapshot(t, db), "CORE", returned, starting, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		answer := BuildAnswer("CORE", returned, starting, nil, nil, loaded)
		assertUnread(t, answer, RankInputMissing)
		if want := "one or more requested issues were not found in the requested project"; answer.Unread.Reason != want {
			t.Fatalf("unread reason = %q, want %q", answer.Unread.Reason, want)
		}
	})
	t.Run("waiter has no order against holder with an incomparable lender", func(t *testing.T) {
		seed(t, db, `insert into project_rank_orders (project_key, rank_order) values ('PRIV', 'board_rank_alone')
			on conflict (project_key) do update set rank_order = excluded.rank_order`)
		defer seed(t, db, `delete from project_rank_orders where project_key = 'PRIV'`)
		starting, holding := []string{"CORE-3"}, []string{"CORE-7"}
		loaded, err := Load(t.Context(), snapshot(t, db), "CORE", nil, starting, holding, nil)
		if err != nil || loaded.Unread != nil {
			t.Fatalf("Load: unread = %+v, error = %v", loaded.Unread, err)
		}
		waiter, holder := loaded.candidates["CORE-3"].Effective, loaded.candidates["CORE-7"].Effective
		if Above(waiter, holder) || Above(holder, waiter) {
			t.Fatalf("the waiter and holder must be incomparable: waiter %+v, holder %+v", waiter, holder)
		}
		answer := BuildAnswer("CORE", nil, starting, holding, starting, loaded)
		if answer.First != "CORE-3" || len(answer.Holders) != 1 || answer.Holders[0].Issue != "CORE-7" || answer.Holders[0].BelowFirst ||
			!answer.HiddenInputs || !maps.Equal(answer.ReadSet.Issues, map[string]int64{"CORE-3": 13, "CORE-7": 17}) ||
			!maps.Equal(answer.ReadSet.Projects, map[string]int64{"CORE": 50}) {
			t.Fatalf("want the waiter first and one incomparable holder not below it, with its private lender hidden: %+v", answer)
		}
	})
	t.Run("closure counts unique issues and refuses above limit", func(t *testing.T) {
		seed(t, db, `insert into issue_links (issue_key, kind, target_key) values ('CORE-3', 'blocked_by', 'CORE-1')`)
		holding := []string{"CORE-1"}
		tx := snapshot(t, db)
		atLimit, err := load(t.Context(), tx, "CORE", nil, nil, holding, nil, 2)
		if err != nil || atLimit.Unread != nil {
			t.Fatalf("two closure issues through three links: unread = %+v, error = %v", atLimit.Unread, err)
		}
		pastLimit, err := load(t.Context(), tx, "CORE", nil, nil, holding, nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		assertUnread(t, BuildAnswer("CORE", nil, nil, holding, nil, pastLimit), RankBound)
	})
	t.Run("setting comes from the snapshot", func(t *testing.T) {
		tx := snapshot(t, db)
		starting := []string{"CORE-7"}
		read := func(tx pgx.Tx, setting Setting, band Band) {
			t.Helper()
			loaded, err := Load(t.Context(), tx, "CORE", nil, starting, nil, nil)
			if err != nil || loaded.Unread != nil {
				t.Fatalf("Load: unread = %+v, error = %v", loaded.Unread, err)
			}
			answer := BuildAnswer("CORE", nil, starting, nil, nil, loaded)
			if loaded.Setting != setting || len(answer.Bands) != 1 || answer.Bands[0].Band != band {
				t.Fatalf("got setting %q and bands %v, want %q and %q", loaded.Setting, answer.Bands, setting, band)
			}
		}
		read(tx, PriorityFirst, P0)
		seed(t, db, `insert into project_rank_orders (project_key, rank_order) values ('CORE', 'board_rank_alone')
			on conflict (project_key) do update set rank_order = excluded.rank_order`)
		read(tx, PriorityFirst, P0)
		read(snapshot(t, db), BoardRankAlone, All)
	})
}

func TestLoadLongDependencyPathsAndCycles(t *testing.T) {
	db := storetest.Open(t)
	seed(t, db, `insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice')`)
	seed(t, db, `
		insert into issues (key, project_key, number, title, created_by, rank)
		select 'CORE-' || n, 'CORE', n, 'Chain ' || n, '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int + 2) n
	`, refs.IssueDepthCap)
	seed(t, db, `
		insert into issue_links (issue_key, kind, target_key)
		select 'CORE-' || (n + 1), 'blocked_by', 'CORE-' || n
		from generate_series(1, $1::int + 1) n
	`, refs.IssueDepthCap)
	for _, tc := range []struct {
		name, key string
		issues    int
		extraLink string
	}{
		{"32 links", "CORE-2", refs.IssueDepthCap + 1, ""},
		{"33 links", "CORE-1", refs.IssueDepthCap + 2, ""},
		{"33 links with a shortcut", "CORE-1", refs.IssueDepthCap + 2,
			`insert into issue_links (issue_key, kind, target_key) values ('CORE-3', 'blocked_by', 'CORE-1')`},
		{"cycle", "CORE-1", 0,
			`insert into issue_links (issue_key, kind, target_key) values ('CORE-1', 'blocked_by', 'CORE-2')`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.extraLink != "" {
				seed(t, db, tc.extraLink)
			}
			starting := []string{tc.key}
			loaded, err := Load(t.Context(), snapshot(t, db), "CORE", nil, starting, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			answer := BuildAnswer("CORE", nil, starting, nil, nil, loaded)
			if tc.issues == 0 {
				assertUnread(t, answer, RankBound)
				if strings.Contains(answer.Unread.Reason, "CORE-") {
					t.Fatalf("the cycle refusal names an input: %q", answer.Unread.Reason)
				}
			} else if answer.Unread != nil || len(answer.ReadSet.Issues) != tc.issues {
				t.Fatalf("unread = %+v, issue count = %d, want a decision with %d issues", answer.Unread, len(answer.ReadSet.Issues), tc.issues)
			}
		})
	}
}

func TestLoadDependencyChainBeyondClosureLimit(t *testing.T) {
	db := storetest.Open(t)
	seed(t, db, `insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice')`)
	seed(t, db, `
		insert into issues (key, project_key, number, title, created_by, rank)
		select 'CORE-' || n, 'CORE', n, 'Chain ' || n, '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int) n
	`, maxClosure+2)
	seed(t, db, `
		insert into issue_links (issue_key, kind, target_key)
		select 'CORE-' || (n + 1), 'blocked_by', 'CORE-' || n
		from generate_series(1, $1::int) n
	`, maxClosure+1)

	starting := []string{"CORE-1"}
	loaded, err := Load(t.Context(), snapshot(t, db), "CORE", nil, starting, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer := BuildAnswer("CORE", nil, starting, nil, nil, loaded)
	assertUnread(t, answer, RankBound)
	if got := answer.Unread.Reason; got != "the dependency closure exceeds the delivery rank issue limit" {
		t.Fatalf("closure refusal reason = %q, want the issue limit reason", got)
	}
}

func TestLoadCandidateLimit(t *testing.T) {
	t.Run("combined count is checked before the database read", func(t *testing.T) {
		loaded, err := Load(t.Context(), nil, "CORE", make([]string, MaxCandidates), nil, []string{"CORE-1"}, nil)
		if !errors.Is(err, ErrTooManyCandidates) || loaded.Unread != nil {
			t.Fatalf("Load: unread = %+v, error = %v, want caller error", loaded.Unread, err)
		}
	})
}

func assertUnread(t *testing.T, answer Answer, code string) {
	t.Helper()
	if answer.Unread == nil || answer.Unread.Code != code || answer.Unread.Reason == "" ||
		answer.Setting != "" || answer.Bands != nil || answer.First != "" || answer.Holders != nil || answer.ReadSet.Issues != nil || answer.ReadSet.Projects != nil || answer.HiddenInputs {
		t.Fatalf("answer = %+v, unread = %+v, want only unread %q", answer, answer.Unread, code)
	}
}

func seed(t *testing.T, db *store.Store, statement string, args ...any) {
	t.Helper()
	if _, err := db.Pool.Exec(t.Context(), statement, args...); err != nil {
		t.Fatalf("seed rank fixture: %v", err)
	}
}

func snapshot(t *testing.T, db *store.Store) pgx.Tx {
	t.Helper()
	tx, err := db.Pool.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })
	return tx
}
