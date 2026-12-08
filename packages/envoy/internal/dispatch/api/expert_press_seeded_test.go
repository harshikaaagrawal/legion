package api

import (
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

const (
	expertPressDatabaseEnv = "DISPATCH_EXPERT_PRESS_DATABASE_URL"
	expertPressScaleEnv    = "DISPATCH_EXPERT_PRESS_SCALE"
	expertPressResponses   = "DISPATCH_EXPERT_PRESS_RESPONSE_DIR"
	expertPressCloneDSN    = "postgres://legion_test@127.0.0.1:5433/dispatch_press_trace?sslmode=disable"
)

// TestExpertPressRoutesOnSeededCorpus writes to a fresh, private clone of the
// expert-press seed. It does not use the API suite's scratch database or migrate
// or reset anything. Run it once per clone, with PostgreSQL timings captured separately.
func TestExpertPressRoutesOnSeededCorpus(t *testing.T) {
	// Not parallel: concurrent tests can skew request and PostgreSQL timings by competing for CPU and I/O.
	dsn, optedIn := os.LookupEnv(expertPressDatabaseEnv)
	if !optedIn {
		t.Skipf("set %s to opt in on a disposable expert-press clone", expertPressDatabaseEnv)
	}
	scale := os.Getenv(expertPressScaleEnv)
	database := openExpertPressClone(t, dsn, scale)
	issues, asks, sessionID := expertPressSeedSubjects(t, database, scale)

	var responseDir string
	if root := os.Getenv(expertPressResponses); root != "" {
		var err error
		responseDir, err = os.MkdirTemp(root, "expert-press-")
		if err != nil {
			t.Fatalf("make raw response directory: %v", err)
		}
	}
	rig := newExpertPressRig(t, database, fmt.Sprintf(
		`[{"session_id":%q,"title":"seeded expert trace subject","capabilities":["aside","btw","steer"]}]`, sessionID))
	rig.responseDir = responseDir

	var writes []expertPressCase
	// Take both sets of reads before either set of writes can change an ask or its list.
	for i, label := range []string{"typical", "busy"} {
		issue, ask := issues[i], asks[i]
		t.Logf("subject=%s comment_issue=%s comment_rows=%d ask_issue=%s ask_id=%s ask_reply_rows=%d",
			label, issue.id, issue.rows, ask.issueKey, ask.id, ask.rows)
		reads, subjectWrites := expertPressCases(issue.id, ask.id, ask.option)
		for _, tc := range reads {
			tc.name = label + "-" + tc.name
			if !t.Run(tc.name, func(t *testing.T) {
				assertExpertPressRead(t, tc, rig.request(t, tc), issue, ask)
			}) {
				return
			}
		}
		for _, tc := range subjectWrites {
			tc.name = label + "-" + tc.name
			writes = append(writes, tc)
		}
	}
	for _, tc := range writes {
		t.Run(tc.name, func(t *testing.T) { rig.request(t, tc) })
	}
	t.Run(expertPressSendName, func(t *testing.T) { rig.send(t, sessionID) })
}

func openExpertPressClone(t *testing.T, dsn, scale string) *store.Store {
	t.Helper()
	// A literal match also refuses userinfo passwords, multiple hosts, query
	// overrides of the host or database, and any sslmode with TLS fallback.
	if dsn != expertPressCloneDSN {
		t.Fatalf("%s must be exactly %s", expertPressDatabaseEnv, expertPressCloneDSN)
	}
	if scale != "0.001" && scale != "1" {
		t.Fatalf("%s must be 0.001 or 1", expertPressScaleEnv)
	}
	// pgx merges PostgreSQL environment and service-file settings with the URL.
	if os.Getenv("PGSERVICE") != "" {
		t.Fatal("unset PGSERVICE before tracing the private expert-press clone")
	}
	config, err := store.ConnConfig(dsn)
	if err != nil {
		t.Fatalf("read expert-press connection configuration: %v", err)
	}
	if config.Host != "127.0.0.1" || config.Port != 5433 || config.Database != "dispatch_press_trace" ||
		config.User != "legion_test" || config.TLSConfig != nil || len(config.Fallbacks) != 0 || config.ValidateConnect != nil ||
		len(config.RuntimeParams) != 1 || config.RuntimeParams["jit"] != "off" {
		t.Fatal("effective PostgreSQL configuration must use the private clone without connection fallbacks or extra startup parameters")
	}

	ctx := t.Context()
	database, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open the expert-press clone: %v", err)
	}
	t.Cleanup(database.Pool.Close)
	var privateClone bool
	if err := database.Pool.QueryRow(ctx, `
		select coalesce(current_database() = 'dispatch_press_trace'
			and current_user = 'legion_test' and session_user = 'legion_test'
			and inet_server_addr() = '127.0.0.1'::inet and inet_server_port() = 5433
			and current_schemas(false) = array['public']::name[]
			and current_setting('transaction_read_only') = 'off' and not pg_is_in_recovery(), false)
	`).Scan(&privateClone); err != nil {
		t.Fatalf("read the connected database identity: %v", err)
	}
	if !privateClone {
		t.Fatal("connected database is not the expected writable loopback clone with the public schema")
	}
	versions, err := store.CheckVersions(ctx, dsn)
	if err != nil {
		t.Fatalf("check the clone's migration records: %v", err)
	}
	if !versions.OK() || len(versions.Pending) != 0 || len(versions.Backfills) != 0 {
		var report strings.Builder
		versions.Write(&report)
		t.Fatalf("the clone must already be migrated for this build:\n%s", report.String())
	}
	t.Logf("expert-press clone scale=%s schema_versions=%d", scale, versions.Recorded)
	return database
}

type expertPressSeedSubject struct {
	id, issueKey, option string
	rows                 int
}

func expertPressSeedSubjects(t *testing.T, database *store.Store, scale string) (issues, asks []expertPressSeedSubject, sessionID string) {
	t.Helper()
	ctx := t.Context()
	tx, err := database.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatalf("open read-only census and subject transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	checkExpertPressCensus(t, tx, scale)

	// The unpaged issue GET reads every row whose issue_key matches, including
	// ask-thread comments and replies. Restrict the subjects, not the counted rows.
	issues = rankExpertPressSubjects(t, tx, `
		select i.key as id, i.key as issue_key, '' as option_label, count(*) as n
		from comments c join issues i on i.key = c.issue_key
		join projects p on p.key = i.project_key
		where i.closed_at is null and p.visibility = 'public'
		group by i.key`)
	// Match the ask GET's replyChainQuery: start at ask_id, then follow reply_to.
	// UNION counts a row once for each thread it belongs to, even if reached twice.
	asks = rankExpertPressSubjects(t, tx, `
		with recursive eligible as (
			select a.id, a.issue_key, coalesce(a.options->0->>'label', '') as option_label
			from asks a join issues i on i.key = a.issue_key
			join projects p on p.key = i.project_key
			where a.state = 'open' and a.kind = 'question' and a.artifact_id is null
				and a.block_artifact_id is null and a.block_id is null
				and i.closed_at is null and p.visibility = 'public'
		), replies as (
			select c.ask_id, c.id from comments c join eligible a on a.id = c.ask_id
			union
			select r.ask_id, c.id from comments c join replies r on c.reply_to = r.id
		)
		select a.id::text, a.issue_key, a.option_label, count(*) as n
		from eligible a join replies r on r.ask_id = a.id
		group by a.id, a.issue_key, a.option_label`)

	var followers int
	if err := tx.QueryRow(ctx, `
		select session_id, count(*) from ask_followers where session_id like 'seed-session-%'
		group by session_id order by count(*) desc, session_id limit 1
	`).Scan(&sessionID, &followers); err != nil {
		t.Fatalf("select a seeded Send session: %v", err)
	}
	t.Logf("send_session=%s followed_asks=%d", sessionID, followers)
	return issues, asks, sessionID
}

func checkExpertPressCensus(t *testing.T, tx pgx.Tx, scale string) {
	t.Helper()
	// Exact totals from dispatch-seed's reportExpertPressCounts at the two
	// supported scales. Approximate graph and text-history projections are not gates.
	for _, table := range []struct {
		name          string
		reduced, full int
	}{
		{"issues", 16, 16_371},
		{"artifacts", 110, 110_090},
		{"asks", 12, 11_804},
		{"comments", 211, 210_709},
		{"messages", 35, 34_551},
		{"refs", 992, 991_424},
		{"block_refs", 1_303, 1_303_188},
		{"events", 1_671, 1_671_455},
		{"document_blocks", 4_460, 4_460_000},
		{"artifact_versions", 602, 602_385},
	} {
		want := table.full
		if scale == "0.001" {
			want = table.reduced
		}
		var got int
		if err := tx.QueryRow(t.Context(), "select count(*) from "+pgx.Identifier{"public", table.name}.Sanitize()).Scan(&got); err != nil {
			t.Fatalf("count seeded %s: %v", table.name, err)
		}
		if got != want {
			t.Fatalf("expert-press scale %s: %s has %d rows, want %d; use a fresh clone of the seed", scale, table.name, got, want)
		}
		t.Logf("seed_census %s=%d", table.name, got)
	}
	var profile bool
	if err := tx.QueryRow(t.Context(), `
		select exists (select from people where email = 'seed-reader@dispatch.invalid')
			and (select count(*) from projects where visibility = 'private' and key in ('SEED9', 'SEED10')) = 2
			and to_regclass('public.text_trees') is not null
			and to_regclass('public.message_deliveries') is not null
	`).Scan(&profile); err != nil {
		t.Fatalf("check expert-press profile and route tables: %v", err)
	}
	if !profile {
		t.Fatal("the expert-press reader, private projects or route tables are missing")
	}
}

func rankExpertPressSubjects(t *testing.T, tx pgx.Tx, subjects string) []expertPressSeedSubject {
	t.Helper()
	// Use the seed report's lower median and maximum, ordered by (rows, id).
	rows, err := tx.Query(t.Context(), `
		with subjects (id, issue_key, option_label, n) as (`+subjects+`), ranked as (
			select *, row_number() over (order by n, id) as pos, count(*) over () as total from subjects
		)
		select id, issue_key, option_label, n from ranked where pos in ((total + 1) / 2, total) order by pos`)
	if err != nil {
		t.Fatalf("rank expert-press subjects: %v", err)
	}
	selected, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (expertPressSeedSubject, error) {
		var subject expertPressSeedSubject
		err := row.Scan(&subject.id, &subject.issueKey, &subject.option, &subject.rows)
		return subject, err
	})
	if err != nil {
		t.Fatalf("read ranked expert-press subjects: %v", err)
	}
	if len(selected) != 2 {
		t.Fatalf("found %d distinct expert-press subjects, want a typical and a busy subject", len(selected))
	}
	return selected
}

func assertExpertPressRead(t *testing.T, tc expertPressCase, response *httptest.ResponseRecorder, issue, ask expertPressSeedSubject) {
	t.Helper()
	if tc.treePath == expertPressCommentsTree {
		comments := decodeExpertPressBody[[]struct {
			BodyTree *struct{} `json:"body_tree"`
		}](t, response)
		t.Logf("response_comment_rows=%d", len(comments))
		if len(comments) != issue.rows {
			t.Fatalf("response has %d comments, want %d", len(comments), issue.rows)
		}
		if comments[0].BodyTree == nil {
			t.Fatal("cookie comment response is missing the first comment's body_tree")
		}
		return
	}
	read := decodeExpertPressBody[struct {
		Ask struct {
			ID           string    `json:"id"`
			State        string    `json:"state"`
			QuestionTree *struct{} `json:"question_tree"`
		} `json:"ask"`
		Replies []struct{} `json:"replies"`
	}](t, response)
	t.Logf("response_ask_reply_rows=%d", len(read.Replies))
	if read.Ask.ID != ask.id || read.Ask.State != "open" || len(read.Replies) != ask.rows {
		t.Fatalf("response ask=%s state=%s replies=%d, want %s open %d", read.Ask.ID, read.Ask.State, len(read.Replies), ask.id, ask.rows)
	}
	if present := read.Ask.QuestionTree != nil; present == tc.bearer {
		t.Errorf("ask.question_tree present=%t, want %t", present, !tc.bearer)
	}
}
