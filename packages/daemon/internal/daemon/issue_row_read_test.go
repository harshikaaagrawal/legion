package daemon

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// The tests of this file read one issue through the daemon's own Dispatch client, over HTTP, from
// a Dispatch that serves the issue's row and holds every read of its detail, as the detail of an
// issue with thousands of document versions can take longer than the client's bound. Every other
// call they make is answered by the fakes of the boot catch-up's and the outbox's own tests. The
// one-issue read is the embedded client's own method, and no line of this file names it, so the
// file builds at every commit whatever that method is called, and a commit whose daemon reads the
// detail fails these tests on the detail read.

// rowOnlyServer is rowOnlyDispatch: the daemon's own Dispatch client of it, and what it was asked
// of one issue, the reads of the issue's row it answered and the reads of its detail it held.
type rowOnlyServer struct {
	client        dispatch.Client
	rows, details atomic.Int64
}

// rowOnlyDispatch is a Dispatch that answers GET /api/v2/issues/{key}?exclude=artifacts, the read
// of one issue's row, with 200 and rows[key]. It counts every other read of one issue (GET
// /api/v2/issues/{key} with any other query, and GET /api/v1/issues/{key}) as a read of the
// issue's detail and holds it until the request's context ends. It answers anything else with
// 500 and fails the test.
func rowOnlyDispatch(t *testing.T, rows map[string]string) *rowOnlyServer {
	t.Helper()
	reads := &rowOnlyServer{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, row := oneIssueRead(r)
		switch body, held := rows[key]; {
		case row && held:
			reads.rows.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		case key != "" && !row:
			reads.details.Add(1)
			<-r.Context().Done()
		default:
			t.Errorf("Dispatch was asked %s %s, which this stand-in does not serve", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)
	// The client sends on the server's own transport, whose connections no other test's server
	// closes as it closes http.DefaultTransport's.
	reads.client = dispatch.New(server.URL, dispatch.BearerTransport("dispatch-test-token", server.Client().Transport))
	return reads
}

// oneIssueRead is the issue r reads alone, "" for a request that reads no one issue, and whether
// the read is of the issue's row: GET /api/v2/issues/{key} whose query is exactly
// exclude=artifacts.
func oneIssueRead(r *http.Request) (string, bool) {
	if r.Method != http.MethodGet {
		return "", false
	}
	for _, route := range []string{"/api/v2/issues/", "/api/v1/issues/"} {
		if key, ok := strings.CutPrefix(r.URL.Path, route); ok && key != "" && !strings.Contains(key, "/") {
			return key, route == "/api/v2/issues/" && r.URL.RawQuery == "exclude=artifacts"
		}
	}
	return "", false
}

// catchUpOverHTTP uses the daemon's HTTP client for the root and a fake for approvals, events
// and the delivery rank decision.
type catchUpOverHTTP struct {
	dispatch.Client
	fake *awaitingDispatch
}

func (d *catchUpOverHTTP) Approval(ctx context.Context, artifactID string) (dispatch.Approval, error) {
	return d.fake.Approval(ctx, artifactID)
}

func (d *catchUpOverHTTP) EventsAfter(ctx context.Context, key string, after int64) ([]json.RawMessage, error) {
	return d.fake.EventsAfter(ctx, key, after)
}

func (d *catchUpOverHTTP) DeliveryRank(_ context.Context, project string, returned, starting, holding, waiting []string) (dispatch.DeliveryRankAnswer, error) {
	return dispatch.DeliveryRankAnswer{Decision: fixtureRank(project, returned, starting, holding, waiting, nil)}, nil
}

// The boot's catch-up of a root reads the root's latest sequence from the root's row alone, so a
// root whose detail Dispatch cannot answer inside the catch-up's bound is caught up all the same:
// the question its architect opened while the daemon was down is mirrored and declared, and the
// cursor moves to the sequence the row shows. A catch-up that read the detail would wait out the
// bound on that read, and the boot's probe would fail on it at every attempt.
func TestTheBootCatchUpReadsARootsRowWhenItsDetailCannotBeRead(t *testing.T) {
	t.Parallel()
	reads := rowOnlyDispatch(t, map[string]string{
		"CAPTURE-100": `{"key":"CAPTURE-100","project":"CAPTURE","title":"root","status":"in_progress","rank":"A","labels":["legion"],"last_seq":9}`,
	})
	fake := &awaitingDispatch{events: []json.RawMessage{askOpened(9, "ask-q")}}
	pool, w := catchUpRig(t, &catchUpOverHTTP{Client: reads.client, fake: fake}, 0)
	w.catchUpRootTimeout = 2 * time.Second
	seedCatchUp(t, pool, func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error {
		if err := records.PutIssue(ctx, tx, captureRoot(phase.Admitted, nil)); err != nil {
			return err
		}
		if err := records.StartHandout(ctx, tx, "CAPTURE-100"); err != nil {
			return err
		}
		if err := records.PutSlot(ctx, tx, record.Slot{Issue: "CAPTURE-100", Index: 0, AdmittedAt: justAdmitted()}); err != nil {
			return err
		}
		if err := openTreeTx(ctx, tx, "CAPTURE", "CAPTURE-100"); err != nil {
			return err
		}
		return seedCaptureArchitect(ctx, tx, true)
	})

	if err := bootCatchUp(t, w); err != nil {
		t.Fatalf("catch up a root whose detail cannot be read = %v, want it caught up from its row", err)
	}
	seedCatchUp(t, pool, func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error {
		got, err := records.Issue(ctx, tx, "CAPTURE-100")
		if err != nil {
			return err
		}
		ask, err := records.RootAsk(ctx, tx, "CAPTURE-100", "ask-q")
		if err != nil {
			return err
		}
		if got.DeclaredSeq != 9 || ask == nil || !ask.WithHuman() || !ask.ByTree {
			t.Fatalf("root after the catch-up = %#v with ask %#v, want the question mirrored with the person and declared at 9", got, ask)
		}
		cursor, set, err := records.CaughtUpSeq(ctx, tx, "CAPTURE-100")
		if err != nil || !set || cursor != 9 {
			t.Fatalf("catch-up cursor = %d (set %t, %v), want 9", cursor, set, err)
		}
		return nil
	})
	if rows, details := reads.rows.Load(), reads.details.Load(); rows != 1 || details != 0 {
		t.Fatalf("Dispatch was asked %d reads of the root's row and %d of its detail, want one of its row and none of its detail", rows, details)
	}
}

// statusWriteCalls is the part of the outbox's fake that a status write calls besides its reads
// of the issue: the write, and the post of its reason with the read that finds it already posted.
type statusWriteCalls interface {
	SetStatusAt(ctx context.Context, issue dispatch.Issue, status string) (dispatch.Issue, error)
	PostMessage(ctx context.Context, key, body string) error
	MessageBodiesSince(ctx context.Context, key string, since time.Time) ([]string, error)
}

// statusOverHTTP is the Dispatch an outbox status write reads and writes: the daemon's own client
// for each read of the issue, and the outbox's fake for everything else the write calls.
type statusOverHTTP struct {
	dispatch.Client
	fake statusWriteCalls
}

func (d *statusOverHTTP) SetStatusAt(ctx context.Context, issue dispatch.Issue, status string) (dispatch.Issue, error) {
	return d.fake.SetStatusAt(ctx, issue, status)
}

func (d *statusOverHTTP) SetStatusMarked(ctx context.Context, issue dispatch.Issue, status, _ string, _ int) (dispatch.Issue, error) {
	return d.SetStatusAt(ctx, issue, status)
}

func (d *statusOverHTTP) PostMessage(ctx context.Context, key, body string) error {
	return d.fake.PostMessage(ctx, key, body)
}

func (d *statusOverHTTP) MessageBodiesSince(ctx context.Context, key string, since time.Time) ([]string, error) {
	return d.fake.MessageBodiesSince(ctx, key, since)
}

// An outbox status write reads its issue from the issue's row alone, before its write, after the
// post of its reason, and after Dispatch refuses the write as changed, so the write lands on an
// issue whose detail Dispatch cannot answer inside the write's deadline. A write that read the
// detail would wait out that deadline on its first read and return its error, at every attempt.
func TestAStatusWriteReadsTheIssuesRowWhenItsDetailCannotBeRead(t *testing.T) {
	t.Parallel()
	const row = `{"key":"LEGION-208","project":"LEGION","title":"LEGION-208","status":"todo","rank":"A","labels":["legion"],"last_seq":4}`
	for _, tc := range []struct {
		name   string
		reason string
		// refusedOnce has Dispatch refuse the first write as changed (409 ISSUE_CHANGED).
		refusedOnce bool
		// rowReads is how many reads of the issue's row the write makes.
		rowReads int64
	}{
		{name: "a status write", rowReads: 1},
		{name: "a status write with a reason, whose first write Dispatch refuses as changed", reason: "The planner started.",
			refusedOnce: true, rowReads: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := rowOnlyDispatch(t, map[string]string{"LEGION-208": row})
			written := &outboxDispatch{}
			var fake statusWriteCalls = written
			refusing := &refusedOnceDispatch{}
			// The write reads its row's lease under its issue's lock before it reads Dispatch, so
			// the row is enqueued and leased as the lane leases it; after a refusal the write asks
			// whether it is still wanted, which reads the issue's record: an issue the daemon keeps
			// none of is judged by the read alone.
			runner := &outbox{log: quietLogger(), pool: isolatedOutboxPool(t), records: record.NewStore()}
			if tc.refusedOnce {
				written, fake = &refusing.outboxDispatch, refusing
			}
			runner.dispatch = &statusOverHTTP{Client: reads.client, fake: fake}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			statusRow := leasedOutboxRow(t, runner.pool, runner.records, mustOutboxRow(t, "LEGION-208", record.OrdinaryStatusWrite("in_progress", "todo", tc.reason), time.Now()))
			if err := runner.execute(ctx, statusRow); err != nil {
				t.Fatalf("execute the status write on an issue whose detail cannot be read = %v, want it written", err)
			}
			if !slices.Equal(written.statuses, []string{"in_progress"}) {
				t.Fatalf("status writes = %v, want one in_progress write", written.statuses)
			}
			if tc.refusedOnce && refusing.refusals != 1 {
				t.Fatalf("Dispatch refused %d writes as changed, want the one this row is about", refusing.refusals)
			}
			if tc.reason != "" && (len(written.messages) != 1 || !strings.HasPrefix(written.messages[0], tc.reason)) {
				t.Fatalf("messages posted = %q, want the write's reason posted once", written.messages)
			}
			if rows, details := reads.rows.Load(), reads.details.Load(); rows != tc.rowReads || details != 0 {
				t.Fatalf("Dispatch was asked %d reads of the issue's row and %d of its detail, want %d of its row and none of its detail", rows, details, tc.rowReads)
			}
		})
	}
}
