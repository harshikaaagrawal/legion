package daemon

//ci:builds packages/envoy ./cmd/dispatch startScratchDispatchOn starts the dispatch command testbuild.EnvoyBinary builds, which runs go build ./cmd/dispatch in packages/envoy (`packages/daemon/internal/testbuild/testbuild.go#buildEnvoy`)

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/testpg/testdb"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

func TestOutboxMessageCrashRecoveryPostsOnceAgainstScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := createScratchDispatchIssue(t, baseURL)
	now := time.Now().UTC()
	enqueueOutbox(t, pool, records, mustOutboxRow(t, issue, record.MessagePost{Body: "The durable message."}, now))

	first := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: crashAfterPostStore{Store: records}, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now },
	}
	if err := first.RunOnce(context.Background()); err != nil {
		t.Fatalf("first delivery = %v; a failed finish leaves the row leased and is not the tick's error", err)
	}
	if remaining := outboxRows(t, pool); remaining != 1 {
		t.Fatalf("outbox rows after crash = %d, want leased unfinished row", remaining)
	}

	restarted := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now.Add(outboxLease + time.Second) },
	}
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("restart recovery: %v", err)
	}
	if remaining := outboxRows(t, pool); remaining != 0 {
		t.Fatalf("outbox rows after recovery = %d, want finished row", remaining)
	}

	bodies, err := dispatch.New(baseURL, dispatch.BearerTransport(token, nil)).MessageBodiesSince(context.Background(), issue, now.Add(-time.Second))
	if err != nil {
		t.Fatalf("read real Dispatch messages: %v", err)
	}
	markers := 0
	for _, body := range bodies {
		if strings.Contains(body, "<!-- legion-outbox:") {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("outbox-marked messages = %d in %#v, want one post across crash recovery", markers, bodies)
	}
}

// A long READY packet posts whole and reads back byte for byte. Dispatch bounds a message body
// block by block, so a 40,000-unit packet of ordinary paragraphs is taken; its message.created
// event carries only the first part of it and says so (body_truncated), which leaves the outbox's
// marker off the end of the event's body. The runner reads such a body from the message itself,
// so the row run again after a crash before its finish finds its own marker and posts nothing,
// and the issue holds exactly one message.
func TestOutboxPostsALongPacketWholeAndOnceAgainstScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := createScratchDispatchIssue(t, baseURL)
	now := time.Now().UTC()
	// Six paragraphs of 6,665 characters, 40,000 units in all: every block is far under
	// Dispatch's own block bound and the body is far over the units one event carries.
	packet := record.MessagePost{Body: strings.TrimSuffix(strings.Repeat(strings.Repeat("x", 6665)+"\n\n", 6), "\n\n")}
	enqueueOutbox(t, pool, records, mustOutboxRow(t, issue, packet, now))
	var id int64
	if err := pool.QueryRow(context.Background(), "select id from outbox where "+notStateRows).Scan(&id); err != nil {
		t.Fatalf("read the queued row: %v", err)
	}

	first := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: crashAfterPostStore{Store: records}, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now },
	}
	if err := first.RunOnce(context.Background()); err != nil {
		t.Fatalf("first delivery = %v; a failed finish leaves the row leased and is not the tick's error", err)
	}
	restarted := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now.Add(outboxLease + time.Second) },
	}
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("restart recovery: %v", err)
	}
	if remaining := outboxRows(t, pool); remaining != 0 {
		t.Fatalf("outbox rows after recovery = %d, want the row posted and finished", remaining)
	}

	bodies, err := dispatch.New(baseURL, dispatch.BearerTransport(token, nil)).MessageBodiesSince(context.Background(), issue, now.Add(-time.Second))
	if err != nil {
		t.Fatalf("read real Dispatch messages: %v", err)
	}
	if want := packet.Posted(id); len(bodies) != 1 || bodies[0] != want {
		t.Fatalf("Dispatch messages = %d of %d characters, want the 40,000-character packet posted once, whole, under row %d's marker",
			len(bodies), len(strings.Join(bodies, "")), id)
	}
	cut, truncated := messageCreatedEvent(t, baseURL, token, issue)
	if !truncated || strings.Contains(cut, record.MessageMarker(id)) {
		t.Fatalf("the message.created event carries %d characters (truncated=%v), want a cut body with no marker in it", len(cut), truncated)
	}
}

// A post Dispatch refuses the same way on every attempt — one block of the body over Dispatch's
// own block bound — is no retry's to repair. The row finishes and its issue's architect is told
// Dispatch's own refusal, rather than the row climbing its backoff for ever and telling nobody.
func TestOutboxFinishesAPostDispatchRefusesAndTellsTheArchitectAgainstScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := createScratchDispatchIssue(t, baseURL)
	now := time.Now().UTC()
	over := record.MessagePost{Body: "READY #42 at head for " + issue + "\n\n" + strings.Repeat("x", 32001)}
	enqueueOutbox(t, pool, records, mustOutboxRow(t, issue, over, now))
	runner := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now },
	}
	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}

	bodies, err := dispatch.New(baseURL, dispatch.BearerTransport(token, nil)).MessageBodiesSince(context.Background(), issue, now.Add(-time.Second))
	if err != nil {
		t.Fatalf("read real Dispatch messages: %v", err)
	}
	if len(bodies) != 0 {
		t.Fatalf("Dispatch messages = %#v, want the refused post on no issue", bodies)
	}
	var kind string
	var payload []byte
	if err := pool.QueryRow(context.Background(), "select kind, payload from outbox where "+notStateRows).Scan(&kind, &payload); err != nil {
		t.Fatalf("read the row left behind: %v", err)
	}
	if kind != string(record.OutboxKindNotice) {
		t.Fatalf("the one row left is a %s row, want the refused post finished and its architect's notice in its place", kind)
	}
	var notice record.Notice
	if err := json.Unmarshal(payload, &notice); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, issue) || !strings.Contains(notice.Reason, "CAP_EXCEEDED") ||
		!strings.Contains(notice.Reason, "READY #42 at head for "+issue) {
		t.Fatalf("the notice = %+v, want message-refused to the architect naming %s, the message's first line and Dispatch's refusal", notice, issue)
	}
}

// A done write posts its reason on the issue before it writes the status, and the reason here is
// one block over Dispatch's own block bound, which Dispatch refuses on every attempt. Against the
// real server: no message is on the issue, the status is set all the same, and the issue's
// architect is told what was refused and that the status stands. Without that, the daemon's
// record would read done while the Dispatch issue kept the status it had, and nobody would know.
func TestOutboxSetsTheStatusOfAWriteWhoseReasonDispatchRefusesAgainstScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := createScratchDispatchIssue(t, baseURL)
	client := dispatch.New(baseURL, dispatch.BearerTransport(token, nil))
	before, err := client.IssueRow(context.Background(), issue)
	if err != nil {
		t.Fatalf("read the scratch issue: %v", err)
	}
	now := time.Now().UTC()
	reason := "Closed by its architect before its first phase: " + strings.Repeat("x", 32001)
	enqueueOutbox(t, pool, records, mustOutboxRow(t, issue,
		record.OrdinaryStatusWrite("done", before.Status, reason), now))
	runner := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: dispatch.New(baseURL, dispatch.BearerTransport(token, nil)),
		now: func() time.Time { return now },
	}
	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}

	bodies, err := client.MessageBodiesSince(context.Background(), issue, now.Add(-time.Second))
	if err != nil {
		t.Fatalf("read real Dispatch messages: %v", err)
	}
	if len(bodies) != 0 {
		t.Fatalf("Dispatch messages = %#v, want the refused reason on no issue", bodies)
	}
	after, err := client.IssueRow(context.Background(), issue)
	if err != nil {
		t.Fatalf("read the scratch issue after the run: %v", err)
	}
	if after.Status != "done" {
		t.Fatalf("the issue stands at %q, want done written though its reason was refused", after.Status)
	}
	var kind string
	var payload []byte
	if err := pool.QueryRow(context.Background(), "select kind, payload from outbox where "+notStateRows).Scan(&kind, &payload); err != nil {
		t.Fatalf("read the row left behind: %v", err)
	}
	if kind != string(record.OutboxKindNotice) {
		t.Fatalf("the one row left is a %s row, want the status row finished and its architect's notice in its place", kind)
	}
	var notice record.Notice
	if err := json.Unmarshal(payload, &notice); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, issue) || !strings.Contains(notice.Reason, "CAP_EXCEEDED") ||
		!strings.Contains(notice.Reason, "The status done was set on the issue all the same") {
		t.Fatalf("the notice = %+v, want message-refused to the architect naming %s, Dispatch's refusal and the status it set", notice, issue)
	}
}

// The daemon's Dispatch client names itself to a real Dispatch: the access-log line of its call
// carries the User-Agent `legion-daemon/(devel)`, which a build no release stamps (this test
// binary) sends, and the /api/v2 path of the issue's row, which the client reads one issue on.
func TestTheDaemonClientNamesItselfToScratchDispatch(t *testing.T) {
	t.Parallel()
	served := &syncBuffer{}
	d := startScratchDispatchOn(t, scratchDispatchOptions{log: served})
	issue := createScratchDispatchIssue(t, d.base)
	if _, err := dispatch.New(d.base, dispatch.BearerTransport(d.token, nil)).IssueRow(context.Background(), issue); err != nil {
		t.Fatalf("read %s through the daemon's client: %v", issue, err)
	}

	// Dispatch writes the line once its handler has returned, which can be just after the answer
	// reached the client.
	path := "/api/v2/issues/" + issue
	var line string
	if !testwait.Holds(10*time.Second, 20*time.Millisecond, func() bool {
		line = accessLogLine(served.String(), http.MethodGet, path)
		return line != ""
	}) {
		t.Fatalf("Dispatch logged no access line for GET %s:\n%s", path, served.String())
	}
	if got := textLogValue(line, "user_agent"); got != "legion-daemon/(devel)" {
		t.Fatalf("the access line's user_agent = %q, want legion-daemon/(devel):\n%s", got, line)
	}
}

// accessLogLine is the first of Dispatch's access-log lines in output (msg "dispatch: request",
// internal/dispatch/accesslog) for method on path, or "" when it has written none.
func accessLogLine(output, method, path string) string {
	for line := range strings.Lines(output) {
		if strings.Contains(line, `msg="dispatch: request"`) && textLogValue(line, "method") == method && textLogValue(line, "path") == path {
			return strings.TrimRight(line, "\n")
		}
	}
	return ""
}

// textLogValue is the value of key in one line of slog's text format, which Dispatch logs in: the
// bare word after ` key=`, or the quoted string there unquoted; "" for a key the line lacks.
func textLogValue(line, key string) string {
	at := strings.Index(line, " "+key+"=")
	if at < 0 {
		return ""
	}
	rest := strings.TrimRight(line[at+len(key)+2:], "\n")
	if strings.HasPrefix(rest, `"`) {
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return ""
		}
		value, err := strconv.Unquote(quoted)
		if err != nil {
			return ""
		}
		return value
	}
	if end := strings.IndexByte(rest, ' '); end >= 0 {
		return rest[:end]
	}
	return rest
}

// The daemon's board lane publishes an issue's role sessions to a real Dispatch built from this
// tree, and the route stores them: the tester's ready claim is the one holder Dispatch lists. Once
// the claim retires, the next publication sends the empty set and the tester's session leaves the
// list. The first read is made before the lane runs, so the holder Dispatch lists after it is the
// publication's own and not a set something else wrote.
func TestRoleHoldersLandInScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	issue := createScratchDispatchIssue(t, baseURL)
	r := newRoleHoldersRig(t)
	r.runner.dispatch = dispatch.New(baseURL, dispatch.BearerTransport(token, nil))
	logs := &syncBuffer{}
	r.runner.log = slog.New(slog.NewTextHandler(logs, nil))
	tester := r.seedClaim(issue, claim.RoleTester, "ses-tester", "ready", time.Minute)

	holders := func() []dispatch.RoleHolder {
		t.Helper()
		return scratchRoleHolders(t, baseURL, token, issue)
	}
	run := func() {
		t.Helper()
		if err := r.runner.RunOnce(r.ctx); err != nil {
			t.Fatalf("run the outbox: %v", err)
		}
		if rows := outboxRows(t, r.pool); rows != 0 {
			t.Fatalf("the outbox holds %d rows after the run, want the publication finished", rows)
		}
	}

	r.enqueue(issue)
	if got := holders(); len(got) != 0 {
		t.Fatalf("before the lane ran, Dispatch lists %+v, want no holder", got)
	}
	run()
	if got, want := holders(), []dispatch.RoleHolder{{Role: "tester", Session: "ses-tester", Claim: string(tester), WorksStep: true}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the publication, Dispatch lists %+v, want %+v", got, want)
	}

	r.moveClaim(tester, "retired")
	r.enqueue(issue)
	run()
	if got := holders(); len(got) != 0 {
		t.Fatalf("after the tester retired, Dispatch lists %+v, want no holder", got)
	}

	// A set the route refuses ends the row on the first answer, rather than being sent for as long
	// as the issue lives: a claim whose session is no session id, which the route answers 400
	// INVALID_ROLE_HOLDER. The daemon logs one ERROR line naming the issue and the code, and
	// Dispatch keeps the set it holds.
	r.seedClaim(issue, claim.RoleReviewer, "ses reviewer", "ready", time.Minute)
	r.enqueue(issue)
	run()
	if got := holders(); len(got) != 0 {
		t.Fatalf("after the refused publication, Dispatch lists %+v, want the set it held, no holder", got)
	}
	var refused []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "role-holders publish refused by Dispatch") {
			refused = append(refused, line)
		}
	}
	if len(refused) != 1 || !strings.Contains(refused[0], "level=ERROR") || !strings.Contains(refused[0], "issue="+issue) ||
		!strings.Contains(refused[0], "code=INVALID_ROLE_HOLDER") {
		t.Fatalf("the refusal was logged as %q, want one ERROR line naming %s and INVALID_ROLE_HOLDER", refused, issue)
	}
}

// scratchRoleHolders is the set of role holders the scratch Dispatch at baseURL names on issue, with
// the claim each holds its role by, read with the agent token token off the /api/v2 set route the
// daemon publishes to, so a test sees the set as the daemon published it.
func scratchRoleHolders(t *testing.T, baseURL, token, issue string) []dispatch.RoleHolder {
	t.Helper()
	status, body := dispatchAnswerWith(t, baseURL, http.MethodGet, "/api/v2/issues/"+url.PathEscape(issue)+"/role-holder-session-set", nil, bearing(token))
	if status != http.StatusOK {
		t.Fatalf("read the role holders of %s = %d %s", issue, status, body)
	}
	var read struct {
		Issue   string                `json:"issue"`
		Holders []dispatch.RoleHolder `json:"holders"`
	}
	if err := json.Unmarshal(body, &read); err != nil {
		t.Fatalf("decode the role holders of %s %s: %v", issue, body, err)
	}
	if read.Issue != issue {
		t.Fatalf("the read answered issue %q, want %s", read.Issue, issue)
	}
	return read.Holders
}

// A result's stored role is the one its session holds in the set the daemon last published, and a
// session whose claim ended records with no role once the daemon publishes the end. Against a real
// Dispatch built from this tree: the issue's Verification document holds one check, a ready tester
// claim with session ses-tester is published, and a pass ses-tester records through the results
// route, naming no role, is stored as the tester's. The claim retires and the daemon publishes the
// set again, and the next pass is stored with no role, under a pull-request line that says so.
//
// The control is the pass recorded after the retirement and before its publication: Dispatch still
// holds the set that names ses-tester, so it is stored as the tester's. What moves the stored role
// is the publication, not the retirement in the daemon's own database.
func TestAnEndedClaimRecordsWithNoRoleInScratchDispatch(t *testing.T) {
	t.Parallel()
	baseURL, token := startScratchDispatch(t)
	issue := createScratchDispatchIssue(t, baseURL)
	dispatchCall(t, baseURL, http.MethodPost, "/api/v1/issues/"+issue+"/artifacts", map[string]string{
		"name": "verification.md",
		"content": ":::check{#k1 surface=\"cli\" run=\"go test ./...\" negative_control=\"Break it and watch it fail.\"}\n" +
			"The scratch Dispatch records a result against the check.\n:::\n",
	}, nil)
	r := newRoleHoldersRig(t)
	r.runner.dispatch = dispatch.New(baseURL, dispatch.BearerTransport(token, nil))
	tester := r.seedClaim(issue, claim.RoleTester, "ses-tester", "ready", time.Minute)

	publish := func() {
		t.Helper()
		r.enqueue(issue)
		if err := r.runner.RunOnce(r.ctx); err != nil {
			t.Fatalf("run the outbox: %v", err)
		}
		if rows := outboxRows(t, r.pool); rows != 0 {
			t.Fatalf("the outbox holds %d rows after the run, want the publication finished", rows)
		}
	}
	// recordPass records a pass of k1 on the issue as session ses-tester through the results route,
	// naming no role and stating a negative control, since Dispatch refuses a pass of a before_merge
	// check, as k1 is, that states none. It answers the role Dispatch stored and the pull-request
	// body line.
	recordPass := func(when string) (string, string) {
		t.Helper()
		status, answer := dispatchAnswerWith(t, baseURL, http.MethodPost, "/api/v1/issues/"+issue+"/results", map[string]any{
			"check": "k1", "verdict": "pass", "commit": "1111111111111111111111111111111111111111",
			"negative_control": "Break it and watch it fail.",
			"actor":            map[string]string{"kind": "session", "id": "ses-tester"},
		}, bearing(token))
		if status != http.StatusCreated {
			t.Fatalf("%s: record a pass as ses-tester = %d: %s", when, status, answer)
		}
		var recorded struct {
			Line   string `json:"line"`
			Result struct {
				Role    string `json:"role"`
				Session string `json:"session"`
			} `json:"result"`
		}
		if err := json.Unmarshal(answer, &recorded); err != nil {
			t.Fatalf("%s: decode the answer %s: %v", when, answer, err)
		}
		if recorded.Result.Session != "ses-tester" {
			t.Fatalf("%s: the pass was recorded as session %q, want ses-tester", when, recorded.Result.Session)
		}
		return recorded.Result.Role, recorded.Line
	}

	publish()
	if role, _ := recordPass("while the claim holds its role"); role != "tester" {
		t.Fatalf("while the tester's ready claim is published, the pass was stored with role %q, want tester", role)
	}
	r.moveClaim(tester, "retired")
	if role, _ := recordPass("after the retirement, before its publication"); role != "tester" {
		t.Fatalf("control: before the retirement was published, the pass was stored with role %q, want tester: Dispatch still holds the set that names ses-tester", role)
	}
	publish()
	role, line := recordPass("after the retirement was published")
	if role != "" || !strings.Contains(line, "recorded with no role of the issue.") {
		t.Fatalf("after the retirement was published, the pass was stored with role %q under the line %q, want no role and a line that says so", role, line)
	}
}

// messageCreatedEvent is the issue's message.created event as Dispatch serves it: the body the
// event carries, and whether Dispatch says that body is only the first part of the message's.
func messageCreatedEvent(t *testing.T, baseURL, token, issue string) (string, bool) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, baseURL+"/api/v1/issues/"+url.PathEscape(issue)+"/events?limit=200", nil)
	if err != nil {
		t.Fatalf("create the events request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("GET the issue's events: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET the issue's events = %s", response.Status)
	}
	var events []struct {
		Type    string `json:"type"`
		Payload struct {
			Body          string `json:"body"`
			BodyTruncated bool   `json:"body_truncated"`
		} `json:"payload"`
	}
	if err := json.NewDecoder(response.Body).Decode(&events); err != nil {
		t.Fatalf("decode the issue's events: %v", err)
	}
	for _, event := range events {
		if event.Type == "message.created" {
			return event.Payload.Body, event.Payload.BodyTruncated
		}
	}
	t.Fatal("the issue has no message.created event")
	return "", false
}

type crashAfterPostStore struct{ record.Store }

func (crashAfterPostStore) FinishOutbox(context.Context, pgx.Tx, int64, string) error {
	return errors.New("simulated crash before finish")
}

// startScratchDispatch starts the real Dispatch server against a scratch Postgres database of its
// own with no NATS at all, and returns its base URL and agent token. Nothing it does reaches a
// bus: a test that only drives the outbox against it wants no events.
func startScratchDispatch(t *testing.T) (string, string) {
	t.Helper()
	d := startScratchDispatchOn(t, scratchDispatchOptions{})
	return d.base, d.token
}

// startScratchDispatchWithNATS is startScratchDispatch with its events turned on: the same server,
// publishing every issue event on natsURL, which is the NATS server the test holds
// (testnats.URL). Dispatch reconciles the ENVOY_NOTIFICATIONS stream there on its first
// connection, which it makes in the background once it starts, so the caller creates none — and
// must take the NATS server before this call, since testnats.URL empties it of every stream.
func startScratchDispatchWithNATS(t *testing.T, natsURL string) (string, string) {
	t.Helper()
	if natsURL == "" {
		t.Fatal("startScratchDispatchWithNATS was given no NATS server; use startScratchDispatch for a server with no events")
	}
	d := startScratchDispatchOn(t, scratchDispatchOptions{natsURL: natsURL})
	return d.base, d.token
}

// scratchDispatchOptions are what a scratch Dispatch server's callers vary.
type scratchDispatchOptions struct {
	// natsURL is the NATS server the server publishes its events on; empty runs it with NATS off.
	natsURL string
	// root is the checkout whose packages/envoy the server runs in and whose
	// packages/dispatch/web/dist it serves; empty is four directories above the working directory,
	// which is this checkout when go test runs the package in its own directory. root does not
	// choose the binary: unless binary is set, testbuild.EnvoyBinary builds the checkout
	// testbuild.RootEnv names, else the one holding the working directory.
	root string
	// binary is the executable of an archived checkout, or empty to build for this process.
	binary string
	// log, when set, receives the server's output as well.
	log io.Writer
	// env is settings of the caller's own, each NAME=value, set after every setting the server
	// otherwise runs with, so a caller adds one the scratch server does not set or replaces one
	// it does (os/exec keeps the last value of a name): DISPATCH_SERVER_URL naming an origin the
	// server is not served at, the secrets broker its broker tokens are read back at
	// (DISPATCH_AGENT_SECRETS_URL and its account token, DISPATCH_PROOF_ORIGINS), a listener
	// (ENVOY_URL) or a GitHub App and the GitHub it calls. Nothing else of the caller's
	// environment named DISPATCH_, ENVOY_ or NATS_ reaches the server.
	env []string
	// github, when set, is the GitHub API the server's App calls (DISPATCH_GITHUB_API_BASE), a
	// stand-in of the test's own. The server then holds an App of the run's own, as
	// packages/dispatch/e2e/run-server.sh gives its server one: a client ID and a private key made
	// for the run (scratchAppKey). The three settings go before env's, which may replace them.
	// Empty runs the server with no App, so it reads no GitHub.
	github string
}

// scratchDispatch is a real Dispatch server a test runs: its binary, its own database, the
// port it serves on (kept across a restart, since whatever the test pointed at the server
// names it), and the running process. stop and start reuse the port and database. The test's
// end stops it and drops the database.
type scratchDispatch struct {
	t        *testing.T
	binary   string
	dir      string
	webDist  string
	database string
	natsURL  string
	token    string
	home     string
	log      io.Writer
	env      []string
	// socket is the port's own socket, made at the first start (ownPort).
	socket  *os.File
	port    int
	base    string
	command *exec.Cmd
	exited  chan error
	output  *syncBuffer
	// github is the GitHub the server's App calls, empty for a server with no App
	// (scratchDispatchOptions.github).
	github string
}

func newScratchDispatch(t *testing.T, root, binary, database, home string) *scratchDispatch {
	return &scratchDispatch{
		t: t, binary: binary, dir: filepath.Join(root, "packages", "envoy"),
		webDist: filepath.Join(root, "packages", "dispatch", "web", "dist"), database: database,
		token: scratchAgentToken, home: home,
	}
}

// startScratchDispatchOn gives the server a scratch database of its own on the test DSN's
// Postgres, as a URL with no pgxpool key (a child process reads it), and starts its Dispatch
// binary. A server of this process's build (options.binary empty) gets a file copy of the database
// that build's first boot migrated (scratchDispatchClone), so it serves without migrating. An
// archived checkout's binary migrates a schema of another build, so its server gets an empty
// database (testdb.PlainDatabase) and migrates it at its first start.
func startScratchDispatchOn(t *testing.T, options scratchDispatchOptions) *scratchDispatch {
	t.Helper()
	root := options.root
	if root == "" {
		root = filepath.Join("..", "..", "..", "..")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	binary, database := options.binary, ""
	if binary == "" {
		binary, database = scratchDispatchClone(t, root)
	} else {
		database = testdb.PlainDatabase(t, "dispatch_scratch_test")
	}
	d := newScratchDispatch(t, root, binary, database, filepath.Join(t.TempDir(), "home"))
	d.natsURL, d.log, d.env, d.github = options.natsURL, options.log, options.env, options.github
	if d.github != "" {
		d.env = append([]string{
			"DISPATCH_GITHUB_API_BASE=" + d.github,
			"DISPATCH_APP_CLIENT_ID=Iv1.scratch",
			"DISPATCH_APP_PEM_B64=" + scratchAppKey(t),
		}, options.env...)
	}
	if err := os.MkdirAll(d.home, 0o700); err != nil {
		t.Fatalf("create scratch Dispatch home: %v", err)
	}
	t.Cleanup(func() { d.stop() })
	d.start()
	return d
}

// start runs the server and returns once it has logged that it serves on its port and GET /api/v1
// there answers 200. The first start serves on a port the kernel chooses; a restart serves on the
// same one again.
func (d *scratchDispatch) start() {
	t := d.t
	t.Helper()
	// Readiness is a server process starting, and at the first start on an empty database (the
	// template's own boot, or an archived checkout's server: startScratchDispatchOn) migrating it.
	// The wait's deadline is two minutes from here, or ten seconds before the test's deadline when
	// that is sooner; when the wait fails, the test fails with the server's output.
	deadline := time.Now().Add(2 * time.Minute)
	if testDeadline, ok := t.Deadline(); ok && testDeadline.Add(-10*time.Second).Before(deadline) {
		deadline = testDeadline.Add(-10 * time.Second)
	}
	// Dispatch serves on the port's own socket (DISPATCH_LISTEN_FD), which the first start makes
	// (ownPort) and every later start reuses, so a restart serves on the same port.
	if d.socket == nil {
		d.socket, d.port = ownPort(t)
		d.base = fmt.Sprintf("http://127.0.0.1:%d", d.port)
	}
	// start sets SO_REUSEADDR before each listen so that the connections an earlier Dispatch
	// closed, which wait out TIME_WAIT on the port, do not refuse the listen; ownPort says what
	// else the option allows.
	fd := int(d.socket.Fd())
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		t.Fatalf("let scratch Dispatch's socket listen past its closed connections: %v", err)
	}
	if err := syscall.Listen(fd, syscall.SOMAXCONN); err != nil {
		t.Fatalf("listen on scratch Dispatch's port %d: %v", d.port, err)
	}
	listening := fmt.Sprintf(`msg="dispatch: listening" addr=127.0.0.1:%d`, d.port)
	command := exec.Command(d.binary)
	command.Dir = d.dir
	// No name of the test process's environment that starts DISPATCH_, ENVOY_ or NATS_ reaches the
	// scratch server, as run-server.sh drops them: a Legion pane exports DISPATCH_URL and friends.
	// Nor does HOME, which is the server's own below, or XDG_CONFIG_HOME, which every Legion pane
	// is given: Dispatch reads the user envoy.json under it at every boot and ends the boot on one
	// that does not load, so the user envoy.json it looks for is under its own HOME, a fresh
	// directory that holds none. d.env, set last, may name anything.
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "DISPATCH_") && !strings.HasPrefix(entry, "ENVOY_") && !strings.HasPrefix(entry, "NATS_") && !strings.HasPrefix(entry, "HOME=") && !strings.HasPrefix(entry, "XDG_CONFIG_HOME=") {
			command.Env = append(command.Env, entry)
		}
	}
	// The bus is the one difference between the two forms, startScratchDispatch and
	// startScratchDispatchWithNATS: NATS off, or the test's own server, whose ENVOY_NOTIFICATIONS
	// stream Dispatch reconciles on its first connection there, which it makes in the background,
	// so start can return before it.
	bus := "DISPATCH_NATS_DISABLED=1"
	if d.natsURL != "" {
		bus = "NATS_URLS=" + d.natsURL
	}
	command.Env = append(command.Env,
		"DATABASE_URL="+d.database,
		"DISPATCH_AGENT_TOKEN="+d.token,
		"DISPATCH_IDENTITY=header:X-Dispatch-User",
		"DISPATCH_IDENTITY_HEADER_TRUSTED=1",
		bus,
		// ExtraFiles' first entry is descriptor 3 in Dispatch.
		"DISPATCH_LISTEN_FD=3",
		"DISPATCH_LISTEN_HOST=127.0.0.1",
		fmt.Sprintf("DISPATCH_PORT=%d", d.port),
		"DISPATCH_SERVER_URL="+d.base,
		"DISPATCH_WEB_DIST="+d.webDist,
		"HOME="+d.home,
	)
	command.Env = append(command.Env, d.env...)
	command.ExtraFiles = []*os.File{d.socket}
	output := &syncBuffer{}
	command.Stdout = output
	if d.log != nil {
		command.Stdout = io.MultiWriter(output, d.log)
	}
	command.Stderr = command.Stdout
	// Dispatch inherits the socket and the test keeps its own copy (ownPort).
	err := command.Start()
	if err != nil {
		t.Fatalf("start scratch Dispatch: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	d.command, d.exited, d.output = command, exited, output
	if !testwait.Holds(time.Until(deadline), 50*time.Millisecond, func() bool {
		select {
		case err := <-exited:
			d.command = nil
			t.Fatalf("scratch Dispatch exited before it was ready (%v):\n%s", err, output.String())
		default:
		}
		// The wait names this start's process by its own output, a buffer each start makes anew:
		// its line that it serves the port, then its 200 there.
		if !strings.Contains(output.String(), listening) {
			return false
		}
		if response, err := pollClient.Get(d.base + "/api/v1"); err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("scratch Dispatch did not become ready:\n%s", output.String())
	}
}

// scratchAppKey is the private key of a scratch server's App, made for the run, as the base64 of
// its PEM (DISPATCH_APP_PEM_B64). The server signs every App call with it, and a GitHub stand-in
// checks no signature.
func scratchAppKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("make the scratch Dispatch App's key: %v", err)
	}
	block := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return base64.StdEncoding.EncodeToString(block)
}

// ownPort is a loopback port the kernel chooses, held until t ends by a TCP socket that each start
// makes listen. The socket binds the port by number, because a socket bound by number keeps its
// port when it stops listening (Linux's SOCK_BINDPORT_LOCK) and one bound to port 0 does not, so a
// restart comes back on the same port. The number comes from a probe that binds port 0 on 127.0.0.1
// and closes; then the socket binds that number, with SO_REUSEADDR set on neither, so the bind
// takes the port or fails with EADDRINUSE because another socket holds it: one that bound it after
// the probe closed, or the probe itself, a copy of which a child forked before the close holds
// until its exec. A bind refused with EADDRINUSE makes the next probe choose again, up to
// ownPortAttempts; any other error fails the test.
//
// start sets SO_REUSEADDR on the socket just before each listen, and stop clears it ahead of the
// shutdown that takes the socket out of listening (stop says when it does neither). Between that
// set and that listen, another socket that sets SO_REUSEADDR may bind the same number beside it, on
// its address, and if it listens first, start's listen fails and the test with it.
func ownPort(t *testing.T) (*os.File, int) {
	t.Helper()
	var lost []int
	for range ownPortAttempts {
		probe := ownPortSocket(t, "the probe of scratch Dispatch's port")
		if err := syscall.Bind(int(probe.Fd()), &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
			t.Fatalf("take a loopback port for scratch Dispatch: %v", err)
		}
		name, err := syscall.Getsockname(int(probe.Fd()))
		if err != nil {
			t.Fatalf("read scratch Dispatch's port: %v", err)
		}
		port := name.(*syscall.SockaddrInet4).Port
		if err := probe.Close(); err != nil {
			t.Fatalf("close the probe of scratch Dispatch's port: %v", err)
		}
		owner := ownPortSocket(t, "scratch Dispatch's port")
		err = syscall.Bind(int(owner.Fd()), &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}})
		if err == nil {
			return owner, port
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("bind scratch Dispatch's socket to port %d: %v", port, err)
		}
		_ = owner.Close()
		lost = append(lost, port)
	}
	t.Fatalf("scratch Dispatch's socket bound none of the %d ports its probes chose, each held by another socket at its bind: %v",
		ownPortAttempts, lost)
	return nil, 0
}

// ownPortAttempts is how many ports ownPort's probes choose before it fails. A run that loses all
// of them fails the test naming every port it lost; read that report rather than raise the number.
const ownPortAttempts = 32

// ownPortSocket is a close-on-exec TCP socket, closed when t ends if it is still open.
func ownPortSocket(t *testing.T, what string) *os.File {
	t.Helper()
	// Under ForkLock, so no child started between the two calls inherits the descriptor.
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("make %s: %v", what, err)
	}
	file := os.NewFile(uintptr(fd), what)
	t.Cleanup(func() { _ = file.Close() })
	return file
}

// stop interrupts the running server and waits for it to exit, killing it after ten seconds, and
// reports a failed exit or a kill as a test error; then it clears SO_REUSEADDR and takes the socket
// out of listening (ownPort), unless the socket is closed already (below). It answers whether it
// reported no error, which the template's boot reads (scratchDispatchTemplate.build). It returns
// true at once when d.command is nil: before a start set it, after a start whose server exited
// before it was ready, and after a stop.
func (d *scratchDispatch) stop() bool {
	if d.command == nil {
		return true
	}
	command := d.command
	d.command = nil
	clean := true
	_ = command.Process.Signal(os.Interrupt)
	select {
	case err := <-d.exited:
		if err != nil {
			d.t.Errorf("scratch Dispatch stopped: %v\n%s", err, d.output.String())
			clean = false
		}
	case <-time.After(10 * time.Second):
		_ = command.Process.Kill()
		<-d.exited
		d.t.Error("scratch Dispatch did not stop after SIGINT")
		clean = false
	}
	// At the test's end the socket is closed already, since ownPortSocket's cleanup runs before
	// this one, and both calls below answer EBADF, which they ignore.
	fd := int(d.socket.Fd())
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 0); err != nil && !errors.Is(err, syscall.EBADF) {
		d.t.Errorf("keep scratch Dispatch's port %d from being shared: %v", d.port, err)
		clean = false
	}
	if err := syscall.Shutdown(fd, syscall.SHUT_RD); err != nil && !errors.Is(err, syscall.EBADF) {
		d.t.Errorf("stop listening on scratch Dispatch's port %d: %v", d.port, err)
		clean = false
	}
	return clean
}

// createScratchDispatchIssue creates the project LEGION on the scratch Dispatch at baseURL and one
// root issue of it carrying labels, as the person, and answers its key: an issue labelled legion
// is one Legion runs, whose spec Dispatch lets only a person or an architect it names write.
func createScratchDispatchIssue(t *testing.T, baseURL string, labels ...string) string {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	request := func(path string, body any) *http.Response {
		t.Helper()
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode %s: %v", path, err)
		}
		req, err := http.NewRequest(http.MethodPost, baseURL+path, bytes.NewReader(encoded))
		if err != nil {
			t.Fatalf("create %s request: %v", path, err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Dispatch-User", "smoke")
		response, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		return response
	}
	project := request("/api/v1/projects", map[string]string{"key": "LEGION", "name": "Scratch Legion"})
	if project.StatusCode != http.StatusCreated {
		project.Body.Close()
		t.Fatalf("create scratch project = %s", project.Status)
	}
	project.Body.Close()
	fields := map[string]any{"project": "LEGION", "title": "Crash-safe outbox message"}
	if len(labels) > 0 {
		fields["labels"] = labels
	}
	issue := request("/api/v1/issues", fields)
	defer issue.Body.Close()
	if issue.StatusCode != http.StatusCreated {
		t.Fatalf("create scratch issue = %s", issue.Status)
	}
	var created struct {
		Key string `json:"key"`
	}
	if err := json.NewDecoder(issue.Body).Decode(&created); err != nil {
		t.Fatalf("decode scratch issue: %v", err)
	}
	if created.Key == "" {
		t.Fatal("scratch Dispatch created an issue without a key")
	}
	return created.Key
}
