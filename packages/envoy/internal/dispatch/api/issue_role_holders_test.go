package api

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/legionclaim"
)

// putRoleHoldersAs sends PUT /api/v1/issues/{key}/role-holders over the deployment's bearer, the
// credential every pane of a Legion project holds, with the body given whole, so a row can send
// what the daemon never would.
func putRoleHoldersAs(t *testing.T, handler http.Handler, issueKey string, body any) *httptest.ResponseRecorder {
	t.Helper()
	return bearerRequest(t, handler, http.MethodPut, "/api/v1/issues/"+issueKey+"/role-holders", body)
}

// daemonSessionOf is the actor the Legion daemon of project writes as.
func daemonSessionOf(project string) map[string]any {
	return map[string]any{"kind": "session", "id": "legion-daemon:" + project}
}

// claimTokenOf is the Legion claim token of role's agent on issueKey: legion-<project>-<issue key,
// lowercased>-<role>, the one shape CutClaimToken splits, so a role-holder set names a holder's
// claim with it.
func claimTokenOf(issueKey, role string) string {
	return "legion-" + strings.ToLower(legionProjectOf(issueKey)) + "-" + strings.ToLower(issueKey) + "-" + role
}

// publishRoleHolders publishes an issue's whole set as the Legion daemon of the issue's project
// does, and answers what the route stored.
func publishRoleHolders(t *testing.T, handler http.Handler, issueKey string, holders []issueRoleHolder) issueRoleHolders {
	t.Helper()
	response := putRoleHoldersAs(t, handler, issueKey, map[string]any{"holders": holders, "actor": daemonSessionOf(legionProjectOf(issueKey))})
	if response.Code != http.StatusOK {
		t.Fatalf("publish %v on %s: status=%d body=%s", holders, issueKey, response.Code, response.Body.String())
	}
	return decodeBody[issueRoleHolders](t, response)
}

// readRoleHolders reads an issue's stored set back off GET /api/v1/issues/{key}/role-holders.
func readRoleHolders(t *testing.T, handler http.Handler, issueKey string) issueRoleHolders {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issueKey+"/role-holders", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read the role holders of %s: status=%d body=%s", issueKey, response.Code, response.Body.String())
	}
	return decodeBody[issueRoleHolders](t, response)
}

// requireHeldRole fails unless heldRole answers want for session on issueKey: the role the stored
// set gives the session, which is the role a result stores (resultRoleOf) wherever the project
// records no proven sessions or the credential proves the session.
func requireHeldRole(t *testing.T, database *store.Store, issueKey, session, want string) {
	t.Helper()
	got, err := heldRole(context.Background(), database.Pool, issueKey, session)
	if err != nil {
		t.Fatalf("read the role %s holds on %s: %v", session, issueKey, err)
	}
	if got != want {
		t.Fatalf("session %q holds %q on %s, want %q", session, got, issueKey, want)
	}
}

// roleHolderIssue makes project ACME and one issue in it.
func roleHolderIssue(t *testing.T, handler http.Handler) string {
	t.Helper()
	createAdviceProject(t, handler, "ACME")
	return createAdviceIssue(t, handler, "ACME", "Role holders", nil).Key
}

// countRoleHolders counts every row of issue_role_holders, on any issue.
func countRoleHolders(t *testing.T, database *store.Store) int {
	t.Helper()
	var count int
	if err := database.Pool.QueryRow(context.Background(), `select count(*) from issue_role_holders`).Scan(&count); err != nil {
		t.Fatalf("count the role holders: %v", err)
	}
	return count
}

// The daemon publishes the issue's whole set each time. A session that a later set does not name
// holds no role of the issue, and the empty set leaves no session with a role.
func TestTheDaemonPublishesTheRoleHoldersOfAnIssue(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)

	published := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-a"}})
	if published.Issue != issue || len(published.Holders) != 1 || published.Holders[0].Role != "tester" || published.Holders[0].Session != "ses-a" {
		t.Fatalf("the publish answered %#v, want %s with tester ses-a", published, issue)
	}
	requireHeldRole(t, database, issue, "ses-a", "tester")
	requireHeldRole(t, database, issue, "", "")

	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-b"}})
	requireHeldRole(t, database, issue, "ses-a", "")
	requireHeldRole(t, database, issue, "ses-b", "tester")

	publishRoleHolders(t, handler, issue, []issueRoleHolder{})
	requireHeldRole(t, database, issue, "ses-a", "")
	requireHeldRole(t, database, issue, "ses-b", "")
}

// Two sessions that change roles in one publication meet neither key of the table: the
// publication deletes each pair that it does not name before it inserts the new pairs.
func TestTwoSessionsThatChangeRolesInOnePublication(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)

	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-a"}, {Role: "implementer", Session: "ses-b"}})
	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-b"}, {Role: "implementer", Session: "ses-a"}})
	requireHeldRole(t, database, issue, "ses-a", "implementer")
	requireHeldRole(t, database, issue, "ses-b", "tester")
}

// The daemon publishes again at each boot and at each start and end of a claim. A pair that did
// not change keeps the time that Dispatch first recorded it.
func TestAnUnchangedHolderKeepsItsTime(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)

	first := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-a"}})
	if len(first.Holders) != 1 || first.Holders[0].RecordedAt.IsZero() {
		t.Fatalf("the first publish answered %#v, want tester ses-a with its time", first)
	}
	// Each write is its own transaction, so a write that sets now() again sets a later time once the
	// database's clock reads past the first one's: the wait ends on that clock.
	awaitDatabasePast(t, database, first.Holders[0].RecordedAt)
	again := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-a"}})
	if len(again.Holders) != 1 || !again.Holders[0].RecordedAt.Equal(first.Holders[0].RecordedAt) {
		t.Fatalf("the second publish answered %#v, want the time %s of the first", again, first.Holders[0].RecordedAt)
	}
	if read := readRoleHolders(t, handler, issue); len(read.Holders) != 1 || !read.Holders[0].RecordedAt.Equal(first.Holders[0].RecordedAt) {
		t.Fatalf("the read answered %#v, want the time %s of the first publish", read, first.Holders[0].RecordedAt)
	}
}

// roleHolderEvent is one issue.role_holders_changed entry of an issue's event log, as GET
// /api/v1/issues/{key}/events serves it.
type roleHolderEvent struct {
	Seq   int `json:"seq"`
	Actor struct {
		Kind string `json:"kind"`
		ID   string `json:"id"`
	} `json:"actor"`
	Notify    bool                   `json:"notify"`
	CreatedAt time.Time              `json:"created_at"`
	Payload   issueRoleHoldersChange `json:"payload"`
}

// roleHolderEvents reads the issue's issue.role_holders_changed events off its event log, oldest
// first.
func roleHolderEvents(t *testing.T, handler http.Handler, issueKey string) []roleHolderEvent {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issueKey+"/events", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read the events of %s: status=%d body=%s", issueKey, response.Code, response.Body.String())
	}
	var changes []roleHolderEvent
	for _, raw := range decodeBody[[]json.RawMessage](t, response) {
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			t.Fatalf("decode an event of %s: %v", issueKey, err)
		}
		if head.Type != "issue.role_holders_changed" {
			continue
		}
		var change roleHolderEvent
		if err := json.Unmarshal(raw, &change); err != nil {
			t.Fatalf("decode a role-holder event of %s: %v (%s)", issueKey, err, raw)
		}
		changes = append(changes, change)
	}
	return changes
}

// Each publication that changes the set appends one issue event, issue.role_holders_changed, that
// names the set before it and the set it stored, as the daemon's session and at the time of the
// write, so a reader of the issue's events can tell who held each role at a past time. A
// publication of the set already stored, as each boot sends, appends none.
func TestEachChangeOfTheRoleHoldersIsOneIssueEvent(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)

	first := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "architect", Session: "ses-a"}})
	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "architect", Session: "ses-a"}})
	second := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "implementer", Session: "ses-c"}, {Role: "architect", Session: "ses-b"}})
	third := publishRoleHolders(t, handler, issue, []issueRoleHolder{})
	publishRoleHolders(t, handler, issue, []issueRoleHolder{})

	changes := roleHolderEvents(t, handler, issue)
	want := []struct{ previous, holders []issueRoleHolderRecord }{
		{[]issueRoleHolderRecord{}, first.Holders},
		{first.Holders, second.Holders},
		{second.Holders, third.Holders},
	}
	if len(changes) != len(want) {
		t.Fatalf("%s has %d role-holder events after five publications of three changes, want %d: %+v", issue, len(changes), len(want), changes)
	}
	for i, change := range changes {
		if change.Payload.Key != issue {
			t.Errorf("event %d names the issue %q, want %s", i, change.Payload.Key, issue)
		}
		if !reflect.DeepEqual(change.Payload.PreviousHolders, want[i].previous) || !reflect.DeepEqual(change.Payload.Holders, want[i].holders) {
			t.Errorf("event %d moved %+v to %+v, want %+v to %+v", i, change.Payload.PreviousHolders, change.Payload.Holders, want[i].previous, want[i].holders)
		}
		if change.Actor.Kind != "session" || change.Actor.ID != "legion-daemon:ACME" {
			t.Errorf("event %d was written by %s:%s, want session:legion-daemon:ACME", i, change.Actor.Kind, change.Actor.ID)
		}
		if change.Notify {
			t.Errorf("event %d notifies, want it to wake nobody", i)
		}
		if change.CreatedAt.IsZero() || (i > 0 && (change.CreatedAt.Before(changes[i-1].CreatedAt) || change.Seq <= changes[i-1].Seq)) {
			t.Errorf("event %d is seq %d at %s, after seq %d at %s", i, change.Seq, change.CreatedAt, changes[max(i-1, 0)].Seq, changes[max(i-1, 0)].CreatedAt)
		}
	}
}

// A refused publication stores nothing and so appends no event.
func TestARefusedRoleHoldersPublicationAppendsNoEvent(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	holders := []issueRoleHolder{{Role: "architect", Session: "ses-a"}}

	forbidden := putRoleHoldersAs(t, handler, issue, map[string]any{"holders": holders, "actor": map[string]any{"kind": "session", "id": "ses-a"}})
	invalid := putRoleHoldersAs(t, handler, issue, map[string]any{"holders": []issueRoleHolder{{Role: "controller", Session: "ses-a"}}, "actor": daemonSessionOf("ACME")})
	if forbidden.Code != http.StatusForbidden || invalid.Code != http.StatusBadRequest {
		t.Fatalf("the refusals answered %d and %d, want 403 and 400", forbidden.Code, invalid.Code)
	}
	if changes := roleHolderEvents(t, handler, issue); len(changes) != 0 {
		t.Fatalf("%s has %d role-holder events after two refused publications, want 0: %+v", issue, len(changes), changes)
	}
}

// Two roles outside Legion's six whose byte order and a libc collation's order disagree (a libc
// collation ignores the - in design-review, so it sorts designer first, while by bytes design-review
// sorts first) read back in one order, so a republication of the unchanged set appends no
// issue.role_holders_changed. The previous set the change check compares is read in byte order
// (collate "C"), and the stored set this write computes is sorted in Go to that same order.
func TestAnUnchangedSetOfRolesThatCollateApartAppendsNoEvent(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	set := []issueRoleHolder{{Role: "designer", Session: "ses-d"}, {Role: "design-review", Session: "ses-r"}}
	publishRoleHolders(t, handler, issue, set)
	publishRoleHolders(t, handler, issue, set)
	if changes := roleHolderEvents(t, handler, issue); len(changes) != 1 {
		t.Fatalf("%s has %d role-holder events after a set and its unchanged republication, want the one for the first write: %+v", issue, len(changes), changes)
	}
}

// recorded_at is keyed by (role, session), so a session that moves to another role takes the time of
// the move, not the time it first held its old role.
func TestASessionThatMovesRolesTakesTheTimeOfTheMove(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	first := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-x"}})
	if len(first.Holders) != 1 {
		t.Fatalf("the first publish answered %#v, want ses-x as tester", first)
	}
	awaitDatabasePast(t, database, first.Holders[0].RecordedAt)
	moved := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "reviewer", Session: "ses-x"}})
	if len(moved.Holders) != 1 || moved.Holders[0].Role != "reviewer" {
		t.Fatalf("the move answered %#v, want ses-x as reviewer", moved)
	}
	if !moved.Holders[0].RecordedAt.After(first.Holders[0].RecordedAt) {
		t.Fatalf("ses-x moved to reviewer at %s, want a time after its tester time %s", moved.Holders[0].RecordedAt, first.Holders[0].RecordedAt)
	}
}

// Under a credential that proves no session, only the daemon's own session for the issue's project
// writes the set. A role session, the daemon of another project and a person are each refused, and
// no row is written.
func TestUnderACredentialThatProvesNoSessionOnlyTheIssuesDaemonNamesTheRoleHolders(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	holders := []issueRoleHolder{{Role: "tester", Session: "ses-a"}}

	refusals := map[string]*httptest.ResponseRecorder{
		"a role session": putRoleHoldersAs(t, handler, issue, map[string]any{
			"holders": holders, "actor": map[string]any{"kind": "session", "id": "ses-a"},
		}),
		"the daemon of another project": putRoleHoldersAs(t, handler, issue, map[string]any{
			"holders": holders, "actor": daemonSessionOf("OTHER"),
		}),
		// A person's own credential decides the actor, so a body that names the daemon does not
		// make the person the daemon.
		"a person": dispatchRequest(t, handler, http.MethodPut, "/api/v1/issues/"+issue+"/role-holders", map[string]any{
			"holders": holders, "actor": daemonSessionOf("ACME"),
		}, "alice"),
	}
	for caller, response := range refusals {
		code, _ := refusalOf(t, response)
		if response.Code != http.StatusForbidden || code != "ROLE_HOLDER_FORBIDDEN" {
			t.Errorf("%s: status=%d body=%s, want 403 ROLE_HOLDER_FORBIDDEN", caller, response.Code, response.Body.String())
		}
	}
	if count := countRoleHolders(t, database); count != 0 {
		t.Fatalf("issue_role_holders holds %d rows after the refusals, want 0", count)
	}
}

// storedRoleHolder is one row of issue_role_holders, with the mark that says whether the daemon's
// own token wrote it, which no answer of the route carries.
type storedRoleHolder struct {
	Role         string
	Session      string
	RecordedAt   time.Time
	DaemonProven bool
}

// readStoredRoleHolders reads each row of issueKey from issue_role_holders, in role order.
func readStoredRoleHolders(t *testing.T, database *store.Store, issueKey string) []storedRoleHolder {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `
		select role, session, recorded_at, daemon_proven from issue_role_holders where issue_key = $1 order by role
	`, issueKey)
	if err != nil {
		t.Fatalf("read the stored role holders of %s: %v", issueKey, err)
	}
	stored, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storedRoleHolder, error) {
		var holder storedRoleHolder
		err := row.Scan(&holder.Role, &holder.Session, &holder.RecordedAt, &holder.DaemonProven)
		return holder, err
	})
	if err != nil {
		t.Fatalf("read the stored role holders of %s: %v", issueKey, err)
	}
	return stored
}

// sameStoredRoleHolders says whether two reads of the table are the same rows: the same pairs,
// times and marks.
func sameStoredRoleHolders(a, b []storedRoleHolder) bool {
	return slices.EqualFunc(a, b, func(x, y storedRoleHolder) bool {
		return x.Role == y.Role && x.Session == y.Session && x.RecordedAt.Equal(y.RecordedAt) && x.DaemonProven == y.DaemonProven
	})
}

// requireStoredRoleHolders fails unless stored is the set want, each pair with daemon_proven
// equal to marked.
func requireStoredRoleHolders(t *testing.T, stored []storedRoleHolder, want []issueRoleHolder, marked bool) {
	t.Helper()
	matches := len(stored) == len(want)
	for _, pair := range want {
		index := slices.IndexFunc(stored, func(holder storedRoleHolder) bool { return holder.Role == pair.Role })
		matches = matches && index >= 0 && stored[index].Session == pair.Session && stored[index].DaemonProven == marked
	}
	if !matches {
		t.Errorf("the stored set is %+v, want %v with daemon_proven %t on each pair", stored, want, marked)
	}
}

// TestOnlyTheDaemonsSessionPublishesRoleHolders: with DISPATCH_LEGION_STATUS_SCOPE on, only a
// daemon's own broker token, which holds legion-status, publishes the role holders of an issue,
// and each pair it stores is marked. That is the token of the issue's own daemon, which proves
// session legion-daemon:<PROJECT>, and the token of another project's daemon, which proves its own
// daemon session and names its project (TestAnotherProjectsDaemonPublishesRoleHoldersUnderTheLegionStatusScope).
// Every other credential of R26's inventory (newLegionStatusRigOn) is refused 403
// ROLE_HOLDER_FORBIDDEN, the shared token whose actor names the daemon's session included, or by
// the check in front of the handler with its own code. The stored set, its times and its marks
// stay as they were. With the setting off, the shared token whose actor names the daemon's
// session publishes as before, and its pairs are unmarked. The daemon's own token then publishes
// the same set, which keeps every pair and its time and marks every pair. The shared token's next
// publication of that set unmarks every pair again: the mark is the last publication's. A row
// that an older build inserts, which names no mark, reads unmarked.
func TestOnlyTheDaemonsSessionPublishesRoleHolders(t *testing.T) {
	t.Parallel()
	set := []issueRoleHolder{{Role: "tester", Session: "ses-a"}, {Role: "implementer", Session: "ses-b"}}
	publication := func(holders []issueRoleHolder) map[string]any { return map[string]any{"holders": holders} }

	t.Run("with the setting on", func(t *testing.T) {
		rig := newLegionStatusRig(t, true)
		issue := rig.issue(t, nil, "", "")
		path := "/api/v1/issues/" + issue + "/role-holders"
		rig.publishRoles(t, issue, set...)
		before := readStoredRoleHolders(t, rig.database, issue)
		requireStoredRoleHolders(t, before, set, true)
		for _, credential := range rig.credentials {
			if credential.name == legionDaemonToken {
				continue
			}
			t.Run(credential.name, func(t *testing.T) {
				response := credential.send(t, http.MethodPut, path, publication([]issueRoleHolder{{Role: "tester", Session: "ses-c"}}))
				if credential.verdict == legionRefusedFirst {
					requireRefused(t, response, http.StatusForbidden, credential.code)
				} else {
					requireRefused(t, response, http.StatusForbidden, "ROLE_HOLDER_FORBIDDEN")
					if _, message := refusalOf(t, response); !strings.Contains(message, legionDaemonSessionOf(issue)) || !strings.Contains(message, "legion-status") {
						t.Errorf("the refusal's message %q names not both the daemon's session %s and the legion-status scope",
							message, legionDaemonSessionOf(issue))
					}
				}
				if after := readStoredRoleHolders(t, rig.database, issue); !sameStoredRoleHolders(after, before) {
					t.Errorf("the stored set after the refused publication is %+v, want it as it was: %+v", after, before)
				}
			})
		}
	})

	t.Run("with the setting off", func(t *testing.T) {
		rig := newLegionStatusRig(t, false)
		issue := rig.issue(t, nil, "", "")
		path := "/api/v1/issues/" + issue + "/role-holders"
		shared := rig.credential(t, legionSharedToken)
		sharedPublication := map[string]any{"holders": set, "actor": daemonSessionOf(brokerTestProject)}
		publish := func(t *testing.T, credential legionCredential, body map[string]any) []storedRoleHolder {
			t.Helper()
			if taken := credential.send(t, http.MethodPut, path, body); taken.Code != http.StatusOK {
				t.Fatalf("%s publishes %v: status=%d body=%s", credential.name, set, taken.Code, taken.Body.String())
			}
			return readStoredRoleHolders(t, rig.database, issue)
		}

		first := publish(t, shared, sharedPublication)
		requireStoredRoleHolders(t, first, set, false)
		if len(first) == 0 {
			t.Fatalf("the shared token's publication of %v stored no pair", set)
		}
		// A pair written again would take its transaction's time, so wait until the database's clock
		// has passed the first publication's: a kept pair then shows by its unchanged time.
		awaitDatabasePast(t, rig.database, first[0].RecordedAt)
		rig.publishRoles(t, issue, set...)
		marked := readStoredRoleHolders(t, rig.database, issue)
		requireStoredRoleHolders(t, marked, set, true)
		for index := range marked {
			if index < len(first) && !marked[index].RecordedAt.Equal(first[index].RecordedAt) {
				t.Errorf("the daemon's publication of the same set moved the time of %s to %s, want %s: it keeps the pair",
					marked[index].Role, marked[index].RecordedAt, first[index].RecordedAt)
			}
		}
		requireStoredRoleHolders(t, publish(t, shared, sharedPublication), set, false)

		t.Run("a row an older build inserts", func(t *testing.T) {
			older := rig.issue(t, nil, "", "")
			if _, err := rig.database.Pool.Exec(context.Background(), `
				insert into issue_role_holders (issue_key, role, session) values ($1, 'architect', 'ses-old')
			`, older); err != nil {
				t.Fatalf("insert a pair as an older build does: %v", err)
			}
			requireStoredRoleHolders(t, readStoredRoleHolders(t, rig.database, older), []issueRoleHolder{{Role: "architect", Session: "ses-old"}}, false)
		})
	})
}

// TestAnotherProjectsDaemonPublishesRoleHoldersUnderTheLegionStatusScope: with
// DISPATCH_LEGION_STATUS_SCOPE on, the daemon of project brokerTestProject publishes the role
// holders of another project's issue with its own broker token, which names its project, proves
// legion-daemon:<its project> and holds legion-status. Each pair it stores is marked as a daemon's.
// A token that holds legion-status and proves a session that is no daemon's, and a token that
// proves the daemon's session and holds no legion-status, are each refused 403
// ROLE_HOLDER_FORBIDDEN, and the stored set stays as it was.
func TestAnotherProjectsDaemonPublishesRoleHoldersUnderTheLegionStatusScope(t *testing.T) {
	t.Parallel()
	rig := newBrokerTokenRigOn(t, testServerOptions{legionStatusScope: true})
	caller := newBrokerCaller(t)
	for _, project := range []string{brokerTestProject, "OTH"} {
		if created := rig.asPerson(t, http.MethodPost, "/api/v1/projects", map[string]any{"key": project, "name": project}); created.Code != http.StatusCreated {
			t.Fatalf("create project %s: status=%d body=%s", project, created.Code, created.Body.String())
		}
	}
	issue := createdIssue(t, "file another project's issue", rig.asPerson(t, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "OTH", "title": "Another project's issue", "force": true,
	})).Key
	path := "/api/v1/issues/" + issue + "/role-holders"
	const daemonToken, roleToken, unscopedDaemonToken = "a-daemon-token", "a-role-token-holding-legion-status", "a-daemon-token-holding-no-legion-status"
	rig.broker.Says(daemonToken, liveDaemonToken(caller.jkt))
	role := liveNamedToken(caller.jkt)
	role.Scope = ciphertoken.ScopeLegionStatus
	rig.broker.Says(roleToken, role)
	unscoped := liveDaemonToken(caller.jkt)
	unscoped.Scope = "dispatch.write"
	rig.broker.Says(unscopedDaemonToken, unscoped)

	set := []issueRoleHolder{{Role: "tester", Session: "ses-a"}, {Role: "implementer", Session: "ses-b"}}
	published := rig.serve(caller.presenting(t, http.MethodPut, path, daemonToken, map[string]any{"holders": set}))
	requireTaken(t, "the publication of another project's daemon", published, http.StatusOK)
	stored := readStoredRoleHolders(t, rig.database, issue)
	requireStoredRoleHolders(t, stored, set, true)

	for _, token := range []string{roleToken, unscopedDaemonToken} {
		t.Run(token, func(t *testing.T) {
			response := rig.serve(caller.presenting(t, http.MethodPut, path, token, map[string]any{
				"holders": []issueRoleHolder{{Role: "tester", Session: "ses-c"}},
			}))
			if code, _ := refusalOf(t, response); response.Code != http.StatusForbidden || code != "ROLE_HOLDER_FORBIDDEN" {
				t.Fatalf("status=%d body=%s, want 403 ROLE_HOLDER_FORBIDDEN", response.Code, response.Body.String())
			}
			if after := readStoredRoleHolders(t, rig.database, issue); !sameStoredRoleHolders(after, stored) {
				t.Errorf("the refused publication left %+v, want %+v", after, stored)
			}
		})
	}
}

// A body that is not the whole set of an issue is refused before the database sees it, and an
// issue that Dispatch does not know is refused with the code the daemon ends a publication on.
func TestARoleHoldersPublicationRefusesWhatIsNoSet(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)

	refused := map[string]map[string]any{
		"no holders":              {"actor": daemonSessionOf("ACME")},
		"the role controller":     {"holders": []issueRoleHolder{{Role: "controller", Session: "ses-a"}}, "actor": daemonSessionOf("ACME")},
		"a role with a capital":   {"holders": []issueRoleHolder{{Role: "Checker", Session: "ses-a"}}, "actor": daemonSessionOf("ACME")},
		"a role of 33 characters": {"holders": []issueRoleHolder{{Role: "c" + strings.Repeat("h", 32), Session: "ses-a"}}, "actor": daemonSessionOf("ACME")},
		"an empty session":        {"holders": []issueRoleHolder{{Role: "tester", Session: "  "}}, "actor": daemonSessionOf("ACME")},
		"a role named twice": {"holders": []issueRoleHolder{
			{Role: "tester", Session: "ses-a"}, {Role: "tester", Session: "ses-b"},
		}, "actor": daemonSessionOf("ACME")},
		"a session named twice": {"holders": []issueRoleHolder{
			{Role: "tester", Session: "ses-a"}, {Role: "implementer", Session: "ses-a"},
		}, "actor": daemonSessionOf("ACME")},
	}
	for name, body := range refused {
		response := putRoleHoldersAs(t, handler, issue, body)
		code, _ := refusalOf(t, response)
		if response.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" {
			t.Errorf("%s: status=%d body=%s, want 400 INVALID_ROLE_HOLDER", name, response.Code, response.Body.String())
		}
	}
	if count := countRoleHolders(t, database); count != 0 {
		t.Fatalf("issue_role_holders holds %d rows after the refusals, want 0", count)
	}

	unknown := putRoleHoldersAs(t, handler, "ACME-999", map[string]any{"holders": []issueRoleHolder{}, "actor": daemonSessionOf("ACME")})
	if code, _ := refusalOf(t, unknown); unknown.Code != http.StatusNotFound || code != "ISSUE_NOT_FOUND" {
		t.Fatalf("an unknown issue: status=%d body=%s, want 404 ISSUE_NOT_FOUND", unknown.Code, unknown.Body.String())
	}
}

// The tester's production check comes after the close, so a closed issue takes its role holders.
func TestAClosedIssueTakesItsRoleHolders(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	setIssueStatus(t, handler, issue, "done")

	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "tester", Session: "ses-a"}})
	requireHeldRole(t, database, issue, "ses-a", "tester")
}

// A role the deployment defines holds a role of an issue as Legion's six do (legionclaim.IsRole):
// a set naming checker and linter beside the tester is stored whole, and the read the results route
// makes finds the checker's session. A role is a name of the role grammar, so one of 32 characters
// is taken too. The set reads back with Legion's six in the order of the default steps, then
// every other role by name. The controller, a name with a capital and a name of 33 characters are
// each refused 400 INVALID_ROLE_HOLDER naming the grammar, and the stored set stays as it was.
func TestARoleTheDeploymentDefinesHoldsARoleOfAnIssue(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	longest := "a" + strings.Repeat("b", 31)

	published := publishRoleHolders(t, handler, issue, []issueRoleHolder{
		{Role: "linter", Session: "ses-l"}, {Role: "checker", Session: "ses-c"}, {Role: "tester", Session: "ses-t"}, {Role: longest, Session: "ses-32"},
	})
	want := []issueRoleHolder{{Role: "tester", Session: "ses-t"}, {Role: longest, Session: "ses-32"},
		{Role: "checker", Session: "ses-c"}, {Role: "linter", Session: "ses-l"}}
	pairs := func(answer issueRoleHolders) []issueRoleHolder {
		got := []issueRoleHolder{}
		for _, holder := range answer.Holders {
			got = append(got, issueRoleHolder{Role: holder.Role, Session: holder.Session})
		}
		return got
	}
	if got := pairs(published); !slices.Equal(got, want) {
		t.Fatalf("the publish answered %#v, want %#v", got, want)
	}
	if got := pairs(readRoleHolders(t, handler, issue)); !slices.Equal(got, want) {
		t.Fatalf("the read answered %#v, want %#v", got, want)
	}
	requireHeldRole(t, database, issue, "ses-c", "checker")

	for name, role := range map[string]string{
		"the controller":          "controller",
		"a name with a capital":   "Checker",
		"a name of 33 characters": "c" + strings.Repeat("h", 32),
	} {
		response := putRoleHoldersAs(t, handler, issue, map[string]any{
			"holders": []issueRoleHolder{{Role: "tester", Session: "ses-t2"}, {Role: role, Session: "ses-x"}},
			"actor":   daemonSessionOf("ACME"),
		})
		code, message := refusalOf(t, response)
		if response.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" || !strings.Contains(message, legionclaim.RolePattern) {
			t.Errorf("%s: status=%d body=%s, want 400 INVALID_ROLE_HOLDER naming the role grammar", name, response.Code, response.Body.String())
		}
	}
	if got := pairs(readRoleHolders(t, handler, issue)); !slices.Equal(got, want) {
		t.Fatalf("after the refusals the read answered %#v, want the stored set %#v", got, want)
	}
}

// The set reads back in the order of legionclaim.Roles, the order of the default steps (each
// task names its own), whatever order the publication named them in. The PUT answers in that
// order too. The publication names reviewer, implementer and tester, whose sort by name
// (implementer, reviewer, tester) is not their order (implementer, tester, reviewer).
func TestTheRoleHoldersOfAnIssueReadInWorkflowOrder(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	if none := readRoleHolders(t, handler, issue); none.Issue != issue || none.Holders == nil || len(none.Holders) != 0 {
		t.Fatalf("the read of an issue with no holder answered %#v, want %s with []", none, issue)
	}

	published := publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "reviewer", Session: "ses-r"}, {Role: "implementer", Session: "ses-i"},
		{Role: "tester", Session: "ses-t"}})
	want := []issueRoleHolder{{Role: "implementer", Session: "ses-i"}, {Role: "tester", Session: "ses-t"}, {Role: "reviewer", Session: "ses-r"}}
	pairs := func(answer issueRoleHolders) []issueRoleHolder {
		got := []issueRoleHolder{}
		for _, holder := range answer.Holders {
			got = append(got, issueRoleHolder{Role: holder.Role, Session: holder.Session})
		}
		return got
	}
	if got := pairs(published); !slices.Equal(got, want) {
		t.Fatalf("the publish answered %#v, want %#v", got, want)
	}
	if got := pairs(readRoleHolders(t, handler, issue)); !slices.Equal(got, want) {
		t.Fatalf("the read answered %#v, want %#v", got, want)
	}
	// The deployment's bearer reads it too: the daemon and every pane hold that credential.
	bearer := bearerRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue+"/role-holders", nil)
	if bearer.Code != http.StatusOK {
		t.Fatalf("the bearer's read: status=%d body=%s", bearer.Code, bearer.Body.String())
	}
	if got := pairs(decodeBody[issueRoleHolders](t, bearer)); !slices.Equal(got, want) {
		t.Fatalf("the bearer's read answered %#v, want %#v", got, want)
	}

	unknown := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/ACME-999/role-holders", nil, "alice")
	if code, _ := refusalOf(t, unknown); unknown.Code != http.StatusNotFound || code != "ISSUE_NOT_FOUND" {
		t.Fatalf("the read of an unknown issue: status=%d body=%s, want 404 ISSUE_NOT_FOUND", unknown.Code, unknown.Body.String())
	}
}

// sortedPairs is the set an answer names, as role and session pairs in role order.
func sortedPairs(holders []issueRoleHolderRecord) []issueRoleHolder {
	pairs := []issueRoleHolder{}
	for _, holder := range holders {
		pairs = append(pairs, issueRoleHolder{Role: holder.Role, Session: holder.Session})
	}
	slices.SortFunc(pairs, func(a, b issueRoleHolder) int { return strings.Compare(a.Role, b.Role) })
	return pairs
}

// Two publications of one issue that run at the same time leave one of the two sets, whole, and
// never a mix of both: the route replaces the issue's whole set. Each publication that answers 200
// answers the set that it stored, so the one that finished first answers its own set, and the one
// that finished last leaves its set stored. Eighty rounds, the number the check v-set-whole of
// dispatch://INFRA-3994 names, the three shapes in turn, because one round can pass by the order
// the two happen to run in.
func TestTwoPublicationsOfOneIssueAtOnceLeaveOneWholeSet(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	shapes := []struct {
		name string
		a, b []issueRoleHolder
	}{
		{"disjoint roles", []issueRoleHolder{{Role: "tester", Session: "a1"}}, []issueRoleHolder{{Role: "implementer", Session: "b1"}}},
		{"the same roles, other sessions",
			[]issueRoleHolder{{Role: "implementer", Session: "a2"}, {Role: "tester", Session: "a1"}},
			[]issueRoleHolder{{Role: "implementer", Session: "b2"}, {Role: "tester", Session: "b1"}}},
		{"two sessions that swap roles",
			[]issueRoleHolder{{Role: "implementer", Session: "s1"}, {Role: "tester", Session: "s2"}},
			[]issueRoleHolder{{Role: "implementer", Session: "s2"}, {Role: "tester", Session: "s1"}}},
	}
	for round := range 80 {
		shape := shapes[round%len(shapes)]
		publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "architect", Session: "z0"}})
		sets := [][]issueRoleHolder{shape.a, shape.b}
		codes := make([]int, 2)
		answers := make([][]issueRoleHolder, 2)
		var start, done sync.WaitGroup
		start.Add(1)
		for index, set := range sets {
			done.Add(1)
			go func() {
				defer done.Done()
				start.Wait()
				response := putRoleHoldersAs(t, handler, issue, map[string]any{"holders": set, "actor": daemonSessionOf("ACME")})
				codes[index] = response.Code
				if response.Code == http.StatusOK {
					answers[index] = sortedPairs(decodeBody[issueRoleHolders](t, response).Holders)
				}
			}()
		}
		start.Done()
		done.Wait()
		stored := sortedPairs(readRoleHolders(t, handler, issue).Holders)
		if !slices.Equal(stored, shape.a) && !slices.Equal(stored, shape.b) {
			t.Errorf("%s, round %d: the issue stores %v, want exactly %v or %v", shape.name, round+1, stored, shape.a, shape.b)
		}
		for index, set := range sets {
			if codes[index] != http.StatusOK {
				t.Errorf("%s, round %d: publication %d answered %d, want 200", shape.name, round+1, index, codes[index])
			} else if !slices.Equal(answers[index], set) {
				t.Errorf("%s, round %d: publication %d of %v answered %v, want the set it stored", shape.name, round+1, index, set, answers[index])
			}
		}
	}
}

// A session that Dispatch's own rule does not take as a session id (text.IsSessionID) is refused
// with 400, and so is one so long that the table's unique index could not hold it: no body gives a
// 500, which the daemon would retry with no end. The stored set stays as it was.
func TestASessionThatIsNoSessionIDIsRefused(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	before := []issueRoleHolder{{Role: "tester", Session: "ses-t"}}
	// Characters that do not compress, so Postgres stores the session as long as it is.
	random := rand.New(rand.NewPCG(7, 7))
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	long := make([]byte, 3000)
	for index := range long {
		long[index] = letters[random.IntN(len(letters))]
	}
	for _, session := range []string{"ses\nx", " ses-t", "ses t", "ses\tx", "ses/x", "ses#x", string(long)} {
		publishRoleHolders(t, handler, issue, before)
		response := putRoleHoldersAs(t, handler, issue, map[string]any{
			"holders": []issueRoleHolder{{Role: "reviewer", Session: session}}, "actor": daemonSessionOf("ACME"),
		})
		label := session
		if len(label) > 20 {
			label = label[:20] + "…"
		}
		if code, _ := refusalOf(t, response); response.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" {
			t.Errorf("session %q: status=%d body=%.300s, want 400 INVALID_ROLE_HOLDER", label, response.Code, response.Body.String())
		}
		if stored := sortedPairs(readRoleHolders(t, handler, issue).Holders); !slices.Equal(stored, before) {
			t.Errorf("session %q: the issue stores %v after the refusal, want %v", label, stored, before)
		}
	}

	// The bound itself: a session of exactly maxRoleHolderSessionBytes is stored, and one byte more
	// is refused. Both are well inside what the unique index holds.
	atBound := string(long[:maxRoleHolderSessionBytes])
	publishRoleHolders(t, handler, issue, []issueRoleHolder{{Role: "reviewer", Session: atBound}})
	if stored := sortedPairs(readRoleHolders(t, handler, issue).Holders); len(stored) != 1 || stored[0].Session != atBound {
		t.Fatalf("a session of %d bytes: the issue stores %v, want it stored", len(atBound), stored)
	}
	over := putRoleHoldersAs(t, handler, issue, map[string]any{
		"holders": []issueRoleHolder{{Role: "reviewer", Session: atBound + "x"}}, "actor": daemonSessionOf("ACME"),
	})
	if code, _ := refusalOf(t, over); over.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" {
		t.Fatalf("a session of %d bytes: status=%d body=%.300s, want 400 INVALID_ROLE_HOLDER", len(atBound)+1, over.Code, over.Body.String())
	}
}

// The contract spells a role as the route takes it, a name of the role grammar, in the `pattern` of
// each shape, and lists no enum of roles: the route takes a role the deployment defines, which no
// list names. The tag must spell the pattern legionclaim.IsRole matches.
func TestTheRoleHolderShapesSpellTheRoleGrammar(t *testing.T) {
	t.Parallel()
	for _, shape := range []any{issueRoleHolder{}, issueRoleHolderRecord{}} {
		field, ok := reflect.TypeOf(shape).FieldByName("Role")
		if !ok {
			t.Fatalf("%T has no Role", shape)
		}
		if got, want := field.Tag.Get("pattern"), legionclaim.RolePattern; got != want {
			t.Errorf("%T.Role spells the pattern %q, want %q", shape, got, want)
		}
		if enum, listed := field.Tag.Lookup("enum"); listed {
			t.Errorf("%T.Role lists the roles %q, want no enum: a role the deployment defines is a role of an issue", shape, enum)
		}
	}
}

// Each pair of a publication names its role and its session: the route refuses a pair that leaves
// either out (putIssueRoleHolders), so the contract a caller compiles against requires both. They
// are read from the committed document (committedOpenAPI), from which the TypeScript contract is
// generated, walking from the PUT's own request body to the schema of one pair, so the schema
// read is the one the route takes and not a name that only looks like it.
func TestTheContractRequiresTheRoleAndTheSessionOfEachHolder(t *testing.T) {
	t.Parallel()
	var document map[string]any
	if err := json.Unmarshal(committedOpenAPI(t), &document); err != nil {
		t.Fatalf("read the committed document: %v", err)
	}
	paths, _ := document["paths"].(map[string]any)
	item, _ := paths["/api/v1/issues/{key}/role-holders"].(map[string]any)
	put, _ := item["put"].(map[string]any)
	body, _ := put["requestBody"].(map[string]any)
	content, _ := body["content"].(map[string]any)
	media, _ := content["application/json"].(map[string]any)
	schema, declared := media["schema"].(map[string]any)
	if !declared {
		t.Fatal("the document declares no JSON request body for PUT /api/v1/issues/{key}/role-holders")
	}
	pair := openAPISchemaChild(document, openAPISchemaChild(document, schema, "holders"), "0")
	if reference, names := pair["$ref"].(string); names {
		components, _ := document["components"].(map[string]any)
		schemas, _ := components["schemas"].(map[string]any)
		pair, _ = schemas[strings.TrimPrefix(reference, "#/components/schemas/")].(map[string]any)
	}
	properties, _ := pair["properties"].(map[string]any)
	if _, role := properties["role"]; !role {
		t.Fatalf("the schema of one pair of the PUT's holders is %v, which names no role: the walk reached no pair", pair)
	}
	required := []string{}
	listed, _ := pair["required"].([]any)
	for _, field := range listed {
		name, _ := field.(string)
		required = append(required, name)
	}
	slices.Sort(required)
	if want := []string{"role", "session"}; !slices.Equal(required, want) {
		t.Fatalf("one pair of the PUT's holders requires %q in the committed contract, want %q: the route refuses a pair that leaves either out",
			required, want)
	}
}

// The table's own check on role holds the role grammar the route takes (legionclaim.IsRole), so a
// row the route writes is never refused by the table, a 500, and a row written past the route is
// held to the same rule: a role the deployment defines and a name of 32 characters are stored, and
// the controller, a name with a capital and a name of 33 characters are refused by the check.
func TestTheRoleHoldersTableChecksTheRoleGrammar(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	insert := func(role, session string) error {
		_, err := database.Pool.Exec(context.Background(),
			`insert into issue_role_holders (issue_key, role, session) values ($1, $2, $3)`, issue, role, session)
		return err
	}
	for role, session := range map[string]string{"checker": "ses-c", "a" + strings.Repeat("b", 31): "ses-32"} {
		if err := insert(role, session); err != nil {
			t.Errorf("the table refused the role %q: %v", role, err)
		}
	}
	for _, role := range []string{"controller", "Checker", "c" + strings.Repeat("h", 32)} {
		var refusal *pgconn.PgError
		if err := insert(role, "ses-x"); !errors.As(err, &refusal) || refusal.Code != "23514" {
			t.Errorf("the table answered the role %q with %v, want its check refusing it (23514)", role, err)
		}
	}
}
