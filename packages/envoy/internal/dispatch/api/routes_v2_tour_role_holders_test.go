package api

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

func init() { addTourSteps("role-holders", roleHoldersTourSteps) }

// roleHoldersTourSteps are the route tour's steps of an issue's role holders: the read, the
// publication the issue's daemon makes, and that publication again naming the stored set in
// another order.
func roleHoldersTourSteps() []tourStep {
	issueMissing := []tourMissing{{Param: "key", Value: "NOPE-404", Code: apicode.IssueNotFound}}
	return []tourStep{
		{
			Method: http.MethodGet, Pattern: "/issues/{key}/role-holder-set", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return tourRequest{Path: map[string]string{"key": tour.issue(t).Key}, As: tourPerson("alice")}
			},
			Missing: issueMissing,
		},
		{
			Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-set", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return roleHolderPublication(tour.issue(t), tourHolders)
			},
			Missing: issueMissing,
		},
		{
			Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-set", Name: "the set it holds, in another order",
			Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				issue := tour.issue(t)
				tour.publishRoleHolders(t, issue, tourHolders)
				return roleHolderPublication(issue, reversedTour(tourHolders))
			},
			Missing: issueMissing,
		},
		{
			Method: http.MethodGet, Pattern: "/issues/{key}/role-holder-session-set", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return tourRequest{Path: map[string]string{"key": tour.issue(t).Key}, As: tourPerson("alice")}
			},
			Missing: issueMissing,
		},
		{
			Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-session-set", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				issue := tour.issue(t)
				return roleHolderPublication(issue, tourSessionHolders(issue))
			},
			Missing: issueMissing,
		},
		{
			Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-session-set", Name: "the set it holds, in another order",
			Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				issue := tour.issue(t)
				holders := tourSessionHolders(issue)
				tour.publishRoleHolderSessionSet(t, issue, holders)
				return roleHolderPublication(issue, reversedTour(holders))
			},
			Missing: issueMissing,
		},
	}
}

// tourHolders is the set the tour publishes: two roles, in workflow order.
var tourHolders = []issueRoleHolder{
	{Role: "implementer", Session: "ses-tour-implementer"},
	{Role: "tester", Session: "ses-tour-tester"},
}

// tourSessionHolders is the by-session set the tour publishes to issue's session-set route. Two
// sessions hold the tester: ses-tour-tester-a works the step by its claim, so the fold names it
// over ses-tour-tester-z, which wins the session tie-break; the lock-held test asserts the fold
// names the works-step session.
func tourSessionHolders(issue tourIssue) []issueRoleHolderSetEntry {
	return []issueRoleHolderSetEntry{
		{Role: "implementer", Session: "ses-tour-implementer"},
		{Role: "tester", Session: "ses-tour-tester-a", Claim: claimTokenOf(issue.Key, "tester"), WorksStep: true},
		{Role: "tester", Session: "ses-tour-tester-z"},
	}
}

// reversedTour is holders in the opposite order, holders itself left as it was.
func reversedTour[T any](holders []T) []T {
	turned := slices.Clone(holders)
	slices.Reverse(turned)
	return turned
}

// roleHolderPublication is the publication of holders on issue as its project's Legion daemon sends
// it: the shared token, naming the daemon's session in actor. holders is a v1 set or a by-session
// set, whichever the route takes.
func roleHolderPublication[T any](issue tourIssue, holders []T) tourRequest {
	return tourRequest{
		Path: map[string]string{"key": issue.Key},
		Body: map[string]any{
			"holders": holders,
			"actor":   map[string]any{"kind": "session", "id": legionDaemonSessionOf(issue.Key)},
		},
		As: tourBearer("agent-token"),
	}
}

// publishRoleHolders stores holders as issue's set through the /api/v2 route, answering the set
// stored.
func (tour *routeTour) publishRoleHolders(t *testing.T, issue tourIssue, holders []issueRoleHolder) issueRoleHolders {
	t.Helper()
	published := tour.send(t, tour.stepRoute(t, tourStep{Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-set"}),
		roleHolderPublication(issue, holders), "")
	if published.Code != http.StatusOK {
		t.Fatalf("publish the role holders of %s: %d %s", issue.Key, published.Code, published.Body.String())
	}
	return decodeBody[issueRoleHolders](t, published)
}

// answersWhileTheIssueLockIsHeld serves republished while another transaction holds issue's owner
// lock, the lock a role-holder write takes before it reads the set (store.LockOwnerAndRead), and
// answers the recorder. A no-op publication answers at once; one that would write waits on the
// lock, which the 10 s timeout catches as a failure. The caller decodes and compares the answer.
func (tour *routeTour) answersWhileTheIssueLockIsHeld(t *testing.T, issueKey string, republished *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	holding, err := tour.database.Pool.Begin(t.Context())
	if err != nil {
		t.Fatalf("begin the transaction that holds the issue: %v", err)
	}
	defer holding.Rollback(t.Context())
	if err := store.LockOwner(t.Context(), holding, store.IssueOwner(issueKey)); err != nil {
		t.Fatalf("take the issue's owner lock: %v", err)
	}
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() { answered <- tour.serve(republished) }()
	select {
	case again := <-answered:
		return again
	case <-time.After(10 * time.Second):
		_ = holding.Rollback(t.Context())
		<-answered
		t.Fatal("the publication waited on the issue's owner lock: it wrote, where an equal publication writes nothing")
		return nil
	}
}

// TestV2RoleHoldersPublicationOfTheStoredSetWritesNothing: a publication naming the set an issue
// already holds, in any order, is the no-op PUT. It answers the stored set as it stands, each
// pair's recorded_at kept, and makes no write: it answers while another transaction holds the
// issue's owner lock, which a write takes before it reads the set (store.LockOwnerAndRead). A
// publication that moves one role to another session is a change, and stores it.
func TestV2RoleHoldersPublicationOfTheStoredSetWritesNothing(t *testing.T) {
	t.Parallel()
	tour := newRouteTour(t)
	route := tour.stepRoute(t, tourStep{Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-set"})
	issue := tour.issue(t)
	stored := tour.publishRoleHolders(t, issue, tourHolders)

	republished := tour.request(t, route, roleHolderPublication(issue, reversedTour(tourHolders)), "")
	again := tour.answersWhileTheIssueLockIsHeld(t, issue.Key, republished)
	if again.Code != http.StatusOK {
		t.Fatalf("the stored set again, in another order: %d %s, want 200 with the set", again.Code, again.Body.String())
	}
	if answer := decodeBody[issueRoleHolders](t, again); !sameRoleHolderAnswer(answer, stored) {
		t.Fatalf("the stored set again answered %+v, want the set as it was stored, %+v", answer, stored)
	}

	moved := tour.publishRoleHolders(t, issue, []issueRoleHolder{tourHolders[0], {Role: "tester", Session: "ses-tour-tester-2"}})
	kept := issueRoleHolders{Issue: stored.Issue, Holders: stored.Holders[:1]}
	if len(moved.Holders) != 2 || !sameRoleHolderAnswer(issueRoleHolders{Issue: moved.Issue, Holders: moved.Holders[:1]}, kept) ||
		moved.Holders[1].Session != "ses-tour-tester-2" || !moved.Holders[1].RecordedAt.After(stored.Holders[1].RecordedAt) {
		t.Fatalf("the tester moved to another session answered %+v, want the implementer kept as stored (%+v) and the tester's new session recorded anew",
			moved.Holders, stored.Holders[0])
	}
}

// TestV2RoleHoldersPublicationOfAStoredSetWithDeploymentRolesWritesNothing: #6139 lets a set name
// roles the deployment defines, which the set stores and answers after Legion's roles, by name. A
// publication naming such a set again, in another order, is the same no-op PUT: it answers while
// another transaction holds the issue's owner lock, which a write takes before it reads the set
// (store.LockOwnerAndRead).
func TestV2RoleHoldersPublicationOfAStoredSetWithDeploymentRolesWritesNothing(t *testing.T) {
	t.Parallel()
	tour := newRouteTour(t)
	route := tour.stepRoute(t, tourStep{Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-set"})
	issue := tour.issue(t)
	holders := []issueRoleHolder{
		{Role: "zeta-fan", Session: "ses-tour-zeta"},
		{Role: "tester", Session: "ses-tour-tester"},
		{Role: "audit", Session: "ses-tour-audit"},
		{Role: "implementer", Session: "ses-tour-implementer"},
	}
	stored := tour.publishRoleHolders(t, issue, holders)

	republished := tour.request(t, route, roleHolderPublication(issue, reversedTour(holders)), "")
	again := tour.answersWhileTheIssueLockIsHeld(t, issue.Key, republished)
	if again.Code != http.StatusOK {
		t.Fatalf("the stored set again, in another order: %d %s, want 200 with the set", again.Code, again.Body.String())
	}
	if answer := decodeBody[issueRoleHolders](t, again); !sameRoleHolderAnswer(answer, stored) {
		t.Fatalf("the stored set again answered %+v, want the set as it was stored, %+v", answer, stored)
	}
}

// publishRoleHolderSessionSet stores holders as issue's by-session set through the role-holder-
// session-set route, answering the set stored.
func (tour *routeTour) publishRoleHolderSessionSet(t *testing.T, issue tourIssue, holders []issueRoleHolderSetEntry) issueRoleHolderSet {
	t.Helper()
	published := tour.send(t, tour.stepRoute(t, tourStep{Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-session-set"}),
		roleHolderPublication(issue, holders), "")
	if published.Code != http.StatusOK {
		t.Fatalf("publish the by-session set of %s: %d %s", issue.Key, published.Code, published.Body.String())
	}
	return decodeBody[issueRoleHolderSet](t, published)
}

// TestV2RoleHolderSessionSetPublicationOfTheStoredSetWritesNothing: a by-session publication naming
// the set an issue already holds, in another order, is the no-op PUT. It answers the stored set and
// makes no write: it answers while another transaction holds the issue's owner lock, which a write
// takes before it reads the set (store.LockOwnerAndRead). A putChangesNothing that always answered
// false would take the lock and block.
func TestV2RoleHolderSessionSetPublicationOfTheStoredSetWritesNothing(t *testing.T) {
	t.Parallel()
	tour := newRouteTour(t)
	route := tour.stepRoute(t, tourStep{Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-session-set"})
	issue := tour.issue(t)
	holders := tourSessionHolders(issue)
	stored := tour.publishRoleHolderSessionSet(t, issue, holders)
	// The assertion below guards that the fold names the tester's works-step session, ses-tour-tester-a,
	// over ses-tour-tester-z, which wins the session tie-break. The write and the no-op check both
	// compute the fold with foldRoleHolders, so they agree and the republication writes nothing; a
	// check whose fold differed from the write's, naming a session the stored fold does not, would
	// read the stored fold as drifted and block on the held lock below.
	if fold := readRoleHolders(t, tour.handler, issue.Key); len(fold.Holders) != 2 ||
		fold.Holders[1].Role != "tester" || fold.Holders[1].Session != "ses-tour-tester-a" {
		t.Fatalf("the fold names %+v, want implementer and the tester's works-step session ses-tour-tester-a", fold.Holders)
	}

	republished := tour.request(t, route, roleHolderPublication(issue, reversedTour(holders)), "")
	again := tour.answersWhileTheIssueLockIsHeld(t, issue.Key, republished)
	if again.Code != http.StatusOK {
		t.Fatalf("the stored by-session set again, in another order: %d %s, want 200 with the set", again.Code, again.Body.String())
	}
	if answer := decodeBody[issueRoleHolderSet](t, again); !sameRoleHolderSetAnswer(answer, stored) {
		t.Fatalf("the stored by-session set again answered %+v, want the set as it was stored, %+v", answer, stored)
	}
}

// sameRoleHolderSetAnswer reports whether two by-session answers name one issue and one set, each
// pair recorded at one instant, with its claim and works_step (the members putChangesNothing, the
// no-op check, compares).
func sameRoleHolderSetAnswer(left, right issueRoleHolderSet) bool {
	return left.Issue == right.Issue && slices.EqualFunc(left.Holders, right.Holders, func(a, b issueRoleHolderSetRecord) bool {
		return a.Role == b.Role && a.Session == b.Session && a.Claim == b.Claim && a.WorksStep == b.WorksStep && a.RecordedAt.Equal(b.RecordedAt)
	})
}

// sameRoleHolderAnswer reports whether two answers name one issue and one set, each pair recorded
// at one instant (sameRoleHolders, which a write compares by, reads the pairs alone).
func sameRoleHolderAnswer(left, right issueRoleHolders) bool {
	return left.Issue == right.Issue && slices.EqualFunc(left.Holders, right.Holders, func(a, b issueRoleHolderRecord) bool {
		return a.Role == b.Role && a.Session == b.Session && a.RecordedAt.Equal(b.RecordedAt)
	})
}
