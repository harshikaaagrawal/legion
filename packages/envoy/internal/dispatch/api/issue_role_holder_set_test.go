package api

import (
	"context"
	"net/http"
	"testing"
)

// publishRoleHolderSessionSet publishes an issue's whole by-session set through PUT
// /api/v2/issues/{key}/role-holder-session-set as the daemon of project ACME does, and answers the set
// stored.
func publishRoleHolderSessionSet(t *testing.T, handler http.Handler, issueKey string, holders []issueRoleHolderSetEntry) issueRoleHolderSet {
	t.Helper()
	response := bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issueKey+"/role-holder-session-set",
		map[string]any{"holders": holders, "actor": daemonSessionOf("ACME")})
	if response.Code != http.StatusOK {
		t.Fatalf("publish %v on %s: status=%d body=%s", holders, issueKey, response.Code, response.Body.String())
	}
	return decodeBody[issueRoleHolderSet](t, response)
}

// readRoleHolderSessionSet reads an issue's stored by-session set back off GET
// /api/v2/issues/{key}/role-holder-session-set.
func readRoleHolderSessionSet(t *testing.T, handler http.Handler, issueKey string) issueRoleHolderSet {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v2/issues/"+issueKey+"/role-holder-session-set", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read the role-holder set of %s: status=%d body=%s", issueKey, response.Code, response.Body.String())
	}
	return decodeBody[issueRoleHolderSet](t, response)
}

// The role-holder-session-set carries the claim each holder holds its role by and whether that claim works the
// role's step, and it holds two sessions of one role: ses-keyed, the keyed agent that works the
// tester's step and the fold's winner, beside ses-own, the tester's own claim that the fold drops.
// The set answers both, ordered by role then session. The /api/v1
// set answers the fold, one session per role — the holder whose claim works the step — with no
// claim, as the release before answered it, and a session that holds a role by either claim reads
// its role (heldRole, the P0 check's read).
func TestV2RoleHolderSessionSetCarriesClaimAndWorksStep(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	set := []issueRoleHolderSetEntry{
		{Role: "architect", Session: "ses-arch", Claim: claimTokenOf(issue, "architect"), WorksStep: true},
		{Role: "tester", Session: "ses-own", Claim: claimTokenOf(issue, "tester")},
		{Role: "tester", Session: "ses-keyed", Claim: claimTokenOf(issue, "implementer"), WorksStep: true},
	}
	published := publishRoleHolderSessionSet(t, handler, issue, set)
	want := []issueRoleHolderSetRecord{
		{Role: "architect", Session: "ses-arch", Claim: claimTokenOf(issue, "architect"), WorksStep: true},
		{Role: "tester", Session: "ses-keyed", Claim: claimTokenOf(issue, "implementer"), WorksStep: true},
		{Role: "tester", Session: "ses-own", Claim: claimTokenOf(issue, "tester"), WorksStep: false},
	}
	if len(published.Holders) != len(want) {
		t.Fatalf("the set answered %+v, want the three holders of %v", published.Holders, want)
	}
	for i, holder := range want {
		got := published.Holders[i]
		if got.Role != holder.Role || got.Session != holder.Session || got.Claim != holder.Claim || got.WorksStep != holder.WorksStep {
			t.Fatalf("holder %d = %+v, want %+v", i, got, holder)
		}
	}
	if read := readRoleHolderSessionSet(t, handler, issue); len(read.Holders) != 3 || read.Holders[1].Session != "ses-keyed" || !read.Holders[1].WorksStep {
		t.Fatalf("the GET answered %+v, want the three holders by session with the keyed tester working the step", read.Holders)
	}

	// The /api/v1 set is the fold: the tester's keyed session, which works the step, and no claim.
	v1 := readRoleHolders(t, handler, issue)
	if len(v1.Holders) != 2 || v1.Holders[0].Role != "architect" || v1.Holders[0].Session != "ses-arch" ||
		v1.Holders[1].Role != "tester" || v1.Holders[1].Session != "ses-keyed" {
		t.Fatalf("the /api/v1 set answered %+v, want the fold architect=ses-arch and tester=ses-keyed", v1.Holders)
	}

	// Both sessions of the tester read their role, the secondary one included.
	requireHeldRole(t, database, issue, "ses-keyed", "tester")
	requireHeldRole(t, database, issue, "ses-own", "tester")
	requireHeldRole(t, database, issue, "ses-arch", "architect")

	// A publication that flips a holder's works_step is a change, and the new value reads back.
	flipped := []issueRoleHolderSetEntry{
		{Role: "architect", Session: "ses-arch", Claim: claimTokenOf(issue, "architect"), WorksStep: true},
		{Role: "tester", Session: "ses-own", Claim: claimTokenOf(issue, "tester"), WorksStep: true},
		{Role: "tester", Session: "ses-keyed", Claim: claimTokenOf(issue, "implementer")},
	}
	moved := publishRoleHolderSessionSet(t, handler, issue, flipped)
	if moved.Holders[1].Session != "ses-keyed" || moved.Holders[1].WorksStep {
		t.Fatalf("after the flip the keyed tester = %+v, want works_step false", moved.Holders[1])
	}
	// The fold now names the tester's own session, which works the step.
	if v1 := readRoleHolders(t, handler, issue); v1.Holders[1].Session != "ses-own" {
		t.Fatalf("after the flip the /api/v1 fold names the tester %s, want ses-own, which now works the step", v1.Holders[1].Session)
	}
}

// The role-holder-session-set route refuses a claim named twice, a claim of another issue, a claim
// that is no claim token, and works_step with no claim, each 400 INVALID_ROLE_HOLDER, and stores
// nothing — the claim checks the by-session route carries.
func TestV2RoleHolderSessionSetRefusesABadClaim(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	tester := claimTokenOf(issue, "tester")
	refused := map[string][]issueRoleHolderSetEntry{
		"a claim named twice": {
			{Role: "tester", Session: "ses-a", Claim: tester},
			{Role: "implementer", Session: "ses-b", Claim: tester},
		},
		"a claim of another issue":       {{Role: "tester", Session: "ses-a", Claim: claimTokenOf("ACME-999", "tester")}},
		"a claim that is no claim token": {{Role: "tester", Session: "ses-a", Claim: "tester"}},
		"works_step with no claim":       {{Role: "tester", Session: "ses-a", WorksStep: true}},
	}
	for name, holders := range refused {
		response := bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issue+"/role-holder-session-set",
			map[string]any{"holders": holders, "actor": daemonSessionOf("ACME")})
		code, _ := refusalOf(t, response)
		if response.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" {
			t.Errorf("%s: status=%d body=%s, want 400 INVALID_ROLE_HOLDER", name, response.Code, response.Body.String())
		}
	}
	if set := readRoleHolderSessionSet(t, handler, issue); len(set.Holders) != 0 {
		t.Fatalf("the set holds %+v after the refusals, want none", set.Holders)
	}
}

// role-holder-set's no-op check reads the by-session set, so a role-holder-set PUT equal to the
// one-session-per-role fold, but not to the whole by-session set, is a change: it clears a session
// the fold hides. Here two testers are published by session, ses-a working the step (the fold's
// winner) and ses-b not (the fold drops it); the role-holder-set PUT of ses-a alone, which equals
// the fold, removes ses-b. A check reading only issue_role_holders answers 200 and leaves
// ses-b.
func TestRoleHolderSetClearsASessionTheFoldHides(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	tok := claimTokenOf(issue, "tester")
	publishRoleHolderSessionSet(t, handler, issue, []issueRoleHolderSetEntry{
		{Role: "tester", Session: "ses-a", Claim: tok, WorksStep: true},
		{Role: "tester", Session: "ses-b"},
	})
	requireHeldRole(t, database, issue, "ses-b", "tester")

	response := bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issue+"/role-holder-set",
		map[string]any{"holders": []issueRoleHolder{{Role: "tester", Session: "ses-a"}}, "actor": daemonSessionOf("ACME")})
	if response.Code != http.StatusOK {
		t.Fatalf("role-holder-set of the fold: status=%d body=%s", response.Code, response.Body.String())
	}
	requireHeldRole(t, database, issue, "ses-b", "")
	if set := readRoleHolderSessionSet(t, handler, issue); len(set.Holders) != 1 || set.Holders[0].Session != "ses-a" {
		t.Fatalf("after the role-holder-set the by-session set holds %+v, want ses-a alone", set.Holders)
	}
}

// role-holder-set folds to one session per role, so a role named twice is refused 400, as the
// /api/v1 route refuses it (its shape's oneSessionPerRole on). Control: the shape with
// oneSessionPerRole off takes the doubled role.
func TestRoleHolderSetRefusesADoubledRole(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	response := bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issue+"/role-holder-set",
		map[string]any{"holders": []issueRoleHolder{
			{Role: "tester", Session: "ses-a"}, {Role: "tester", Session: "ses-b"},
		}, "actor": daemonSessionOf("ACME")})
	code, _ := refusalOf(t, response)
	if response.Code != http.StatusBadRequest || code != "INVALID_ROLE_HOLDER" {
		t.Fatalf("a doubled role to role-holder-set: status=%d body=%s, want 400 INVALID_ROLE_HOLDER", response.Code, response.Body.String())
	}
	if set := readRoleHolderSessionSet(t, handler, issue); len(set.Holders) != 0 {
		t.Fatalf("after the refusal the by-session set holds %+v, want none", set.Holders)
	}
}

// A mixed roll can drift the fold from the by-session set: a by-session publication stores
// {architect ses-k (claim, works_step), architect ses-o} and the fold stores ses-k; then a write
// of the release before removes ses-k from issue_role_holders, and the mirror trigger's DELETE arm
// removes ses-k from the by-session set too, leaving ses-o there alone and the fold with no
// architect. Both v2 routes' checks for an unchanged set compare the body with the by-session set
// and the stored fold with the fold of that set, so a PUT of {architect ses-o}, equal to the
// by-session set, is a change that rewrites the fold to name ses-o. Control: a check that compares
// the by-session set alone answers 200 and leaves the fold with no architect.
func TestRoleHolderV2ChecksRepairADriftedFold(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		route string
		body  any
	}{
		{"role-holder-set", "/role-holder-set", []issueRoleHolder{{Role: "architect", Session: "ses-o"}}},
		{"role-holder-session-set", "/role-holder-session-set", []issueRoleHolderSetEntry{{Role: "architect", Session: "ses-o"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler, database, _ := newTestServer(t, testServerOptions{})
			issue := roleHolderIssue(t, handler)
			// ses-k works the step by its claim (the fold's winner); ses-o holds none (the fold drops it).
			publishRoleHolderSessionSet(t, handler, issue, []issueRoleHolderSetEntry{
				{Role: "architect", Session: "ses-k", Claim: claimTokenOf(issue, "architect"), WorksStep: true},
				{Role: "architect", Session: "ses-o"},
			})
			// The release before's own write of a set that names no holder: its delete of the omitted
			// pairs, with no legion.role_holders_by_session setting, so the mirror trigger fires.
			if _, err := database.Pool.Exec(context.Background(), `
				delete from issue_role_holders
				where issue_key = $1
				  and (role, session) not in (select * from unnest($2::text[], $3::text[]))
			`, issue, []string{}, []string{}); err != nil {
				t.Fatalf("the release before's write removing ses-k: %v", err)
			}
			requireHeldRole(t, database, issue, "ses-k", "")
			if v1 := readRoleHolders(t, handler, issue); len(v1.Holders) != 0 {
				t.Fatalf("the fold names %+v after the drift, want no architect", v1.Holders)
			}
			if set := readRoleHolderSessionSet(t, handler, issue); len(set.Holders) != 1 || set.Holders[0].Session != "ses-o" {
				t.Fatalf("the by-session set holds %+v after the drift, want ses-o alone", set.Holders)
			}

			response := bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issue+tc.route,
				map[string]any{"holders": tc.body, "actor": daemonSessionOf("ACME")})
			if response.Code != http.StatusOK {
				t.Fatalf("%s of ses-o: status=%d body=%s", tc.name, response.Code, response.Body.String())
			}
			if v1 := readRoleHolders(t, handler, issue); len(v1.Holders) != 1 || v1.Holders[0].Role != "architect" || v1.Holders[0].Session != "ses-o" {
				t.Fatalf("the fold names %+v after the %s of ses-o, want architect ses-o", v1.Holders, tc.name)
			}
		})
	}
}
