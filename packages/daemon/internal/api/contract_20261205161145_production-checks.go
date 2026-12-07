package api

// 20261205161145 production-checks: State and issue records list every open production check,
// oldest first, in productionChecks. The singular check still shows the newest open one.
// closeWait.productionChecks shows each production check that holds the issue's close.
// Older callers keep the singular fields and do not receive either list.
// In verifying, handoff/complete returns 409 CHECK_LOOK_NOT_SERVED on a request without
// checkOpenedAt from a claim that serves a look, even if the request names a commit.
// It records nothing. Only the check role's claim serves a look, so the merger's
// phase completion, which can still be owed in verifying, takes the phase path.
const productionChecksContract = 20261205161145

func init() {
	registerEntry(contractEntry{
		id: productionChecksContract, slug: "production-checks",
		bands: []stateNarrowing{{contract: productionChecksContract, issue: withoutProductionChecks,
			dropped: "the issues' productionChecks and closeWait.productionChecks"}},
	})
}

func withoutProductionChecks(issue Issue) (Issue, bool) {
	moved := len(issue.ProductionChecks) > 0
	issue.ProductionChecks = nil
	if issue.CloseWait != nil && len(issue.CloseWait.ProductionChecks) > 0 {
		wait := *issue.CloseWait
		wait.ProductionChecks = nil
		issue.CloseWait = &wait
		moved = true
	}
	return issue, moved
}
