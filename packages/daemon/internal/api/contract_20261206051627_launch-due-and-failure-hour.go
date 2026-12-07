package api

// 20261206051627 launch-due-and-failure-hour: four things both sides read change meaning, and no
// shape of the state or of a request moves, so the entry adds no row to any table.
//
// First, the `dueAt` of a paced wake, in `GET /legion/v1/state`'s `wakesWaiting` and in a claim
// view's `wake`, counts each turn ahead of the wake at the pace the limiter keeps, its interval
// plus the mean of its jitter (wakepace.Limiter.Pace), where it counted the interval alone. It is
// still the estimate entry 20261125211005 names, and a wake that no later wake passes and that no
// wake ahead of it leaves now runs close to it rather than about a third later.
//
// Second, a claim whose launches failed `launch_failure_limit` times within the hour is launched no
// more in that hour, and its launch holds no place in either queue of the pacing. Its claim view's
// `wake` names that launch with the kind `launch-held`, whose `dueAt` is the moment the hold ends,
// the oldest of those failures an hour old, which no change to the queues moves. `wakesWaiting`
// does not list it: it is every wake the pacing holds, and a held launch takes no turn, so a role
// that fails at every start does not keep the list from emptying when a wave has gone out.
//
// Third, a retry a person or the controller asks starts the claim's count of the hour over and
// launches it at once. `POST /legion/v1/claims/fresh-session`, and `POST
// /legion/v1/operator/claims/{token}/retry` with or without `freshSession`, of a claim that waits
// `launching` with no process under that hold, proceed and launch it, in a new session where asked,
// where the fresh session answered `409 CLAIM_UNSETTLED` and the retry was refused because the claim
// had not failed. `POST /legion/v1/agents/retry` reaches such a claim the same way.
//
// Fourth, a retry of a failed or retired phase worker, through those routes, empties the claim's
// count of the hour before it starts the issue's phase again, so the worker launches at that start
// rather than waiting out the hour.
const launchDueAndFailureHourContract = 20261206051627

func init() {
	registerEntry(contractEntry{id: launchDueAndFailureHourContract, slug: "launch-due-and-failure-hour"})
}
