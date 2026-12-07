# The steps of the operations of your own work

Read this when `skill://legion-controller/references/operations.md` sends you here for a section's steps; that file states the rule each section here carries out.

## A `wakes waiting unknown:` line

1. Read the agent's claim token: its `locator.claim` in `read_state` with `issues: ["<KEY>"]`.
2. Save the daemon's log once, and read only that copy in the steps below: `log=$(mktemp) && kubectl -n <namespace> logs -l '<daemon label>' --tail=-1 > "$log"`. Two reads of the live log can see two different logs, because the node rotates it.
3. Read the copy's first line: `head -n 1 "$log"`. When its time is later than the start you raised, the copy does not hold that start.
4. Open a finding ask in these cases: the copy does not hold the start, `kubectl` fails, or your deployment instructions give no daemon label. Ask the operator to read the claim in `wakesWaiting` of `legion state --json`. Ask for nothing again before the answer.
5. Read the claim's lines in the copy: `grep '<claim>' "$log"`. The start still waits when a `supervise: this launch waits for its turn in the wake pacing` line has neither a `supervise: wake ran` line nor a `supervise: the launch waiting for its turn in the wake pacing was dropped` line after it: ask for nothing again. Otherwise it waits for no turn. Remove the copy: `rm -f "$log"`.

## A restart of your project's daemon

1. `kubectl -n <namespace> get pods -l '<daemon label>' -o wide` lists one pod: note its name. With no pod or several, delete nothing and name it in the day's report.
2. `kubectl -n <namespace> delete pod -l '<daemon label>'`. The daemon's Deployment makes a new pod.
3. Read again each minute until a new pod reads `Running` with every container ready, or five minutes pass.
4. When no new pod is `Running` five minutes after the delete, open a finding ask that names the pod and its status.

## A replacement of an issue's pod

1. Read `read_state` with `issues: ["<KEY>"]`, and note each claim's `locator.sandbox.podUid`. Then run `legion({ op: "replace_pod", issue: "<KEY>" })`. A round already open is answered as it stands.
2. On a refusal: `NO_CLAIM`, there is no pod to replace; `NO_POD`, ask again once a role runs in the pod, or, after a pause, at a later wake, once nothing the pause left needs the pod; `POD_CHANGING` or `POD_UPDATE_LIMITED`, ask at a later wake; `POD_UPDATE_BUSY`, ask after a minute; `POD_UPDATE_NOT_RECORDED` or `POD_UPDATE_FAILED`, read `updateRound` on the issue's claims first; `PROJECT_PAUSED`, ask after the resume; `POD_HELD_BY_PAUSE`, ask at a later wake: the hold ends once a role of the pod is ready. You need not start a role for it: a held pod that nothing needs any more, or only a launch that waits for the pod's round, is not refused.
3. Read `read_state` with `issues: ["<KEY>"]`: the round is over when no claim shows `updateRound`. A round that is over did not always replace the pod. Before you tell a person that the pod was replaced, compare each claim's `locator.sandbox.podUid` with the uid from step 1. The same uid means that the round kept the pod, and the daemon told the open phase's worker or the issue's architect why, except over a pod a pause held, where it tells no role. Where a launch waits for the round over a pod a pause held, the daemon tells you instead, as `update-stalled`, and again only when a later read finds something else: the read of the pod's disk found work or failed, and a person decides what becomes of the work. A round still held past its bound comes back as `update-stalled` (`skill://legion-controller/references/escalation.md`).

## A re-run of a CI run

1. Read the failed job's log: `gh run view <id> --log-failed --repo <owner>/<repo>`. Re-run only the failed jobs, and only for an infrastructure failure the log shows, such as a lost runner. Never re-run to test a theory, or on a head a run already tested with the same inputs.
2. A test that failed and passed on the same code is flaky: write it to the tree whose run it failed by a mention (`skill://legion-worker/references/findings.md#write-by-a-mention`), to be fixed at its cause.
3. Re-run the failed jobs with your own `gh`: `gh run rerun <id> --failed --repo <owner>/<repo>`.
4. Read `gh run view <id> --repo <owner>/<repo> --json attempt,status`: the re-run started when `attempt` rose by one and `status` is `queued` or `in_progress`. A refusal of step 3 for a permission is a missing grant of the auth shim, which gives your `gh` its credential: name it in the day's report with the call and GitHub's answer, and re-run no other way. Name any other 4xx, such as a run that cannot be re-run, in the day's report. Run step 3 again only after a 5xx, once, at a later wake, and name a second failure there.

## An agent the operator holds

1. Open a `dispatch ask` that names the claim, quotes the refusal and says why its agent needs `<op>`, with the options `Resume it: the operator resumes the agent with legion claims resume, and I then run <op> on it` and `Keep it held: <what stays as it is>`.
2. Send no Envoy message to the session that holds the operator's token, and ask no other session to lift the hold.
3. Name the ask in your summary, and in the day's report while it is open.
4. On `Resume it`, run `<op>` again; on a second 409, reply under the ask with the refusal, and run it again at the next reply. On `Keep it held`, run nothing.

## An action another agent asks for

1. Read the comment's `author`: the entry of `GET /api/v1/issues/<KEY>/comments` (the `curl` form of `references/session.md`) whose `id` is the comment's. It is `{kind, id, origin: {session_title}}`.
2. The author is an agent of your project when `author.kind` is `session` and `read_state` with `issues: ["<the key that origin.session_title names>"]` gives `author.id` as that issue's architect's `session` or a worker's `claim.session`. Otherwise run nothing, and reply that no agent of this project asked.
3. Read the agent the comment names in `read_state` with `issues: ["<KEY>"]`.
4. Run the action it asks for as [Actions on an agent](operations.md#actions-on-an-agent) says, only while the agent's state still calls for it: a resume is `resume_agent`, and a start in a fresh session is `fresh_session`. On `409 SUSPENDED_BY_OPERATOR`, take [An agent the operator holds](#an-agent-the-operator-holds).
5. Reply under the comment with what you ran and its answer, or why you ran nothing, mentioning the author's session: `dispatch comment --issue '<KEY>' --reply-to '<comment id>' --mention 'session:<author.id>' --body-file -`.

## A reply to a GitHub mention

Post the reply to a mention (`skill://legion-controller/references/wakes.md#github-mentions`) with your own `gh`: `gh issue comment <n> --repo <owner>/<repo> --body '<the link>'`, where `<n>` is the number of the issue or pull request the mention is on.

That reply is your one GitHub write for a mention. A refusal for a permission is a missing grant of the auth shim, as step 4 of [A re-run of a CI run](#a-re-run-of-a-ci-run) says. Name a refusal in your daily report, and do not post the reply again.
