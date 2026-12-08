---
title: Delivery timeline intake and reconcile
parent: dispatch-deploys
depends_on: [contracts, envoy-listener, dispatch-github, dispatch-duty, dispatch-events, dispatch-model, dispatch-refs, dispatch-store]
paths: [packages/envoy/internal/dispatch/delivery, packages/envoy/internal/dispatch/mergewindow, packages/envoy/internal/dispatch/prclose]
---
The Delivery page's record of pull requests, workflow runs and deploys, kept from GitHub two ways.
The intakes consume GitHub notifications from NATS on durable consumers (one binder per durable, the other process standing by): `Intake` checks each message's subject before decoding anything, and runs pull requests and workflow runs at once up to the consumer's `MaxAckPending`, in delivery order per pull request or run; `StopDelivering` hands its queued messages back to NATS for the next holder.
`Intake` also hands each push of a branch to the architecture importer, while delivery settings are saved (it runs only then) and as no delivery fact, so a component source is imported when its branch moves; it reaches the importer through `PushImports`, an interface this package declares, so the package imports no `architecture` package (`cmd/dispatch` passes the importer to `StartIntakes`).
Both intakes route by one `SettingsCache`, read at start and again when `delivery_settings_changed` notifies `dispatch_delivery_settings` (migration 0156).
The reconcile (`Reconcile.Run`) is a five-minute timer loop (`duty.RunJittered`, lease `delivery-reconcile`) that catches up what no webhook delivered, since GitHub has no feed of what was missed; `measures` computes the DORA and pipeline figures from the stored rows.
The unowned P0 measure and the open P0 set (`ListUnownedP0`, `CountUnownedP0`, `OpenP0Keys`) count an issue that inherits P0 beside one whose own priority is 0, live at each read: each statement starts with `openP0Descent` (`unowned.go`), which takes the issues whose own priority is 0 through `issues_open_p0` and `issues_done_p0` and descends through `issues_parent_key` to each issue under them that takes that P0.
It reaches NATS through the listener's bus client (`envoy-listener`), GitHub through the App client (`dispatch-auth`), and decodes envelopes with the generated Go contracts (`contracts`).

With `DISPATCH_CLOSE_PULL_REQUESTS=on`, `prclose` runs after the head refresh even without delivery settings.
It considers attributed pull requests from branches in the same repository: those whose own issue is `done` or has been in `backlog` for at least an hour and has no unfinished Legion phase, and those of other issues that advance a live priority, have no running Legion tree or live or unresponsive session claim, and have not changed on GitHub for more than seven days.
Locked conversations and archived repositories cannot be closed by the step.
An idle priority close needs the Envoy client to check session claims.
Each pass reads at most 20 pull requests afresh and records at most five closes.
It tries unfinished attempts with no refusal first, then new status and idle entries, then deferred attempts, oldest refusal first.
Locked or archived pull requests are deferred, and a new fork entry is marked dropped.
Before retrying a write, the step reads the pull request, recovers a missing comment ID from the App's marker, and repairs any completed close before checking eligibility again.
The marker search starts one minute before the attempt.
`pull_request_closes` holds one attempt per pull request, issue, rule and entry.
It saves the issue status that Dispatch checked before its latest close request, or the status when it created the attempt if it sent no close request.
The close event uses the status saved with the request that closed the pull request, even if the issue moved before repair.
On a closed pull request with a recorded comment, Dispatch reads GitHub's issue events with its read token.
It records the close on the original issue only if the newest close event is by the App's bot at or after the comment.
It drops a merged attempt or a closed attempt without that evidence.
If Dispatch sent a close and the pull request is open, the same events tell it whether the App closed it and someone reopened it.
Dispatch records that close without sending a new close request.
The search goes newest first and stops at the first close event for a closed pull request, or the first close by the App for an open one.
It stops without a match at an event older than the comment or the end of the history, and refuses to read more than ten pages.
A GitHub 4xx other than a rate limit clears the sent marker.
A 5xx keeps the marker, which Dispatch clears if the pull request is open and the events show no close by the App.
If an open attempt is no longer eligible, Dispatch drops it if it has a comment or deletes it if it has none.
Closed and dropped entries are not retried.
The comment explains the reason and how to keep the pull request; Dispatch posts it before closing and records the close and the issue's `issue.pull_request_closed` event in one transaction.
The two GitHub writes use a token for one repository with `pull_requests: write` alone, apart from GitHub's implicit `metadata: read`, minted only after checking the installation's grant.
A missing write grant is kept for the whole installation and logged once per pass without failing it.
Once Dispatch knows the grant is missing, only a stored closed head or an attempt with a sent close gets a fresh read.
An attempt whose sent close did not apply costs one fresh read and one issue-events lookup before Dispatch clears the sent marker and skips later reads once it knows the grant is missing.
The step is off when the setting is unset.

The views in `model.go` are what the Delivery page's reads answer: `GET /api/v1/delivery/timeline` and `GET /api/v2/delivery/timeline`, one row of the INFRA-979 tree that keeps its v1 shape in both versions (`OfINFRA979`, `api/routes_versions.go`), and one run with its jobs at `GET /api/v1/delivery/runs/{id}` and `GET /api/v2/deploy-runs/{id}` (`api/route_api_v2_deploy-runs_{id}+get.go`).
The first `legion-envoy` release that carries pull request #4274 serves the `/api/v2` paths; the `/api/v1` paths are deprecated from that release and answer the same until a deployment ends `/api/v1`.

`Intake` records merge window facts for the repositories `DISPATCH_MERGE_WINDOW_REPOS` names (`window_facts.go`, `RecordWindowEnvelope`): reviews, check settlements, queue moves, draft flags, stack membership and merge groups.
It stores them in `pull_request_reviews`, `pull_request_window_facts`, `pull_request_window_checks`, `merge_window_repositories` and `merge_window_merge_groups`.
Each table notifies `dispatch_merge_window` only when a statement changes a row.
`Intake` does not decode a review or a check settlement of any other repository (`intakeKey`).
It decodes a merge group of a repository that this list or `DISPATCH_MERGE_GROUP_CANCELS` names, and records window facts only for a repository of this list.
The listener's CI record (`cistore.Reader`) and check settlements use the same rule for each head (`window_checks.go`), without GitHub's check rollup.
The same file derives from the head's one reduced view which checks failed, which passed and which still run (`windowCheckResults`), and the window reads all three from that view; the stored `failed_checks` column is written beside it and read by no window code.
A standing approval counts only once a writers-only GitHub read returns it.
A review event is not proof of write access.
The reconcile separately imports historical `APPROVED` and `DISMISSED` reviews, with each review's `authorCanPushToRepository` authority.
It stores complete history and the first-approved boundary in `pull_request_window_facts.approval_history`.
The history is current only while `approval_history_at` equals the facts row's `updated_at`.

A dismissal revokes its named independent read, but a later `CHANGES_REQUESTED` changes standing readiness without erasing earlier reads.
The first-approved boundary remains historical after dismissal.
`ReviewDismissedEvent.previousReviewState` reconstructs that boundary on a cold read.
History and dismissal reads stop at `windowReviewPages` pages, as opinion reads do, and leave incomplete evidence unread rather than truncating it.

`ReadWindow` keeps a pull request's reviews unread while an event's approval awaits a recorded writers-only read.
This prevents new successes for a shared head and lower-ranked conflicting pull requests.
Confirmed queue stays and the existing stale-read rule keep their usual precedence.
GitHub's `CONFLICTING` answer at the current head and base also takes precedence.
Outside the queue, `Ready` refuses such a pull request before it reads its reviews, so it holds no other pull request, and a lower-ranked conflicting pull request can get a success.
`ReadWindow` reads the head rows and the reviews in two queries.
`Attributor.LoadWindowSnapshot` and `ReadWindowTail` run both queries in one read-only REPEATABLE READ transaction, so both queries read one snapshot.
The review query identifies unconfirmed approvals in the same snapshot as confirmed reviews.
For a reader outside that transaction, a replacement between the queries remains a confirmed approval or makes the reviews unread for each returned head.
A recorded writers-only read ends the state whether it returns or omits the approval, including a non-writer's approval.

A queue move does not establish queue membership.
A queue move, a submitted approval or request for changes, a dismissal, or a review read interrupted by a newer event wakes `WindowReconcile` on `dispatch_merge_window_refresh`.
The refresh reads repositories with a queue move due, each open pull request with an approval no writers-only read has returned, and each open pull request with an approval whose approval history is out of date (`approval_history_at` differs from `updated_at`).
The same loop attempts a complete read every five minutes to recover missed events.
Each complete read lists GitHub's open pull requests, 100 a page, with their writers-only reviews instead of using the approval search index.
From that list, it reads and records each pull request with an approval at any commit or reviews beyond the first page.
`readPull` reads further review pages, subject to the existing ten-page bound.
A pull request past that bound, or whose further review page answers null, fails or does not advance, or whose approval history is incomplete or cannot be read, is still recorded from the list read, with its head and facts, and its reviews marked unread; its review rows and approval history stay as they were.
That write has a bound of its own, so a page that the pass's deadline or a cancellation cut short still records the pull request; after either, or after a rate limit, its head row waits for the next pass, since only a GitHub read of the pull request writes a missing head row.
A listed pull request whose read fails does not stop the list: the pass reads and records the pull requests after it, then fails, unless a rate limit, the deadline or a cancellation stops the list at once.
Of the reads that leave reviews unread, only a review or history query that fails fails the pass: a page past the bound, a null page, a cursor that does not advance and a history that every read of it meets in the same form leave that one pull request's reviews unread and fail nothing.
It reads retained approvals, queued pull requests and unread reviews directly when the list did not record them.
The pass logs the number of list pages as `open_pages`.
A sibling's refresh does not satisfy a due complete read under the shared `merge-window-reconcile` lease.
A failed queue read marks queue membership unread.
A failed direct or paginated writers-only read marks the affected reviews unread until the next complete read reads those pull requests again, approved or not.
A failed or absent read of the CI record marks the head's checks unread.
The list and the direct read also request GitHub's `mergeable` answer.
They write it with the other facts under the same event fence.
`CONFLICTING` records the answered head and base in `pull_request_window_facts`.
`MERGEABLE` clears that pair.
`UNKNOWN` or no answer retains the last pair.
`ReadWindow` reads that answer only at the head row's head and base.
With an approval check configured (`WindowReconcile.WithApprovalCheck`, `Attributor.WithApprovalCheck`), the list and direct read also request GitHub's check run of it at the head: the configured App's check suites at the head branch's last commit, each with its own App and commit, and each suite's latest run of the check's name.
A run counts only where the answer itself names that App, the head and the check's name; an answer GitHub refused a part of, or whose last commit is not the head, marks the check unread rather than answering no run.
The read is stored in `pull_request_window_facts` (`approval_check_*`) under the same event fence, and `Attributor.LoadWindowSnapshot` reads it only at the head row's head and only in a repository whose rules require the check.
There a pull request with a run of the check read at its head, or with the check unread, is read into the snapshot as an approved one is in review mode.
In such a repository a checks settlement at the head of a pull request's facts that names a run of the check asks the refresh for one direct read (`approval_check_asked`) where the run's id is greater than any asked for before, and the read stored at that head holds neither a newer run nor this run, completed where the settlement says it completed.
A complete read also reads directly each pull request whose head's checks name a run of the check that the stored read at that head does not hold, since the list records a pull request by its approving reviews alone and the listener's CI record names no App.
The snapshot takes the check as unread, not as the stored read, while the head's checks name a run of it that no read has answered: one whose id is greater than the stored run's and every id a read has answered (`approval_check_answered`), or the stored run with another conclusion than the read holds: one that completed after the read, one whose App changed its conclusion, or one the read holds completed while the listener's CI record still holds it running (`windowApprovalCheckOvertaken`).
A settlement asks no read of a changed conclusion of the stored run once the read holds that run completed, nor of any run id asked for before, so the next complete read reads the change.
A read answers each run the head's checks named before it began only where the head's checks did not change during the read, so a run of another App's is unread until one such read.
The listener's CI record keeps only the newest run id of each check name, so where another App's run of the check's name is newer than the trusted App's run at the same head, the head's checks no longer name the trusted App's run: no settlement asks a read of a later change of that run, and the snapshot takes the stored read until a read of the pull request reads the run from GitHub, at the latest the next pass that reads the repository whole.
The bound is that pass, which reaches `readRetained`: a complete pass starts every `WindowReconcileInterval` (5 minutes) and ends within `windowPassTimeout` (4 minutes), and a pass that a rate limit, its deadline or a failed read stops does not read the repository whole.
Where no pass reads it whole, the window gives way `mergewindow.GitHubReadBound` (15 minutes) after the last complete read began, and then holds no head (`BuildSnapshot`).
Where a refresh's read of an asked pull request answers nothing of it, as the read failed or found the pull request missing or closed, the refresh ends the ask and marks the check unread (`answerApprovalCheckAsks`), which the complete pass reads.
A failed list or rules read does not advance the repository's last complete read time.
A complete read revalidates an unchanged, complete short first page of the default branch's rules with a conditional read, and reuses the decoded rules only for the same repository, branch and App installation.
Each complete read and each refresh counts every HTTP request it sends to GitHub, by endpoint, repository, installation and answer, through an observer on the read's context (`githubapp.WithRequestObserver`), and logs the counts as `requests`.
Retries, attribution reads, installation lookups and token mints count too.
`ReadWindow` returns facts for each selected current head and the layer on each head branch.
`ReadWindow` also returns a pull request whose queue place no read has answered, approved or not, where it lands on the default branch, directly or as its stack's trunk, where its stack is not known at its head and base, or before the first complete read gives the default branch, so the evaluator asks about it at any rank.
It reads `pull_request_heads` without writing to it.
`Attributor.LoadWindowSnapshot` maps those facts and each issue's project, board rank and resolved priority into a snapshot.
The same head-row statement reads the issue whose external link names the pull request's own URL.
That issue supplies the rank only when a completed attribution read named no issue and no link read is owed.
An attributed issue always wins, and unread attribution stays unread.
The URL lookup ignores case and accepts either name of a renamed repository.
If several issues link the pull request, the first issue key in byte order supplies the rank (`windowLinkedFrom`, `windowIssueKey`).

`mergewindow` imports no Dispatch delivery code.
It defines readiness (`Ready`), delivery rank (`CompareRank`), snapshot rules (`BuildSnapshot`), the conflict questions (`Needed`) and the verdict of each head (`Evaluate`).
A confirmed queue entry remains ready regardless of approval evidence.
Outside the queue, a head GitHub answered `CONFLICTING` at its current head and base is not ready and holds nothing.
The check summary includes the refusal reason.
In review mode approval readiness otherwise needs a standing approval at the head or carried there through clean base merges alone.
The worker proves a clean carry by re-merging each two-parent base merge and comparing its tree.
In check mode it needs a run of the approval check by its App at the current head, concluded `success`, and the basis says `approval check <name> passed at <sha7>`; an approving review alone, a run of another App, a run at an older head and a carry across a merge of the base supply none.
A run still in progress, one that concluded otherwise, or none at the head leaves the pull request not ready, and an approval check that was not read leaves readiness unread.
With such an approval, the pull request is ready only once each check the repository requires, other than the window's own check run and, in check mode, the approval check, has passed at its current head.
A required check that failed, still runs or has no run there leaves it not ready, and the verdict names the check; a check the repository does not require holds nothing.
A view of an older head's checks says nothing of the current head, whose checks stay unread until a settlement or a read of its CI record reaches it.

Historical coverage is separate from standing eligibility.
In review mode, each conflict-resolving base merge strictly after the first approved commit needs an approval at that merge or a later commit; in check mode the window reads no merge.
Its reviewer must differ from both linked accounts of that merge's author and committer.
A missing account link on a required merge makes the pull request not ready, with the merge named.
Merges at or before the first approved commit need no such proof.
With complete history, a first approval at the current head needs no worker or account read.
Stale approvals can record independent reads, and different reviewers can cover different merges, including each other's merges.

A base merge, in the carry and in historical coverage alike, is a merge of the pull request's own base branch.
For a layer of a stack, that branch is the head branch of the one open, in-repository pull request below it (`baseHeads`, which pairs the layers by `layersByHeadRef`, as `newWindow` does).
The evaluator asks the worker about the layer's merges at that pull request's head, so a merge of the lower layer into the layer is judged as a merge of the default branch is.
Where no open pull request has that head branch, the head of the base is not known, and each approval that needs the merges since an earlier commit is not ready, its verdict naming the branch (`proveBaseUnknown`).
That is a refusal rather than an unread fact, since it holds until the pull request is retargeted or such a pull request opens.

`Evaluator.carry` obtains immutable Git proofs from the worker memo and current commit-account links for each changed input, including a new review ID.
It sends one forward-merge request for each base it asks at, and the memo (`workerMemo`) keys each answer by its pair and that base, so the answers at a lower layer's head live beside those at the default branch's head, and the memo resets only when the default branch's head moves.
GitHub's account links are mutable and have no indefinite cross-input cache.
An unchanged completed input repeats no proof work.
Failed reads and unsupported worker evidence remain unread.
A confirmed missing account link or absence of an independent read instead makes the pull request not ready and names the required merge.
A clean base merge needs no new review.
After a conflict merge, the independent read is the review when behavior and check inputs are unchanged, without another testing or review round.

`Evaluate` holds a pull request whose merge would add a conflict to a ready pull request of higher delivery rank, and a pull request not in the merge queue whose merge would add a conflict to an entry that a queue read found in the queue at its head and that lands on the default branch, whatever that entry's rank, until the entry leaves the queue.
`Needed` lists the conflict questions the evaluator (`Evaluator.ask`) asks of the conflict worker for each queue entry and each pull request whose queue place was not read, at any rank, where that pull request may land on the default branch, including both the pull request's head and the last-read queue head where they differ and the queued head is not the head of the asking pull request or of the layer asked about.
A conflict with either, or a question with no answer, about such a pull request whose queue place was not read gives no new success.
An entry with no head commit that may land on the default branch gives no new success to any pull request outside its stack.
`Evaluator` runs under the `merge-window` lease and wakes on a Dispatch event commit or `dispatch_merge_window`, not on `dispatch_merge_window_refresh`.
It loads a snapshot through `Attributor.LoadWindowSnapshot`, asks the conflict worker the questions the verdict needs, and posts the check run when a head's verdict changes.
Each pass first reads every project's delivery-rank setting (`deliveryrank.SettingColumn`), and while one holds a value `deliveryrank.ParseSetting` refuses (a value a later release stored), or the read fails, the pass stands down: it judges no repository, posts nothing, writes none of the window's tables, and logs the project and the value, or the error.
The lease is freed after it as after any pass, so a process of the release that stores the value takes it for its own pass, and only that release posts verdicts.
The conflict worker (`conflicts`) lands each `(base, below, head)` once per base and keeps that landing in memory alongside each step-2 `(parent, protected)` base-merge result and the raw tree-diff summaries kept per `(parent, change)` and per `(parent, protected)`, never reusing an answer across bases.
It keeps them, and the loose objects they name, for as long as the repository's base stays, through any maintenance pass; the first comparison request (`POST /v1/conflicts`) at a base that the recorded base does not descend from (a newer base, the first base, or a base after a force-push) clears them and moves the loose objects aside, since none of them serves another base, and a request at an older base keeps the newer base's results.
A forward-merge request moves no base (`forwardAll`): its answer reads only the base it names, so a request at a lower layer's head, which need not descend from the recorded base, leaves the comparisons' results in place.
The re-merge verdict of each merge a forward-merge answer reads (`conflictMerges`, at most `conflictMergeCacheSize` a repository) is kept by merge SHA across base moves, since it depends only on the merge commit and names no loose object; the loose objects a re-merge writes go aside at the next base move a comparison request makes.
It reuses bare comparison directories per concurrency slot.
It lands a request's distinct heads first, as many at once as it has slots, then splits the request into as many sub-batches as slots, which share the slots with every other request in flight.
It answers `clean` without the change's own step-1 merge or step 3 only when `(parent, protected)` has a single merge base, four raw diffs (merge base to parent, merge base to protected, parent to the step-2 result, and parent to the change) hold no deletion or rename (`A`/`M`/`T` only), the change adds or edits only regular files with no mode or type change and no `.gitattributes`/`.gitmodules`, and the change's paths and directories are disjoint from those of protected and the step-2 result.
That short-circuit still runs the kept step-2 merge of `(parent, protected)`, once per pair.
Otherwise it batches full step-1 and step-3 attempt-0 merges through `git merge-tree --write-tree -z --stdin` and falls back to named-ref per-question steps on a moved-aside path, a step-3 conflict, a non-empty or failed step-3 comparison, or a batch error.
A maintenance pass runs in a goroutine of its own beside the questions: with no lock it rolls the clone's small promisor packs, chosen as git's geometric repack chooses them, into one new promisor pack with `git pack-objects --stdin-packs`, so it rewrites the small packs, and a larger pack only on a pass where the packs below it hold more than half its objects; it holds the questions off only while it moves the rolled packs aside.
A pass deletes the loose objects that base moves set aside since the last pass, and none in the object store.
In eleven bound runs at 16 CPU, on bases of 8,871 to 23,079 questions, a pass took 22.2 s to 45.2 s and held the questions 0.98 s to 6.84 s; the hold includes the wait for the sub-batches already in flight, since a waiting writer of a `sync.RWMutex` blocks new readers.
Across the eleven runs, the base move from the warm base to the target base held them 4.09 ms to 17.6 ms, and the move to a worker's first base, in the warm and the new-worker phases (22 moves), 0.073 ms to 0.224 ms.
`Evaluator` retains answered conflict questions in memory across passes at one base (`workerMemo`), so a worker that starts with no answer finishes a base without re-asking already-answered questions.
In the same runs a new worker took 250.8 s to 273.4 s for cybermonklabs/legion's base of 14,960 questions and 160.4 s to 203.3 s for the deployment repository's of 8,871, one pass each, and 402.5 s to 474.8 s for legion bases of 22,318 and 23,079 questions, two passes: at the worker's 16 CPU, no base of up to 23,079 questions measured took more than two passes.
Each pass counts every GitHub request it makes for a repository, by endpoint, repository, installation and answer, through the same observer the reconcile uses (`githubapp.WithRequestObserver`), and logs the counts as `requests`: its token mints, its App identity read, its check-run reads and its check-run writes, refused ones included.
A pass whose check-token mint fails logs its line too, with the requests the mint made.
It stores each published verdict in `merge_window_verdicts`.
With no repository in `DISPATCH_MERGE_WINDOW_REPOS`, neither `WindowReconcile` nor `Evaluator` runs, so the window reads nothing from GitHub and posts no check run.

`DISPATCH_MERGE_GROUP_CANCELS` names `owner/name/workflow file` entries for the merge-group cancel (`mergewindow/cancel`), apart from the window: either list runs without the other.
For a repository of an entry, `Intake` records each `checks_requested` and `destroyed` merge group event of a `gh-readonly-queue/` branch in `merge_group_cancel_events`, once for each workflow the entries name for it, before it acknowledges the envelope (`intake_merge_group_cancel.go`, `cancel.RecordEvent`).
A record that fails hands the envelope back for redelivery, since nothing else records the event.
A record that inserts an event or opens one again notifies `dispatch_merge_group_cancel` (`cancel.Channel`).

The cancel worker (`cancel.Worker`) is a woken loop with no lease: it wakes on `dispatch_merge_group_cancel` and at each due time a pass persisted, and a durable claim on each event, under an owner token, is the one exclusion between processes.
It calls GitHub as a second App (`githubapp.CancelClient`, the `DISPATCH_CANCEL_APP_*` settings), each token for one repository, and hands the runs it reads to the shared decision (`mergegroupcancel.DecideStarted`, `mergegroupcancel.DecideRemoval`).
Each force-cancel is a row of `merge_group_cancel_calls`, recorded `attempting` before its POST by a compare-and-set on the row as the pass read it (`cancel.RecordAttempt`), and answered after it (`cancel.RecordAnswer`).
An event the worker cannot decide safely is handed to CI's own acts, which run whether or not the cancel does.
A pass deletes, at most once an hour in each process, the events and calls past their retention of 72 hours (`cancel.Retention`, `cancel.Purge`).
