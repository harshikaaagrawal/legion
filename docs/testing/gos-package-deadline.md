# Go's package deadline

`go test` panics a package that runs longer than ten minutes (`panic: test timed out after 10m0s`), which reads as a failure of the change under test.
`packages/envoy/internal/dispatch/api` alone takes close to that, about 600 s on a workstation, so every command that runs that package, on its own or in a pattern that includes it (`./...`, `./internal/dispatch/...`), passes `-timeout 20m`:

```sh
cd packages/envoy
go test -timeout 20m ./internal/dispatch/api
```

A Legion issue pod does not run that whole package: `skills/legion-worker/references/tools.md` says what the pod runs and where the rest goes.

CI runs that package under `-race` in `envoy-go-race-api`, the job that runs it by itself, which gives it 70 minutes (`.github/workflows/ci-job-envoy-go-race-api.yaml`, which holds that job's steps);
`envoy-go` leaves it out of its unit legs, and `text-checks` runs its nineteen source-guard tests by name.
`docs` runs under `-race` in `envoy-go-race-docs`, which gives it 60.
A command that runs one of its tests by name (`-run`) needs no deadline of its own.
Run it alone rather than beside the module's other Postgres-backed packages:
together they share one database service and the machine's CPU, and on a small machine `api` and `docs` then each overran the default (`docs/solutions/testing/the-dispatch-servers-go-suites-in-an-issue-pod-run-api-and-docs-alone-with-a-timeout-and-read-the-c-collation-docker-and-bun-failures-as-the-environment-LEGION-752.md`).

`packages/envoy/internal/dispatch/legion`, the Legion state intake, waits rather than computes:
while its tests waited on the real clock, the whole package used 2 % of one core over the 913 s it took alone on a four-CPU CI runner (`/usr/bin/time -v`, job 140689032093).
So a test here waits on an event or on a fake clock, but for the few waits through a span of real time named below, and the tests run beside each other, `storetest.DefaultParallel` of them at once (the package's `TestMain` calls `storetest.SetDefaultParallel`).

The intake reads `internal/clock`'s clock (`Intake.clock`, `clock.Real()` in production), and the rig (`intakeRig`) hands each intake it starts a `clocktest.Held()` fake (`intakeClock`), whose timers fire only when the test moves it.
A hand-back the intake makes is armed on that fake (`Intake.handBackAfter`, the rig's `park`), and so is a deferred starting point (`startLater`), so each ends at a move of the clock, never by itself.
The fake's moment is the wall clock plus the moves made on it, so a due time is a lower bound:
wall time brings each deadline nearer while the test runs, and once wall time has made a deadline due, the next move of any size fires it, a `rig.runUntil` move of 0 included.
A stalled read moves the intake's clock on by `RequestTimeout` and then ends at once with no answer (`fakeDaemon.stalls`), so it fails at its stall.
A test checks that something did not happen after a barrier on the project's runner (`rig.drained`), or once the rig is quiet (`rig.quiet`: every message delivered, the durable past every message of the rig's the stream acknowledged, nothing in hand, every wake handled, and the same counts before and after a barrier on each runner), not after a span.
The rig records the stream sequence of each publish's acknowledgement (`rig.publishEnvelope`), and quiet wants the durable's ack floor there, or, with a hand-back parked, its delivery there (`rigState.received`):
nats-server acknowledges a publish before it signals the stream's consumers of the message, and a consumer counts the message as pending only at that signal, so between the two the durable's counts say nothing is pending or waiting for an ack.
`rig.judgedOrWaiting` waits for the same thing, the durable's delivery there, before it counts each message the durable has not acknowledged on the project's runner or parked.
`TestForcedOrderQuietWaitsForAStoredMessageTheDurableHasNotCounted` and `TestForcedOrderJudgedOrWaitingWaitsForAStoredMessageTheDurableHasNotCounted` hold that signal (`stream.signal`) and check that quiet and judgedOrWaiting each answer false; `packages/envoy/scripts/forced-order.sh` runs them, in envoy-go-race's step on the nats-server the module links.
`rig.runUntil` waits for a condition, and each time the rig is quiet and the condition does not hold, it moves the clock forward to the earliest deadline armed on it, within the budget of moves the test gives it.
The move only goes forward (`clocktest.Fake.Advance`):
the hand-back it fires is redelivered while the move still runs, and a reading the intake makes meanwhile moves the clock on by the test's jump, which a move that ends at its own target (`clocktest.Fake.SetWhen`, as `Set`) would take back.
That budget bounds the moves `runUntil` makes, not what wall time made due:
a hand-back armed past the budget by less than the wall time since it was armed still comes back within it.
So a test whose assertion is the length of a hand-back checks the delay the hand-back's line names (`heldLine`).

These waits pass a span of real time, and stay:

- `TestAFailedWholeReadSetsNoRun` is the one test that keeps production's hand-back (`rig.startHandingBackOnNATS`), so it waits for NATS's own redelivery a `holdAtLeast`, one second, after `NakWithDelay`, and that redelivery stays proven end to end in this package.

- The read rule's seeds (`read_rule_model_test.go`) keep the fallback waits they had at the merge base:
  `settle` waits up to 10 s for every message to reach the intake, and `burstStep` up to 3 s for the burst's read to be decided, up to 5 s for the messages that fill the runner to wait behind it, and up to 5 s for the messages past the cap to reach the intake.
  Each ends at its condition, and passes its whole span where its condition does not come.
  The take-over of a burst whose message past a gap holds the read waits up to 3 s for that message to be judged:
  parked, its read at the daemon, or acknowledged with the intake idle (no whole read in flight, no call that `callRead` queued and no message waiting on INFRA's runner), which ends the wait where the message holds no read and calls for none.
  A message of a store the cursor drops is acknowledged before the read it calls for (`callRead`), queued on INFRA's runner behind it, reaches the daemon, so that wait ends at the read, or once the call has ended with no read.
  A take-over that finds the burst's read held at its daemon waits for the client's window (`readRuleWindow`, 3 s) to end that read;
  no seed of `readRuleRows` does.
  Three `rig.runUntil` waits of the seeds go on where they answer false, whether their deadline passed or the rig was quiet with nothing armed within their moves:
  `stopsAnsweringStep` waits up to (reads+2) times 1.5 s for the daemon to be read that many times, and goes on to the checks either way;
  `finish` waits up to `readRuleSettle` (2 s) for the durable's ack floor to reach the last message, and where it does not, takes the durable over and waits up to `readRuleFloor` (135 s), whose end fails the seed;
  and `awaitCaughtUp` waits up to `readRuleCatchUp` (75 s) for the cursor to catch up, and where the rig is then quiet with nothing armed and the cursor owes a failed read that no message holds, has the daemon publish its next message and waits again, up to three times, and fails the seed otherwise.

- `TestABurstOfMessagesThatCallForReadsMakesOneReadAMinute`'s daemon answers each read 200 ms late in real time (`fakeDaemon.slows`).

Every other bounded wait here whose end fails the test (`rig.waitFor`, the deadline of a `rig.runUntil` whose false the test fails on, a `testwait.Holds` before a check) ends at its condition, and its bound is the moment the test fails.

A test that runs an intake holds a rig of its own:
its own database (`storetest.Open`), its own NATS account (`testnats.URL`), its own fake daemons and its own intake, whose clock, logger (`Intake.log`) and client window (`Intake.stateOptions`, `rig.windowed`) are the rig's.
A test of the client or of a whole read has a fake daemon or a database of its own, and the rest share nothing.
So every top-level test but three calls `t.Parallel()` as its first statement, the read rule's seeds' parent among them, and so does each subtest that builds a rig, a database or a fake daemon of its own, each seed among them.
The three that stay serial say why in a `// Not parallel:` comment on their first line:
`TestTheWholeReadLineNamesTheSequenceUnderDispatchsOwnHandler` replaces the process's default logger (`logtest.SetDefault`) on purpose, to read the whole-read line as `cmd/dispatch`'s own text handler writes it, through `ReadWhole`, which builds an intake with no logger of its own;
and the two forced-order tests above, which only forced-order.sh builds (`-tags odatrace`), install the hooked server's process-wide hook (`testnats.Hook`).
Nothing checks the marker here:
a new test with neither the call nor the comment runs alone for no reason.

These tests assert a bound of a few seconds on wall time, and run beside the others too:
`TestFifteenProjectsInSlowReadsLeaveTheWindowAMessageOfAnotherProject` (`usual`, 3 s), `TestASettingNamingAnotherDaemonFinishesTheOldDaemonsMessagesWithNoRead` (`readWindow` and a second, and `finishedWithin`, 3 s), `TestEachWriteOfAnotherDaemonEndsTheHoldOfTheMessageBeforeIt` (`readWindow` and a second), `TestASettingDeletedDuringAHoldDropsTheHeldMessage` (5 s) and `TestTheStateReadIsBoundedByTheRequestTimeout` (5 s).
One that misses its bound under that load on a correct product runs alone, with a `// Not parallel:` comment that names the bound.

CI's `envoy-go` unit step runs it with `-timeout 20m` (`.github/workflows/ci-job-envoy-go.yaml`),
and a command that runs the whole package passes the same:

```sh
cd packages/envoy
go test -timeout 20m ./internal/dispatch/legion/
```

A Legion issue pod does not run that whole package either: `skills/legion-worker/references/tools.md` says what the pod runs and where the rest goes.

Every package of `packages/daemon` and of `packages/envoy` runs in CI in exactly one leg that `.github/go-legs.yaml` names for it, or, as `internal/daemon` and `cmd/listener` do, in a group of its tests in each of several legs of one job (or under `elsewhere`, with the job that runs it).
A package the module's `twice` names, as envoy's `internal/cipher/natscallout` is, runs once in a leg of each of two jobs, a plain one and a race one, each in a mode of its own.
When you add, remove, rename or move a package of either module, change its line there in the same change.
A package `go list ./...` prints and the file does not name still runs, in exactly one leg:
the last leg of the job the module's `unlisted` names (daemon-go, envoy-go), and every leg of the module warns, naming it, until the file does.
A package under one of envoy's race trees (`internal/dispatch/delivery`, `internal/dispatch/store`, `internal/kvwatch`) must be listed in the race leg of its tree:
the import of `.github/scripts/ci_job_reads.py` refuses it unlisted, so the ci-filters job fails naming it, and the changes job's filter generation falls open and selects every job, which the lint job then fails on (its checks refuse the fall-open filters file, without naming the package), since the last plain leg would run it without the race detector.
A line that names a directory that is no package, or a package in two places (but the two legs of a package `twice` names), fails every leg of the module.
Put a new package in the leg its measured time fits, longest first;
`.github/ci-notes/ci-job-daemon-go.md` and `.github/ci-notes/ci.md`, "Why envoy's Go tests run in legs", say how the legs are balanced.

`packages/daemon/internal/daemon` is the daemon's slow, Postgres-backed package.
CI runs it only under the race detector, once per run, split by test name over the three race legs `.github/go-legs.yaml` gives it, a group of `.github/go-legs/packages/daemon/internal/daemon.yaml` each, whose step is "Test the concurrent packages under the race detector" (`.github/workflows/ci-job-daemon-go.yaml`, job `daemon-go-race-legs`), beside the plain legs;
the plain step ("Test the Go daemon") leaves it out, and `go vet -tags e2e ./...` in the `typecheck` job still compiles it without the detector.
A test you add, rename or delete needs no edit of that file to keep CI green:
a test no group names runs in the group `.github/scripts/go_legs.py` places it in, the same in every leg, and a name the package no longer declares matches nothing, each with a warning on the legs' logs for the next rebalance.
The figures below were measured while these steps were the `test` job's.
On CI's runners, while the plain step still ran it, it took at most 625 s there over the 49 green main `test` jobs of 2026-11-01 to 2026-11-03, and up to 733.581 s in the jobs whose race step timed out (job 125688799071).
Under `-race` it took up to 570 s over the 51 green `test` jobs of 2026-11-02 and 2026-11-03 that sjawhar/legion#2709 measured, on main and on pull requests, and ran go test's own ten minutes out on main at job 125691048644 of run 41562777668; the race step gives it 30 minutes.
On a busy machine it takes longer still (908 s under `-race` on a shared devbox), so a command that runs the whole package, alone or in a pattern that includes it, passes `-timeout 30m`:

```sh
cd packages/daemon
go test -race -timeout 30m ./internal/daemon/
```

A Legion issue pod does not run that whole package either: `skills/legion-worker/references/tools.md` says what the pod runs and where the rest goes.
