# A test in Dispatch's smaller packages runs beside the others

These 20 packages of `packages/envoy` hold to [the rule above](a-test-in-a-package-whose-tests-run-beside-each-other.md#a-test-in-a-package-whose-tests-run-beside-each-other):

- `internal/dispatch/architecture`, `internal/dispatch/architecture/notes`,
  `internal/dispatch/duty`, `internal/dispatch/events`, `internal/dispatch/files`,
  `internal/dispatch/horizontest`, `internal/dispatch/processes`, `internal/dispatch/redeliver`,
  `internal/dispatch/routes`, `internal/dispatch/sessionanswers`, `internal/dispatch/startup`,
  `internal/dispatch/textversions`;

- `internal/cmdtest`, `internal/contracts`, `internal/integration`, `internal/pglisten`,
  `internal/testport`, `internal/textcheck`;

- `natsversion`, `natsversion/cmd/natsfloor`.

The eleven of them whose tests open a database (architecture, duty, events, files, processes, redeliver, routes, sessionanswers, startup, textversions and pglisten) run 4 at once:
each `TestMain` calls `storetest.SetDefaultParallel` before `storetest.Main`, `storetest.MainEager` or `storetest.Run`, and `storetest.DefaultParallel` says why it is 4.
Each test has a database of its own (`storetest.Open`), a NATS account of its own (`testnats`, in redeliver), or nothing it shares.
In textversions the first test to open a database is `TestTheFillWritesNothingUntilTheServerListens` (`hold_test.go`), which stays serial for its span of real time:
Go resumes no parallel top-level test until every serial one has run.
`storetest.Main` has found or made the template the tests clone (`storetest.Open`) in `TestMain`, before any test runs, so no test waits in that build.

`internal/dispatch/refs` follows the same rule and runs 4 at once through the same `storetest.SetDefaultParallel`.
Seven of its tests stay serial, each with its comment:
the grammar re-index's xid window (`Measure` needs the process to itself), the statement timings, the excerpt statement plans, three resolver tests that replace the default logger, and `TestAKindComparesTheAuthorOrTheCredentialItsEntryStates` (`visibility_comparison_test.go`), which adds two kinds to the process's node registry.

`internal/dispatch/cireconcile` also runs 4 at once through `storetest.SetDefaultParallel`.
Each harness has its own database, GitHub stand-in and NATS account on the package's shared server.
A test that needs to advance a pass deadline gives the reconciler a `clocktest.Fake` through its unexported `passClock` (`clock.Clock`) field.
The harness's wrapper checks the configured `PassTimeout`; the fake preserves `context.DeadlineExceeded`.
The listener's summary loop runs on the harness's `ciClock` at `cmd/listener`'s 5 s debounce and 1 s tick, and a test that waits for what the loop writes moves that clock (`driveLoop`, `drivenUntil`).
Settlement tests wait for a scheduling decision from a completed pass that matches each durable record of the pull request's subject, which the witness lists through `subjectRecords` over `bus.KeyValue.HeldEntries` (nats.go's `Keys` can leave out a key written again while it lists), then check NATS.
Filing alone precedes verify-mode publication and is not an absence witness.
Every test of the package runs in parallel beside the others.

`cmd/dispatch` follows the same rule for the tests of its untagged files, which envoy-go leg 3 runs, and runs 8 at once: its `TestMain` sets `-test.parallel` to `dispatchTestParallelism` when the command names none.
A test there that starts Dispatch processes holds one process slot for each (`dispatchSlots`, at most `testlimits.MaxProcessesAtOnce`), and a parallel test that runs several at once reserves them before its first start (`dispatchSlots.reserve`).

`TestAnOlderBuildServesOverANewerStoreSchema` and `TestAProcessStartedWhileNATSIsDownServesAndConnectsLater` each build a Dispatch binary of their own.
`TestMain` decides which builds to start early by matching the whole `-test.run` and `-test.skip` regexps against the top-level test names (`early_builds_test.go`).
This check does not apply Go's subtest matching rules.
Listing tests, setting `-test.count=0`, or running without `DISPATCH_TEST_DATABASE_URL` starts neither build early.
The two builds run one after the other, the overlay build first, under `nice -n 19`, while the serial tests run.
`cmdtest.StartBuild` logs each early build's start and end.
Each test takes its binary from `cmdtest`'s memo, waits there for a build still in flight, or builds it itself where it asks first.

A test stays serial when it, or a helper it calls, changes something the whole test process shares:
the environment (`t.Setenv`, and the S3 helpers `filestest.ServeS3` and `tests3.Start` through it), the default logger or the log package's output (`logtest.SetDefault`), or a package variable (`fixJitter`'s `duty.JitterN`, `redeliver.FixJitter`, processes' `HeartbeatInterval`, `PruneInterval` and `LiveWindow` through `setInterval` and `quickRegistry`, contracts' `githubEventKinds`).
It also stays serial when it holds a wall-clock bound, a quiet window or a step a sleep orders, which the parallel tests' load could make it miss on a correct product or pass with the defect present; the comment names the span.
A seam that takes the deciding clock out lets the test run beside the others.
A wait for an event takes `testwait` (`Receive`, `Until`, `Context`), bounded only by the test binary's deadline, and a product bound the test does not mean to race takes `testwait.PastTheRun`.
