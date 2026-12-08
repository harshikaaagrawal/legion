# A test in a package whose tests run beside each other

Every top-level test of these packages, in every build unless the list names a build, calls
`t.Parallel()` as its first statement, or says on its first line, in a `// Not parallel:`
comment, why it cannot:

- in `packages/envoy`: `internal/dispatch/api`, `internal/dispatch/docs`,
  `internal/dispatch/delivery`, `internal/bus`, `internal/session`, `cmd/listener`, the broker's
  `internal/cipher/requests`, `internal/cipher/api`, `internal/cipher/oauth`, `cmd/cipherd` and
  `internal/cipher/natscallout`, the agent-secrets client's `internal/cipherclient`, the
  agent-secrets helper's `internal/cipher/helper`, and the 20 smaller packages of "[A test in
  Dispatch's smaller packages runs beside the others](a-test-in-dispatchs-smaller-packages-runs-beside-the-others.md#a-test-in-dispatchs-smaller-packages-runs-beside-the-others)" below, with `internal/dispatch/refs` and
  `internal/dispatch/store`;

- in `packages/envoy/cmd/dispatch`: the `memory` build;

- in the envoy-infra module: `infra/core` (`packages/envoy/infra/core`) and `infra/gcp`
  (`packages/envoy/infra/gcp`);

- in `packages/daemon`: `internal/intake`, and `internal/daemon`, `internal/workflow`,
  `internal/store`, `internal/runtime/sandbox`, `internal/workspace`, `cmd/legion`,
  `internal/ghroute` and `internal/admit` (#5660; "[A test in a daemon package that states the rule](a-test-in-a-daemon-package-that-states-the-rule-runs-beside-the-others.md#a-test-in-a-daemon-package-that-states-the-rule-runs-beside-the-others)" below).

The reason names the call or the bound that makes the test serial (`logtest.SetDefault`, `t.Setenv`, `` `took >= time.Second` ``, `podStopBound`'s one second), never a line of a file (`logtest.go:36`, `logtest.go#L36`, `:85`, `line 85`), which the next edit above that line makes false;
an address goes in with its host (`127.0.0.1:8080`), since a bare `:8080` reads as a line.
A test that says it is not parallel and then calls `t.Parallel()` in its own code breaks the rule too, wherever the call is:
a guard around it, `if` or any other, is no exemption.
A subtest of a serial test may still run in parallel.
A test that runs itself again alone (`internal/alonetest`) is serial in both runs: the run that starts the other only waits, so one marker holds for both.
go test starts no parallel test until every serial one has run, so a test with neither the call nor the comment runs alone for no reason, as 46 of `internal/daemon`'s did by 2026-11-25.

Each package checks itself: its `TestEveryTestCallsParallelOrSaysWhyNot` (`parallel_rule_test.go`, or the file that declares `TestMain` in eight daemon packages:
`main_test.go`, and `workspace_test.go` in `internal/workspace`) calls `packages/envoy/testparallel`'s `Require`, which reads every `_test.go` file of the package and fails naming each test that breaks the rule, and how.
The daemon module's and the envoy-infra module's packages call the same check, since each module requires this one.
A package whose files of other builds do not keep the rule holds one build's files to it with `RequireTag` instead.
`RequireTag` reads only the `_test.go` files whose `//go:build` line is that tag alone, which are the files `.github/scripts/go-tagged-tests.sh` selects for the tag's CI step.
It fails naming each file whose constraint names the tag in another shape, since that script refuses such a file.
A package that comes to run its tests beside each other adds itself to the list above and that test.

`cmd/dispatch`'s `TestEveryMemoryTestCallsParallelOrSaysWhyNot` (`parallel_rule_memory_test.go`) calls `RequireTag` with the tag `memory`.
That test is one of those files, so `.github/scripts/go-tagged-tests.sh` puts it in the memory Go step of `dispatch-memory`.
Three top-level tests run alone:
`TestBlockPathsOfTheHeaviestTablesStayWithinTheMemoryBound` and `TestTableRowsOfSpannedTablesShareOneSpanBudget` read the test process's `TotalAlloc`, which other tests would add to, and `TestTheHeaviestStoredDocumentsStayWithinTheMemoryBound` builds the stored copies the parallel tests clone.
A memory row opens every template another test can build before it reserves slots (`dispatchSlots.reserve`), so it waits for no other test to build a template while holding slots.
It reserves the most processes its schedule runs at once before its first start that runs beside another of its own.
