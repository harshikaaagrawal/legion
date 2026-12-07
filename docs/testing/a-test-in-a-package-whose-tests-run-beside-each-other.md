# A test in a package whose tests run beside each other

Every top-level test of these packages, in every build (a file behind `e2e`, `multiprocess` or
another tag included, since it runs in some lane), calls `t.Parallel()` as its first statement, or
says on its first line, in a `// Not parallel:` comment, why it cannot:

- in `packages/envoy`: `internal/dispatch/api`, `internal/dispatch/docs`, `internal/bus`,
  `cmd/listener`, the broker's `internal/cipher/requests`, `internal/cipher/api`,
  `internal/cipher/oauth`, `cmd/cipherd` and `internal/cipher/natscallout`, the agent-secrets
  client's `internal/cipherclient`, the agent-secrets helper's `internal/cipher/helper`, and the
  20 smaller packages of "[A test in
  Dispatch's smaller packages runs beside the others](a-test-in-dispatchs-smaller-packages-runs-beside-the-others.md#a-test-in-dispatchs-smaller-packages-runs-beside-the-others)" below, with `internal/dispatch/refs` and
  `internal/dispatch/store`;

- in the envoy-infra module: `infra/gcp` (`packages/envoy/infra/gcp`);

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
A package that comes to run its tests beside each other adds itself to the list above and that test.
