# A test in a daemon package that states the rule runs beside the others

Eight packages of `packages/daemon` hold to [the rule above](a-test-in-a-package-whose-tests-run-beside-each-other.md#a-test-in-a-package-whose-tests-run-beside-each-other) in every build, the live drivers behind `//go:build e2e` of `internal/daemon` included:
`internal/daemon`, `internal/workflow`, `internal/store`, `internal/runtime/sandbox`, `internal/workspace`, `cmd/legion`, `internal/ghroute` and `internal/admit`.
Each `TestMain` sets how many run at once (`daemonTestParallelism`, `workflowTestParallelism`, `storeTestParallelism` and `admitTestParallelism` 4, `sandboxTestParallelism`, `workspaceTestParallelism`, `cmdTestParallelism` and `ghrouteTestParallelism` 8).
Each test of `internal/daemon` already has a database of its own (a clone of the package's template, `testDSN` and `isolatedOutboxPool`), its own ports and state directory, and a NATS server of the package's pool (`internal/testnats`);
each test of `internal/workflow` drives its engine over a clone of its own (`migratedPool`) or renders text from values of its own, and each of `internal/admit` drives admission over a clone of its own (`migratedPool`) or judges values of its own, its one NATS test holding a server of `internal/testnats`' pool alone;
each of `internal/store` opens a database of its own, and each of `internal/runtime/sandbox` drives a rig of its own (`newRig`).
go test starts no parallel test until every serial one has run, so a serial test runs alone while the runner's other cores wait.

A test that cannot run beside the others says why in a `// Not parallel:` comment on its first line:
it calls `t.Setenv` or `t.Chdir`; it writes a package variable (`readinessRetry`, through `fastReadiness`, or `record.StatusRowKinds`);
it changes the process's signal disposition;
it is a helper process that exits the test binary (`TestIdleRigRoleProcess`);
or it holds a wall-clock bound that the parallel tests' load could make it miss, which the comment names (`podStopBound`'s one second in `TestAPodStartsItsRolesOneLoadAtATime`, or the rig's two-second boot timeout in `TestSuspendOfAPodWhoseLauncherNeverConnectedReturnsAtOnce`).
A new test with neither the call nor the comment runs alone for no reason.

So each of the eight packages fails such a test by name: `TestEveryTestCallsParallelOrSaysWhyNot`,
in the file that declares `TestMain`, runs the one check of "[A test in a package whose tests run
beside each other](a-test-in-a-package-whose-tests-run-beside-each-other.md#a-test-in-a-package-whose-tests-run-beside-each-other)" above (`packages/envoy/testparallel`, whose own tests plant a package with a
test of each shape).
