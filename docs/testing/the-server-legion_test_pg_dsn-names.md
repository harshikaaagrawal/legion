# The server `LEGION_TEST_PG_DSN` names

The daemon's Go tests run against the server `LEGION_TEST_PG_DSN` names.
CI's daemon-go jobs give them the pgvector-textsearch row of `.github/ci-images.yaml` (PostgreSQL 18.6 with pgvector and `pg_textsearch` 1.3.1 preloaded), the `services:` Postgres of `.github/workflows/ci-job-daemon-go.yaml`, and 18 is Cloud SQL's major too.
On a development box, start that image with the three lines the daemon's skip message prints (`testdb.SkipMessage`, `packages/daemon/internal/testpg/testdb/testdb.go`):
a daemon test skips with it where `LEGION_TEST_PG_DSN` is unset, which `go test -v` shows, and its `docker run` line names the image by digest.

In a Legion pod with a test database, `LEGION_TEST_PG_DSN` names the pod's own PostgreSQL 18 with `pgvector` and `pg_textsearch` 1.3.1
([A test database in the pod](../kubernetes.md#a-test-database-in-the-pod)).
The launcher preloads `pg_textsearch` and installs both extensions in `template1`, so new test databases already have them.

A server of another major is not the same test: it can plan a statement another way.
`internal/record`'s `TestSessionOfTreeReadsTheClaimsAndTheirSessionsByTheirIndexes` passes on 18.6 and fails on 16.16 and 17.11, whose planner has no B-tree skip scan and reads `claim_sessions` whole at the test's size.
Of the daemon's four other tests that read a plan, three pass on all three servers, and `internal/store`'s `TestTheUnfinishedReadReachesEachIssuesNewestReleaseByAnIndexFrom20261205224500`, which reads each scan's shared blocks from `explain (analyze, buffers)`, has run on 18.6 in CI and 18.7 in a Legion pod, and on no other major.
The PostgreSQL 16.16 row of `.github/ci-images.yaml` is the server `internal/ompsessions`' `TestTheClientHoldsUnderEveryLeftSetting` starts for itself;
no test reads it through `LEGION_TEST_PG_DSN`.
