# A database a Go test creates

A Go test that creates a Postgres database writes `create database … strategy file_copy`, as `packages/envoy/internal/dispatch/store/storetest` and each module's `internal/testpg/testdb` do.
Without it, PostgreSQL 15 and later copy the source database through the write-ahead log, every page of it:
4.4 MB of log for an empty database made from `template1`, and 6.4 MB for a clone of Dispatch's migrated template, which made one run of the `api` and `docs` packages write 16 GiB of log.
A file copy writes a few hundred bytes.
`storetest`'s own test fails when a clone writes more than a hundredth of its template's size, and each module's `internal/textcheck` test `TestEveryCreatedDatabaseIsAFileCopy` fails on any line of the module's Go files that opens a database's creation in a string without `strategy file_copy` on the same line.

The same test then runs `testdb.WithoutJIT(name)` on the database it made (`alter database … set
jit = off`; `internal/testpg/testdb` in each module), so every session on it starts with JIT off, as production's database does:
Dispatch runs on Cloud SQL, which does not support PostgreSQL's LLVM JIT (https://cloud.google.com/sql/docs/postgres/features, "Unsupported features"), and CI's Postgres image runs with `jit = on`.
Under it a statement whose estimate passes `jit_above_cost` compiles before it runs:
in `internal/dispatch/refs` one oracle statement spent 445-475 ms of each 453-564 ms run compiling, 200 times a run.
The setting is the database's, and a clone does not copy its template's, so each database takes it when it is made, a template included.
Each module's `internal/textcheck` test `TestEveryCreatedDatabaseRunsWithoutJIT` fails on any function that opens a database's creation in a string and calls no `WithoutJIT`, and `TestEveryDatabaseRunsWithoutJIT` (Dispatch's `storetest`, the daemon's `testpg`) reads `jit = off` from the source `database` on each kind of database those harnesses hand out.

In Envoy, a test that already holds a server's URL makes its database with `internal/testpg/testdb`'s `DatabaseOn`, never `internal/testpg`'s:
`testpg` links testcontainers, whose package init walks every process on the machine before any test runs, and on a box running some 26,000 processes that cost a test binary about 9.8 seconds of start (`GODEBUG=inittrace=1`).
`testpg.URL`, which may start a container, keeps that cost for the tests that need it.
The broker's `storetest` holds itself to it: `TestStoretestLinksNoContainerRuntime` fails when its dependencies reach testcontainers.

A test that needs the schema takes a clone of a template its package migrated once, rather than running the migrations itself:
`packages/daemon/internal/testpg`'s `Clone` answers the clone's URL, `ClonePool` an open `pgxpool` on it and `CloneStore` the opened store, each dropped when the test ends, and the package's `TestMain` is `testpg.Main("<prefix>", m.Run)`, which drops the template when the run ends and composes with the `TestMain` a package already has (`testpg.Main(prefix, func() int { return testnats.Main(m) })`).
`packages/envoy/internal/dispatch/store/storetest`'s `Open` gives each test a clone of Dispatch's schema in the same way, but the template it clones is the server's, not the package's (below).
The broker's `packages/envoy/internal/cipher/store/storetest` (`URL`, `Open`) copies a template that is the server's too: one per login and migration set, `broker_template_<digest of the embedded migrations>_<login key>` (the login key is 12 hex digits of the SHA-256 of the login's name), owned by that login and made once under an advisory lock taken in the server's `postgres` database.
Every broker test binary of a run, and of every later run of the same migrations on that server as that login, copies it, so no binary owns it.
It is the login's because Postgres copies a database only for its owner, a superuser, or where the database is marked a template, and a copy keeps its template's owner of schema and tables:
another login's template would refuse the copy, or hand it a schema and tables that login owns.
It differs from Dispatch's in two ways.
Nothing drops it, where a process that builds Dispatch's Open template drops each other `dispatch_shared_v1_` template of its login that no running process holds, and never a `broker_template_` one (below).
A test drops its own copy in its own cleanup (`testdb.AdminPool.DatabaseOn`) and waits for that drop's checkpoint, since no broker package has a `TestMain` that would wait for drops left running.
The broker harness owns one admin pool of up to four connections per test binary for `BROKER_TEST_DATABASE_URL` because that login and database outlive the binary.
Calls to `testdb.DatabaseOn` always use direct connections so they cannot keep a temporary login or admin database open after its test.
CI gives each job a server of its own; on a server that outlives runs, as a dev box's does, each login and set of migrations leaves one broker template, and a change to how `Migrate` applies the files that leaves them as they are reuses the template the earlier code built.
`drop database broker_template_<digest>_<login key>` makes the next run build it again, and the `broker_test_<hex>` copies a killed test binary left are dropped the same way when no run is going.
`testdb.Database` is still there for a test that wants an empty database:
`internal/record`'s own tests apply part of the migration set by hand and assert what `Migrate` then returns, which a migrated clone would not let them do.
`internal/store` cannot import `internal/testpg`, which imports it.
Both use `packages/daemon/internal/testpg/testdb.Template`, which migrates once, makes separate file-copy clones and waits for every drop:
`testpg.Main` supplies the daemon's migration for the packages that clone through `testpg`, and `internal/store`'s own `TestMain` supplies it for the store's tests.
The store's `migratedStore` takes a clone of that migrated schema.
Its `emptyStore` makes an empty database and runs no migration, for the migration, upgrade and rollback tests.
`testdb` imports no package of the module except `internal/testwait`.
A panic, timeout or kill can leave `legion_store_test_template_<hex>` and pending clones behind.
After the test binary stops, remove each leftover with `drop database <name> with (force)`.
Each of those tests runs beside the others on databases and pools of its own, four at a time unless the command line names a `-parallel` (`storeTestParallelism`).
A pool writes its refusals, and `Transact`'s lines about a commit over that `*Pool` itself, to its own log (`Pool.log`), so a test reads its own lines there (`captureLog`) and never swaps the default logger.
`Transact`'s lines about a commit over any other `TxPool`, a test's wrapper of a `*Pool` included, go to the default logger.
`internal/daemon`'s tests boot daemons, which migrate the database they are given:
each test's daemons write in a clone of the package's template (`testDSN`), so a boot there finds the schema in place, and the tests run beside each other on databases of their own.
So do `internal/workflow`'s, each driving its engine over a clone of its own (`migratedPool`), four at a time unless the command line names a `-parallel` (`workflowTestParallelism`).

A scratch Dispatch that `internal/daemon`'s tests start from this process's build starts on a file copy of one template database, with JIT off, at a URL of `testdb.DatabaseURL` with no pgxpool key, because a child process reads it (`scratchDispatchClone`).
A boot on an empty database runs every one of Dispatch's migrations before it serves.
The template's build deletes the `duty_passes` rows its boot wrote, so a copy's periodic duties run at its boot as a fresh database's do.
A build that fails fails its test and every later test that asks for the template, with its error, and no test falls back to an empty database.
A scratch Dispatch of an archived checkout's binary still gets an empty database (`testdb.PlainDatabase`), since that binary migrates the schema of another build.
The package's `TestMain` drops the template (`scratchDispatchTemplateMain`), and a drop that fails makes the run fail.
A killed run can leave `dispatch_scratch_template_<hex>` and `dispatch_scratch_test_<hex>` databases behind: drop each with `drop database <name> with (force)` when no run is going.

Dispatch's store package cannot import `storetest`, which imports it, and its migration tests each need the schema as it stood at some earlier version.
Its own tests take `openMigratedTestStore(t, version)` (`store_test.go`): a file copy of a template migrated through that version, and `openTestStore(t)` is the copy of the newest one.
A run builds one template for each version its tests ask for, from the template of the nearest version below it, and an ask waits only for the build of the template it answers (`templateLadder`); the package's `TestMain` drops them all when the run ends.
A test that moves its copy further forward applies only the migrations past its version (`migrateAbove`), not the whole history again, and a test that only needs a schema takes a copy rather than running `Migrate` on an empty database, which only the tests of the runner itself do, and three tests that need an empty database.
Each case of `TestTheMigrationRefusesADatabaseItCannotRead` needs a database of another locale, which only template0 makes: a copy keeps its template's locale.
The fresh store of `TestThePullRequestReadMigrationsApplyOverAStoreAtTheMigrationBeforeThem` is a store migrated from empty, which the test compares the upgraded store with.
`TestTheMigrationsKeepTheVersionOfABtreeGinCreatedBeforeThem` creates the extension btree_gin at version 1.0 before any migration runs, and its subject is that every migration then keeps that version.

Every top-level test of the store package calls `t.Parallel()` as its first statement, or says on its first line, in a `// Not parallel:` comment, why it cannot: the default logger it swaps, a package variable it writes, a value of the process that every owner lock writes and it reads (the mode `lastOwnerLockMode` reads), the process's heap it measures, or a wall-clock bound it holds.
`TestEveryTestCallsParallelOrSaysWhyNot` (`parallel_rule_test.go`) fails naming each test with neither the call nor the comment.
Eight run at once (`storeTestParallelism`).

A timer of the store's own code that a test waits past runs on a clock the test sets to a `clocktest.Fake` and moves: the store's clock or the clock a health probe is given (`HealthyOn`, `HealthyOnBy`).
The store's clock is the Clock of `Store.locking`, which pgmigrate reads itself (a nil Clock as `clock.Real()`) and which `clk()` reads the same way for `lockMigrations`' pause, the held time a search items fill batch answers and the `issue_sessions` fill's retry pause alone.
On it run the runner's pause between two attempts, its lock watch, the bounds of a holder's diagnosis, `lockMigrations`' pause between two tries of the migration key, the time a search items fill batch answers it held the shared lock (`fillSearchItemsBatch`) and the `issue_sessions` fill's retry pause after a batch's nowait lock failed (`fillIssueSessionsBatch`).
No test waits out the key's pauses on the real clock.
Where several runners wait for the key at once, the test moves the fake past their pauses only while no session holds the key (`receiveEveryRunnerMovingPastTheKeyPauses`): the holder's bound on the restore of a concurrent build's settings runs on the same clock, and a move past it ends the restore and fails the boot.
The store's runner and its census run under one lock discipline (`Store.locking`, a `pgmigrate.Locking` of the store's clock, its lock timeout and its index build lock timeout), whose zero value every store `Open` returns keeps; a test gives the one store it runs a shorter lock timeout only where no verdict depends on how short it is, and a test whose verdict depends on it, one that reads that a wait lasted the timeout before it gave up, keeps production's 5 s.
A time the database judges, such as an expiry or a stamp of `now()`, is read off the database's clock (`select clock_timestamp()`), never off the test process's.
A window the database judges in a statement, such as a DPoP proof's record or a claim's retry window, is checked at an instant the test reads once off that clock and names to the store (`judgeAt` of `DPoPProofs` and `MachineLoginRevocations`, nil in every deployment), 1 s inside and 1 s past its cutoff; and beside those rows, with `judgeAt` nil, against that clock as it read around the call (`judgedAroundTheCall`): each try stages the cutoff a span past the clock, reads the clock just before and just after the call, and asserts the inside verdict where that bracket ends before the cutoff, the outside verdict where it begins at or past it, and nothing where it straddles it, until both are asserted.
The outside tries stage a span of zero, which the bracket begins past on any machine; the inside tries start at 10 ms and double after each try that does not reach the inside verdict, up to a minute.
A slow machine changes which verdict a try asserts, never whether it holds.
A statement that judges later than the database's clock by the span that reached the inside verdict, a minute at most, fails the row on any machine, and one that judges earlier by more than the time from the staging to the call fails it too: either way the row catches a shift of a minute wherever the call starts within a minute of the staging.

`storetest`'s `Open` clones a template that belongs to the Postgres server, not to one test binary.
The server keeps one such template for each set of migrations and each login, named `dispatch_shared_v1_<16 hex>_<12 hex>`.
The first 16 hex digits come from the embedded migration files (`store.MigrationsDigest`) and from the steps that `storetest` adds outside them (`templateForm`).
The last 12 hex digits come from the login.
Only the owner of a database, or a superuser, can copy a database that is not marked as a template, so each login makes and copies its own.
Every test process of that login on that server clones the same template.

`storetest.Main` and `storetest.Run` find or make Open's template in `TestMain`, before the first test, where `DISPATCH_TEST_DATABASE_URL` is set and the run is not `go test -list`.
So the first test of a package that opens a database pays for one clone only.
When each test binary made a template of its own, that first test paid 3.8 to 8.5 s for it in CI's envoy-go job.
Each binary writes one line to stderr for the template: `storetest: Open's template <name> on <host:port> found in <d>`, `… made in <d>`, or `storetest: Open's template on <host:port> could not be made after <d>: <error>`.
A template that cannot be made does not stop the binary, and each test that asks for it fails with the error.
A run of one test by name looks for the template even where that test opens no database, and makes the template where the server does not have it.

A process that finds the template uses it at once.
A process that does not find it takes the build lock, an exclusive advisory lock, in the server's `postgres` database, whatever database the URL names.
It then looks again, so two processes that start together make the template once.
The process that makes it builds it under a temporary name, migrates it, closes it to connections and then renames it, so a database of the template's name is always complete.
Each test process keeps one connection to the server's `postgres` database for its whole run (its `application_name` is `storetest template <pid>`).
On that connection it keeps the hold: a shared advisory lock on the template it uses.

A test process drops a server template in two places only, both around a build of its own.
A process counts a template that a drop stopped before its end left invalid (`datconnlimit = -2` in `pg_database`) as missing, and drops it under the build lock before it builds the template again.
That drop is safe though running processes may still keep the hold on it: Postgres refuses to clone or connect to an invalid database, so no process can still clone it.
Before it builds, a process also drops each unfinished build of its own login, a build whose process no longer holds the build lock.
That process stopped during the build; or a step failed and the process gave the build up, since a process whose build fails leaves the build on the server and goes on running; or the process lost its connection to the server's `postgres` database, and the build lock with it, while its migration, on a connection of its own, may still be writing the build.
No process can still finish such a build: a process whose step failed gave it up, and the steps that end a build (ending its sessions, closing it to connections and renaming it) run on the process's connection to the server's `postgres` database, which a stopped or disconnected process no longer has.
So the drop ends no build that could still finish.
After it builds, it sweeps: it drops each other `dispatch_shared_v1_` template of its own login that no running process holds, and writes `storetest: swept <name>, which no running test process holds` for each.
So a server that outlives runs, such as the container of `packages/envoy/scripts/dev-postgres.sh` or a pod's test server, keeps the templates in use and the newest one.
In CI the server of a job ends with the job.
After its tests, where every drop ended, `Run` writes `storetest: shared templates on <host:port> after this binary's tests: <names>`, with each `dispatch_shared_v1_` database on the server.

A process can lose its connection, and with it the hold, while it runs, and a sweep can then drop the template.
The next clone of Open's template in that process, or its next copy of the template for a `Filled`, then finds the template gone.
The process then finds or makes the template again, once, and writes its stderr line again, so no test fails for that.

The template's name does not cover the Go code of the migration runner (`prepareVersionTable`, `pgmigrate`).
After a change to the runner that leaves the migration files and `templateForm` as they are, a run on a server that outlives runs finds the template that the old runner built, and uses it.
On such a server, drop that template by hand when no run is going: `drop database <name> with (force)`, with the name in the binary's `found` line.
The next run then makes it again with the new runner.
Drop the `dispatch_template_…` and `dispatch_test_…` databases that a killed run left in the same way, when no run is going.

Every other template stays the test binary's own: each `OpenFrom` caller's and each `Filled`'s, which `storetest` drops at the binary's end, and the store package's per-version templates (above).
A package whose tests each need the same rows names a `storetest.Filled`, a key and a `Fill`: its template is a file copy of Open's, as the store package's per-version templates are copies of the nearest one below them, into which `Fill` writes the rows once before the template is closed to connections, and each test that calls `OpenFilled` gets a clone of it, statistics included.
Under `storetest.Main`, the first test that asks for a template of the binary's own makes it.
A package whose `TestMain` is `storetest.MainEager(m, filled...)` (or `storetest.RunEager` around another harness's Main) makes each `Filled` template it names in `TestMain`, after Open's, and writes one line to stderr for each (`storetest: template "<key>" made in <d>`).
The time moves from that test to `TestMain` and is not saved: it stays in the package's time, so a run of one test by name in such a package pays for those templates even where that test opens no database.
A `Filled` template that cannot be made fails each test that asks for it, with the error, as under `Main`.

A pgx pool a daemon test opens holds four connections, unless `LEGION_TEST_PG_DSN` sets a size of its own (`pool_max_conns`), which it keeps.
pgx sizes a pool with no size of its own at the greater of 4 and the machine's CPU count, so on a large machine one test could ask for more connections than PostgreSQL's default 100 allow, and pass only on a small one.
`testdb.PoolBounded` gives a URL the pool keys `LEGION_TEST_PG_DSN` sets, or `pool_max_conns=4` (`testpool.PoolConns`) where it sets no size;
`testdb.Database`, `testpg`'s `Clone`, and the `testDSN` of `internal/daemon` and `internal/store` answer such URLs.
A URL that libpq, `pgx.Connect`, `psql`, a scratch Dispatch or another child process reads takes `testdb.PlainDatabase` or `testdb.DatabaseURL` instead, which hold none of pgxpool's keys even when `LEGION_TEST_PG_DSN` sets one:
`pgx.Connect` sends such a key to the server, which refuses it, `psql` refuses the URL, and Dispatch refuses a URL that sets `pool_max_conns`.

A pool a test builds itself takes its size from Envoy's public `testpool` package, which holds the same rule:
a `pool_max_conns` the DSN names wins, and `testpool.PoolConns` is the size where it names none.
Envoy's `storetest.URL` and a test's own temporary database name none.
`testdb.Outage` keeps the query of the DSN it is given, so its DSN names a size where the caller's does:
an Outage of `testDSN(t)` (`store/bound_outage_test.go`) or of `testdb.Database` carries the bounded size, which its pool keeps, and `testdb.Outage`'s on an unsized URL names none.
`testpool.ParseConfig` and `testpool.NewPool` apply the rule to a DSN, and `testpool.Size` to a configuration another factory parsed:
`owedwrite_test.go`'s pool, on an Outage of a literal unsized URL, takes the daemon store's `PoolConfig` for its dial hook, then `testpool.Size`.
A test that needs another size names it in the DSN or sets MaxConns itself.
`testpool` is a public package of the Envoy module, which the daemon imports through its replace, and imports only pgx and the standard library:
Envoy's `internal/testpg` imports testcontainers.

A test that needs one of envoy's binaries takes it from
`packages/daemon/internal/testbuild`'s `EnvoyBinary`, which builds each command once per test
process and removes the directory when `testbuild.Main` ends the run.

A test that needs the Envoy listener production runs, rather than the checkout's, takes `packages/daemon/internal/testenvoy`'s `Start` with the binary `testenvoy.PinnedBinary` answers:
the listener `scripts/e2e/lib/live-rig.sh` builds from the commit `pinned.go` names.
`PinnedBinary` refuses a binary whose Go build information names another commit or a modified tree, and skips the test where the script named none.
The package's own tests run the checkout's listener (`testbuild.EnvoyBinary(t, "./cmd/listener")`), since they hold the helper and not a release.
`packages/daemon/internal/daemon/RIG.md` says how a live proof runs on the rig that starts it.

A test changes no server setting (`fsync`, `full_page_writes`, `max_wal_size`): the server
`DISPATCH_TEST_DATABASE_URL` names can hold other databases, such as the local Dispatch's on
`packages/envoy/scripts/dev-postgres.sh`'s container.
