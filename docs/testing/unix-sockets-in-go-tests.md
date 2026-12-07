# Unix sockets in Go tests

A unix socket path must be 107 bytes or shorter.
Linux's `sun_path` holds 108 bytes with the terminating zero, and Go refuses a longer path with `invalid argument` at `bind`, `listen` or `dial`.
A tmux server socket has the same limit (`Filename too long`).
`t.TempDir()` puts the test's name, cut to 64 bytes, in its path, under `GOTMPDIR` or else `TMPDIR`.
With a long test name and a socket under it, or under a directory made from it (an `XDG_RUNTIME_DIR`, `HOME` or state directory a test sets to `t.TempDir()`), a temporary directory of about 20 bytes is enough to pass the limit, as on a dev box whose `TMPDIR` is on a data disk.

- Take a test's socket directory from the module's `internal/testtmp`, the one helper every test that binds a socket calls (`packages/daemon/internal/testtmp`, and the same file in `packages/envoy`).
  `testtmp.Dir(t, longest)` is a fresh directory of the test's own, removed when the test ends, where `longest` is the longest path the test puts inside it, written relative to the directory (`"g9/.s.PGSQL.5432"`);
  `testtmp.Socket(t, name)` is the path of a socket named `name` in such a directory.
  `Dir` makes the directory under `TMPDIR` and measures what `longest` would come to there;
  only when that passes 107 bytes, or `TMPDIR` holds no directory at all, does it fall back to `/tmp`, and it says so with `t.Logf` when it does.
  Each module's `internal/testtmp` keeps a test that fails a new `os.TempDir()`, or a new `os.MkdirTemp` whose first argument is a string literal naming a directory, anywhere in that module's tests.
  It reads no other shape: a directory named by a variable or a constant, or an `os.CreateTemp`, is left to review.

- Two kinds of site keep a directory of their own on purpose.
  `packages/daemon/internal/shim/socketpath_test.go`'s `roleTempDir` builds a deliberately long one, as long as the `TMPDIR` a Legion role is told, so that its test proves sockets still bind where a role runs;
  a short directory would take the proof away.
  The once-per-binary directories a package's `TestMain` owns (the build directories of `internal/daemon`, `internal/stream` and `internal/runtime/tmux`, the jj configuration directory of `cmd/legion/main_test.go` and the home of `internal/workspace/workspace_test.go` in the daemon module;
  the sign-in secret directory of `internal/cipher/config`, the overlay directory of the exec rows' hooked `agent-secrets` build in `cmd/cipher` (`exec_wait_test.go`), the certificate directory of `infra/seed/main_test.go`, the counted build directory of `internal/dispatch/pmdoc/counted_work_test.go` and the untouched initdb data directory of `internal/cipher/store/storetest/main_test.go` in the envoy module) bind no socket, so they need no byte budget, and no `*testing.T` outlives them, so they keep `os.MkdirTemp("", …)` and a removal in that `TestMain`.

- A test changes a process variable, `TMPDIR` above all, only through `t.Setenv`, and a test that must unset one calls the module's `fixtureenv.Unset`, which goes through `t.Setenv`, never a bare `os.Setenv` or `os.Unsetenv`.
  `t.Setenv` puts back what the process held when the test ends, and Go refuses it in a parallel test or under a parallel parent, while a parallel test runs only beside other parallel tests, so no test can read a value another test changed.
  A bare call has neither fence.

- Before you call a test that binds a socket done, run it with a temporary directory of about 64 bytes.
  A pass under `/tmp` does not show that the test works under a longer one.
  Set `GOTMPDIR` as well, since `t.TempDir()` reads it first:

  ```sh
  L=/tmp/a-deliberately-long-tmpdir-for-unix-socket-path-tests-0001 && mkdir -p "$L"
  TMPDIR="$L" GOTMPDIR="$L" go test ./<package>/... -count=1
  ```
