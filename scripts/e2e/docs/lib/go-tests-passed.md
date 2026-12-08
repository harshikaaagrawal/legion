# lib/go-tests-passed.sh

The read a live proof makes of a Go test's own result line.
Sourced, never run: it defines `go_tests_passed`, sets no variable, and needs nothing of its caller's.

```sh
. "$root/scripts/e2e/lib/go-tests-passed.sh"     # sourced, never run
missing=$(go_tests_passed "$log" TestA TestB) || fail "no --- PASS line for $missing"
```

A run of `go test`, or of a test binary built with `go test -c`, exits 0 when its `-run` pattern matches no test, and exits 0 when the test it runs calls `t.Skip`.
So a proof that read the exit status alone would pass a renamed test, or one that skipped, having proved nothing.
A proof reads the test's own line instead: `go test -v` (a test binary's `-test.v`) prints `--- PASS: <name> (<seconds>s)` at the start of the line for a top-level test, and four spaces deeper for each level of subtest.

`go_tests_passed LOG NAME...` returns 0, printing nothing, when for each NAME a line of the file LOG starts with `--- PASS: NAME (`.
Otherwise it prints on stdout one line, the NAMEs that have no such line, in the order given and separated by single spaces, and returns 1, so the caller names them in its own FAIL line.
A LOG the shell cannot open counts every NAME as missing, and the shell names the file on stderr.
Called with no NAME, it prints `go_tests_passed: name at least one test` on stderr and returns 2, since an empty list must never pass.
Called with an empty NAME, it prints `go_tests_passed: a test name is empty` on stderr and returns 2 before it reads LOG, since that NAME's line, `--- PASS:  (`, is one no run prints, yet the missing list could not name it, so it would pass any run.

The line must start with that exact text at its first column, and the text is fixed, never a pattern:

- `--- PASS: TestFooBar (` does not satisfy `TestFoo`, since the ` (` after the name is part of the text

- a subtest's line, indented four spaces for each level, satisfies no NAME, so a caller names top-level tests alone

awk's `index` matches the text, which awk reads from the environment of its one command rather than from `-v`, which reads backslash escapes in a value; grep would read a pattern.
LOG reaches awk on stdin, never as an operand: awk reads an operand of `-` as its stdin, and one of the form `name=value` as a variable to set, after which it reads its stdin, so either would read the caller's stdin in place of LOG.

[`controller-sweep-kind.sh`](../controller-sweep-kind.md#controller-sweep-kindsh) (each driver's check), `dispatch-broker.sh` (each test its mode selects), [`dispatch-served-addresses.sh`](../dispatch-served-addresses.md#dispatch-served-addressessh) (its two tests) and [`lib/live-daemon-proof.sh`](./live-daemon-proof.md#liblive-daemon-proofsh) (the `proof` check) call it.
[`lib/go-tests-passed.test.ts`](../../lib/go-tests-passed.test.ts) (`bun test scripts/e2e/lib`) drives the function over the log of a run whose `-run` matched no test, a skip, a longer name's line and a subtest's line, over a LOG whose path awk would read as a `name=value` assignment while stdin holds the test's line and a LOG that does not exist, and over a call that names no test and one that names an empty test, and the code of the first two callers that reads its driver's output over a stand-in driver that exits 0: `drive` taken out of its script, and the whole of `dispatch-broker.sh` over stand-ins of `go`, `psql` and `python3`.
