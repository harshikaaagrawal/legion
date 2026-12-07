# tools/bazelci/testdata

The fixtures of `tools/bazelci/execlog`, `tools/bazelci/bep`, `tools/bazelci/bucket`, `tools/bazelci/cmd/bazel-cache` and `tools/bazelci/cmd/bazel-sweep`, each captured from the real program by `tools/bazelci/cmd/bazel-capture`, or, for GitHub's API (`github/`), read with `gh api`: each answer saved whole, but the compare (`github/compare-main-behind.json`), which `jq` saves without the commits it lists (below).
No fixture is written by hand: each capture makes its fixture directory anew, so a file written by hand beside a capture's output would go with its next run.
Each captured fixture directory holds `command.txt`, the exact commands that made it, setup commands included; the sections below list every command.

## The workspaces the captures run

| Directory | What it is |
| --- | --- |
| `capture-ws/` | A Bazel workspace of its own (`MODULE.bazel`, `.bazelversion` 8.9.0; it also builds under 9.3.3): `pass_test`, `fail_test`, `timeout_test` (sleeps past `--test_timeout=3`), `sharded_test` (`shard_count = 2`), `flaky_test` (fails on its first try and passes on its second), `reports_test` (writes its own `test.xml` and `playwright-report.json` into `$TEST_UNDECLARED_OUTPUTS_DIR`, the path the browser targets' Playwright JSON report takes), `browser_retry_test` (exits 0 and writes `playwright-retry-report.json`, a byte copy of `playwright/report.json` that `bazel-capture uploads` checks, as its `playwright-report.json`: a browser target whose Playwright runner retried a row), the `genrule` `gen`, and `inputs_test`, which holds each kind of typed input (a source file, a data directory, an unresolved symlink, a runfiles symlink, optionally an empty directory and an empty file, arguments, `exec_properties`), its values in `variant.bzl` and its rules in `defs.bzl`. |
| `capture-ext/` | The module `ext`, which `capture-ws` takes by `local_path_override`: its `ext_test` has a runfiles tree with no file of `capture-ws`, so the compact log gives it a `_main/.runfile` input with no digest. |
| `capture-playwright/` | One Playwright spec that needs no browser: it fails while its marker file is absent, writes it, and so passes on its retry (`retries: 1`). |
| `capture-playwright-projects/` | One Playwright spec that needs no browser, in the shape `packages/dispatch/e2e/playwright.config.ts` gives a report: two named projects, `chromium` and `firefox` (of the devices that configuration names), and a `describe` suite inside the spec file's own suite. Its first row fails on its first try in `chromium`, writing its marker, and passes on its retry (`retries: 1`); the others pass, or are skipped. |

These are test data, not packages of the repository's own build.

## The commands

The pod has no Bazel on its PATH, so the two Go tools come from `go install` under the scratch directory first:

```sh
GOBIN=/legion/scratch/tmp/infra-7803/bin go install github.com/bazelbuild/bazelisk@v1.31.0
GOBIN=/legion/scratch/tmp/infra-7803/bin go install github.com/buchgr/bazel-remote/v2@v2.6.4
```

Then, from the repository's root (`go -C tools run` is `cd tools && go run`):

```sh
go -C tools run ./bazelci/cmd/bazel-capture playwright --scratch=/legion/scratch/tmp/infra-7803/capture
go -C tools run ./bazelci/cmd/bazel-capture playwright-projects --scratch=/legion/scratch/tmp/tmp.mvbQgK3MKm
go -C tools run ./bazelci/cmd/bazel-capture bazel --scratch=/legion/scratch/tmp/infra-7803/capture --bazel=/legion/scratch/tmp/infra-7803/bin/bazelisk --bazelisk-home=/legion/scratch/tmp/infra-7803/bazelisk --output-user-root=/legion/scratch/tmp/infra-7803/bazel-root --bazel-remote=/legion/scratch/tmp/infra-7803/bin/bazel-remote
go -C tools run ./bazelci/cmd/bazel-capture bazel --bazel-version=9.3.3 --scratch=/legion/scratch/tmp/infra-7803/capture --bazel=/legion/scratch/tmp/infra-7803/bin/bazelisk --bazelisk-home=/legion/scratch/tmp/infra-7803/bazelisk --output-user-root=/legion/scratch/tmp/infra-7803/bazel-root-9 --bazel-remote=/legion/scratch/tmp/infra-7803/bin/bazel-remote
go -C tools run ./bazelci/cmd/bazel-capture artifact --head-sha=d679cfeb6efb6d31582c7a8b5ec4502cc63be8fd --scratch=/legion/scratch/tmp/infra-7803/capture --bazel=/legion/scratch/tmp/infra-7803/bin/bazelisk --bazelisk-home=/legion/scratch/tmp/infra-7803/bazelisk --output-user-root=/legion/scratch/tmp/infra-7803/bazel-root --bazel-remote=/legion/scratch/tmp/infra-7803/bin/bazel-remote
go -C tools run ./bazelci/cmd/bazel-capture uploads --head-sha=d679cfeb6efb6d31582c7a8b5ec4502cc63be8fd --scratch=/legion/scratch/tmp/infra-7803/capture --bazel=/legion/scratch/tmp/infra-7803/bin/bazelisk --bazelisk-home=/legion/scratch/tmp/infra-7803/bazelisk --output-user-root=/legion/scratch/tmp/infra-7803/bazel-root --bazel-remote=/legion/scratch/tmp/infra-7803/bin/bazel-remote
```

The GitHub API answers are each one read-only request, saved whole (`gh api <path> > <file>`), but the compare, saved without the commits it lists (`base_commit`, `merge_base_commit`, `commits` and `files`), which hold people's names and the program reads none of:

```sh
gh api repos/cybermonklabs/legion/actions/runs/47573041552 > github/run-pull-request.json
gh api repos/cybermonklabs/legion/actions/runs/47573041552/attempts/1 > github/run-pull-request-attempt-1.json
gh api repos/cybermonklabs/legion/actions/runs/47573041552/attempts/2 > github/run-pull-request-attempt-2.json
gh api repos/cybermonklabs/legion/actions/runs/47573041552/attempts/3 > github/run-pull-request-attempt-3.json
gh api 'repos/cybermonklabs/legion/actions/runs/47573041552/artifacts?per_page=100' > github/run-pull-request-artifacts.json
gh api repos/cybermonklabs/legion/actions/runs/47579031385 > github/run-merge-group.json
gh api repos/cybermonklabs/legion/actions/runs/47447270607 > github/run-schedule.json
gh api repos/cybermonklabs/legion/actions/runs/47569279272 > github/run-dispatch.json
gh api 'repos/cybermonklabs/legion/actions/workflows/ci.yaml/runs?status=cancelled&per_page=5' > github/workflow-runs-cancelled.json
gh api repos/cybermonklabs/legion/compare/refs/heads/main...9d1aabcf25c5a5a043e67941ccbccdbbfd6d53fb | jq -c 'del(.base_commit, .merge_base_commit, .commits, .files)' > github/compare-main-behind.json
```

The exact line of every command each capture ran, in order, is in `playwright/command.txt`, `playwright-projects/command.txt`, `bazel/command.txt`, `artifacts/command.txt` and `uploads/command.txt`, and each fixture directory's own `command.txt` holds the lines that made it.
What each one ran, after the common flags below (`<cache>` is a CI job's cache flags):

| Fixture | Commands |
| --- | --- |
| `playwright` | `bun add --exact @playwright/test@1.64.1` in a scratch directory with a bare `package.json`, a copy of `capture-playwright/` there, then `PLAYWRIGHT_JSON_OUTPUT_FILE=…/report.json CAPTURE_MARKER_DIR=<empty directory> bunx playwright test --reporter=json` |
| `playwright-projects` | the same, with a copy of `capture-playwright-projects/` |
| `bazel/cold` | `bazel clean`; `bazel test <cache> //:pass_test //:reports_test @ext//:ext_test //:gen` with a new disk cache and an empty bazel-remote; the disk cache and the tests' testlogs directories copied |
| `bazel/disk-hit` | `bazel clean`; the cold command again, on the cold run's disk cache |
| `bazel/remote-hit` | each file of the cold run's disk cache PUT into bazel-remote's HTTP API (`/cas/<hash>`, then `/ac/<hash>`); `bazel clean`; the cold command with a new disk cache |
| `bazel/failure` | `bazel test <cache> //:fail_test` (exit 3) |
| `bazel/timeout` | `bazel test <cache> --test_timeout=3 //:timeout_test` (exit 3) |
| `bazel/sharded` | `bazel test <cache> //:sharded_test` |
| `bazel/flaky` | the marker directory emptied; `bazel test <cache> --flaky_test_attempts=2 --test_env=CAPTURE_MARKER_DIR=<it> --sandbox_writable_path=<it> //:flaky_test`; its testlogs directory copied |
| `bazel/audit` | `bazel clean`; `bazel test <cache> --nocache_test_results --noremote_accept_cached` on the cold run's targets |
| `bazel/action-cache-hit` | `bazel shutdown`; the cold command again (Bazel's persistent action cache serves each test) |
| `bazel/expanded` | `bazel clean`; `bazel test //:pass_test //:reports_test @ext//:ext_test //:sharded_test //:gen` with no cache; `bazel clean`; the same with `--execution_log_json_file=…/execution-log.json` in place of the compact log |
| `bazel/cut` | no command: the cold log decompressed, cut inside its last spawn entry, compressed again |
| `bazel/query` | `bazel query --lockfile_mode=off 'deps(//...)' --output=streamed_jsonproto` |
| `bazel/variants/<name>` | `bazel shutdown`; capture-ws and capture-ext copied into the scratch directory; for each variant, `variant.bzl` written with one value changed from the baseline's (or a line added to `inputs_test.sh`, or another `--test_env=CAPTURE_VARIANT` value), then `bazel test --disk_cache=<one new directory> --test_env=CAPTURE_VARIANT=<a or b> //:inputs_test` in the copy: `baseline` (after `bazel clean`), `cached` (after `bazel clean`: a disk cache hit), `audit` (after `bazel clean`, `--nocache_test_results --noremote_accept_cached`), `source-content`, `data-file`, `empty-directory`, `symlink-target`, `runfiles-mapping`, `empty-file`, `argument`, `environment`, `platform`; `bazel shutdown` in the copy |
| `bazel-9.3.3/<shape>` | the `cold`, `disk-hit`, `audit` and `expanded` shapes' commands with `USE_BAZEL_VERSION=9.3.3` and an output user root of their own |
| `bazel-remote-bucket` | bazel-remote `--storage_mode=uncompressed --http_proxy.url=http://127.0.0.1:<stand-in port>`; `bazel clean`; `bazel test --remote_cache=grpc://127.0.0.1:19092 --remote_upload_local_results=true //:pass_test //:gen`; a wait until the stand-in has had no PUT for 5 s |
| `artifacts/executed` | `bazel clean`; `bazel test <cache> //:pass_test //:reports_test @ext//:ext_test` with a new disk cache and an empty bazel-remote; `bep.Bundle` |
| `artifacts/served` | the executed run's disk cache PUT into bazel-remote's HTTP API; `bazel clean`; the executed command with a new disk cache; `bep.Bundle`; the served-download proof |
| `artifacts/sharded` | `bazel test <cache> //:sharded_test` with a new disk cache; `bep.Bundle` |
| `artifacts/retry` | the marker directory emptied; `bazel test <cache> --flaky_test_attempts=2 --test_env=CAPTURE_MARKER_DIR=<it> --sandbox_writable_path=<it> //:flaky_test` with a new disk cache; `bep.Bundle` |
| `artifacts/audit` | `bazel clean`; `bazel test --nocache_test_results --noremote_accept_cached //:pass_test //:reports_test @ext//:ext_test` with no remote and no disk cache; `bep.Bundle` with no disk cache |
| `uploads/build` | `bazel clean`; `bazel test <cache> //:gen //:pass_test` with a new disk cache; `bep.Bundle` |
| `uploads/browser-retry` | `bazel clean`; `bazel test <cache> //:browser_retry_test` with a new disk cache; `bep.Bundle` |
| `uploads/flip-pass` | `bazel clean`; the marker directory emptied and `flaky_test.tried` written in it; `bazel test <cache> --test_env=CAPTURE_MARKER_DIR=<it> --sandbox_writable_path=<it> //:flaky_test` with a new disk cache (it passes); `bep.Bundle` |
| `uploads/flip-fail` | `bazel clean`; the marker directory emptied; the flip-pass command with a new disk cache (it fails, exit 3, for the same digest); `bep.Bundle` |
| `uploads/daily-fail` | `bazel clean`; the marker directory emptied; the flip-pass command with `--nocache_test_results --noremote_accept_cached` and a new disk cache (it fails with no action digest and the same input key); `bep.Bundle` |

`bazel`, `artifact` and `uploads` end with `bazel shutdown`.

Without `--bazel` and `--bazel-remote` the command runs `go run github.com/bazelbuild/bazelisk@v1.31.0` and `go run github.com/buchgr/bazel-remote/v2@v2.6.4` itself.
Every Bazel command has the pod's startup flags (`--output_user_root=… --host_jvm_args=-Xmx1536m`), `USE_BAZEL_VERSION=8.9.0` (9.3.3 for `bazel-9.3.3/`), and an environment of `PATH`, `HOME`, `USER` and `TMPDIR` alone, because Bazel writes its client's whole environment into the build events (`--client_env` in the unstructured command line).
Every invocation has `--jobs=1 --local_test_jobs=1 --local_resources=cpu=2 --local_resources=memory=2048`, `--nozip_undeclared_test_outputs` (today's report carriage) and `--nobuild_event_json_file_path_conversion`: with a remote cache on, Bazel otherwise writes each report reference as a `bytestream://` URI of the cache, which names no file on the runner, and `bep.Bundle` reads only `file://` references.
A CI job's cache flags are `--disk_cache=<new directory> --remote_cache=grpc://127.0.0.1:<port> --remote_upload_local_results=false --remote_download_minimal --remote_download_regex=.*testlogs/.*`, with bazel-remote `--storage_mode=uncompressed` on 127.0.0.1 ports 19092 (gRPC) and 19093 (HTTP).

## The fixtures

| Fixture | Made by | What it holds |
| --- | --- | --- |
| `playwright/report.json` | `playwright` | Playwright 1.64.1's `--reporter=json` report (`PLAYWRIGHT_JSON_OUTPUT_FILE`) of one row that fails on its first try and passes on its retry: status `flaky`, results `failed` then `passed`. |
| `playwright-projects/report.json` | `playwright-projects` | Playwright 1.64.1's `--reporter=json` report of `capture-playwright-projects/projects.e2e.ts`, in the shape `packages/dispatch/e2e/playwright.config.ts` gives a report: the projects `chromium` and `firefox`, the spec file's suite with a `describe` suite inside it, one `chromium` row that fails on its first try and passes on its retry (status `flaky`, results `failed` then `passed`), beside rows that passed and skipped rows. |
| `bazel/<shape>/bep.json`, `execution-log.binpb.zst` | `bazel` | One build-event stream and compact execution log per shape: `cold`, `disk-hit`, `remote-hit` (through bazel-remote), `failure`, `timeout`, `sharded`, `flaky` (`--flaky_test_attempts=2`), `audit` (`--nocache_test_results --noremote_accept_cached`), `action-cache-hit` (`cachedLocally`, after `bazel shutdown`), and `expanded` (no cache; with `execution-log.json`, Bazel's own expanded log of a second run of the same targets). |
| `bazel/cut/execution-log.binpb.zst` | `bazel` | The cold log cut inside its last spawn entry and compressed again (`cut/command.txt` says where). |
| `bazel/variants/<name>/execution-log.binpb.zst` | `bazel` | The compact log of one run of `inputs_test` per variant: one equal key for its cold, cached and audit runs, and one changed key for each kind of input. |
| `bazel-9.3.3/<shape>/` | `bazel --bazel-version=9.3.3` | Bazel 9.3.3's build events and compact logs of `cold`, `disk-hit`, `audit` and `expanded` (with Bazel 9.3.3's own `execution-log.json`). |
| `bazel/cold/disk-cache/`, `disk-cache.txt` | `bazel` | The disk cache the cold run left with `--disk_cache`, `--remote_cache` and `--remote_upload_local_results=false`: `ac/<D>` holds the ActionResult of each executed spawn's digest D. |
| `bazel/cold/testlogs/`, `bazel/flaky/testlogs/` | `bazel` | Copies of the tests' testlogs directories the shape's references name, for the `bep.Bundle` tests. |
| `bazel/query/deps.streamed_jsonproto` | `bazel` | `bazel query 'deps(//...)' --output=streamed_jsonproto` over `capture-ws`. |
| `bazel-remote-bucket/` | `bazel` | Each object that bazel-remote `--storage_mode=uncompressed --http_proxy.url=…` PUT to a recording stand-in of its HTTP backend (bazel-capture's own Go server) for one build's results: `objects/<name>`, `objects.json` (name, length, SHA-256) and `requests.txt`. |
| `artifacts/<case>/results/`, `artifacts/<case>/cache/` | `artifact` | One invocation's results and cache directories that `bep.Bundle` wrote after a real invocation, each what a CI job places at `<invocation>/` (the manifest's `origin.invocation`, `<case>-0000`) under its two transport roots, `bazel-results-<job>-<attempt>` and `bazel-cache-<job>-<attempt>`: `executed`, `served` (a remote hit of the executed run's results, which reach bazel-remote through its HTTP API the way the uploader puts `bazel-new` into the bucket), `sharded`, `retry` and `audit` (no remote and no disk cache, so no action digest, and a cache directory of `invocation-id.txt` alone). |
| `artifacts/served-proof.txt` | `artifact` | The served-download proof: each report the served run names, against the executed run's copy, by bytes and SHA-256. |
| `uploads/<case>/results/`, `uploads/<case>/cache/` | `uploads` | The upload harness's invocation directories (`tools/bazelci/cmd/bazel-cache`), of the same shape: `build` (a genrule's entry beside a test's), `browser-retry` (a target that passed whose Playwright report holds a row that failed and passed on its retry), and one digest of `//:flaky_test` passed (`flip-pass`), failed (`flip-fail`) and failed in the daily audit mode with no digest and the same input key (`daily-fail`); the capture checks the digests and keys. The harness copies one or more of these captured invocations into a job's two roots at `<invocation>/`, beside the job's `s3-requests.jsonl` at the results root, and serves the two roots as the job's artifacts: its two-invocation job is `artifacts/executed` (executed results with their report associations) and `uploads/browser-retry`. |
| `github/*.json` | `gh api` | GitHub's own answers for a pull request's run of `ci.yaml` with two attempts, each attempt, an attempt it does not have (404) and its artifacts, for a merge group's, a scheduled and a dispatched run, for a list of a workflow's runs (`workflow-runs-cancelled.json`), and for the compare of an older commit of main with main (`compare-main-behind.json`, status `behind`), which `jq` saves without `base_commit`, `merge_base_commit`, `commits` and `files`; the upload's and the sweep's harness fakes the API in their shapes, the sweep's upload runs from that list's run with the upload workflow's name, path and title. No fork's run is saved: the one fork pull request's run names its author, so the harness makes a fork's run by giving the pull request's run another head repository. No answer with an expired artifact is saved either: none of the runs read held one, so the harness sets `expired` on an artifact of the captured list. A dispatch is a write, so its answer (204, no body, as GitHub's documentation gives it) is not captured. |

Git keeps no empty directory, so the testlogs copies and the artifacts' `testlogs/` hold no `test.raw_splitlogs/`; nothing reads one.
`.gitignore` here re-includes the `*.log` reports that the repository's root `.gitignore` drops.
