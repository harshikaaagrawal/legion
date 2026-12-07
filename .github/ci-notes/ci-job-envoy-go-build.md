# Notes for the envoy-go-build job's steps

Derivations of `.github/workflows/ci-job-envoy-go-build.yaml`.
The citations that point here name the sections below.
The harness pool itself, its wait and its record, is `.github/ci-notes/ci.md#the-harness-pool`.

## Which steps run in the pool, and in what order

envoy-go-build queues its fifteen independent check, build, vet and test steps through the harness
pool, each multi-line script the body of an exported shell function, `pooled_<entry>`, that
`bash -e -c` runs (`.github/scripts/ci_job_reads.py#pooled_script` says why). Each is queued as soon
as what it needs has run, longest first. The build of the services and of listenerwire's four
envoy client packages is queued right before the listenerwire tests, whose clients test runs
`go list -deps -export` over those packages: it reads the export data the build has written to the
Go build cache, which serves both commands at once, and compiles what the build has not written
yet. The darwin vet needs a cache restore of its own,
`go-envoy-darwin-vet`, which runs after the twelve commands that need only the `go-envoy` restore
are queued: the pool admits in queue order, so none of the twelve waits for that restore, and the
vet takes a slot once the twelve have theirs. The edited-migrations check and the pmdoc differential
(`--minutes 3`) are queued after the plain step that runs .github/scripts/edited-migrations-base.sh
and writes its `base` output. The setup, cache-restore and base steps stay plain steps: each pooled
command takes the PATH and caches left before it, the base step is the job's one fetch with a depth,
and a pooled command cannot write `GITHUB_OUTPUT`. The wait comes before the
`legion-envoy-binaries-pr` and go test events uploads, since `Pack envoy binaries` and the gotestsum
steps write those files in the pool.
