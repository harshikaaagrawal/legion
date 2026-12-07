# Notes for the text-checks job's steps

Derivations of `.github/workflows/ci-job-text-checks.yaml`.
The citations that point here name the sections below.
The harness pool itself, its wait and its record, is `.github/ci-notes/ci.md#the-harness-pool`.

## Which steps run in the pool, and which stay plain steps

text-checks queues its six `go test` calls through the harness pool, each through gotestsum into its
own events file, which no other call writes, so no call reads what another writes. Five are queued
after setup-go and the gotestsum install, and the tools module's tests after the jj install and the
step that points origin/main at the commit TestRegistryMoves reads. Those setup steps and that step
stay plain steps: a pooled call takes the PATH the steps before its own left, and the origin/main
step's fetch is the job's one fetch with a depth. The wait comes before the job's upload of the go
test events, since a call's events file is whole only once the call has ended.
