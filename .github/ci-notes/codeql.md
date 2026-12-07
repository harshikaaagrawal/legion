# Notes for the CodeQL workflow

The derivations behind `.github/workflows/codeql.yaml`.
A `# why:` line of that workflow names the section its job or step rests on.

GitHub's default setup for code scanning is off for this repository.
GitHub refuses results from an advanced configuration while default setup owns the repository's code scanning.
Turning default setup on therefore fails every upload step in this workflow.

## Why only main is scanned

The repository owner chose main-only scans to keep pull-request analyses off GitHub-hosted runners.
Findings arrive after merge rather than before it.
The `main` ruleset has no `code_scanning` rule.
Such a rule holds a pull request until CodeQL reports, but no pull request starts a CodeQL run now.

## What gomod-superseded deletes

The analyze job saves the Go module cache, `~/go/pkg/mod`, only on main pushes whose restore missed the exact key.
The key holds the runner, the Go version and a 64-hex hash of every go.work, go.mod and go.sum.
A change to those files on main gives the next save a new key.
Every run checks out main, so after a save under a new key no run reads the entry under the old key.
Extraction fetches any missing modules.

The gomod-superseded job keeps the key the save used and deletes this ref's other codeql-gomod entries of the same runner and Go.
It runs `.github/scripts/cache-superseded.sh hash codeql-gomod`, the same hash-key case as envoy-infra-superseded.
The [cache notes](ci-caches.md#what-envoy-infra-superseded-deletes) explain that case.
Old unread entries otherwise hold cache space until GitHub removes them after seven days unread and can cause eviction of another family's live entry.
Entries of another runner, Go version or family stay unchanged.
A separate job keeps the token that may delete caches out of the analysis job.

The job reads the save step's outcome through analyze's gomod-saved output.
That outcome is `success` whenever the step ran, because actions/cache/save v6.1.0 warns and exits 0 after a failed save (src/saveImpl.ts).
The cleanup therefore also runs after a save that did not complete, but deletes nothing when the new key is absent.
The job uses `!cancelled()`, so it follows a save even when the later analysis fails.
The schedule and a push that hit the exact key run no save step and delete nothing.
