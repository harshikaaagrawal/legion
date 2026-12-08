# Fixtures of the merge-group cancel worker's tests

Each file is GitHub's own answer, read with a token on 2026-12-06 and then trimmed to the fields the worker reads and a few beside them.
The repository is renamed `acme/widgets`, the actor `acme-queue[bot]` and the commit message neutral; no token, header of a request or private name is kept.
`fake_github_test.go`'s fake GitHub answers every read from these shapes, changing only the fields a row needs.

| File | Read | Status | sha256 of the answer before it was trimmed |
| --- | --- | --- | --- |
| `runs-page.json` | `GET /repos/{owner}/{repo}/actions/workflows/ci.yaml/runs?event=merge_group&per_page=10&exclude_pull_requests=true` (ten runs, of which one is kept) | 200 | `6873ffbb541ce7a12533417fd08a1a951a6d6c0746db7cf4e7deef541ad8029c` |
| `run.json` | `GET /repos/{owner}/{repo}/actions/runs/{run_id}` | 200 | `258ecfe4ccf71c276016bcf9f95d8136fe6b93a253e9d0c8e363723fc5c5dcd0` |
| `ref.json` | `GET /repos/{owner}/{repo}/git/ref/heads/main` | 200 | `c66724957692002eb5e65e497c4fd59d5ab55b2891485e127a71d5e28740a2c9` |
| `ref-missing.json` | `GET /repos/{owner}/{repo}/git/ref/heads/{deleted queue branch}` | 404 | `5d836c8f2f3c5cc392a67b3a5039aaf2037969bf66481d34ee4cc0496e78a863` |
| `compare.json` | `GET /repos/{owner}/{repo}/compare/{group head}...main` | 200 | `ed1635c8cb524b393db20a6a37b88e432ec7df6f5fd6e244be3e35869de6adfd` |

The same reads answered the run listing with `status=in_progress` (`d516425e6866b3907c7b57225ae300615a19e563f3b822ac16834fb37b74f69a`) and with `event=workflow_dispatch` (`b379ddfeb8ef12a73a49830609274443fa3832e45c91ab39ed6d255d2f374dd5`) in the same shape, and a second compare (`359bcda5cc6d3d88ea79855841b338e095cc0ca3d29ad4ab64a95ea7e1271a1c`) as `compare.json` does.

What the answers' headers held, which the fake writes back:

- A listing of more than one page carries `Link: <https://api.github.com/repositories/{repository id}/actions/workflows/ci.yaml/runs?event=merge_group&per_page=10&exclude_pull_requests=true&page=2>; rel="next", <…&page=250>; rel="last"`: GitHub names the repository by its id, a path the cancel client's repository-scoped reads refuse, so the worker reads the next page's number and asks its own path for it.
- Every answer carries `X-RateLimit-Limit: 15000`, `X-RateLimit-Remaining`, `X-RateLimit-Used`, `X-RateLimit-Reset` and `X-RateLimit-Resource: core`.

Both captured compares answered `status: behind` with `ahead_by: 0`: `main` was behind the group's head, which `main` did not contain.
The base contains a head when the compare of that head with the base's tip answers `identical` or `ahead`, as CI's removal act reads it, so the fake answers `ahead` for a merged head and GitHub's documented `diverged`, with `ahead_by` above zero, for an unmerged one, in this shape.
A 202 to a force-cancel has no body, and the 409 GitHub answers for a completed run is `{"message":"Cannot cancel a workflow run that is completed."}`.
