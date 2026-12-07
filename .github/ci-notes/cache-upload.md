# Notes for the cache upload's workflow

The derivations of `.github/workflows/cache-upload.yaml`, which points into this file.
Each `# why:` line of that workflow names the section below that holds what its trigger, its concurrency, its job or its step rests on.
In the text here, "the upload" is that workflow's one job, and "the program" is `bazel-cache upload` (`tools/bazelci/cmd/bazel-cache/upload.go`).

## When the upload runs, and the one copy it runs

The upload writes each run of ci.yaml into the remote cache's bucket after the run.
It runs on `workflow_run` of `CI` with `types: [completed]`, so once for each attempt of each run, and on `workflow_dispatch` with the run's id and attempt as its only inputs, which is the route of `.github/workflows/cache-sweep.yaml` for an upload that did not reach the bucket.
GitHub starts a `workflow_run` workflow from the default branch's copy alone, so the upload of a pull request's run is main's, whatever the pull request changes.

Its checkout is main's head (the default ref of both events on main), sparse to `tools/` and the root's files, with no credential kept, and it builds `bazel-cache` from that checkout.
No step checks out, builds or runs a file of the run it uploads, whose artifacts the program reads as data.

A `workflow_run` of a fork's run skips the job, by the job's `if:` on the event's head repository: the program writes nothing for a fork's run anyway, and the skip spares each fork pull request's run a checkout, a Go download and a build.
The event's data decides only that skip and grants nothing; a dispatched upload always runs, and the program still reads the run from GitHub's API and refuses a fork's.

`run-name` names the run and the attempt, so the sweep finds an upload by its title.
The concurrency group is that run and attempt, with no cancellation of a running upload, so two uploads of one attempt do not overlap.
No ruleset requires the upload, so no merge waits on it.

## What the upload writes, in which order

The program reads the run, the attempt and the artifacts from GitHub's API, takes only runs of `.github/workflows/ci.yaml`, writes nothing for a fork's run, and refuses, failing and writing nothing, a dispatched upload of a missing run or attempt, of an attempt that has not ended, of another workflow's run or of a fork's run; the sweep never dispatches one, since both programs hold a source to one rule (`github.Client.Source`).
Each job of an attempt publishes two artifacts, `bazel-results-<job>-<attempt>` and `bazel-cache-<job>-<attempt>`, each with one directory for each invocation of the job, named by the invocation's token; the results root also holds the job's request record, `s3-requests.jsonl`, which the program does not read.
It pairs each `bazel-results-*` artifact with its `bazel-cache-*` partner of the same attempt, by their complete name suffix and by the time GitHub made them, and then each invocation directory of the results with the cache directory of the same name.
It downloads and extracts each artifact once, whatever the number of invocations it holds.
Each invocation directory of the results must validate through the build-event reader, and its manifest must name the run, the attempt and the repository that GitHub gives, the job that the artifact's name gives, and the invocation that the directory's name gives; its cache directory must hold that invocation's Bazel UUID in `invocation-id.txt`.
What it cannot trust it refuses, writes nothing of, names in one `::warning::` line for each refused source, and goes on with the others: an artifact with a results or cache prefix but a malformed job-attempt suffix, an orphan cache payload, an artifact outside its attempt's window, a results artifact that does not extract or passes its bound, a file at a results root other than the request record, an invocation that does not validate or names another origin, a cache directory with no results partner, a cache directory whose `invocation-id.txt` is not its partner's Bazel UUID, and a run's cache artifacts over their bounds.
An artifact from an unrelated family is ignored.
An artifact with a malformed suffix is refused before download.
A refused invocation gives nothing, and the other invocations of its artifact are still read.
A refused cache artifact or cache directory gives no blob and no pass, and its results' failure records and index rows are still written, since a failure is always safe to record.
An invocation with no cache directory, or of a job with no cache artifact, gives no pass either: after an attempt that failed, was cancelled or timed out, the upload names it in its summary line (`failure records complete; source cache payload missing ...`), and after a successful attempt, in a warning.
No new try changes such a refusal, so none fails the upload.
Before `archive/zip` builds its index, the program checks the end record's declared member count, the central-directory headers actually present, and their actual bytes, using a fixed-size buffer; a forged count or size cannot hide extra members or metadata.
`tools/bazelci/cmd/bazel-cache/zip.go#maxDirectoryBytesPerMember` defines the central-directory byte budget per allowed member.
Each bound below is charged once for each archive, whatever the number of invocations in it.
A results archive, which is one job's, may hold at most 50,000 members, and its extraction may create at most 50,000 distinct files and directories, including its root, with at most 2 GiB of file contents.
The program checks these bounds before creating any extracted path.
The run's cache payloads share a bound of 1,000,000 files and directories, including each archive's root and its invocation directories, and 20 GiB of entries and blobs, which counts each cache archive's listed size once; each cache archive also has a 1,000,000-member bound before indexing.
An object over the 2 GiB blob bound is skipped and named, and does not spend the run's byte budget.
A cache archive that fails extraction as invalid content spends none of the run's extracted-payload budget.
Only `<invocation>/invocation-id.txt` (at most 64 bytes for each invocation) and `<invocation>/bazel-new/{ac,cas}/<2 lowercase hex>/<64 lowercase hex>` objects are extracted from a cache archive; an object's directory must match the first two digits of its hash.
Other regular members are ignored.
Directory members create nothing: only a kept file's parent directories are created, after every extraction bound holds.

The upload fails when:

- A required GitHub read fails.
- A bucket read or write fails.
- Sign-in fails.
- The environment cannot open, read or write an artifact's archive, its extracted results or `invocation-id.txt`.
- A dispatched input names a run or attempt that the upload refuses as a whole.

The sweep never dispatches the invalid inputs.
A failed upload therefore indicates a retryable failure, except for a person's invalid dispatch.

It writes the failure records first: each digest whose test failed on any try of any attempt, a Playwright row that failed on its retry included, over any entry.
Then, on a first attempt alone, the blobs and the pass entries of the spawns the compact log shows executed, each blob checked against its SHA-256 name first, and each pass a conditional create (`If-None-Match: *`, which S3 answers with 412 where the key exists), so it never replaces a failure.
Then one index row per executed test spawn, and last its marker.
The marker's literal key is `uploads/<run>-<attempt>` in the shared namespace and `scratch/uploads/<run>-<attempt>` in the scratch namespace.
A merge group's run and a run on main take every entry; a pull-request run and any other run of a branch's own code take the entries of test actions alone, and the log names each entry left out by that scope apart from each one refused; a drill's dispatched run of a `scratch/` branch writes under the bucket's `scratch/` prefix.
GitHub names a run of a tag by the tag's name, so a run named for main takes every entry only once GitHub's compare of its head commit with `refs/heads/main` answers `identical` or `behind`.
A run named for main at any other commit, such as a run of a tag named `main`, takes what a run of a branch's own code takes: its failure records, index rows and marker on every attempt, and on a first attempt the entries of test actions alone and their blobs; the upload says so in one warning.
A compare that GitHub answers 404, as for a commit that shares no history with main or that is gone, gives the same, since no new try changes that answer; a compare GitHub does not answer, or answers with another error, fails the upload, and the sweep's new try reads it again.

It writes bazel-remote's S3 names in its `uncompressed` mode, `ac/<2 hex>/<hash>` and `cas/<2 hex>/<hash>`, so a bazel-remote in that mode, pointed at the bucket, reads what it writes.
Each object carries the metadata `legion-kind`, `legion-run` and `legion-attempt`, which `HeadObject` reads: with the object listing, which carries no metadata, that is the bucket's write log.
Each pass entry, each blob and each index row of a pass carries the tag `legion-expire=yes`, and no failure entry, row of a failure or marker does, because the bucket's lifecycle rules, `tools/bazelci/bytehours/lifecycle.json` (the file the bucket's owner applies), delete an object only when it carries that tag.
Those rules count days from an object's creation, so a blob that a new pass entry names and that the bucket already holds is copied onto itself, its metadata and tags kept; S3 refuses a copy of an object onto itself that changes nothing, so the copy replaces the metadata with its own.
In the shared namespace the blob then expires no earlier than the entry, 31 days against 30; under `scratch/` both fall under the one 7-day rule, so a blob copied just before a midnight UTC can expire a day before an entry written just after it.

It tries each write again, waiting 1 s doubling to 30 s, until its own deadline of 15 minutes, and then fails naming the run; the job's 20 minutes cover that deadline, the build and the sign-in.
A try that S3 does not answer within 2 minutes, plus its bytes at a sixteenth of 50 MB/s (the 16 writers' share of the least bandwidth the program takes a runner to have), counts as failed and is tried again within the deadline, and so is S3's `400 RequestTimeout`, its answer to a body that stopped arriving.
A large blob's try takes much of the deadline, about 7.7 minutes for 1 GiB and 13.5 for 2 GiB, so a write of a blob over about 1 GiB that S3 does not answer gets no second try of its whole limit, and one near 2 GiB a minute and a half at most: the upload then fails, naming the run, and the sweep's new upload writes the blob again.

## The upload's identity and its names

The job's write credential comes from its GitHub ID token: `aws-actions/configure-aws-credentials` trades it, for the audience `sts.amazonaws.com`, for a session of the writer role.
The session lasts 3600 seconds (`role-duration-seconds`), the role's maximum, so the credential expires at most one hour after the job got it, and the job's 20 minutes end well within that hour, which matters because the program does not renew its credential.
The writer role's trust admits this workflow on main alone, for both events, which is why the job holds `id-token: write` beside the `actions: read` that reads the run and its artifacts.

The program signs its requests with the three values the action exports, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, and reads no other part of the AWS SDK's chain of credentials, so the writer role is the only identity it can write as.
It prints the ID token's issuer, audience and expiry and the session's expiry, never a token's or a key's value.
The session's expiry comes from the action's `aws-expiration` output, which only `output-credentials: true` gives; that setting also gives the keys as outputs, masked as the action masks them in the log, and every later step of the job holds them in its environment anyway.
`mask-aws-account-id: true` keeps the account's id, a name of the private infrastructure, out of this public repository's logs.

The bucket, its region and the writer role's ARN are the Actions secrets `LEGION_CACHE_BUCKET`, `LEGION_CACHE_REGION` and `LEGION_CACHE_WRITER_ROLE`, so no file of this public repository and no line of its public logs names them: GitHub masks a secret's value wherever a log would print it.
None of them is a credential.
Each is a name, and a sign-in with the role's ARN still needs the job's own GitHub ID token, which only a job with `id-token: write` gets, and the role's trust condition, which admits this workflow on main alone; a step that read them could sign in as nothing.
So no step echoes or masks them.
Where one is empty, the first step finds it, one line says that no writer signs in and nothing is written, no later step runs, and the job succeeds.

The job reads the three names in one place, its `env:` block, and every step reads them from there, so moving them between Environment secrets, repository secrets and variables is an edit of that block alone.

## The upload's request record

The program records every request it sends the bucket, each try included, where the request leaves the program: its S3 client sends through `tools/bazelci/s3record`'s transport, which writes one JSON line per request with its method, its key, the names of its query's parameters, its status and the bytes each way.
The reading of the cache's cost after the cut-over (`bazel-replay costs`) sums these records of every job that reached the bucket, the upload jobs among them.
A record names the object's key and never the bucket, and keeps no header value but those that say what a write stored: its tags and tagging directive, its copy's source and its decoded length, so the public artifact names no private name and holds no credential.

The program writes the record into `s3-requests/bazel-cache-upload.jsonl` under the job's results directory, and the job keeps that directory as its results artifact, `cache-upload-results-<run>-<attempt>-<upload attempt>`, for 30 days.
The name holds the upload run's own attempt beside the uploaded run's, so a re-run of the upload keeps the first try's record beside its own.
The step runs after a failed upload too, since the requests of a failed upload were sent, and cost, all the same.
An upload that stops before it opens the bucket leaves no record and keeps no artifact: one that stops at the run, its attempt, its compare with main or its artifact list (a fork's run, a run or attempt it refuses, a compare GitHub did not answer, an attempt with no invocation artifacts), and one that finds no AWS credentials.
An upload that opens the bucket keeps its record, an empty one where it sent no request, as when it refused every invocation artifact of the attempt.

## The drill reader compares statuses and input keys

`bazel-cache ran DIR...` reads invocation directories through `bep.ReadInvocation`.
Each DIR is one invocation's directory, a results directory or the native `bep.json` and `execution-log.binpb.zst` pair, or a job's downloaded `bazel-results-*` artifact.
A job's artifact stands for each invocation directory in it, with or without `--diff`; the reader does not read the job's request record, `s3-requests.jsonl`, at its root.
The reader refuses truncated logs and files from different invocations.
Without `--diff`, it prints target statuses and, with `--compare LIST`, compares the targets that were not served against the list.

For a same-head comparison, repeat `--diff BASE_DIR` for every job artifact or invocation directory of the baseline run.
Give the current run's job artifacts or invocation directories as positional arguments:

```sh
bazel-cache ran --diff baseline/job-a --diff baseline/job-b current/job-a current/job-b
```

The comparison checks every compact-log spawn, including build actions, served actions, retries and configurations.
It uses `tools/bazelci/execlog/execlog.go#InputKey`, not action-cache digests or target statuses.
Arguments keep their order.
Environment variables, platform properties and typed inputs use the canonical key's sorted encoding.
Environment values appear only as SHA-256 digests, never as their raw values.
Each changed argument, property or typed input names its target, mnemonic and output paths, with JSON-encoded `old` and `new` values.
A typed input shows its kind, path and value.
`null` means that the argument or record is absent.

The reader groups spawns by target, mnemonic and output paths, which distinguish configurations.
It cancels equal keys with their occurrence counts before comparing a unique remaining pair.
Several unmatched actions have no unique pairing.
The reader prints them as missing or extra, with their counts and encoded key parts, rather than pairing them by log order.
Invocation order does not change the result.
Equal keys and counts exit 0.
A difference exits 1, so the command can gate the same-head comparison.
`--diff` and `--compare` are separate modes and cannot be combined.
