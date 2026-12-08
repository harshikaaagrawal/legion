# Measuring Dispatch search

This directory builds a fixture the size of a Dispatch deployment and measures what search finds in the fixture or in the deployment itself.

By default, `run_search.py` sends `keywords_only=true`, as the command bar does after a keystroke.
This measures the keyword path without an embedding call, even if the server has an embedder.
With `--mode full`, the runner omits `keywords_only` so the server can search by keyword and meaning.
A server without an embedder runs the same keyword search in both modes and marks the results `degraded`.

The measurement scripts harvest and measure the server through its read API, with `GET` and no other method.

## The scripts

`dispatch_read.py` is the read-only client the others share: `DISPATCH_URL`, read through the `dispatch proxy` socket `DISPATCH_PROXY_SOCKET` names or with the token in the file `DISPATCH_TOKEN_FILE` names, a retry for a transport error or a 5xx, and a pool that runs several reads at once.

`pg.py` is the psql the others read the fixture with: a statement's rows as JSON, one object per line.

`corpus.py` is the corpus files the others write and read back — `projects.json`, `issues.jsonl` and the rest — and the progress line they say on stderr.

`harvest.py` writes a corpus into a directory under `$TMPDIR`.

- It reads every project, every issue of every project, every document of every project and every issue's primary document, each document's latest markdown, and every issue's comments, asks and messages.
  It reads each project's issues in one unpaged `GET /api/v1/issues?project=`, so a write during the harvest cannot move an issue across a page and skip or repeat it.

- An issue's primary document is read from the issue's own artifact list, because `GET /api/v1/projects/{key}/artifacts` answers `and not is_primary` and leaves every spec out.

- `coverage.json` keeps the server's own item counts per kind, so a fixture can be compared with what it was harvested from; nothing else of that answer is kept, since its identity names a model service host.

`load_fixture.py` creates a database, migrates it and loads the corpus.

- The migration is this tree's own: `envoy-dispatch census` calls `store.Migrate` before it counts anything, the same call the server makes at boot, so the fixture's schema is the schema the server being measured expects.

- The rows go in with `COPY`, which fires every row-level trigger, and the triggers fill every `search` vector.

- Only what search reads and what the schema requires is written: a constant actor stands in for each row's author, and thread links, deliveries, events and block indexes are not written at all.

- An ask is loaded as a question, whatever kind it has in production, because `asks.approval` carries a schema-checked shape the read API does not answer whole, and neither `kind` nor `approval` is read by `asks_search` or by any leg of the search query.

`build_cases.py` turns a set of measured cases into descriptors.

- A case's query is Dispatch's own text and this repository is public, so a committed case names the item its text comes from, the version, the character range, and the SHA-256 of what that range yields.

- `case_text.py` holds the one rule for reading a range back, so the hash a descriptor carries is the hash of what the runner will send.

- A case whose query is nobody's text — a title someone reworded to ask search the same question in other words — cannot be described at all, and `build_cases.py` counts it and leaves it out.
That is kind 2 of the three kinds the baseline measured, and it is not measured here: a paraphrase is written text no document holds, so it names no item, has no character range and leaves nothing to re-extract and hash, while the paraphrase itself names an issue's subject, which this public repository may not carry.
The 121 kind-2 cases were committed as descriptors once and refused on every run, each with `no side file holds this query`; they are gone from `cases.json`, and what this measurement reports is kind 1 and kind 3.

`run_search.py` runs the cases against a search route and writes one JSONL row per case.

- If `FIXTURE_DATABASE_URL` is set, the runner reads case texts from that database.
If it is unset, the runner reads case texts through the deployment's read API.
The runner checks each query against its descriptor's hash and refuses the case if the text has moved.

- Every row carries its mode.
Measured rows carry ranks, counts and times, not the query or the results' titles.

- `--workers 1`, one request at a time, is the latency measurement; more workers measure recall faster and say nothing about latency.

`analyze.py` is both the table a person reads and the check a later run has to pass.

- It prints recall at 1, 3, 10 and 20, MRR and "absent from the page", per case kind and over the kinds together, each beside the baseline the hybrid route measured on the same cases, and the run's latency.

- It also counts, for a sentence from an issue's own spec, how often the issue's document comes back while the issue does not, which is the defect this measurement was made for.

- Then it asserts the same floors in either mode, printing every rate with the n it was computed over, and exits non-zero naming each floor the run missed and by how much.
The floors are: kind 1 — R@1 at least 84%, R@3 at least 90%, R@20 at least 93%, absent from the top 50 at most 6%, and the document-without-the-issue defect exactly 0% at every depth; kind 3 — R@1 at least 79% and R@3 at least 83%.

- Each of those is set where the next harvest cannot cross it for a reason that is not the code, which is a lesson this tree paid for.
They were first read to a tenth of a point off one harvest of 4,369 issues; a harvest a day later, of 4,793, read kind 3's R@1 at 79.8% against a floor of 80.0%.
The same cases on that same fixture, served by the build of the day before, read 79.8% too, so what moved was the corpus rather than the search.
A floor a growing corpus steps over says nothing about a change, so each sits a whole point under the lower of the two harvests' readings, except where that reading is already a whole point clear.

- The `--serial` run must have the same mode as the main run.
For keyword-only runs, `analyze.py` checks that the median server `took_ms` is at most 100 ms and exits non-zero if it exceeds the budget.
It reports the 95th and 99th percentiles without a ceiling.
For full-search runs, it reports all three percentiles with the sample size and does not assert the keyword budget.
That median is not the command bar's own latency, and reading it as the bar's median reads the wrong measurement.
A case here is a whole sentence of 8 to 183 words, median 77 — a line someone wrote in a spec, an ask or a comment — where the bar type-aheads on the three or four words a person has typed so far, and a search costs more the more lexemes it carries.
What the bar's keystroke costs is below this, and this measurement does not say by how much.

- 100 ms is a bound two pods and two harvests agree on.
On one pod, against the 4,369-issue harvest, ten serial runs read 29, 30, 30, 31, 31, 31, 43, 44, 45 and 45 ms; on a second pod, against the 4,793-issue one, the same cases read 55, 63 and 69 ms, and the build of the day before read 65 ms on that same fixture.
It is nobody's target, so every run it was read off passes it by construction, and what it catches is the run after a change — an embedding call back in the keystroke path, which costs about a second, or a leg that stopped using its index.
The same cases read 77, 79, 82, 98 and 449 ms at the median while the page cache was cold and `issues_search` carried a pending list, which 100 ms refuses.

- The tail is reported rather than asserted because it is not this path's to hold.
Two of the 104 cases of the serial sample match 16,454 and 20,578 rows and cost seconds on every run whatever the search does, and those same ten runs read a 95th percentile anywhere between 428 and 613 ms, against 416 and 480 ms for two runs of the build before this change on the same database and the same cases.
A ceiling over that spread would fail at random, which is worse than no ceiling.

- It was read against `issues.search` holding each issue's key, its title and its whole primary document, which migration `20261105145242_issues_search_spec` put there: 8.5 kB a row against 190 bytes before, and 36 MB of out-of-line values across the table.
A number read against a vector of a key and a title alone is not comparable with this one.

- It also assumes `issues_search` is carrying no backlog of pending entries.
A GIN index created with the default `fastupdate` batches new entries into a pending list that every scan of the index must read whole before it reads anything else; 1.8 MB of that list priced the index above a sequential scan of `issues`, and the issue arm then detoasted the whole table on every search (INFRA-1042).
Migration `20261108015800_issues_search_fastupdate` turns `fastupdate` off and empties the list, and `load_fixture.py` migrates a fixture before it copies a row into it, so the index a fixture writes into batches nothing.

- Without a `--serial` run, `analyze.py` still reports latency but does not assert a latency budget.

- The one thing to know about those floors: they are the numbers this tree measured, rounded to the whole point towards the bound, and nobody's target.
The run they were read off passes them by construction.
What makes them a check is the run after a change: a floor missed there is a regression, where without them the same regression prints as one more row of a table nobody diffed.

- The floors are aggregate, so a change that broadened every query could still clear them; `TestSearchBroadensOnlyTheQueryNoItemAnswers`, in `packages/envoy/internal/dispatch/api/`, pins that behaviour directly.

- A run that measured too few cases of a kind is void: `analyze.py` says so and exits non-zero instead of reading as a pass.
The minimum is nine tenths of the committed descriptors of that kind — 250 of the 278 kind-1 cases, 391 of the 435 kind-3 ones.
A run refuses a case whose text has moved since the descriptors were built, and a few such refusals are normal (the run of 2026-11-05 refused one); a run that measured a handful measured a broken fixture, a half-loaded corpus or a server that stopped answering, and a handful of cases may never read as a pass.

`serial120.json` is the 120 case ids of the latency sample, so a latency run is the same sample every time.

## Scoring the labelled query set

`score_set.py` measures the relevance of Dispatch search results against a frozen labelled set.

- `read-set` validates a frozen set and reports its query counts and agreement with the second judge.
With `--show-prompt`, it checks that the selected set contains the query before reading the prompt or context. It does not read the second-judge sample.

- `run` sends the set's queries to one Dispatch server in one search mode and saves the ranked answers.
Before searching, it checks the URL, bearer file, mode, pace, output path, and local set.
It retries a failed request once.
A final HTTP 5xx response counts as a failed search and the runner continues.
A final 4xx response, redirect, or transport error stops the run without writing an answer file.
The error gives the query ID and failure class and, when available, the HTTP status.
An HTTP 200 response with invalid JSON or no JSON object also stops the run and identifies the query.

- `score` grades saved answers and reports metrics and paired differences for the selected runs.

- `production` runs both search modes against production, saves the answers, and reports the comparison with the baseline.

- `outcome` compares saved answers with the baseline without sending searches.

- `gate` compares a change with `main` and records the verdict for both modes, or just the shared modes in a dry run.

- `gate-check` reads the change's first aimed classes and gate run count without scoring or writing a record.

`score`, `outcome`, `production`, and `gate` require at least one `--model-under-test`, including with `--no-judge`.
Repeat `--model-under-test MODEL` for each model under test.
If the run tests no model, pass `--model-under-test none`.
Do not combine `none` with a model name.
Neither judge can share a model family with a model under test or with the other judge.
Bedrock IDs can include a numeric version suffix and a region prefix of `us.`, `eu.`, or `apac.`.
Bedrock provider aliases use the same family table as bare model names, so `bedrock/qwen.qwen3-32b-v1:0` belongs to the Alibaba family.

Scoring defaults to the judge model and prompt document named in the set header.
Use `--judge-model MODEL` to select another model and `--judge-prompt NAME` to select a prompt document on the set's issue.
The run uses the set's pool grades only when its judge matches the set's model and prompt hash.
The prompt hash keeps the System and User blocks separate, so moving a line between them makes a new judge; on the reference issue the set's judge is `claude-opus-5-5` with the pinned hash.

The second judge defaults to the model in the stored sample.
If no stored sample exists, the command selects a default from a different family.
Use `--second-judge MODEL` to select a different second judge.
If the stored second judge shares the run judge's family, the command names both models and refuses the run.
Use `--second-judge` to name a judge from another family in that case.

Every scoring run reports linear weighted kappa and the number of pairs compared.
The command reuses the stored sample's pairs and grades when the run uses the set's judge and the second judge matches the sample model.
Otherwise, it draws up to 200 pool pairs with a fixed seed.
If the second judge matches the set's model and prompt hash, the command uses pool grades for that judge without a gateway call.
For other judges it uses their judgments document for the run's prompt.
Under `--no-judge`, kappa covers only pairs both judges graded, even if the second judge's document is missing or incomplete.

All four scoring commands validate their set, judge selection, and scoring inputs before reading result items, writing artifacts, or searching.
They load the prompt for a Dispatch-backed set even with `--no-judge`.
On the reference issue, a run always reads its judge prompt from Dispatch, even with `--set-file`.
Local scoring with `--set-file` on a non-reference issue can skip the prompt.
For `score` or `outcome`, `--set-file` requires `--sample FILE`, and `--sample` requires `--set-file`.
With these options the command reads the sample from the file, not from Dispatch.
Each JSON Lines sample row has the fields `pair` (`"<qid>|<item>"`), `score` (an integer from 0 to 3), and `model` (the second judge).
A gate on a non-reference set can also skip the prompt if the set has no published prompt.
A scratch gate with neither a published prompt nor a stored sample reports `n/a over 0 pairs`.
Both exceptions require `--no-judge`, the set header's model and prompt name, and no `--judgments` file.
`--judgments` always needs the prompt to check the file's prompt hash.
When judging is on, they also check the gateway URL and key.
`--judge-workers` must be at least 1, including with `--no-judge`.

To grade missing pairs, set the gateway URL with `--gateway-url` or `ANTHROPIC_BASE_URL`.
Use `agent-secrets` to lend the key to that command alone.
The command reads the key from `LEGION_GATEWAY_KEY_INFRA` by default.
To use a different environment variable, pass its name to `--gateway-key-env`.
With `--no-judge`, the command scores known grades without calls to the gateway or writes of judgments.
Without access to the prompt, `--no-judge` requires the set header's model and prompt name.
This flag does not stop writes of answers or gate records.

The scoring commands cache item metadata and judge excerpts in `score-set-cache` under the system temporary directory, normally `$TMPDIR`.
Use `--cache` to choose a different directory.

```bash
python3 scripts/search-measure/score_set.py score --run trial=trial.jsonl.gz --model-under-test none
python3 scripts/search-measure/score_set.py outcome --later-full full.jsonl.gz \
  --later-keywords keywords.jsonl.gz --model-under-test none
python3 scripts/search-measure/score_set.py production --model-under-test none
python3 scripts/search-measure/score_set.py gate --issue ACME-2 --commit "$BUILD_COMMIT" --aim short \
  --main-full main-full.jsonl.gz --main-keywords main-keywords.jsonl.gz \
  --change-full change-full.jsonl.gz --change-keywords change-keywords.jsonl.gz --model-under-test none
```

The set's issue holds `set-v<N>.jsonl.gz`, `judge-prompt.md`, `baseline-answers.jsonl.gz`, and the second judge's sample `judge2-sample-v<N>.jsonl`.
When the commands have new judgments to save, they write a new version of `judgments-<model>-<prompt-hash>.jsonl` for that judge on the set's issue.
Every write to Dispatch uses the `dispatch` CLI, or the executable named by `DISPATCH_BIN`.

`run` saves answers only to the local path given by `--out`.
`score` uploads each `--run LABEL=PATH` as `answers-<label>.jsonl.gz` to the set's issue unless you pass `--no-save`.
It does not upload the baseline.
When `score` uses a local set and uploads answers, it checks that the upload issue exists first.
`production` uploads `answers-production-full.jsonl.gz` and `answers-production-keywords_only.jsonl.gz` to the set's issue.
Before the first search, it checks the server URL, bearer file, pace, frozen set version, and baseline.
It saves each mode as soon as that mode finishes, before starting the next one.
`outcome` reads saved answers but does not upload them.
Answers uploads create new versions without a precondition token.

`gate` and its dry run validate the runs and check that the change issue exists before uploading any answers.
A dry run also checks that its record issue exists before uploading any answers.
Both commands grade and score the whole change and all steps before uploading the original run files.
They upload the runs before saving the record.
They use `answers-gate-<change-key>-<side>-<mode>.jsonl.gz`, not the label in the saved run header.
The change key is the lowercase `--issue` key, or the lowercase `--record-issue` key in a dry run.
The side is `main`, `change`, or the step name, and the mode is `full` or `keywords_only`.
Steps share the whole change's `main` upload for each mode.
Repeating a gate for the same change creates new versions of the same artifacts for the sides and modes it scores.
Step names must use only ASCII letters, digits, underscores, dots, or hyphens.
The gate refuses the reserved step names `main` and `change` before any write.
The gate does not upload any runs if an input run has missing queries or an invalid final request status.
`gate` writes `search-gate-record.json` to the change's issue.
A dry run writes `search-gate-dry-run.json` to the issue named by `--record-issue` instead.

Each saved run and each baseline mode must have one answer line per query in the scored set.
`score`, `outcome`, and `gate` (including a dry run) refuse a run with missing or extra queries before reading result items.
`production` checks both baseline modes for missing or extra queries before searching.
They print the offending query IDs to stderr, exit non-zero, and report no scores or verdict.
A saved run's last request for each query must be HTTP 200 or 5xx.
Otherwise, the reader refuses the run and reports each affected query ID with its last status or transport error class.
A final HTTP 5xx with no successful request scores as an empty answer.
Each measure line gives the failed-query count for its group.
`score` and `gate` list failed tuning query IDs and give only the count for held-out queries.
`production` and `outcome` list all failed queries and the error or HTTP status of each attempt.
If `--no-judge` refuses a run for missing grades, `Ungraded items` gives the total number of missing pairs.
`score` and `gate`, including a dry run, list only tuning pairs and give a count for any held-out pairs.
`production` and `outcome` list all ungraded pairs.

For each compared mode, the gate reads the verdict once with failed queries scored as misses.
It reads the verdict again without any query that failed on either side.
The record keeps both readings, and the gate passes only if both pass in every compared mode.
The class minimum is 20 held-out agent queries in the set version, even if fewer have a paired nDCG@10.
The report and record show both the class size and the number of scored pairs.

`gate` and `outcome` print the fallback count and judge agreement for each side in each mode.
Agreement gives the number of opened or named items graded 2 or 3, out of the number graded.
The gate stores these counts with the whole-change and step comparisons.

The judge records a `content_filter` response as a refusal and never asks the same model and prompt for that pair again.
A refusal counts as grade 0 in the ranking and the pool.
The run counts refusals and lists refused pairs under the same naming rule as failed searches.
A malformed answer is retried once.
If the answer is still malformed, or no read gives the item text, the pair stays unjudged.
It stays at its rank with grade 0 in all scores and can be retried in a later run.
The run counts and names unjudged pairs under the same rules as refused pairs.

## Candidates for part (c)

`quality_candidates.py` reads people's command bar searches from `GET /api/v2/search-records`, requesting each UTC day as one 24-hour window.
Each day is read page by page from the last item read (`after`), as the route asks a reader of a day to.
It keeps a record only when `caller_kind` is `user`, `source` is a search route rather than `answerer`, and `opened_hits` names at least one item (`kind` and `id`), in either the keystroke or full tier.
Hits that name only a rank give no item, duplicate opened items are dropped in first-open order, and records whose opened hits name no item are counted apart and left out.
Each kept record becomes a row in the query set's query format: `id` is the search record's id, `part` is `"c"`, `text` is `words` as written, `cut` is `words_cut`, `class` comes from the newest frozen set's `class_rule`, `caller` is `"person"`, `held_out` comes from the set's fixed hash, `unreadable` is `[]`, and `opened` lists the opened item keys.
Candidate rows carry no `pool` and no grade.
In `filters`, `number_project` stays only on a search whose words are a bare issue number above 0 and that names no project filter, because there it picks the project whose issue of that number leads the results; on every other search it narrows nothing and is removed.
When the remaining filters name one project (`projects` with one key and `project_count` equal to 1), those two members become `"project": <key>`, and every other member stays as recorded.
`score_set.py`'s runner accepts only `project` in `filters` today (`check_search_query` in `quality_run.py`) and refuses a query with any other filter, so a row carrying `number_project`, several `projects`, `status`, `author`, `since`, `until`, `kinds` or `as_of` is handled or dropped when a set version takes it.
Before any read, the command refuses `--to` earlier than `--from` and refuses a last day whose end plus two minutes is later than now (UTC), so searches that take up to 30 seconds to store their records are not missed.
Each run writes a new version of `set-part-c-candidates.jsonl` on the set's issue holding only that run's days, or uploads nothing and exits 0 when no row is kept.
The set reader never reads `set-part-c-candidates.jsonl` as a set: its name is no `set-v<N>.jsonl.gz`, and its rows carry no `pool`.

```bash
python3 scripts/search-measure/quality_candidates.py --from 2026-11-30 --to 2026-12-02
```

## A run, end to end

```bash
cd packages/envoy && go build -o "$TMPDIR/envoy-dispatch" ./cmd/dispatch
python3 scripts/search-measure/harvest.py --out "$TMPDIR/corpus" --workers 24
python3 scripts/search-measure/load_fixture.py --corpus "$TMPDIR/corpus" \
  --database searchfix --dsn "$LEGION_TEST_PG_DSN" --server "$TMPDIR/envoy-dispatch"
```

Then serve the fixture with no embedder.
With no AWS region reaching the process, `embed.NewBedrock` fails, the server logs `meaning search unavailable`, and `s.deps.Embedder` is nil, which is the branch `runKeywordOnlyDegraded` serves:

```bash
env -u AWS_REGION -u AWS_DEFAULT_REGION -u AWS_CONFIG_FILE -u AWS_PROFILE \
  DATABASE_URL="postgres://…/searchfix" DISPATCH_AGENT_TOKEN=fixture-token \
  DISPATCH_NATS_DISABLED=1 DISPATCH_LISTEN_HOST=127.0.0.1 DISPATCH_PORT=8799 \
  DISPATCH_SERVER_URL=http://127.0.0.1:8799 DISPATCH_SIGNING_KEY=fixture-key \
  "$TMPDIR/envoy-dispatch"
```

Build the cases once against the corpus, then run them.
`run_search.py` reads the fixture's database URL from `FIXTURE_DATABASE_URL`, never from its command line, which every process on the machine can read:

```bash
python3 scripts/search-measure/build_cases.py --corpus "$TMPDIR/corpus" \
  --cases "$TMPDIR/cases_all.json" --out scripts/search-measure/cases.json
export FIXTURE_DATABASE_URL="postgres://…/searchfix"
python3 scripts/search-measure/run_search.py --cases scripts/search-measure/cases.json \
  --url http://127.0.0.1:8799 --token fixture-token \
  --workers 8 --out "$TMPDIR/out-all.jsonl"
python3 scripts/search-measure/run_search.py --cases scripts/search-measure/cases.json \
  --url http://127.0.0.1:8799 --token fixture-token \
  --only scripts/search-measure/serial120.json \
  --workers 1 --out "$TMPDIR/out-serial.jsonl"
python3 scripts/search-measure/analyze.py "$TMPDIR/out-all.jsonl" --serial "$TMPDIR/out-serial.jsonl"
```

`cases.json` is the descriptor set as it was built against a harvest of 2026-11-05: 278 kind-1 descriptors and 435 kind-3 ones.
A case whose sentence its document no longer holds is refused by the runner and counted, which is how a later harvest says what has moved under it.

## A run against a deployment

Set `DISPATCH_URL` to the deployment's URL and `DISPATCH_TOKEN_FILE` to the path of a file that contains its bearer token.
Where the session's Dispatch credential is the broker's (`DISPATCH_TOKEN_BROKER=1`), there is no token file: run each command whose client names no token under `dispatch proxy --socket "$(mktemp -d)/socket" -- <command>`, and its reads of `DISPATCH_URL` go through the proxy with the session's broker token.
Those commands are `run_search.py --url "$DISPATCH_URL"` with no `--token`, as here, `harvest.py`, `quality_candidates.py`, and `score_set.py`'s `read-set`, `score`, `outcome`, `gate` and `gate-check`.
`score_set.py run` still needs `--bearer-file`, and `score_set.py production` still needs `DISPATCH_TOKEN_FILE`; `analyze.py` reads no Dispatch and needs none.
A command given an explicit `--url` with a token keeps the bearer, and so does one given a `--url` other than `DISPATCH_URL`, since the proxy sends only to the session's Dispatch.
Use one worker and leave at least one second between search starts to limit load on the deployment's shared database.
Each run is serial, so pass its output as both the main and serial input to `analyze.py`.

```bash
export DISPATCH_TOKEN_FILE=/path/to/dispatch-token
unset FIXTURE_DATABASE_URL
python3 scripts/search-measure/run_search.py --cases scripts/search-measure/cases.json \
  --url "$DISPATCH_URL" --workers 1 --pace 1 --mode full --out "$TMPDIR/full.jsonl"
python3 scripts/search-measure/run_search.py --cases scripts/search-measure/cases.json \
  --url "$DISPATCH_URL" --workers 1 --pace 1 --out "$TMPDIR/keywords.jsonl"
python3 scripts/search-measure/analyze.py "$TMPDIR/full.jsonl" --serial "$TMPDIR/full.jsonl"
python3 scripts/search-measure/analyze.py "$TMPDIR/keywords.jsonl" --serial "$TMPDIR/keywords.jsonl"
```
