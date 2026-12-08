# step-models-check.sh

- `step-models-check.sh`

  the check `c-real`: the step records of each issue, read with `dispatch steps`, against their agents' transcripts and the daemon's read lines.
  For each harness it takes one step its agent ended, with both reads more than 2 s from any response.
  The end read leaves out the response of the step's completion call, which the count includes.
  That step's set model must be the settings', and its counts known, at least 1, and the transcript's between the reads.
  No record may name a model its transcript does not hold.
  `live-at-both-reads` holds a step that another fact ended to the same four things, as a second verdict.
  A deployed Dispatch, the operator's credential, the daemon's JSON log and each agent's transcript, and it starts nothing

```sh
scripts/e2e/step-models-check.sh --issue <KEY> [--issue <KEY> …] --daemon-log <file> --agents <file> [--lower-one]     # → "c-real: PASS", exit 0
```

The check `c-real` after the release, and a second comparison beside it, `live-at-both-reads`.
It runs `dispatch steps --issue <KEY>` once for each `--issue`, in the order given, and prints what each run printed.
Then `bun` runs `lib/step-models-check.ts`, which joins each record to the daemon's log lines of its reads and judges it.
It runs where the operator runs `dispatch` by hand, with the operator's own credential, as [`step-records-read.sh`](./step-records-read.md#step-records-readsh) does.
It also needs `bun` on PATH, the daemon's JSON log and each agent's transcript.
It sets no credential, reads no credential of its own, and writes only a scratch directory that it removes.

Each item below names an input, then what it means.

- `--daemon-log` names the daemon's JSON log.
  It reads each line whose `msg` is `workflow: a step used a read of its agent's calls`.
  The daemon writes one such line for each read that a step's start or end used.

- `--agents` names a JSON file that gives each claim its `harness` (`omp` or `claude`), its `transcript` and its `setModel`.
  A relative `transcript` path is read from the directory of the agents file.
  `setModel` is the model that the deployment's settings give the claim's role.
  Read it from those settings, never from a record, and keep a copy of the settings as evidence.
  Each record that names a model needs its agent in the file.
  A record names a model where its set model, an answering model or its last model is not `-`.

- `--lower-one` lowers the first count of each taken step of both comparisons by 1, and keeps its set model.
  It is the negative control of `c-real`: each verdict whose comparison took a step must then be `FAIL`, and a `c-real` of `FAIL` exits 1.
  A comparison that took no step still prints `UNKNOWN`.

Each item below names what it reads, then how.

- Where the issue's newest run is in an experiment, `dispatch steps` prints `Experiment <experiment>: variant <variant>.` right after its header.
  That line is read at line 2 alone, as [`step-records-read.sh`](./step-records-read.md#step-records-readsh) reads it.
  Anywhere else it is no run, and the verdict is `UNKNOWN`.

- A record's read lines are those of its issue, task, place (the line's step), kind and start.
  Two starts are one where they differ by less than 1 µs, since `dispatch steps` prints six fraction digits at most.

- In an Oh My Pi session file, a response is each `message` entry of the role `assistant`.
  It is named `<provider>/<model>`, at the entry's `timestamp`, and it counts unless its stop reason is `error`.
  A `model_usage` entry is an upkeep call, and no response.

- In a Claude Code transcript, a response is each assistant line, taken once by its `message.id`.
  It is named `anthropic/<model>`, at the time of its last line, and it counts unless its model is `<synthetic>`.
  A line whose `parent_tool_use_id` is a string, or whose `isSidechain` is true, is a subagent's, and no part of the agent's own conversation.

- A transcript holds the model of each response, counted or not.
  It also holds the model of each `model_change` entry (Oh My Pi) and `system` `init` line (Claude Code).
  A Claude Code transcript also holds the `requestedModel` of each assistant line of the agent's own conversation: the model Claude Code asked for.

- A response holds a completion call where it calls the `legion` tool with the op `handoff_complete` or `sign_off`.
  The daemon's end line says `endedBy` `agent` only for the facts these two ops make.
  An Oh My Pi session writes the call as a `toolCall` block named `legion`.
  A Claude Code transcript writes it as a `tool_use` block named `mcp__legion__legion`, on any line of the response.

- The completion's response of a step that its agent ended is found by its call, never by its time.
  It is the last response that holds the call after the start read and up to the end read.
  Where there is none, it is the first response after the end read, where that one holds the call.
  That response must come before the claim's next read.
  The clock of the agent's machine may run ahead of the daemon's clock, and then the completion's response ends after the end read.
  The bound of the claim's next read keeps a later step's call from counting as this step's.

- Each read has two gaps: the seconds since the last response before it, and the seconds to the next response after it.
  Every response counts here, error and synthetic ones too.
  The check looks for that response only on a step with one start read and one end read of one launch, neither final.
  Then both gaps of the end read leave out the completion's response.
  A read is within 2 s of a response where either gap is under 2 s.

Each item below names a comparison, then what it takes and judges.

- `c-real` takes, for each harness of the agents file, the first step that its agent ended, in `--issue` order and then in printed order.
  Its agent ended it where the daemon's end line of the step says `endedBy` `agent`.
  The step needs one start read and one end read of one launch, neither final totals, and neither within 2 s of a response.
  Where a response holds its completion call, the 2 s test of its end read leaves that response out.
  Every other response keeps the test at both reads, and where no response holds the call, the end read leaves out none.
  At the start read every response keeps the test, the completion's too, since that read may not yet count it.
  Its set model must be the agent's `setModel`, and its counts must be known and total at least 1.
  Its counts must equal, model by model, the transcript's counted responses after the start read and up to the end read, with the completion's response.
  That response counts where its time lies after the end read too.
  No record of the issues may name a set, answering or last model that its agent's transcript does not hold.
  A harness with no such step prints `c-real: UNKNOWN: took no step of harness <harness>`, and no other kind of step stands in for it.

- `live-at-both-reads` is no part of `c-real`.
  For each harness, it takes the first step that another fact ended, on the same two reads, and holds it to the same four things.
  Its end read leaves out no response, and its count holds no response after the end read.

- For each step that its agent ended, taken or not, it prints one `GAP:` line.
  That line gives each read's two gaps, or says why the read is missing or final.
  Where the check looked for the completion's response, the line names it and how far before or after the end read it ended.
  Where no response holds the completion call, it says so.
  A harness with no such step prints `GAP: harness <harness>: saw no step that its agent ended`.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `PASS: c-real: harness <harness>: <ISSUE> <task> <step> <kind> attempt <a>: <model>=<calls>,…` for each harness, then `c-real: PASS` | each harness took a step that shows the four things, and no record names a model its transcript does not hold |
| 1 | one `FAIL: …` line for each fault, then `c-real: FAIL` | a taken step's set model or counts do not hold, or a record names a model its transcript does not hold |
| 2 | `UNKNOWN: <reason>` or `c-real: UNKNOWN: took no step of harness <harness>`, then `c-real: UNKNOWN` | a harness took no step, or it could read nothing to judge |

It could read nothing to judge where a command failed, a line has fewer than 16 words or words after them that are neither the run's commits (` at <start>..<end>`) nor the check a fix fixes (` fix of <check>`), or the log holds no read line.
The same holds where a log line holds the read line's message and is no JSON, or where a record that names a set, answering or last model has an agent that the agents file lacks.
Each `PASS:` or `FAIL:` line of a taken step names its harness, so a pass shows each harness that it covered.
Its last two lines are `c-real: <verdict>` and `live-at-both-reads: <verdict>`, on every exit.
A usage error is exit 2 too, with the usage on stderr.

A run on real harnesses may show that `c-real` cannot be met as written.
One case is a `c-real: UNKNOWN` because no step that its agent ended meets the 2 s rule.
Another is a model sentence that fails on a model that the transcript's form cannot hold.
The person who ran it then stops, and changes nothing in the comparator, the stand-ins or the steps to make it pass.
They report the `GAP:` lines and the transcript entries they read, and only whoever approved the check may change the definition of `c-real` above.
A reviewer's step that a GitHub review ends, and each merge step, never counts as ended by its agent.
So a deployment that runs a harness only on reviewers or mergers prints `UNKNOWN` for that harness.

`scripts/e2e/lib/step-models-check.test.ts` (`bun test scripts/e2e/lib`, in CI's `test` job) runs it against a `dispatch` stand-in on PATH that answers each `--issue` with its own records.
Its inputs are the fixtures of `scripts/e2e/lib/testdata/step-models/`, whose README says which are captured and which are made.
Each fault above has its row, `--lower-one` fails both comparisons, and two issues each answer their own records.
One row renders the made records through the real `dispatch steps` code and holds the text to the fixture.
Three rows read what the whole-chain test captured in CI: a Claude Code session, and both issues' records, read lines and transcripts.
The other rows read made read lines, or none.
