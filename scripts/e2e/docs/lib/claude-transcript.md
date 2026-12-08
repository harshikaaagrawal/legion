# lib/claude-transcript.sh

What a Claude Code backend proof judges in its implementer's transcript, Claude Code's own session JSONL.
[`claude-backend-tmux.sh`](../claude-backend-tmux.md#claude-backend-tmuxsh), whose transcript is a file on the devbox, sources it after [`lib/workflow.sh`](./workflow.md#libworkflowsh).

```sh
. "$root/scripts/e2e/lib/claude-transcript.sh"     # sourced, never run
```

The caller defines `transcript_since OFFSET`, which prints the transcript's bytes past OFFSET bytes (OFFSET 0:
all of it) and fails when it cannot read them:
the tmux proof `tail`s its local file.
Every predicate here reads the transcript through it alone.
The caller also sets `issue`, `repo` (the smoke repository), `transcript` (the implementer's transcript, which a failure of `legion_handoff_in` names) and `stall_offset` (the transcript's size when it told the implementer to stall), and defines `note` and `fail`;
`wait_for_phase`, `role_handoff`, `assert_round_handoff`, `assert_handoff_record` and `smoke_commit_files` are `lib/workflow.sh`'s.
The file sets `stall_reminder_needle`, a sentence of `owedReminder` in `packages/pi-shared/src/phase-stall.ts`, the only reminder text ("This reminder repeats at the end of every turn"), which the caller's notes name.

| function | does |
| :--- | :--- |
| `claude_entries OFFSET` | prints one line per entry past OFFSET: `assistant`, or `user <its text>` with its content's text and every run of whitespace squeezed to one space |
| `stop_hook_reminded OFFSET` | one user entry past OFFSET holds both `Stop hook feedback` and `stall_reminder_needle` |
| `reminded_turn_continued OFFSET` | an `assistant` entry follows that reminded entry |
| `reminded_or_completed OFFSET` | `stop_hook_reminded OFFSET`, or `handoff_recorded` |
| `report_stall_entries` | a `timeout_hook`: notes the first 200 characters of each entry since `stall_offset` |
| `legion_handoff_in` | the whole transcript holds a `tool_use` of a tool named `…__legion` whose input names `handoff_complete`, and a `tool_result` for it that is not an error |
| `resumed_reply_names OFFSET MARKER` | an assistant text block past OFFSET holds MARKER, as a fixed string |
| `implementer_handoff` | prints the commit of `issue`'s implementer's handoff, with the issue in `implementing` or `testing` (`role_handoff`): the completion of implementing moves the issue to `testing` in the same step |
| `handoff_recorded` | `implementer_handoff` prints a commit |
| `assert_implementer_handoff SECONDS` | the checkpoint after the instruction to open a pull request and complete implementing: waits SECONDS for `testing` with `wait_for_phase`'s own bound, sets `commit` to the implementer's handoff read in `testing`, and holds `assert_round_handoff` and `assert_handoff_record` for round 0, no path under `.legion/` in the commit, exactly one pull request open on `legion/<issue>` (the daemon refuses a completion of implementing with none, `HANDOFF_NO_PULL_REQUEST`) and `legion_handoff_in` |
