# Rolling back the release whose check report names its check

`POST /legion/v1/handoff/complete` reports a production check's look only when the request names `checkOpenedAt` (the tool's `check_opened_at`), the check's opening time.
The look task gives that time in RFC3339 with its stored microseconds.
State, the caller's role and whether a phase task is pending do not decide which call it is.
Without the field the request completes a phase.
A done issue refuses that phase call with `CHECK_LOOK_NOT_SERVED` and names the missing field; it records nothing.
Since the release whose look report gives its look id, a check report also gives `lookId` (the tool's `look_id`), the secret id that only the task of its look gives, and the route takes the report's look from that id, never from the turn the claim is in ([Rolling back the release whose look report gives its look id](../20261127171352_production_check_look_id.md#rolling-back-the-release-whose-look-report-gives-its-look-id)).
Before it applies any fact, the route refuses a missing, closed or different check (`CHECK_NOT_OPEN`), then another role (`CHECK_ROLE_MISMATCH`), then a report with no `lookId` (`400 CHECK_LOOK_ID_REQUIRED`), then a `lookId` that is not the id of the check's current look (`409 CHECK_LOOK_NOT_OPEN`).
The same `409` answers a report on a look that an older daemon started, until the next boot of that release gives the look an id and a new task.
It also answers a report with the look id of a task that the boot replaced, since the boot gives the look a new look id with its new task.
`CHECK_LOOK_ID_REQUIRED`, `CHECK_LOOK_NOT_OPEN` and the `CHECK_NOT_OPEN` of an open check that opened at another time name the number of the current look.
No answer holds a look id.
A phase completion that gives `lookId` gets `400 CHECK_LOOK_ID_UNEXPECTED` and records nothing.
The claim keeps the look it last served through phase tasks until a later look replaces it (`serving_check_look`), and the report route reads none of it.
The check route runs no phase effects.
A late phase completion needs this run's started task (`EntryTask`), not merely an entry counter or claim, and its fresh handoff is still required.
A carried run keeps its task; a cleared generation removes it.
A task's stop records the first late report only if that step had started, and still returns `TASK_STOPPED`.

Before returning to a daemon that chooses a check report from the claim's state, stop the new daemon and, for each project being rolled back, run the SQL below with `<PROJECT>` replaced by that project's key.
Without this reset the old daemon can mistake a later phase completion for a check report, because a phase task no longer clears the kept look.
Clear only kept looks on claims whose issues still run.
Done issues keep their looks so the old daemon can attribute their production reports, and another project's claims stay unchanged.
Then start the previous daemon with its matching plugin and worker image.
This step is needed only when that previous daemon lacks the explicit `checkOpenedAt` request field.

```sql
UPDATE claims AS c
SET serving_check_look = 0, serving_check_opened_at = NULL
FROM issues AS i
WHERE c.issue = i.key
  AND i.project = '<PROJECT>'
  AND i.phase <> 'done';
```

`TestTheWayBackClearsTheKeptLookOfAClaimOfARunningIssueAlone` runs this exact SQL against a running issue, a done issue and an issue of another project.
It checks the reset's scope; it does not claim to exercise the previous daemon's completion route.
