# issue-pod-start-small-kind.sh

- `issue-pod-start-small-kind.sh`

  `issue-pod-start-kind.sh` on `tmux/tmux`, where the head's `workspace-init` runs at most 10 s longer than the base's: a pod of a small repository starts no slower

It runs `issue-pod-start-kind.sh --small`: the same arms and checks on `tmux/tmux` (`master`), whose verdict is that the head's run is at most the base's plus 10 s, the before-merge reading of a pod of a small repository that starts no slower.
`ISSUE_POD_START_SMALL_EVIDENCE_DIR` is its evidence directory, which keeps what `ISSUE_POD_START_EVIDENCE_DIR` keeps for the large run.
