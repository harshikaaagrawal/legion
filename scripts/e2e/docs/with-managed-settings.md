# with-managed-settings.sh

- `with-managed-settings.sh`

  runs a command with a managed-settings file at `/etc/claude-code/managed-settings.json`, on a machine whose `/etc` this account cannot write, which is what a proof of a Claude Code guard that only managed settings seat needs.
  It copies every entry of `/etc` this account can read into a directory of its own, writes the file the caller names under it as `claude-code/managed-settings.json`, and runs the command in a user and mount namespace where that directory is bound over `/etc` and a nested mapping gives the command the caller's own uid back, which Claude Code requires.
  It judges nothing: it is a harness another proof runs, and its exit status is the command's.

  ```sh
  bash scripts/e2e/with-managed-settings.sh --settings channels-on.json -- claude --version
  ```
