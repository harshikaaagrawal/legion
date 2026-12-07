# The steps of a finding's routes

Read this when `skill://legion-worker/references/findings.md` sends you here for a route's steps; that file states the rule each section here carries out.

## Write by a mention

1. Find the issue: the issue of an open pull request on a `legion/<KEY>` branch that changes that code, or the open issue `dispatch search` finds for it.
   Read the open pull requests' files as `skill://legion-worker/references/github-reads.md` says, never one `gh` call each.
2. Walk its `child_of` links up to the top of the tree that holds it, and stop before the first parent of another project: `dispatch read --issue <KEY>` names each parent under `Links:`.
3. Post the evidence on that issue, and mention the architect of that tree, whose key is the last issue the walk reached. `<project>` is the Legion project that runs the tree; for your own project it is the word after `legion-` in your role token.

   ```bash
   dispatch comment --issue '<THAT KEY>' --mention 'role:legion-<project>-<key of that tree, lower case>-architect' --body-file - <<'EOF'
   Clear defect from <your role token>
   <what went wrong, where and to whom, with the numbers; the issue it came from, in plain words, with its dispatch://<KEY> link after them; the repository and component; the fix; why you do not make it yourself>
   EOF
   ```

For the controller, post the same comment on that project's report issue (the issue the deployment instructions name for Legion's reports, else the project's `Legion daily report`; a closed one takes a comment too, and with none, your own issue), with `--mention 'role:legion-<project>-controller'`. The controller replies under it and mentions your role. A `Filed` reply names the issue it filed or put the evidence on by its link. On a reply that starts `Not filed: Legion already works on` (or the older `Not filed: dispatch://<KEY>; role:<token> is mentioned here`), write nothing. On `Not filed: it stops your work, so it is yours to fix`, fix it. On any other `Not filed:` reply, open the ask yourself (`skill://legion-worker/references/findings.md`, step 3 of its first section).

Apart from that reply, file nothing and wait for nothing. A production check's result names your comment, `dispatch://<KEY>/comment/<id>`.

## Another agent that needs an action

`<project>` is the word after `legion-` in your role token. Name the agent by its issue and role, the action in plain words, and why, with what you observed:

```bash
dispatch comment --issue '<KEY>' --mention 'role:legion-<project>-controller' --body-file - <<'EOF'
Action on an agent
The <role> for the issue that <what it delivers> (dispatch://<KEY>) needs this action: <stop, retry, suspend, resume the agent, compact, or start it in a fresh session>. <What you observed, with the numbers and when.>
EOF
```
