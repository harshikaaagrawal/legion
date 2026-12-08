# lib/built-from.sh

Prints what a stage proof ran, so a run can be tied to a commit after its scratch directory, and the binary in it, are gone.
`stage1-skeleton.sh`, `claude-backend-tmux.sh` and `clean-session-stop-tmux.sh` print it.

```sh
bash scripts/e2e/lib/built-from.sh "$root" "$work/legion"
# source: <commit> on <parent>                     (jj: the working copy and its parent; git: HEAD)
# legion: sha256 <hash>, stamped <commit> modified=<true|false>
```

When the working copy has changes, as in a negative control, which runs a base with the new script copied in, the source line says so.
The next line gives the sha256 of the diff, followed by its `--stat`, so the run shows what it held and not only that something changed.

- Under jj the diff is `jj diff --git`.

- Under git it is `git diff HEAD`, taken against a copy of the index in which every untracked file is added as intent-to-add.
  The copied-in script is therefore in it, and the checkout's own index is never written.
  Without jj, or outside a jj workspace, it reads git, which is what CI's checkout is.

Each binary is tied to that source by the stamp the Go toolchain writes at build time.
The stamp has two fields: `vcs.revision`, the commit the checkout's git HEAD named, and `vcs.modified`, whether the tree differed from it.
Under jj, HEAD is the working copy's first parent.
The helper fails, naming both sides, when a binary:

- carries no stamp (`-buildvcs=false`, or built outside a checkout);

- was stamped with a commit that is not the source's;

- has a modified flag that disagrees with the tree now.

The stamp does not hash a changed tree, so an edit made after the build to a tree that was already changed goes unseen.
Every caller runs the helper right after its build.
