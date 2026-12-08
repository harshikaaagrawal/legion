# Structural moves and `legion-carry`

A structural move renames files, splits a file into one file per entry, or extracts declarations into a new Go package, and changes no behaviour.
Each move ships a map, `tools/moves/registry/<id>/manifest.json`, and lands through the merge queue like any other pull request: no queue pause.
Every open pull request then crosses the move with one local command, `legion-carry`, in its owner's own git checkout or jj workspace.

The carry applies every map the target added since the branch's merge base B to B and to the branch head H, and merges the target U with T(H) over T(B) in one `git merge-tree`.
The branch's own edits, new files under a moved directory and new callers of a moved package included, end up at the new paths, and nothing the move did conflicts.

This build handles `file_rename`, `file_split` and `go_decl_extract`.
A build older than a kind's transform refuses that kind's maps as an `unsupported-kind` ("Build `legion-carry`", below).

## Build `legion-carry`

Build it from `main`'s `tools/` module, not from the branch you carry, which may predate the tool or a transform a newer move needs:

```bash
git fetch origin
src=$(mktemp -d) && git worktree add --detach "$src" origin/main
GOTOOLCHAIN=local go -C "$src/tools" mod download
bin="$HOME/.local/bin/legion-carry"
GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off go -C "$src/tools" build -o "$bin" ./moves/cmd/legion-carry
git worktree remove "$src"
```

`go mod download` fetches the modules `tools/go.sum` pins, checked against it; the `GOPROXY=off` build then reads the module cache alone, so a dependency update never changes a reviewed move.

In jj, set `src` to a temporary directory outside the workspace so jj does not snapshot build files into `@`.
After `jj git fetch`, extract the fetched target's `tools/` into `src` with `git --git-dir="$(jj git root)" archive "origin/$ref" tools | tar -x -C "$src"`, with `ref` set to the fetched branch name.
Set `bin="$src/legion-carry"` and run the two Go commands above on that copy, without resetting `bin`.
Call the built binary by its path, `"$bin"`.
Remove the temporary directory when the merge attempt finishes or you stop.

It needs git 2.43 or later, and jj on `PATH` for a jj workspace.
A `go_decl_extract` carry also needs `go` on `PATH`: it reads the installed standard-library export data to resolve a possible `unresolved-member` refusal.
A carry or a move that reads TypeScript or JavaScript files needs Bun on `PATH`.
Its first run installs TypeScript from the `bun.lock` embedded in the binary into `legion-carry/` under your user cache directory, with `bun install --frozen-lockfile`, which checks it against the hash the lock records and reads npm's registry once.
It computes the merge without your global and system git configuration and attributes, so no merge driver, rename setting or conflict style of yours changes it, and it keeps only the `GIT_SSH*`, `GIT_ASKPASS`, `GIT_TERMINAL_PROMPT`, `GIT_TRACE*` and identity variables of your environment for that.
In a Git checkout, the carry writes and commits with your Git configuration, including signing, hooks and filters.
In a jj workspace, it uses the name and email from jj for the merge commit. It does not run Git commit hooks or use jj's signing configuration.
In a partial clone a blob the merge needs is fetched with the repository's own configuration alone: for a private repository, set its credential helper in the repository (`git config credential.helper <helper>`).

## The map

```json
{
  "id": "20261201120000-asks",
  "kind": "file_rename",
  "sources": ["packages/envoy/internal/dispatch/asks"],
  "destinations": ["packages/envoy/internal/dispatch/modules/asks"],
  "non_go_targets": [".github/go-legs.yaml", ".github/workflows/docs-pages.yaml", "packages/dispatch/e2e/acceptance/root-deletes.txt"],
  "symbols": {"internal/dispatch/asks": "internal/dispatch/modules/asks"},
  "symbols_scope": "module",
  "reads": ["packages/envoy/**"],
  "writes": ["packages/envoy", ".github/go-legs.yaml", ".github/workflows/docs-pages.yaml", "packages/dispatch/e2e/acceptance/root-deletes.txt"]
}
```

- `id` is `<YYYYMMDDHHMMSS>-<slug>`: the UTC second you made the move, and a lower-case slug.
  The registry directory has the same name.
  Maps apply in the order of `main`'s first-parent history, never by ID; maps one merge brings at once (a stacked parent's carry merge) keep the order of that merge's second parent's history, and one commit that adds two maps is refused (`unordered-move-map`).

- `kind` is `file_rename`, `file_split` or `go_decl_extract`; anything else is refused.

- A `file_rename` pairs each source (a file, or a directory and everything under it) with the destination at the same index.
  It moves every tracked path under the source, rewrites Go imports of the moved package and of the packages below it (the import path comes from the nearest `go.mod`), and, where the directory's last element changes, renames the package clause and names the import in each importer, so qualified references still compile.
  It rewrites each relative TypeScript and JavaScript specifier (one that starts with `./` or `../`, or is `.` or `..`) that names a moved file, in the moved files and in the files `reads` selects: `import` and `export … from`, `import()` and `typeof import()`, `require()` and `import x = require()`, `new URL(…, import.meta.url)`, and `mock.module()`.
  It reads each file with TypeScript's parser (`createSourceFile`, at the version `tools/moves/internal/tsbridge/bun.lock` pins), every file in one Bun process.
  It resolves a module specifier to the union of what `ts.resolveModuleName`, with the importer's own `tsconfig.json` read with its `extends`, and `Bun.resolveSync` choose for it, with its `?…` or `#…` suffix cut first; it resolves a `new URL(…, import.meta.url)` by WHATWG URL resolution, to the file or directory the URL names where the tree holds it.
  It writes the path from the file's new directory to the target's new path in the specifier's own form: its quote, its ending or none, `.js` for a `.ts` file, a directory without `/index`, and a `?…` or `#…` suffix.
  Where that form cannot name the target, it writes the nearest form that does (`./lib/entry` for `./lib/widget` when `lib/widget/index.ts` becomes `lib/entry.ts`).
  A bare specifier, a specifier built at run time (a template with a substitution, or an argument that is no literal), and CSS and HTML are left as they are.
  It refuses `ambiguous-specifier` where a specifier's targets would move apart or the moved tree would make it name another file, `moved-under-source` for a tree on which a moved path lands at or under a source, which a second application would move again, and `no-bun` when no `bun` is on `PATH`.
  It refuses `unscanned-module` for a file TypeScript reports a syntax error in, a file nested too deep for TypeScript's parser, which runs out of stack on it, a specifier whose literal holds a byte that is not valid UTF-8 (the refusal names its line), a file that starts with a UTF-16 byte-order mark (the refusal names the mark), and a TS or JS file whose path is not valid UTF-8, since TypeScript's and Bun's resolvers take a path as text; a file that holds such a byte only outside its literals is carried.
  It refuses `occupied-destination` where it would put a file on other content the tree already holds, at one of two moments: before the specifier pass, in one refusal that lists every such path, a moved path that a directory needs or that lies under a file, and a path on which files the pass does not read land with another mode or other bytes once the move rewrote them (their Go imports or `non_go_targets` text), since the pass changes none of their bytes, so the clash is certain whatever the pass gives (and where they are `.json` files, the one kind whose content the pass's skeleton holds, the pass would resolve through the file already there); and after the pass, a path on which a file the pass reads lands with another mode or other bytes, on the bytes the rewrite gives it (its specifiers or `non_go_targets` text).
  Files that land on one path with the same mode and the same bytes are the move already made.
  `legion-carry specifiers` prints what it reads and resolves ("See what the specifier pass reads", below).

- `non_go_targets` selects the other files whose text it rewrites: each source path, each old import path and each key of `symbols`, matched at path boundaries (`internal/dispatch/asks` inside `internal/dispatch/askstats` is left alone).
  It never changes the text inside a relative specifier of a TypeScript or JavaScript file: only the specifier rewrite does.

- `symbols` is for references written relative to a module, as in `.github/go-legs.yaml`.
  Without `symbols_scope`, a key is rewritten at every match at a path boundary in every target, whichever module the text is about.
  With `"symbols_scope": "module"`, a key is rewritten only in text relative to the sources' module: the directory of the nearest `go.mod` at or above the sources.
  Source paths and import paths are rewritten everywhere as before; only the `symbols` keys are scoped.
  A `.yaml` or `.yml` target is module-keyed when one of its top-level keys names a module directory, the root module's being `.`; a top-level key is the text before the first `:` of a line that starts with no space, tab, `#` or line end, trimmed of spaces and of one pair of matching quotes.
  In a module-keyed file a key is rewritten only in the section of the sources' module, from its top-level key to the next top-level line; every other top-level section, whether its key names a module or not, and the lines above the first top-level key are left alone.
  A `#` comment line at column 0 ends no section: it stays in the section above it.
  In this legs file, a scoped map that moves `packages/envoy/internal/redact` to `packages/envoy/redact`, with `"symbols": {"internal/redact": "redact"}`, rewrites only the last line, the envoy section's, to `- redact`, and leaves the daemon section's line as it is:

  ```yaml
  packages/daemon:
    daemon-go:
      1:
        - internal/redact
  packages/envoy:
    envoy-go:
      1:
        - internal/redact
  ```

  In every target, and in a module-keyed file only inside the sources' section, the module that owns a match decides whether the key is rewritten.
  The path before the key is the run of ASCII letters, digits, `_`, `-`, `.` and `/` right before it; where that run is empty or does not end with `/`, no module owns the match, and otherwise its last `/` is dropped.
  Of the module directories and module paths (the path each `go.mod` names) that the path before the key passes through as whole segments, the longest owns the match, the sources' own module included; at equal lengths, whichever comes first in the tree's order owns it.
  The root's `.` never counts as a directory, but the root's module path counts.
  The key is left alone where another module owns the match, and rewritten where the sources' module owns it or no module does.
  So in this repository, a scoped envoy map leaves `internal/redact` alone in `'packages/daemon/internal/redact/**'`, in `packages/daemon/cmd/internal/redact` and in `github.com/sjawhar/legion/daemon/internal/redact`, and rewrites it in `packages/envoy/cmd/tools/internal/redact`: of the module texts that path passes through, `packages/envoy` and `tools`, `packages/envoy` is the longer.
  In a tree whose only `go.mod` files are a root one that names `github.com/org/repo` and `packages/daemon/go.mod` that names `github.com/org/repo/daemon`, a root-module map rewrites the key in `https://github.com/org/repo/blob/main/packages/daemon/internal/redact`, since `github.com/org/repo` is longer than `packages/daemon`; with a root module path shorter than `packages/daemon` there, the daemon owns that match and the key is left alone.
  A scoped map is refused (`symbols-scope`) where a source sits in no module, where its sources sit in two or more modules, and where a source is a module's root or its `go.mod`, since the map would move that `go.mod`.
  A `symbols_scope` other than `module`, or one on a map with no `symbols`, is refused.
  A build older than the field refuses a map that has it as an unknown field: build `legion-carry` from `main` ("Build `legion-carry`", above).

- `reads` and `writes` are paths or globs (`**` matches any number of segments); a path with no glob character means itself and everything under it.
  A `file_rename` reads for their specifiers the TypeScript and JavaScript files `reads` selects, and every moved file whatever `reads` says.
  A TypeScript move names in `reads` each tree whose files may import a moved file (for a file of `packages/dispatch`: `packages/dispatch/**`, `docs/site/media/**`, `packages/pi-legion/scripts/**` and `scripts/e2e/**`), and the same paths in `writes`.
  `writes` is the move's whole write set: the map test refuses any change outside it.

- Paths are repository-relative, clean, and never leave the tree.
  A destination under its own source, overlapping sources and an unknown field are refused.

### A file split

```json
{
  "id": "20261201160000-dispatch-readme",
  "kind": "file_split",
  "sources": ["packages/envoy/cmd/dispatch/README.md"],
  "destinations": ["packages/envoy/cmd/dispatch/readme"],
  "splitter": ["go", "run", "split.go", "packages/envoy/cmd/dispatch/README.md", "packages/envoy/cmd/dispatch/readme", "^## "],
  "reads": ["packages/envoy/cmd/dispatch/README.md"],
  "writes": ["packages/envoy/cmd/dispatch/README.md", "packages/envoy/cmd/dispatch/readme"]
}
```

A `file_split` splits one shared file into one file per entry and a skeleton that the shared file keeps.

- `sources` names the shared file, and only it.

- `destinations` names the directories the entries go to, which hold the entries alone: a tree whose destinations already hold a file the split does not write is refused.

- `splitter` is the command that splits the file.
  It runs from a copy of the map's registry directory as `main` holds it, never as the branch holds it, so the registry directory holds the splitter's source beside `manifest.json`.
  It runs with `GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off` and `-trimpath` added to `GOFLAGS`, so a Go splitter builds from what the machine already has and downloads nothing.

- `writes` names the shared file and the entries' directories, not each entry: an entry a branch adds is then in `writes` too.

- `settle` may list the rules below.

The splitter reads the shared file on standard input.
It writes, each followed by a NUL byte, a path and a content for each entry, and last the skeleton at the shared file's path.
It is deterministic, and the skeleton split again gives the skeleton alone.
`tools/moves/internal/splittest/testdata/split.go` is one: it splits a file at the lines a regular expression matches, each with the `#` comment lines right above it.

The carry runs the splitter on the merge base's copy and on the branch's copy of the shared file.
It refuses a splitter that fails (`splitter-failed`, with every line from standard error) or gives invalid output (`malformed-split`).
It also refuses a non-regular shared file (`malformed-split`) or an entry outside `writes` (`split-outside-writes`).
When the splitter writes entries, the carry refuses an occupied destination (`occupied-destination`).
Each destination must be free or contain the exact entry the splitter writes.
Each refusal lists every offending line or path at once.
A map that is not a file split the carry can run (more than one shared file, no splitter, an unknown settle rule) is refused as `bad-move-map`, and a splitter that cannot start at all stops the carry with a `FAILED` line naming its command.

After the merge, each rule a split declares settles one overlap on an entry file that git leaves in conflict:

- `removed`: one side removed the entry, and the other changed only its comment lines.
  The entry is removed.

- `reason`: both sides added the entry with the same lines other than comments, and only one wrote comment lines.
  That copy is kept.

- `appended`: one side only added comment lines, and in each copy the comment lines come before the others.
  The other side's copy is kept, with the added lines after its own comment lines.

Empty lines at the end of an entry are not compared: an entry in the middle of the shared file ends with the blank line before the next one.
An executable-mode change is not a comment-only change.
The rules leave the conflict if they would discard that mode change.
The rules also leave a conflict if the splitter did not emit the file as an entry on a transformed side that has it.
If a later map changes the entry at that path, the earlier split's rules no longer apply there.

A comment line is a line whose first byte is `#`.
Declare no rule for entries whose `#` lines are not comments, such as Markdown headings.
The carry prints `legion-carry: SETTLED [<rule>]: <path>: ...` for each entry it settles, and leaves every other conflict for you.

### A `go_decl_extract` map

```json
{
  "id": "20261201153000-dispatch-anchors",
  "kind": "go_decl_extract",
  "sources": ["packages/envoy/internal/dispatch/model", "packages/envoy/internal/dispatch/model/anchor_test.go"],
  "destinations": ["packages/envoy/dispatch/wire/anchors/anchor.go", "packages/envoy/dispatch/wire/anchors/anchor_test.go"],
  "source_package": "github.com/sjawhar/envoy/internal/dispatch/model",
  "dest_package": "github.com/sjawhar/envoy/dispatch/wire/anchors",
  "types": ["Anchor", "AnchorInput"],
  "funcs": ["DecodeAnchor"],
  "aliases": true,
  "reads": ["packages/envoy/internal/dispatch/model"],
  "writes": ["packages/envoy/internal/dispatch/model", "packages/envoy/dispatch/wire/anchors"]
}
```

- The first source is the source package's directory.
  The first destination is the Go file that receives the moved declarations; its directory is the destination package, which the move makes where it does not exist yet.

- Each further source is a `_test.go` file of the source directory that moves whole, to the destination at the same index, with its package clause renamed.

- `source_package` and `dest_package` are the two import paths, and must be the ones the tree's `go.mod` gives the two directories.

- `types`, `funcs` and `consts` name the top-level declarations that move.
  The destination includes their doc comments and uses the standard Go formatter.
  A method a production file declares on a moved type moves with it, a branch's new one included; a `var` never moves, since an alias cannot keep its identity.

- With `aliases: true` the source package keeps a `//go:fix inline` alias, constant or forwarding function for each exported name that moved, so its callers build unchanged.
  With `aliases: false` every reference to a moved name, in the source package and in every Go file importing it, is rewritten to the destination package.

- A tree whose source package holds none of the names, or only the forwarders a move left, is returned as it is: the move is made, or the tree predates the names.

## Make a move

1. Write the map, with a split's splitter beside it, and commit them alone.

2. Make the moved files with the map: `legion-carry apply <id>`, then commit what it left (`git commit`, or `jj describe` and `jj new`).

3. Commit nothing else: the head must be exactly the map applied to its merge base.
   A generated file whose text names a moved path is rewritten by the map itself (list it in `non_go_targets`, and a module-relative name in `symbols`, with `"symbols_scope": "module"` where another module's text names the same path);
   regenerating it by hand fails the map test when its output differs.

The move's own map test is `TestRegistryMoves` (`tools/moves/registry/registry_test.go`).
CI's text-checks job runs it with the rest of the tools module.
On a pull request, a local run or a manual run outside `main`, the test checks the whole branch head.
For each added map, it applies that map to the head's merge-base tree with `origin/main`.
It compares the generated tree with the head, excluding the map's own registry directory.
Run it yourself with `go -C tools test ./moves/registry -run TestRegistryMoves -count=1 -v` after `git fetch origin main`.
In jj, resolve any conflicts and run `jj new` before the test, so the move commit is the working copy's single parent.
On a merge group, text-checks points `origin/main` at the commit of `main` under the group.
The registry test checks each registry-changing commit on the group's first-parent line against that commit's first parent.
It does not include unrelated edits from another pull request in the move's comparison.
For a manual CI run on `main`, text-checks points `origin/main` at the supplied base.
That base must be on the tested commit's first-parent history.
The registry test checks each registry-changing commit against its own first parent.
A map `main` has merged is never edited: fix one with a new move.

## Take `main` forward in a move

An ordinary merge of `main` into the move leaves `main`'s new files under the old path and its new callers on the old import path.
Apply the map again to `main`'s new tree instead:

```bash
git fetch origin
legion-carry apply <id> origin/main     # jj: legion-carry apply <id> main@origin
git commit --no-edit                    # the merge of main into the move: parents the move, then main
```

In jj, `apply` leaves the merge itself as `@`, ready for `jj describe` and `jj new`.

Before applying the map onto a new target, the command checks that the current head is exactly the map applied to its merge base with that target, except for the map's own directory.

The map test then holds the new head to the map applied to its merge base with `main`, which is `main`'s commit.

## Before a move enters the queue: the priority pull requests

A move M and each `priority` pull request P it would break merge in this order: P first, then M.
`legion-carry` does not run this check, and no required check runs it; whoever enqueues M (the merger, in a Legion tree) does:

1. **Would P break?**
   List the open `priority` pull requests that are approved or in the merge queue:

   ```bash
   gh api graphql -f query='{repository(owner:"cybermonklabs",name:"legion"){pullRequests(labels:["priority"],states:OPEN,first:100){nodes{number headRefOid reviewDecision isInMergeQueue}}}}'
   ```

   Keep those whose `reviewDecision` is `APPROVED` or whose `isInMergeQueue` is true.
   For each, land M on `main` as the queue would, then merge P's head onto that:

   ```bash
   landed=$(git commit-tree "$(git merge-tree --write-tree origin/main <M head>)" -p origin/main -m move)
   git merge-tree --write-tree "$landed" <P head>
   ```

   P is broken when that merge conflicts, or when its tree fails `go build ./...` of the module and `go vet` of the packages P changes (for TypeScript, the package's typecheck).
   In a Legion issue pod, run that whole-module `go build ./...` where your deployment's instructions send heavy work (`skill://legion-worker/references/tools.md`), never in the pod; `go vet` of the packages P changes and one package's TypeScript typecheck stay in the pod.
   `.github/scripts/priority-conflicts.sh` sees only text conflicts, so it passes a P whose only overlap is a new caller of the moved package; this check catches it.

2. **P merges** at whatever head its own review approves.
   Nothing pushes to P for the move, and P never contains M.

3. **M takes `main`** with `legion-carry apply <id> origin/main`, committed as the merge of `main` into M (above).

4. **M's reviewer approves the refreshed head by its SHA**: the refresh rewrote files P added.

5. **Again**, steps 1 to 4, until no approved or queued priority pull request is broken by M.
   Then M enters the queue.

6. **The others carry** over M after it merges, with M's map read from `main` (below), a pull request labelled `priority` later included.

One race is left: a P approved after M's last check and after M's merge group passed `priority-conflicts.sh` is overtaken.
M lands first and P carries over M with a review of its carried head; P's merge-group run builds P on `main` with M and fails until it does, so nothing broken reaches `main`.

## Carry a branch across the moves

On the merge-forward wake, use a checkout with no changes of its own.
In a jj workspace, start with an empty `@` on the branch head.

For a Legion merge-forward, use the pull request's current base, not necessarily `main`.
Read its branch name with `gh pr view <n> -R <owner>/<repo> --json baseRefName -q .baseRefName`.
Set `ref` to that name, and fetch it with `jj git fetch --remote origin --branch "exact:$ref"`.
Use the Git store from `jj git root` to find the merge base of the issue bookmark and `origin/$ref`.
From that commit to each tip, list added `tools/moves/registry/*/manifest.json` paths with `git diff --no-renames --name-only --diff-filter=A`.
For the jj commands below, set `target=$(jq -n --arg ref "$ref" '$ref')@origin` so a branch name with revset punctuation stays quoted.

When a case below needs the tool, [build it from the fetched target](#build-legion-carry) and use that binary as `"$bin"`.

- If neither tip adds a map, use the [plain merge](../../skills/legion-worker/references/conflicts-and-rewrites-steps.md#the-forward-merge).

- If the branch adds one map the target lacks, run `"$bin" apply <id> "$target"` in jj.
  Use the map's directory name as `<id>`.

- If the branch adds more than one map the target lacks, stop.
  The move procedure takes one map.

- If no map is unique to the branch and the target added maps, carry the branch across them.
  Count a map that both sides added as a target map, including when a stacked branch already contains the move.
  In a Legion merge-forward in jj, run `"$bin" --no-commit "$target"` so the shared procedure can describe and finish the merge at `@`.

```bash
legion-carry                  # target: origin/main under git, main@origin under jj
legion-carry <parent head>    # a stacked branch: onto its parent's carried head
legion-carry --base <sha>     # a stacked branch whose parent squash-merged: <sha> is the parent's last head this branch holds
```

`-C <dir>` runs it in another checkout.
Use `--no-commit` to leave a clean merge for you to commit: staged under git, or as `@` in jj.
Outside the Legion procedure, `legion-carry` also makes an ordinary merge if the target added no map.

| Exit | Meaning | What to do |
| --- | --- | --- |
| 0 | Clean: the merge is made with parents H then U (under jj, the merge is `@-` by default) | If you used `--no-commit`, finish the merge. Then push it as you push the branch. |
| 1 | Refused or failed before anything was written | Do what the `Next:` line says, and run it again. |
| 2 | Conflicts left for you, exactly the paths git's merge leaves conflicted | Resolve them: under git each path is staged with stage 2 your branch (moves applied) and stage 3 the target, and the markers show the target's side first; under jj `@` is the merge and holds a jj conflict at each path, which `jj git push` refuses, whose target side is labelled `legion-carry: the target, <target>` and whose branch side is labelled `legion-carry: your branch with the moves applied` or with the merge's own description (jj picks per conflict which one it shows as the snapshot), and `jj resolve --tool :ours <path>` takes your branch's version and `--tool :theirs` the target's. |
| 3 | Failed after writing began | Run the commands the `Next:` line names to undo what was written. |

For a Legion merge-forward, treat exit `2` as a conflict only if a line of output starts with `legion-carry: CONFLICT:`.
Otherwise, handle it as a failure and read the last `Next:` line.

In a Legion merge-forward, finish an existing merge if the last `Next:` line says the merge is made or is `@`.
Run the commands that line gives, then return to the shared procedure to describe the merge and resolve any conflicts.
If the line instead gives a recovery command, run it and retry once.
An `abandon` command from this recovery applies only to commits created by this merge attempt.
If no `Next:` line gives a command or the retry fails, report the output to the architect and stop.
Do not use a plain merge in place of a failed move.

Each refusal prints `legion-carry: REFUSED [<kind>]: <subject>: <reason>`, then `Next: <command or edit>`: a dirty tree, a merge, rebase, cherry-pick or revert in progress (checked before any jj command in a colocated jj workspace), a criss-cross history with several merge bases, a `--base` the branch adds no commit past (`base-holds-branch`), maps whose order history does not give (`unordered-move-map`), and a branch that already holds a file where the move puts one (`occupied-destination`) among them.
A `--base` run also prints the base's commits the target does not hold, which it treats as already in the target.
Checkout discovery and Git-store command errors quote paths, arguments and command output with ASCII escapes, for example `caf\u00e9`.
The commands in `Next:` keep the original path characters so that you can paste them into your shell.
A refusal while transforming B says it is about the merge base and gives `legion-carry -C <root> [--base <B>] <P> && legion-carry -C <root> [<target>]` with the run's own checkout, `--base` and target, where P is the parent of the commit that added the map; carrying to P first moves the merge base past it.
When P itself cannot take the map, no tree the map applies to exists, and the refusal says to merge the target by hand.
A refusal of the map itself (`unsupported-kind`, a `go_decl_extract`'s `invalid-map`, a file split's `bad-move-map`) is printed as it is, since no tree takes that map.
A file split adds `splitter-failed`, `malformed-split`, `split-outside-writes` and `bad-move-map` ("A file split", above).
A `go_decl_extract` parses the tree, discovers moved declarations, analyzes the move, then generates edits.
Each stage lists every offending line it finds before the next stage; the carry transforms B before it transforms H.
It refuses the breakages it models; a rarer one, such as an anonymous struct type with unexported fields inside a moved declaration, shows as a `go build` or `go vet` error in the carried tree, so build and vet after carrying across a Go move.
Common refusals include:

- A moved declaration uses one the map leaves (`unmoved-dependency`).

- The old package uses a private member of a moved type (`private-method`).
  An unresolved selector whose name matches such a member also stops the carry (`unresolved-member`).

- The old package constructs a moved struct with positional values (`unkeyed-literal`).

- A test adds a method to a moved type but remains in the old package (`test-method`).
  A test calls a test-only declaration that ends up in a different package (`moved-test-dependency`).

- A declaration shares a `type` or `const` block with a name the map leaves (`grouped-declaration`).

- A moved declaration is in a file with a build constraint (`build-constrained`) or uses cgo (`cgo`).

- The destination already holds other content or a moved name (`occupied-destination`).

Under jj the carry makes its commits with `git commit-tree` and shows them to jj through refs under `refs/heads/legion-carry/`, which it removes again (as jj bookmarks, then `jj git export`) on every way out.
It never deletes such a ref with git and then imports: jj would abandon every commit only that ref reached.

## Open pull requests no Legion session holds

After M merges, the move's implementer lists the open pull requests whose diff touches the map's `reads` or `writes`.
`gh pr list --json files` returns at most the first 100 files of each pull request, so read every file of the larger ones page by page:

```bash
gh pr list --repo cybermonklabs/legion --state open --limit 1000 --json number,headRefName,author,changedFiles,files > open.json
jq -r '.[] | select(.changedFiles > 100) | .number' open.json |
  while read -r n; do gh api --paginate "repos/cybermonklabs/legion/pulls/$n/files" --jq '.[].filename' > "files-$n.txt"; done
```

Keep those whose branch is not a Legion tree's (`legion/<KEY>`), and post one comment on each:

> Structural move `<id>` merged into `main` in #<move pull request>: it moves `<sources>` to `<destinations>`.
> To merge `main` into this branch with your edits carried to the new paths, build `legion-carry` (`tools/moves/README.md`, "Build `legion-carry`") and run it in your checkout: `git fetch origin && legion-carry`.
> It commits the merge when it is clean, and leaves conflicts staged otherwise.

Nothing pushes onto that branch for its author.

## Delete a registry directory

A map stays while an open pull request's merge base predates its move.
Once none does, delete the whole `tools/moves/registry/<id>/` directory in a pull request of its own; the map test allows deleting a whole merged directory and refuses any other edit of one.
To check, with M the commit that added the map on `main`:

```bash
set -o pipefail
heads=$(gh pr list --repo cybermonklabs/legion --state open --limit 1000 --json headRefOid --jq '.[].headRefOid') ||
  { echo "UNKNOWN: gh could not list the open pull requests"; exit 1; }
n=$(printf '%s\n' "$heads" | grep -c . || true)
[ "$n" -gt 0 ] || { echo "UNKNOWN: gh listed no open pull request; check that it can read the repository"; exit 1; }
for head in $heads; do
  git fetch -q origin "$head" || { echo "UNKNOWN: cannot fetch $head"; exit 1; }
  git merge-base --is-ancestor <M> "$(git merge-base "$head" origin/main)" || echo "predates the move: $head"
done
echo "checked $n open pull requests"
```

The map may go when the last line reads `checked <N> open pull requests` and no `predates the move` line came before it; an `UNKNOWN` line means nothing was checked.

## See what the specifier pass reads

`legion-carry specifiers` prints, one JSON object per line, each relative specifier of the TypeScript and JavaScript files of a commit's tree, and where the specifier pass of a `file_rename` resolves it in that tree.
Before a TypeScript move, run it on the revision the move applies to, with the move's sources and the paths its `reads` selects, to see which files each specifier resolves to:

```bash
go -C tools run ./moves/cmd/legion-carry specifiers -C "$PWD" HEAD -- packages/dispatch docs/site/media
```

It reads the tree of the revision it is given (default `HEAD`), and the paths after `--` select the files at or under them (every file when none is given), each relative to the repository's root.
The lines come in file path order, then in source order.
Each line holds `file`, `form` (`import`, `export`, `import-call`, `import-type`, `import-equals`, `require`, `new-url` or `mock-module`), `start` and `end` (the literal's byte range, quotes included), `text`, `quote` and `value`.
A module specifier (`"api":"module"`) adds `tsconfig` (the importer's own `tsconfig.json`, `""` for none), `configErrors`, `typescript` and `bun` (what each API resolves it to), and `targets`, their union.
A `new URL` (`"api":"url"`) adds `url` (the URL it resolves to, relative to the tree's root, `""` for none) and `targets`, the file or directory it names in the tree.
A line with two targets names files that a move must keep together: a move that takes them apart is refused as `ambiguous-specifier`.
A file TypeScript cannot parse is one line, `{"file":…,"diagnostics":[…]}`, and a file the pass refuses for another cause (a file TypeScript's parser runs out of stack on, a path or a specifier's literal that is not valid UTF-8, or a UTF-16 byte-order mark) is one line, `{"file":…,"refused":"…"}`, with the refusal's reason.
The command exits 1 after it prints every line when it prints either, and a carry refuses such a file as `unscanned-module`.
It needs Bun on `PATH`, as a carry does.

`tools/moves/internal/transform/testdata/specifiers` is its fixture: one importer for each form and each case of the pass, and `expected.jsonl`, what the command prints for it.
Its `README.md` lists the rows and says how the test checks them.
