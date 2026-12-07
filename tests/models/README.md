# Formal models

Keep a protocol model that spans products in `tests/models/<id>/`.
Keep a model of one package beside that package, as the [airlock](../../packages/envoy/internal/cipher/proxyrules/lean/) does.
A model under `packages/<product>/` can list only code from that product.

## Manifest

[`manifest.json`](manifest.json) lists the models.
The top-level `schema` is `1`, and `models` is the array of model entries.
Paths are relative to the repository root unless stated otherwise.
Paths cannot contain `..` or resolve outside the directory they are relative to.
The validator refuses unknown fields.

| Field | Meaning |
| --- | --- |
| `id` | Unique ID starting with a lowercase letter, with lowercase letters, digits and single hyphens. |
| `kind` | Checker family: `quint` or `lean`. |
| `protocol` | Nonempty sentence that says which protocol or code the model describes. |
| `owner` | Dispatch key of the issue that owns the model. |
| `dir` | Model directory, with a regular `README.md`, not a symlink or directory. |
| `code` | Files or directories that the model describes. |
| `quint.main` | Main Quint file relative to `dir`. |
| `quint.module` | Main module in that file. |
| `quint.tests` | Files relative to `dir` that contain `quint test` checks, or an empty array. |
| `quint.test_backend` | Optional `rust` (the default) or `typescript` evaluator for scripted `quint test` checks only. Simulation, Go replays and TLC are unchanged. Test result rows identify the evaluator; only Rust rows include the pinned Rust-evaluator version. The runner calls `quint test` with `--verbosity=3` for Rust and `--verbosity=2` for TypeScript, because the TypeScript evaluator of Quint 0.35.0 crashes in its trace recorder at `--verbosity=3`. At `--verbosity=2` a failing test still prints the count of failures, the test name, its `Error [QNT508]` and its location. |
| `lean.exe` | Binary that `lake build` produces under `.lake/build/bin/`. |
| `lean.proofs` | File that declares the Lean theorems, relative to `dir`. |
| `lean.axioms_script` | Script that checks the theorems' axioms. |
| `lean.exe_env` | Environment variable that gives the Go tests the path to the built model. |
| `properties` | Nonempty array of properties with unique `name` identifiers and a `kind` of `hold`, `violate` or `witness`. |
| `properties[].theorem` | Qualified Lean theorem name. Only `hold` properties may name one. |
| `properties[].go_test` | Name of a `go_tests` entry to use instead of a Quint definition or Lean theorem. Only `hold` properties may name one. |
| `properties[].temporal` | Boolean on a Quint property. Set it to `true` exactly when the definition is declared `temporal`. |
| `properties[].stage` | Optional `simulate` or `exhaustive` on a Quint definition. A temporal property can name only `exhaustive`. The property and its faults run only in that stage. |
| `properties[].depths` | Optional nonempty list of distinct `ci` and `deep` names. Only those depths check the property and its faults. The ad-hoc `sim` depth uses the `ci` selection. |
| `properties[].timeout` | Optional positive Go duration for this property's own TLC run, in place of its kind's bound. Only a `violate` property, a temporal property or a `witness` of a Quint model can name one, because each of them runs alone. A property with no TLC run of its own is refused: a non-temporal `hold`, which shares the combined run, a Go or Lean property, a property with `stage: simulate`, and a property that no depth with `exhaustive` bounds checks. |
| `go_tests` | Optional array of Go checks with a unique `name`, a `module` directory containing `go.mod`, a `package` relative to that module, and a `run` pattern. Lean models may also name a `fuzz` target. Each Go check must be named by a property. |
| `go_tests[].tags` | Optional array of Go build tags, each matching `[A-Za-z0-9_.]+`. |
| `go_tests[].postgres` | Optional `true` for a Go check that needs PostgreSQL. Omit the field otherwise. |
| `go_tests[].parallel` | Optional positive integer passed to `go test -parallel` for subtests within this check. |
| `faults` | Array of planted faults, each with a unique `name`, a unified diff `patch` that applies with `-p1`, and a `violates` property name. |
| `faults[].stage` | Optional `simulate` or `exhaustive` on a Quint fault, restricted to a stage that checks its property. |
| `faults[].timeout` | Optional positive Go duration for this fault's TLC run, in place of the `fault` bound. A fault with no TLC run is refused: one in a Lean model, one on a Go property, one that runs only in `simulate`, by its own `stage` or by its property's, and one whose property no depth with `exhaustive` bounds checks. |
| `depths` | Bounds for the `ci` and `deep` profiles. A Quint model can also set a `sim` limit. |
| `depths.<depth>.limit` | Positive Go duration from the first check to the last, excluding tool installation. Required at `ci` (at most `5m`) and whenever `depths.sim` is present. Optional at `deep`. The limit binds only with `--enforce-limit`, which the CI leg passes. Without the flag, the run reports the time against the limit. |
| `depths.<depth>.seeds` | Optional nonempty array of unsigned 64-bit integer strings for Go tests. Accepts decimal and `0x`, `0b` and `0o` prefixes. |
| `depths.<depth>.cases` | Optional positive integer for the number of fixed test cases. |
| `depths.<depth>.legs` | Optional array of two or more legs for a Quint model's `ci` or `deep` depth, each with a unique `name` (lowercase words joined by `-`) and a non-empty array of `stages`. CI runs each leg as a job of its own, side by side, with `run <id> --leg <name>`, so the depth's wait is its slowest leg's. Each stage the depth runs must be in exactly one leg, except `typecheck`, which legs may repeat; a leg names only stages the depth runs, so no check drops out of the depth and none runs twice. Of the stages the depth runs, those that decide one property are in one leg: a non-temporal property without a `stage` is decided by `simulate` and `exhaustive` together where the depth runs both, while a temporal one is decided by `exhaustive` alone, and a property with a `stage` or a `go_test` by one stage. A planted fault is checked against its property's results, so it goes with them. The leg that runs `exhaustive` therefore runs every TLC check of the depth, so the 350-minute `deep` budget counts the depth as it does without legs. The depth's `limit` applies to each leg. |
| `depths.<depth>.simulate` | Quint simulation settings: positive `samples` and `steps`, optional `main` and `module` overrides, and a `seed` string required at `ci` and forbidden at `deep`. The seed is a nonnegative integer string and accepts the same prefixes as `seeds`. |
| `depths.<depth>.simulate.trace_module` | Optional module in the effective simulation main file for witnesses and non-temporal `violate` searches and their faults. Holds keep the stage's `module`. |
| `depths.<depth>.faults` | Optional fault module at a Quint depth other than `deep` with `simulate` and no `exhaustive`: `main` relative to `dir`, the `module` in that file, and positive `samples` and `steps` that default to the depth's `simulate` values; the module declares a witness `caught_<fault>` (the fault's name with each `-` as `_`) for each planted fault of a Quint property that the depth checks; `validate` refuses such a fault when `deep` does not check its property, since its patch would then run at no scheduled depth; and "Planted faults" says how `run` uses it. |
| `depths.<depth>.exhaustive` | Quint exhaustive settings: positive TLC `workers`, JVM `heap` such as `2G`, and optional `main` and `module` overrides. |
| `depths.<depth>.exhaustive.temporal_module` | Optional module in the effective exhaustive main file for temporal properties and their faults. Other searches keep the stage's `module`. |
| `depths.<depth>.exhaustive.timeout` | Positive Go duration for each exhaustive check, default `1800s`. See [TLC time bounds](#tlc-time-bounds). |
| `depths.<depth>.exhaustive.timeouts` | Optional object that overrides `timeout` by run kind: `hold`, `violate`, `temporal`, `witness`, `fault` or `transpile`. `transpile` bounds the one `quint compile --target=tlaplus` of an entry, which its checks share; the others bound one TLC run each. |
| `depths.<depth>.fuzz` | Positive Go duration per Go fuzz target. Required at each Lean depth if any `go_tests` entry names a `fuzz` target. Not allowed otherwise. |
| `inputs` | Additional inputs with `path`, `depth` (`ci` or `deep`) and `use` (`quint-test`, `go-test-data` or `tlc-main`). `quint-test` needs a file and a Quint model. `tlc-main` needs a family. A Quint model that imports a Quint file outside its `dir`, directly or through such a file, names each of those files here; validation refuses one that no input names, and every scratch tree of the model holds them, at every depth. |
| `inputs[].family` | A unique name for a Quint `tlc-main` input at `deep`. Set `shards` to a positive count and `path` to a file template with exactly one `{shard}`. Set `timeout` to a positive Go duration. The generator and TLC share that time limit. |
| `inputs[].generate` | Optional generator command. The program must be a regular repository file or a pinned `bun`, `go` or `quint`. It must not contain `{shard}`. Exactly one argument after the program contains one `{shard}`, which the runner replaces with the shard number. The runner executes the command without a shell from the scratch tree root. |

A `hold` property must have no counterexample, a `violate` property must have one, and a `witness` must be reached.
A Quint property without `go_test` names a definition in the main module.
A witness is a state observation, not a temporal property.
Each fault names a `hold` or `witness` property of the same model.
Each Quint depth needs at least one of `simulate` or `exhaustive`.
Temporal properties, their faults, and faults on witnesses require `exhaustive` at each depth that selects them.
An explicit property or fault stage needs bounds at every depth that selects the property.
Each effective stage module must declare the properties it checks, with matching temporal flags.
Validation, execution, reports, trace reuse and budgets use the same effective entry.

### TLC time bounds

Each override must be a positive Go duration such as `90s` or `2h30m`.
A kind without an override uses `timeout`.
A `violate` property, a temporal property, a `witness` and a fault can each name a `timeout` of their own, which that one run uses in place of its kind's bound.
A non-temporal `hold` property cannot, because the hold properties share one run.
The `hold` bound applies to one run for all non-temporal `hold` invariants, not to each invariant separately.
After a combined violation, TLC reruns alone each invariant it left undecided, and the reruns share evenly what the combined TLC run left of the same `hold` bound, so the hold runs end within that one bound whatever they find and no rerun's bound depends on another's.
A rerun with no time left, or one that reaches its share, returns `NORESULT` saying that it followed a combined violation.
A run that reaches its bound returns `NORESULT`.
The `transpile` bound is the bound of the entry's one transpile to TLA+, not of the check that happens to run it, so the order the checks reach it in decides no verdict; each check's own bound then covers its TLC run alone.
It is one deadline, from when the transpile holds its slot of the `--jobs` pool: the wait for the run's Apalache server (another transpile's start of it, or its own, for the first transpile of a run and the first after the server exits) counts in the bound, `quint compile` ends at the deadline, and so does the check after a failed `quint compile` of whether the server still serves (the wait for the server and the connection that probes it), so each transpile takes at most one `transpile` bound, as the `deep` budget and the Job deadline count it.
The wait for the slot does not count: it is time other checks spend inside their own bounds, so counting it would make a verdict depend on the machine's load without making the budget any tighter. While a checker waits for slots another holds them, and every holder is bounded, so the sum of the bounds still bounds the run.
The transpile's time counts once, in the row of the check that ran it.
A transpile that reaches the `transpile` bound gives every check of that entry `NORESULT` naming the bound and the field that raises it, and the entry is not transpiled again.

The validator checks the 350-minute `deep` budget separately for each model.
For a Lean model, the budget counts the fuzz duration once per Go fuzz target.
For a Quint model, it adds the bound of every TLC run needed when the invariants hold and simulation finds every requested trace.
Each run counts at its own `timeout` where it names one, and at its kind's bound otherwise.
This counts the combined hold run, if needed, with the reruns that share its bound, and one run for each temporal property, fault on a temporal property, and fault on a witness.
If simulation is absent or a property's effective main file or module differs, the count also includes every non-temporal `violate` property, witness, and fault on a non-temporal `hold` property.
The count excludes properties not selected at `deep`, their faults, and properties and faults checked by Go.
When at least one selected non-temporal hold can run in `exhaustive`, the count adds each family's `timeout` once, because one shard runs per family.
It also adds the `transpile` bound once for each entry the counted runs read, and once for each counted fault, which patches a tree of its own.
The Job deadline (see [Build Jobs](#build-jobs)) counts otherwise: `job` runs `exhaustive` alone, with no simulation to settle a check, so it counts the depth it runs as if simulation were absent, adding the TLC run of each check that a sampled witness or another simulated result would otherwise settle, with the transpiles those runs read. It adds no family, since `job` refuses a model whose depth runs families.

## Commands

Run these commands from the repository root.
The command searches up from its working directory until it finds `tools/go.mod` and `.github/ci-tools.yaml` in the same directory.
Commands work in an exported checkout without `.git`, except `run --changed-since`, `select --changed-since` and `job` without `--commit`.
`validate`, `list`, `select`, `run` and `job` need `git` on `PATH` to check the fault patches.

```sh
go -C tools run ./models/cmd/models validate
go -C tools run ./models/cmd/models list
go -C tools run ./models/cmd/models list --json
go -C tools run ./models/cmd/models select --depth ci --all
go -C tools run ./models/cmd/models select --depth deep --model fixture
go -C tools run ./models/cmd/models tools
go -C tools run ./models/cmd/models reads
go -C tools run ./models/cmd/models run fixture --depth ci
go -C tools run ./models/cmd/models run fixture --depth sim --seed 0x51a7 --samples 10000 --steps 12
go -C tools run ./models/cmd/models run airlock --depth ci
go -C tools run ./models/cmd/models build-go
```

`validate` checks paths, declarations, bounds and whether each fault patch applies to the current files.
For source and patch headers, the validator reads UTF-8 and treats CRLF and lone CR as LF.
It does not run the model checkers.
`list` validates the manifest and prints each model and its settings, including the effective bounds for the five TLC run kinds and the entry transpile, and a fault module's effective `samples` and `steps`.
`list --json` validates the manifest and prints its data without adding defaults.
`reads` prints the generated CI input globs for the manifest.
The globs include generator programs and tool pins that validation reads, but exclude family shard templates.
For Go tests, `reads` lists `go.work` and `go.work.sum`.
It lists the `go.mod` and `go.sum` pins of workspace members and local replacements, even when a pin is absent.
Until the pin exists, the CI gate covers its nearest existing parent directory.
`reads` lists the manifest's code paths and named test packages, not entire workspace modules.
The CI gate follows Go test imports in the checkout's root `go.work` to select the packages those tests compile.
`build-go [model...]` builds the ordinary Go test binaries for the named models, or for every model, and starts them without running any tests. A CI leg that restores this cache reuses compiled packages that did not change. If a binary imports a module through an absolute replacement, `run` recompiles its test main because the scratch path changes (see [Scratch trees](#scratch-trees)). The cache fill does not build fuzz binaries. No workflow at this head runs `build-go`.
The binary exits `0` on success, `1` for an operational failure and `2` for a usage or manifest error.
On failure `go run` prints the binary's exit status, then exits `1` itself.

### Run checks

Name one or more models, or use `--all`.
Use `--depth ci` or `--depth deep` to choose a manifest profile.
Both profiles use `ci` inputs. The `deep` profile also uses `deep` inputs.
Use `--depth sim --seed S --samples N` to run only `simulate` on Quint models.
With `--all --depth sim`, the runner selects only Quint models.
Set `--steps K` to override the model's `ci` step count. Without that count, the default is 20.
The CI leg passes `--enforce-limit` to apply each model's limit separately.
At the limit, `run` stops the current checkers and starts no more for that model.
Unfinished checks report `NORESULT` with the limit, and `run` exits `1`.
Without `--enforce-limit`, the model's limit does not stop any check.
The summary reports the model's wall time against its limit and notes any overrun without changing the verdicts or exit status.
Repeat `--stage` or `--property` to select stages or properties.
Each name must belong to at least one selected model.
Without `--stage`, `run` selects every stage of each selected model.
`--leg NAME` runs one leg of the model's depth (see `depths.<depth>.legs`): the leg's stages, and only the properties and faults those stages decide, so a leg reports no `NOTRUN` for a check another leg decides. It needs one model named by its ID and refuses `--stage` and `--depth sim`.

| Model | Stage | What it checks |
| --- | --- | --- |
| Quint | `typecheck` | Types and effects of the main file, the main file overrides at the chosen depth, and that depth's fault module file. |
| Quint | `test` | Declared Quint tests and selected `quint-test` files, using `quint.test_backend`. |
| Quint | `simulate` | Samples executions for invariants, expected violations, witnesses and the depth's fault module, using the pinned Rust evaluator. |
| Quint | `exhaustive` | Checks invariants, temporal properties, expected violations and witnesses using TLC. |
| Lean | `build` | The selected Lean theorems and the model executable. |
| Lean | `axioms` | Whether each selected theorem depends only on axioms that Lean's kernel admits. |
| Both | `go-tests` | Properties that name a `go_test` entry. |
| Lean | `fuzz` | Properties whose Go tests name a fuzz target, for the chosen depth's `fuzz` duration. |

A planted fault is selected only if its property and a stage that checks the fault are selected.
A selected fault that no selected stage can run reports `NOTRUN`, also when the run's `--stage` leaves the model no search at all.
Quint `typecheck` and `test` give results for the model, not for individual properties.
At `ci`, `quint run` uses `simulate.seed`. At `sim`, it uses `--seed`.
Quint `test` uses the depth's simulation sample count, or 10,000 if the depth lacks a `simulate` entry.
At `ci` it uses the simulation seed, or `0x51a7` if the depth lacks a `simulate` entry.
At `deep`, each `quint run` or `quint test` draws a new seed and includes it in its result rows.
A check that the limit stops before it starts reports `seed=none`.

Lean `axioms`, `go-tests` and `fuzz` first need a successful build, even if you omit `build`.
Only `axioms` can pass a theorem. Lean can build a theorem that uses `sorry`.
If `lake` is not on `PATH`, `run` uses elan from `$ELAN_HOME` or, when unset, `MODELS_TOOLS_DIR/elan`.
When needed, it installs elan with [the pinned installer](../../.github/actions/install-elan/install.sh).
Use the same installation prerequisites as for `tools` below.
Before timing the model's checks, `run` calls `lake --version` in the model's directory.
Elan installs the version in the model's `lean-toolchain` file if necessary.
The command and its time appear on standard error, not in the model's checker or wall time.

Put `go` on `PATH` for `go-tests` and `fuzz`.
The runner uses the test entry's build tags to resolve packages, list tests and run them.
It builds the tests with `-trimpath`: each check runs in a scratch tree of its own, and without it Go keys every compiled package on the tree's directory, so each check compiled the module's packages again.
A test that reads its own source path from `runtime.Caller` gets the module path followed by the file's path in the module, not a filesystem path.
It sets `LEGION_MODEL_INPUTS` to the scratch paths of the selected Go inputs, one per line, or to an empty string.
It sets `LEGION_MODEL_SEEDS` to comma-separated decimal seeds and `LEGION_MODEL_CASES` to the decimal case count.
It leaves each variable unset when the corresponding depth field is absent, also where the caller's environment sets it.
For `postgres: true`, set `LEGION_TEST_PG_DSN` or `DISPATCH_TEST_DATABASE_URL` to the test database connection string.
If neither is set to a nonempty value, the check reports `NORESULT` without running Go.
It sets `MODELS_DEPTH` to the selected depth and `LEGION_TEST_MODEL_TRACE_CACHE` to one private directory shared by all Go checks and fault trees in the run, and `GOWORK` to the tree's own workspace. A test that reuses generated traces reads the cache variable; no test in this repository reads it yet.
Ordinary Go tests run side by side, up to `--jobs`, whatever their package: each is a `go test` of its own in a tree of its own, and their rows come in manifest order.
Fuzz targets run serially and do not receive the entry's optional subtest `parallel` setting.
`fuzz` reports the size of the target's corpus in Go's build cache.
The runner saves new failing inputs next to `--report`, or under the system temporary directory without a report.
`build-go` builds each Go test entry in a scratch tree, as `run` does, with the entry's tags, `-trimpath` and `-count=1`, and starts the test binary with `-run '^$'`, so it runs no test. It starts the binary rather than writing it with `-c`: `go test` compiles the test main of a binary it runs without DWARF, and that of a binary `-c` writes with it, and the compile's action ID hashes that choice (`cmd/go/internal/test/test.go` and `cmd/go/internal/work/exec.go` at go1.27.3), so after a `-c` fill every check would compile its test main again. The binary's `TestMain` runs, so `build-go` fails, naming the entry and the binary's output, where a `TestMain` cannot start with what the fill gives it.
What the binary's environment shares with `run --depth deep`'s check of the entry is `GOWORK` at its tree's own workspace, so both build the same build list, `MODELS_DEPTH=deep`, the `deep` depth's Go inputs, whichever depth then runs, and its `LEGION_MODEL_SEEDS` and `LEGION_MODEL_CASES`, in place of any the caller set; a `ci` run gives the `ci` depth's name, its Go inputs, which leave out the `deep`-only ones, and its seeds and cases instead. Its `LEGION_TEST_MODEL_TRACE_CACHE` is a directory of its own, not the run's. It does not share what `run` adds: `NO_COLOR`, `FORCE_COLOR`, the pinned Quint tools and the Lean executable. `build-go` starts from the caller's environment and names no Lean executable, so a check that needs one still builds but cannot run from this cache alone.
An entry whose module, package and tags another entry shares is built once.
It builds no fuzz binary: `-fuzz` instruments the build, so its objects are cache entries of their own.
It prints one line per build, `models: built <module> <package> in <seconds>s`, with `(tags <a,b>)` after the package for an entry with tags.

### Quint search

Simulation checks non-temporal `hold` invariants together and checks witnesses together in a separate run.
If the invariant run stops at a violation, it fails only the invariants it names.
TLC decides the others, or simulation checks each alone if `exhaustive` does not follow.
Simulation checks each `violate` property in its own run.
A witness passes if at least one trace reaches it.

A property bound to `simulate` fails when a completed sample misses its requested violation or witness.
For an unstaged property, a completed sample with no deciding trace records `DEFERRED` when TLC follows, and `NOTRUN` otherwise.
TLC skips an expected violation, witness or fault that simulation decided only when both stages use the same effective main file and module for that property and the check does not explicitly name a stage.
TLC checks non-temporal `hold` invariants together and checks each alone after a combined violation, within what the combined run left of the `hold` bound.
When `exhaustive` follows, a `hold` simulation can report `PASS` for the sample, but only TLC can pass the property.
If an interrupt or the model's limit stops TLC, a sample that still needs a TLC result does not produce a property `pass` event.
TLC checks each temporal property, remaining expected violation and remaining witness separately.
A temporal invariant counterexample must name the property directly, use `q_temporalProps`, or exactly match `<effective module>_S_<property>`. A suffix match from another property or module does not decide the check.

### Deep input families

Each family runs shard `N mod shards`, with zero-based shard numbers.
Set `N` with `--run-number N` or `GITHUB_RUN_NUMBER`. The flag takes precedence.
A `deep` run needs a run number only if it selects `exhaustive` and at least one non-temporal Quint `hold` that can run in that stage on a model with a family.
A family runs its selected shard once in TLC, checking only the selected non-temporal Quint `hold` invariants that can run in `exhaustive` and are not checked by Go.
It uses the workers and heap from `depths.deep.exhaustive`. Without those settings, it uses one worker and `1G` of heap.
The module has the same name as the shard file without its extension.
A family records `NORESULT` if the generator fails, the shard file is missing, the shard module lacks a selected hold, or the family reaches its `timeout`.
Validation does not require the shard file.
The result row and summary include the family name, shard and verdict.

### Planted faults

Except for a Quint property's fault at a depth with a fault module (below), the runner applies each fault patch with `-p1` in a separate scratch tree.
A fault runs only in the stage that decides its named property.
A patched fault counts as caught only if the checker refutes that property.
A witness fault needs TLC to establish that no reachable state satisfies the witness.
A witness with a fault cannot be bound to `simulate`, and its fault cannot name `simulate`; validation refuses these combinations even when exhaustive bounds are present.
A patched fault that names `simulate` or inherits that binding from its property is judged by the simulator alone: a completed search that misses its counterexample fails the fault check.
An unstaged fault lets TLC decide a sampled miss when both stages check the property.
A run whose `--stage` leaves out the stage a fault names, or the stage its property names, leaves that fault out, as it leaves out the property.
A selected fault that no selected stage can run, such as an unstaged fault on a witness or a temporal property when `exhaustive` is not selected, records `NOTRUN` with detail `fault requires exhaustive`.
For a Lean property checked by Go, the runner uses `go-tests` and does not fuzz.

At a depth other than `deep` with no `exhaustive` stage, `depths.<depth>.faults` may name one Quint fault module whose runs each start with one planted fault, with one witness for each fault.
A fault is caught when a run reaches its witness; a fault whose witness no run reaches has no result, never a pass.
`validate` refuses two faults that would share a witness, such as `no-guard` and `no_guard`.
Each fault keeps its patch, which still runs at `deep` and at every other depth without a fault module.
So `deep` takes no fault module: `validate` refuses `depths.deep.faults`.
For the same reason, `validate` refuses a fault that the module would decide when `deep` does not check its property, as with `properties[].depths` set to `["ci"]`, since its patch would then run at no scheduled depth.
At a depth with a fault module, `run` makes no patched tree for the faults of Quint properties.
It makes one `quint run` call over the module instead, with the depth's simulate seed, the module's `samples` and `steps`, `--no-invariant`, and `--witnesses` followed by each selected fault's witness.
The call runs in the baseline's scratch tree as one checker of the `simulate` stage, beside the property checks, and takes one slot of the `--jobs` pool.
Each fault gets one `simulate` row, in manifest order: `PASS` when at least one trace reached its witness, and `NORESULT` when no trace reached it or the call did not complete.
As with a patch, a fault whose property did not pass unpatched has no result.
Each row shows the call's time, and the summary and a property's end event in the `--report` events count that time once.
The call starts before the property checks, but the stage records it after them, so an interrupt during the call keeps the property rows that finished and records no fault row.
A fault of a property checked by Go keeps its patch and runs in `go-tests`.
`--depth sim` takes no fault module, so it runs the faults as patches.

`--jobs N` is one pool of slots for all of a model's checkers, and defaults to the machine's CPU count.
A TLC run takes as many slots as its `workers`, and every other checker (a Quint test file, a simulation, a transpile, a Go test) takes one; a checker waits until its slots are free, in arrival order.
Each TLC check always gets its declared worker count, even when that exceeds `--jobs`. For example, `--jobs 1` with three workers runs one check at a time with all three workers; it does not make TLC single-threaded.
A Quint model runs `typecheck` first. Its `test`, `simulate`, `exhaustive` (with its families), `go-tests` and fault stages then run side by side on the pool.
A patched Quint fault starts once each stage that checks its property has decided that property's unpatched row, `simulate` and `exhaustive` both where both check it, beside the checks of other properties still running; so a fault never starts on a sampled miss that TLC may still overturn, as it also waits for TLC's row. Where a passing simulated trace decides the property, so that TLC runs no check of it, the fault starts once that simulated row is decided, whatever else either stage still runs. A Go fault starts once the `go-tests` stage has ended. The `faults` stage starts with the first fault that is ready. With `--jobs 1` the faults start after both search stages, in manifest order, as each checker runs alone.
The rows still come in stage order: the faults' after the Go tests'.
An exhaustive check that a simulated trace in the same main file and module can decide waits for its own property's simulated row, not for the rest of `simulate`, and enters the stage's pool only once that row is decided, so it holds none of the stage's workers while it waits; the stage's other checks start at once.
A Lean model runs its stages one after another, since each needs the build.
Within a stage, a TLC search runs up to `max(1, jobs / workers)` checks at once, and Rust simulation and Quint test files up to `jobs`.
A combined hold or witness run stays one task. Holds left undecided by a combined violation run in a second bounded batch.
Set `--jobs 1` to run one checker at a time. Result rows, reports and summaries keep stage order and, within a stage, property, test-file or fault declaration order, whatever order the checkers end in; timings are collected in the same order.
Lean build and axioms faults use `none` for their bounds.
Ctrl-C stops running checkers and leaves queued tasks unstarted; the stage records only the checks that finished before it, in declaration order. Under `--enforce-limit`, a model-limit expiry stops the checkers of every stage running side by side and records `NORESULT` for the remaining tasks without starting more checker processes; without it, every stage runs to its end and the model's wall time is reported against the limit.

### Results

`run` prints each result with its backend, bounds, seed, completion, explored count and checker time.
TLC rows retain the last reported distinct-state count, including comma-grouped counts and progress before a timeout.
Simulation rows retain the reported explored samples. A complete non-stopping run without a count uses its configured sample bound.
An unreported count stays `states=unknown` or `samples=unknown`, not zero.
A check that did not start a checker omits `time=`.
A check that uses several checker commands adds their wall times.
A `go test` row also gives `build=` and `run=`: the time `go test` took to build the test binary, up to the `start` event it prints when the binary starts, and the time the binary ran after that.
A row leaves the split out where no binary ran: a build that failed, for which `go` prints a `start` event of its own, and a command the limit stopped before the event. It also leaves it out for a `start` outside the command's own span, which a clock step can produce.
As each of a model's stages (typecheck, test, simulate, exhaustive, go-tests, build, fuzz, faults) starts and ends, `run` writes a line with a UTC time and the seconds since the model's checks began to standard error, for example `models: stall-notice: stage go-tests ended at 09:10:28.408Z (+300.0s, 298.1s wall)`.
These lines appear in a CI job log while the stages run.
The runner recognizes LF, CRLF and lone CR as line endings when it splits checker output.
The runner uses Go string quoting for values in diagnostic messages.
`--report <file>` writes `go test -json` events.
The report uses `models:<id>` for model events and the manifest's property names as test names.
It also includes Go events from unpatched runs under their original package and test names.
Passing Go checks print only their result line; their full logs remain in the report. Failure and unavailable-check logs still print.
A property ends with `pass` only if its deciding stage passed and all its non-deferred rows passed.
Any `FAIL` row ends the property with `fail`. An undecided property has no terminal event.
A fault row counts toward the end event, but the summary does not count it as a deciding row.
A terminal event's `Elapsed` matches the printed time: two decimal places for a property and three for a model.
The model's `FAIL` output is a frame. Its `ok` output is plain. Output events have no `Elapsed`.

`run` prints a Markdown summary after the results.
`--summary <file>` also writes that summary to a file.
The summary lists each check's time and each model's total, counting a check shared by several properties or faults once.
It gives each stage's start and end, and each check's start and end, in seconds from the moment the model's checks began, with the `go test` build and run times.
A check's time is the wall-clock time from the start to the exit of each checker process the check ran, summed.
Beside it the summary gives `cpu`: the user and system CPU time of those processes, each with the children it waited for; the model's line gives the sum as `checker CPU`.
An exhaustive check that transpiled its entry to TLA+ gives that part of its time as `transpile`; the later checks of the entry reuse it and give none.
When the model has a limit, the summary also lists its elapsed wall time and limit.
It lists each search row's explored count and time, `FAIL`, `NORESULT` and `NOTRUN` rows, all family rows (including `PASS`), and properties not decided by this run.
A selected deciding stage that produces no result records `NORESULT`.
If no selected check ran for a model, the model also records `NORESULT`.
A model with no settings for the selected depth gets one model-level `NORESULT` row.
If the simulate search stage is selected without an exhaustive stage at that depth, each selected temporal property records `NOTRUN` with detail `temporal properties require exhaustive`.
If the model cannot start its tools or set up a stage, the run records no planted fault rows for that model.
On interruption, every unfinished model gets a model-level `NORESULT` row with detail `interrupted`.
The exception is `--all` when an interrupt arrives before the manifest loads.
In that case, the report has no model rows and the summary says `Run interrupted.`.
An interrupted command exits `1` and prints `models: interrupted`.
An interrupted run still writes its report and summary.
The binary exits `1` for `FAIL` or `NORESULT`, `2` for incorrect usage, and `3` for `NOTRUN` if no check failed.
Otherwise it exits `0`.

### Select models

`select --depth ci|deep` prints one JSON array on one line, in manifest order.
GitHub Actions can use it as a matrix with `fromJSON(...)`.
Each entry has `id`, `model`, `leg`, `kind` and five Boolean flags.
A model whose depth has `legs` gives one entry per leg: `id` is `<model>/<leg>`, `leg` is the leg's name, and the flags follow the leg's own stages and the checks they decide; the CI job runs it with `--leg`. Any other model gives one entry whose `id` is the model's and whose `leg` is empty.

- `java`: the leg runs Quint exhaustive checks, including any selected family.
- `lean`: the model uses Lean.
- `fuzz`: the leg runs a Go fuzz target.
- `postgres`: a selected Go check needs PostgreSQL.
- `bun`: a selected family at this depth uses `bun` as its generator.

Without filters, `select` includes every model. Use `--all` for the same selection or repeat `--model ID` to select named models.
Repeat `--stage` or `--property` to filter as with `run`; `--stage` keeps each leg that runs a named stage.
Unknown names exit `2`. No matching models print `[]` and exit `0`.

#### Select by change

`select` and `run` both accept `--changed-since <rev>` to compare the named commit with `HEAD`, not with uncommitted changes.
The comparison also applies to named models.
Changes to the runner or shared tool pins select every model that matches the stage and property filters.
Changes under `.github/actions/install-elan` select Lean models. Changes under `.github/actions/install-model-tools` select Quint models.
Changes to `.bun-version` or under `.github/actions/setup-bun` select models with a family whose generator is pinned Bun.
Other changes select models whose model, code, fault, input or axioms script paths match.
A path that is a symlink, or passes through one, also matches at every repository path its resolution passes through: each link it follows and the path it ends at, since validation and the scratch copy follow the whole chain, so retargeting a link in the middle changes what they read.
So does each symlink inside the model's directory and inside each directory its code, inputs, fault patches or generator files name: the selection walks those directories as the scratch copy reads them, through linked directories inside the repository, leaving out `.git`, `.jj`, `__pycache__` and `.lake`, and stopping at a directory link that forms a cycle.
It walks them only for `--changed-since`.
For a family's `path` or generator argument with `{shard}`, the template matches a decimal shard number from `0` through `shards-1`, without a sign or leading zeroes.
The text on either side of the shard number must match the template.
For example, with 16 shards, `data/{shard}.json` matches `data/3.json` but not `data/16.json`.
Changes to the family's repository generator program or files named by arguments without `{shard}` also select its model.
Changes to a Go test's module pins, package, compiled repository-local dependencies or embedded files also select its model, including dependencies in local replacement modules. Manifest validation refuses a Go test whose workspace has a member (its module, the `tools` module or a module the root `go.work` uses) under a symbolic link (see [Scratch trees](#scratch-trees)), so `select` and `run` exit `2` before they select anything, naming the module and the link. The rule covers members only: a local replacement target may be reached through links.
A change to a local replacement's declared path, any symlink used to resolve it, or a directory that a `..` in link text goes up from also selects the model.
Changes to the PostgreSQL service settings select models with a PostgreSQL Go test.
Changes to root `go.work` or `go.work.sum` select all matching models.
A change to the `go.mod` or `go.sum` of a module in a Go test's workspace selects its model, because that module's requirements may be part of the test's build: the test's own module, each module the root `go.work` uses, and each module that a local replacement in the root `go.work` or in one of those modules' `go.mod` files names, at any version. Go decides which of those replacements apply, so a module Go never reads selects the model too: a selection too many, never one missed. A replacement target that is not a module, because its directory or its `go.mod` does not exist, is left out, and a change at or under the path found missing selects the model. Go reads no replacement in the `go.mod` of a module it reached through one, so a replacement there selects nothing, and its target is not copied. Another file of such a module selects the model only as a compiled dependency or an embedded file. A `go.mod` or `go.sum` that is a symlink is read at its target, so a change to the target or to any link on the way selects the model too, and manifest validation reads each `go.mod` there.
A fault's patch can make a Go test's workspace reach a module the unpatched workspace does not, such as a target its patched `go.mod` names or a member its patched `go.work` adds, or make Go build a module the unpatched workspace only copies, such as a target the root `go.work` stands over. Selection reads each fault's patched workspace by the walk the runner reads the fault's tree with. A change under a target that walk found missing, or to a path it read on the way, selects the fault's model. Where the patch changes, creates or deletes a `go.mod` or `go.work`, or changes a pin or a path the unpatched walk reads on the way, such as a link, a change under any module of the patched workspace selects the model; otherwise the patched walk reaches what the unpatched one does, and only a module the unpatched workspace does not reach selects it so.
If `go list` cannot find the packages, the runner selects the model and prints why.
No matches select no models.

### Scratch trees

Each checker runs in a temporary tree with repository-relative paths preserved.
Quint `typecheck`, `simulate` and `exhaustive` copy the model directory. Quint `test` also copies the selected `quint-test` inputs.
A family copies the model directory, the selected shard if present, and the generator program and arguments that name repository files.
Lean and Go checks, and faults that patch a `code` path, also copy the model's `code` paths.
The axioms check uses the build's tree and copies the declared script.
Lean fault trees copy the baseline build's `.lake` directory. Go-only faults reuse the baseline executable.
Go checks copy the module pins, package dependencies, embeds, test data and selected Go inputs, plus every module the root `go.work` uses and each repository-local module that a replacement in the root `go.work` or in a member's `go.mod` names, at any version. Go decides which of those replacements apply, so the tree may hold a module Go never reads, never lack one it reads. A replacement target that is not a module is not read as one and is not among those modules; its declared path is a manifest-validation input, which the tree carries, so a directory there that holds no `go.mod` is copied. Either way the tree holds what the checkout holds, and Go reports the target in the tree exactly when it reports it in the checkout. The copy takes each path where the kernel reads it and follows no link: it copies each link as a link, a link inside a copied directory too, and copies what the link leads to where the kernel reads that. So a file under a linked directory, such as test data under one, is placed there, and a test that reads a link as a link finds one.
Each Go tree, including a fault's tree, gets its own `go.work` at the highest `go` line of the root `go.work` and the members, after any fault patch. A replacement target's line raises nothing: Go needs the `go.work` at least each member's line and no higher for a target (a target at `go 1.26` builds under a `go 1.22` workspace), and a target may be one Go never reads. Its `use` lines are the members: each module the root `go.work` uses, in its order, then the Go test's module and the `tools` module if the repository has one, where the root `go.work` does not use them, each named relative to the tree's root. Go looks a replacement up member by member in that order, which decides which one applies or whether two conflict. Its `replace` lines are the root `go.work`'s own, but one: Go refuses a workspace module the `go.work` replaces at every version, so where the root `go.work` replaces such an added module that way with the module's own directory, the line is left out, since the member builds that directory anyway; with any other target the line stays and Go refuses the workspace. The tree holds each member's `go.mod` as the checkout does, so Go applies the members' replacements itself, by its own rules: the `go.work`'s over theirs, and a conflict between two members refused where Go refuses it.

A relative replacement in `go.work` or in a member's `go.mod` keeps its text. An absolute replacement changes only the checkout root prefix. For example, `/checkout/lib` and `/checkout/lib/` become `/scratch/lib` and `/scratch/lib/`. The walk uses the cleaned directory to copy and check the target, but Go compares the written paths when it decides whether replacements conflict (`replacementFrom` and `checkMultiplePathsUncached` in `cmd/go/internal/modload`). The runner refuses paths outside the repository or absolute paths it cannot relocate while preserving their spelling and destination. Go also records the written path in the test main's build information, so an absolute replacement requires that compile again in each tree. Local replacements, including different module identities and symlink aliases, resolve within the tree. The root `go.work.sum` is copied if present.
A fault's patch may name a module no input of the model names: its patched workspace is read while the copy is still open, and each module it reaches that the workspace before the patch did not is copied then, also when the tree holds part of it, such as a `go.mod` the patch changes. The copy replaces no file the patch wrote and restores no path the patch deletes or renames away, as `git apply --summary` names them.
The metadata reads are `go mod edit -json` and `go work edit -json`, under the caller's context, with `GOWORK=off` and `GOTOOLCHAIN=local` over the environment, so neither reads a workspace it was not given nor downloads a toolchain. They honour the `GOFLAGS` entries those two commands define, such as `-json`; `go` ignores the other entries, and an entry no `go` command defines fails the read. The rewrite of an absolute replacement is `go mod edit` under the same context and settings, with `GOFLAGS` cleared, because an entry such as `-json` would print the `go.mod` instead of writing it. A `-replace` without a version rewrites every line of its module, exact versions too, so the rewrite drops each line of a module it rewrites and writes each back by its exact key.
Replacement symlink chains keep each link's immediate target, so fault patches can retarget an intermediate link. Relative target text is preserved; absolute targets are re-rooted into the scratch tree. A link's text is followed one component at a time, as the kernel does: a path that goes on after a file, or that follows more than 40 links in one lookup, is refused by name. An absolute target that holds a `..` is refused by name too, because such a target is measured against the repository boundary as text. A fault may retarget only a relative link: validation refuses a fault patch that touches a symlink with an absolute target, the runner refuses such a fault before it copies the tree, and both name the link. A replacement target may be reached through links, but a member of a Go test's workspace may not: manifest validation, and the runner where it runs without validation, refuse a Go test whose module, the `tools` module or a module the root `go.work` uses has a path, as the manifest or the `go.work` names it, that passes through a symbolic link, and name the module and the link. Go joins a member's relative replacement paths to that path, while the scratch tree names the member where the link leads, so the two could build different modules.
Go trees also carry the model manifest, every model's manifest-validation inputs, model command sources, installer and tool pins, so nested commands can load the complete manifest before selecting a model.
The runner refuses to copy a symlink that leaves the repository or a non-regular file. A Go tree follows each link as the kernel does, by the rules above. Any other tree copies what a link leads to through `os.Root`, so it also refuses a directory cycle, a link with an absolute target and a chain past eight links.
If the runner refuses a copy, the check gives `NORESULT`.
The runner removes its scratch trees after the checks.

### Tools

`tools` uses [the pinned installer](../../.github/actions/install-model-tools/install.sh) to install Quint and its Rust evaluator.
`run` installs these tools only if it selects a Quint model.
The installer needs Linux (x86_64 or aarch64) with GNU coreutils, bash 4.2 or later, curl, tar, and Python 3 with PyYAML.
It refuses with one line that names the missing prerequisites.
Set `MODELS_TOOLS_DIR` to choose an install directory.
A relative `MODELS_TOOLS_DIR` is relative to the repository root.
If it is unset or empty, `tools` uses `legion-models-tools` in the system temporary directory (`$TMPDIR` when set).
`tools` creates the directory with mode `0700` and refuses a symlink, a directory you do not own, or a directory group or others can write to.
The command prints four `NAME=value` lines: `QUINT`, `QUINT_VERSION`, `QUINT_HOME` and `QUINT_EVALUATOR_VERSION`.
Export those settings and add the directory that contains `QUINT` to `PATH`:

```bash
tool_settings=$(go -C tools run ./models/cmd/models tools) && {
  while IFS= read -r setting; do
    export "$setting"
  done <<< "$tool_settings"
  export PATH="${QUINT%/*}:$PATH"
}
```

`tools --java` also installs the pinned Java runtime and Apalache, and prints `JAVA_HOME` and `APALACHE_VERSION`.
The `exhaustive` stage runs TLC only with `MODELS_JAVA=1`, with `$JAVA_HOME/bin` first on `PATH`.
A family that the stage or property filters exclude does not cause `run` to install Java.
The stage transpiles each entry it checks to TLA+ once, with `quint compile --target=tlaplus --invariant true`, and runs TLC itself on that module for each check: the combined hold run, each property and each rerun.
One Apalache server serves every transpile of a `run`: the run starts `apalache-mc server` from the pinned Apalache on a free local port it picks, never Apalache's default `8822`, when the first transpile needs it, gives each transpile that port with `--server-endpoint`, and stops the server when the run ends, also on an interrupt or a limit.
The wait for the server's start counts in the bound of the transpile that waits for it (see [TLC time bounds](#tlc-time-bounds)).
Standard error says when the server accepts connections and, when it stops, how many transpiles it served and its CPU time, or that its CPU is unknown where the wait for it failed; the server's CPU is in no check's `cpu`, as it was in none when Quint started a server for each transpile.
A port another process holds, a server that exits before it accepts a connection, and a transpile that fails while its server exits or stops accepting connections give `NORESULT` naming the server, not a verdict on the model; the next transpile starts another server and standard error names the one that exited.
Each TLC run reads a wrapper module that extends the transpiled one and defines the one operator that `quint verify --backend=tlc` would generate for that check (`q_inv`, `q_temporalProps` or `q_noObservation0`), and a config that names it, so TLC prints what it prints under `quint verify`.
A wrapper is named `<n>_run`, for the entry's nth run. A Quint module name cannot begin with a digit, so a wrapper never replaces the transpiled module.
An entry is a scratch tree, a main file and a module, so the temporal module and each fault's patched tree get a transpile of their own.
A failed transpile gives `NORESULT` for each check of that entry, naming the module, and is not retried for the next check.
Without `MODELS_JAVA=1`, each check that still needs TLC reports `NOTRUN`.
Use that option only in CI or a build Job, not in a development pod.

The `modelreplay/fixturelock` test needs the pinned Quint on `PATH` and the exported `QUINT_HOME`.
It fails if Quint or its pinned evaluator is missing.
Run it from the repository root:

```sh
go -C packages/envoy test -count=1 -v ./modelreplay/fixturelock
```

### Build Jobs

Run the exhaustive stage in CI or in an approved Kubernetes build namespace.
For models with input families at `deep`, dispatch `ci.yaml` with `formal-models-deep` to run the CI deep leg with `MODELS_JAVA=1`.
The `job` command refuses those models at `deep`.
For other exhaustive runs, `job` prints a Job manifest without contacting Kubernetes.
Use the digest-pinned Debian image shown by `job --help` or in the `NOTRUN` line:

```sh
go -C tools run ./models/cmd/models job fixture --depth deep --stage exhaustive \
  --image 'docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e' \
  | kubectl -n '<the build namespace>' create -f -
```

Replace `<the build namespace>` with your build namespace before submitting the Job.
The Job installs `python3 python3-yaml git curl ca-certificates patch jq` from signed distribution packages.
It fetches the specified commit, installs the Go version named in that commit's `tools/go.mod` after checking the archive against Go's published SHA-256, and builds the command.
It runs `--stage exhaustive --jobs 1` with `MODELS_JAVA=1`.
`--commit SHA` requires a full commit SHA and defaults to `git rev-parse HEAD`.
The Job provides no credentials and does not mount a service-account token.

The Job deadline is 1,800 seconds for setup plus the sum of the TLC time bounds for the exhaustive stage alone.
It rounds the sum up to a whole second and counts each run by kind without relying on simulation.
The Job does not pass `--enforce-limit`. The runner reports the time against any limit for the selected depth.

Use `--node-selector KEY=VALUE` to select nodes and `--runtime-class NAME` to choose the pod runtime.
Use `--label KEY=VALUE` to add a label to the pod template. You can repeat `--node-selector` and `--label`.
If your build namespace requires a build class, pass `--node-selector 'cloud.google.com/compute-class=<a build class>'` with the class your namespace admits.

## Add a model

1. Use the [fixture](fixture/) as an example and put the new model in the directory that matches its scope.
2. Give the new model a README that says what it covers and what it leaves out.
3. Add the protocol, owner, properties, fault patches and bounds to the manifest.
4. Run `go -C tools run ./models/cmd/models validate`.
5. Inspect the entry with `go -C tools run ./models/cmd/models list`.
6. Regenerate the CI read list with `go -C tools run ./models/cmd/models reads > tests/models/reads.txt`.

The tools module's tests validate the manifest and compare the generated list with the committed file.
The text-checks job runs these tests when a change touches `tests/models/` or a listed input.
A missing path uses its nearest existing parent directory so the job still runs for a deletion or rename.

Keep only the state that the properties read.
Keep each Quint `step` disjunction small. Use a few top-level branches with a nondeterministic choice inside each branch.
With a wide disjunction, Quint can spend most of a five-minute fast check parsing and checking types.

For a Quint model with a Go comparison, use [`modelreplay.Quint`](../../packages/envoy/modelreplay/quint.go) to generate traces with a fixed seed and explicit bounds.
Use `modelreplay.Replay` to apply each recorded action in Go and compare the result with the model state.
Traces contain only the actions that the model took, so test refused actions separately if Go could allow more actions than the model.
The [lock test](../../packages/envoy/modelreplay/fixturelock/lock_test.go) shows both comparisons.
Declare the repository files the test reads with `//ci:reads` comments after the package clause.
Name the Go check in `go_tests` and refer to it from a `hold` property's `go_test` field.
