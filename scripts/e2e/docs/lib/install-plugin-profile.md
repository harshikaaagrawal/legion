# lib/install-plugin-profile.sh

Installs one of this checkout's two plugins, `@sjawhar/pi-envoy` or `@sjawhar/pi-legion`, into a named OMP profile, packed the way the release packs it, so a stage proof runs the branch-built plugins and the user's own profiles are never touched.
A Legion pane needs both — the daemon's boot gate refuses `pi-legion` without `pi-envoy` — so every stage calls it twice, with a `--dest` of its own each time.

```sh
bun install --frozen-lockfile     # once, at the workspace root: it writes each package's node_modules and the root's node_modules/.bun store they link into
. scripts/e2e/lib/omp-home.sh && make_omp_home "$work/omp-home"
envoy_manifest=$(scripts/e2e/lib/install-plugin-profile.sh --package pi-envoy --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/pi-envoy")
manifest=$(scripts/e2e/lib/install-plugin-profile.sh --package pi-legion --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/pi-legion")
# → $work/omp-home/.omp/profiles/legion-e2e-<pid>/plugins/node_modules/@sjawhar/pi-envoy/package.json
# → $work/omp-home/.omp/profiles/legion-e2e-<pid>/plugins/node_modules/@sjawhar/pi-legion/package.json
```

Each item below names a flag, then what it means.

- `--package <pi-envoy|pi-legion>`

  the plugin to install, by its directory under `packages/`; any other value is refused, since the other workspace packages are not plugins.
  The listing below is checked by that package's npm name.

- `--profile <name>`

  the OMP profile to install into (`OMP_PROFILE=<name>`).
  Refused when OMP would read it as its default profile — empty, all whitespace, or `default` — since that is the profile every plain `omp` uses.
  Any other name goes to OMP as given, and OMP refuses one it cannot use.

- `--home <dir>`

  the `HOME` Oh My Pi runs under for the profile, which is then `<dir>/.omp/profiles/<name>`: the run's own home from [`make_omp_home`](./omp-home.md#libomp-homesh).
  Refused when it is the caller's own `HOME`, when `HOME` is unset or empty (it could not be compared), and when `<dir>/.omp` does not exist.

- `--dest <dir>`

  where the tarball is unpacked.
  `omp plugin install` links this directory into the profile rather than copying it, so it **is** the installed plugin and must outlive the run.
  Refused inside the checkout (jj would snapshot it, symlinks resolved first) and when it exists and is not an empty directory (an unpack over an earlier build would keep that build's stale files).

- `--omp <mise tool spec>`

  optional: the Oh My Pi build steps 2 and 3 run (`github:cybermonklabs/oh-my-pi@<version>`), `.omp-pin`'s by default.
  Refused when empty.

- `--omp-path <binary>`

  optional: the Oh My Pi binary steps 2 and 3 run in place of a build, an absolute path to an executable file, run by its real path with no `mise` call at all, as the daemon runs `LEGION_OMP_PATH` (`ResolveInvocation`, `packages/daemon/internal/omplaunch`).
  [`claude-backend-tmux.sh`](../claude-backend-tmux.md#claude-backend-tmuxsh) passes `LEGION_OMP_PATH` here where it is set, as a Legion issue pod sets it to its own Oh My Pi: mise has no build of the pin there, and an install would download one for these two steps alone.
  Refused when empty, beside `--omp`, when it is not an absolute path, and when it is not an executable file.

The first four flags are required; each refusal names its flag and exits 2.
Stdout is exactly one line, the installed manifest's path as `HOME=<home> OMP_PROFILE=<name> omp plugin list --json` reports the plugin;
for `pi-legion` that is the manifest the daemon's contract gate reads under the same profile (`pluginManifestPath`, `packages/daemon/internal/daemon/bootgate.go`).
Every step's own output goes to stderr.

The plugin is packed by [`lib/pack-plugin.sh`](./pack-plugin.md#libpack-pluginsh), the release's pack steps run in a staged copy of the checkout, into the run's `mktemp -d` directory (never beside `package.json`, so an interrupted run strands no `.tgz` in the checkout).
Then:

1. unpack the tarball into `<dir>` (`worker.Dockerfile`'s `mkdir -p /out/<package>` and `tar xzf ./*.tgz -C /out/<package> --strip-components=1`);

2. `OMP_PROFILE=<name> omp plugin install <dir>` (`worker.Dockerfile`'s `omp plugin install /opt/legion/<package>`);

3. `OMP_PROFILE=<name> omp plugin list --json` must show the package, by its npm name, at the tarball's version, enabled, and resolving to `<dir>`.

Steps 2 and 3 run the binary `--omp-path` names, else the Oh My Pi `--omp` names, else the one the daemon pins (`.omp-pin`), under `HOME=<home>`, from `<dir>`, as the daemon runs it:
the binary by its real path, or the build's own `bin/omp` by its absolute path (`mise where <pin>`) under `mise x <pin> --`, never an `omp` looked up on the caller's `PATH`.
An operator's wrapper there (the devbox's `~/.dotfiles/shims/omp`) reads its own files from `HOME`, which is the run's, and its own setup could rewrite the profile.

Each step cites its source by what it runs, never by line number: the lines move with every edit above them.

The script creates the profile and `<dir>` and removes neither;
the caller does, with its work directory, which holds both (the profile holds `plugins/` — the link and `omp-plugins.lock.json` — and OMP's `logs/`).

## The natives download

OMP's native module (`pi_natives.linux-x64-modern.node` or `…-baseline.node`, the one the CPU selects, 125 MiB at the pin;
builds before 18.11.0 wrote every variant they embed, about twice that) lives in `$HOME/.omp/natives/<omp version>-<digest prefix>/` (the version and the first 12 hexadecimal digits of the embedded addons' digest), and every profile under that `HOME` shares it; a profile has no natives of its own.
`getNativesDir` (`@oh-my-pi/pi-natives/native/natives-dir.js`) takes the first of `PI_NATIVES_DIR`, `$OMP_DOWNLOAD_ROOT/natives`, `$XDG_CACHE_HOME/omp/natives` when `$XDG_CACHE_HOME/omp` exists, and `natives/` under `OMP_CONFIG_ROOT`, else under `$HOME/$PI_CONFIG_DIR` (`$HOME/.omp` when it is unset); the pinned build reads all of them, and none of `PI_NATIVES_DIR`, `OMP_DOWNLOAD_ROOT` and `OMP_CONFIG_ROOT` is set by any Legion process.
OMP writes it on its first run under a `HOME` that has not run this OMP version, and in this script that run is `omp plugin install`.
The run's own home links `.omp/natives` to the operator's ([`lib/omp-home.sh`](./omp-home.md#libomp-homesh)), so a fresh CI runner, a container, or a newly bumped OMP pin pays that once, into the operator's cache;
on a box where the pinned OMP has already run, a fresh profile pays nothing.
Measured on the devbox with OMP 18.2.2: build, pack, install and verify took 2 s into a new profile, the profile got no `natives/` directory, and `~/.omp/natives/18.2.2/` was untouched.
