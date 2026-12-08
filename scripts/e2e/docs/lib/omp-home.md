# lib/omp-home.sh

The run's own `HOME` for Oh My Pi, so a stage proof's isolated profile lives in its work directory and the operator's `~/.omp/profiles` is never written or deleted.
`claude-backend-tmux.sh`, the operator walkthrough's `record-casts.sh` and pi-legion's skill-scenario rig source it, and so do the two model-route libraries ([`lib/install-model-gateway.sh`](./install-model-gateway.md#libinstall-model-gatewaysh) and [`lib/install-key-file-model-route.sh`](./install-key-file-model-route.md#libinstall-key-file-model-routesh)) for `omp_setup_wizard_off`.

```bash
. "$root/scripts/e2e/lib/omp-home.sh"     # sourced, never run
make_omp_home "$work/omp-home"
omp_setup_wizard_off "$work/omp-home/.omp/profiles/$profile/agent/config.yml"
```

Oh My Pi places a profile under its config root: `os.homedir()/.omp/profiles/<name>` (`getProfileConfigRoot`, `@oh-my-pi/pi-utils` `dirs.ts`), or `profiles/<name>` under the directory `OMP_CONFIG_ROOT` names, which the pinned build reads and which the driver's own shell is taken not to set.
`XDG_DATA_HOME` moves only a named profile's data, and only once `$XDG_DATA_HOME/omp/profiles/<name>` exists, so the profile's `agent/models.yml` and `config.yml` would stay in the operator's home;
`PI_CONFIG_DIR` and `OMP_CONFIG_ROOT` reach no pane, since neither daemon's pane allow-list carries them.
So the driver runs every Oh My Pi process of the run under `HOME=<dir>`:
the daemon, and through the pane allow-list every pane, the controller, and each `omp` the libs run (`--home`).

`make_omp_home DIR` creates `DIR/.omp` and links `DIR/.omp/natives` to the operator's native module cache ([The natives download](./install-plugin-profile.md#the-natives-download)), so the run downloads nothing and removing `DIR` removes the link, never the cache.
`omp_natives_dir` prints that cache's path: `$XDG_CACHE_HOME/omp/natives` when `XDG_CACHE_HOME` is set and `$XDG_CACHE_HOME/omp` exists, else `$HOME/.omp/natives`.
`make_omp_home` and the four scripts that link a home of their own (`clean-session-stop-tmux.sh`, `dispatch-session-settings.sh`, `envoy-session-delivery.sh` and `envoy-session-states.sh`) all link to what it prints, and `lib/omp-home.test.ts` holds its rows.
A second call on the same `DIR` replaces the link rather than writing one inside the cache through it (`ln -sfT`), and a real directory at `DIR/.omp/natives` fails the call.
It first exports `MISE_DATA_DIR` and `XDG_CONFIG_HOME` as the operator's own, the paths each already resolves to, so what the daemon itself runs under `DIR` finds what it did under the operator's `HOME`:
`mise` the same pinned Oh My Pi, `secrets` its secretsd config (the daemon resolves `provider_keys` with it), gh and jj their config.
Panes are unaffected, since the daemon moves their four XDG base directories under `<state_dir>/home` (LEGION-206 P1).

jj reads a leading `~/` in a config value against `HOME`, which is `DIR` once the daemon runs.
An operator's `signing.key = "~/.ssh/<key>.pub"` would then name a key inside `DIR`, where there is none.
With `signing.behavior = "own"`, the first commit of every workspace clone the daemon makes is authored by the operator, so it fails to sign, and no pane ever starts:
the daemon log shows each provision failing with `Couldn't load public key <dir>/.ssh/...`, and the run fails `panes-pinned-to-the-rig-before-any-agent-turn` waiting for the architect to register.
So `make_omp_home` pins every `~/` value of the operator's jj config, in `DIR/.jjconfig-operator-paths.toml`, to the path it names under the operator's `HOME`.
It exports `JJ_CONFIG` as the operator's own config files (`jj config path --user`, which names jj's default files when `JJ_CONFIG` is unset), with that overlay last, so the daemon's jj signs as the operator's does.
A second call leaves its own overlay out when it reads the operator's config.
A `~/` value it cannot pin, inside an array or a table or under a quoted key, fails the call, naming the key.
Panes commit as their App's identity (`JJ_USER` and `JJ_EMAIL`), which `"own"` never signs.

A proof's panes and controller therefore see none of the operator's `~/.gitconfig`, `~/.claude`, `~/.codex` or `~/.aws`, which is what a Sandbox pod sees.
The gateway key command alone runs under the operator's `HOME` ([`lib/install-model-gateway.sh`](./install-model-gateway.md#libinstall-model-gatewaysh)).

`omp_setup_wizard_off FILE` appends `startup.setupWizard: false` to `FILE`, the `agent/config.yml` of a profile the run writes.
Both model-route libraries call it.
An interactive Oh My Pi in a terminal, such as the one `legion controller start` runs in a tmux pane, opens its first-run setup wizard (`Setup step 1 of 5`, `Sign in to your providers`) while the profile's `setupVersion` is below the build's `CURRENT_SETUP_VERSION`, and on a fresh profile the wizard blocks the session's first command and normal editor interaction (`runInteractiveMode` in `packages/coding-agent/src/main.ts` and `selectSetupScenes` in `packages/tui/src/setup/wizard.ts`, at the pin).
`startup.setupWizard: false` shuts the wizard whatever setup version the build counts to; an Oh My Pi in `--mode rpc`, as every daemon pane runs, never opens it.
A named profile's own settings file is its `agent/config.yml`, and it inherits no other `config.yml` of the home (`getProfileConfigRoot`, `@oh-my-pi/pi-utils` `dirs.ts`).
Only the working directory's project settings and `PI_CONFIG_FILES` overlays merge over it, so each profile the run writes carries the line itself.
`lib/omp-home.test.ts` reads back, as one YAML document, what `omp_setup_wizard_off` writes, and each model-route library's own test reads `startup.setupWizard` from the `config.yml` it writes.
