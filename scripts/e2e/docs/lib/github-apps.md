# lib/github-apps.sh

Legion's two role Apps as a live proof takes them, sourced by `lib/workflow.sh` (so by every stage proof that sources it).
Each App is an id and one credential, which operator inputs give:
the implement App's credential is the name of a secrets broker profile of that App's github-app secret, and the review App's is a command that prints that App's private key.

Each item below names an input, then what it names.

- `LEGION_E2E_IMPLEMENT_APP_ID`, `LEGION_E2E_REVIEW_APP_ID`

  the App's numeric id

- `LEGION_E2E_IMPLEMENT_APP_SECRET`

  the profile of the implement App's github-app secret that `agent-secrets` releases that App's installation tokens from, as `{"installations":{"<login>":{"installation_id":…,"token":"ghs_…","expires_at":…}}}`;
  the broker's profiles file declares it and its read profile, the same name with `_READ` after it, each with `"value": "installations"` (`docs/deployment.md` gives the two)

- `LEGION_E2E_REVIEW_APP_KEY_COMMAND`

  shell text that prints the review App's PEM private key on stdout, which the run runs once, on the driver, in the operator's own environment, and the daemon never runs.
  It may therefore read the operator's `HOME`, their own gcloud or kubectl configuration and any variable of their shell:
  it is their command, run where they ran the script.
  What it prints goes to the run's own `review/key.pem`, mode 0600 in a directory of mode 0700, and the review App's `private_key_command` is `cat -- '<that file>'`, the shape a Legion reviewer pod is configured with (`deploy/kubernetes/daemon/legion.yaml.example`, `private_key_command: cat ./review-app.pem`).

  The key route requires this input and gives it no default.
  This repository is public (`AGENTS.md`), so it names no store that holds the key.
  [`claude-backend-tmux.sh`](../claude-backend-tmux.md#claude-backend-tmuxsh) alone reads its absence as a choice: that of its proxy route, on which no review App runs and the review role acts as the implement App (`write_github_apps --proxy`, below).

  `require_app_inputs review` refuses a value that is unset, empty or whitespace alone.
  A key command is arbitrary shell text — a `cat` of a file, an `awk` between two markers, a deployment's own secret-store client — so no shape every legitimate command has exists and no positive test can stand.
  The guard is therefore the refusal of the common pastes of the key where its command goes, and it takes every other value:
  it refuses a value that is a PEM, one that is base64 of a PEM, and one with three or more lines that are 40 or more base64 characters alone.
  Each test reads its text with the whitespace, the surrounding quotes and a leading byte-order mark taken out, and the line test one leading `>` as well, so an indented paste, a quoted one, one a mail client quoted line by line, one behind a mark an editor left and a key wrapped at the 76 columns `base64` prints by default are the same value here.
  The `>` earns its own strip: a key quoted with `> ` before each line holds no line that is base64 alone, so it passed, and `sh` then read each of its lines as a redirection and created an empty file named after that line in the working directory — key text on disk under names no relay can mask, which jj snapshots when a proof runs from the repository root.
  One `>` is taken off, not every one, so a paste quoted twice (`>> ` before each line) is still taken and still writes its lines to disk that way.
  Each refusal is its own message, which names the input and prints no part of the value.
  A command that names a PEM marker is still a command, `awk '/-----BEGIN/,/-----END/' <file>` among them, and so is one carrying a long base64 word.
  The PEM test is a prefix test — it refuses a value whose text, read that way, begins `-----BEGIN`, and that one begins `awk` — and the two base64 tests ask for base64 characters and nothing else: 200 or more of them as the whole value, or three lines of 40 or more apiece, which is a key's shape and no realistic command's, since a PEM body line is 64 such characters and a `base64` line 76.
  A paste none of the three catches is run: `sh` echoes back the lines of it that it cannot run, and the key relay below masks a PEM's armour and the body lines of a key at its usual width, but not every shape a key can arrive in.

The three other inputs default to this deployment's own Apps, `legion-implementer` (App ID 5341240, secret `LEGION_IMPLEMENT_APP`, agent tier: no person's grant) and `legion-reviewer` (App ID 5341243), which the lib holds in one place (`default_implement_app_id`, `default_implement_app_secret`, `default_review_app_id`), so a run here sets the key command alone.
The review App has no default credential, since the only credential it takes is a key.
The input that named a broker secret for that App is retired, and a run that still exports it is refused by name when the review role is read, with the key command to set in its place.
A deployment with its own Apps gives the two ids, stores the implement App's credential as a broker github-app secret, declares its two profiles and names the first, and writes a key command for the review App.
A deployment whose broker serves no profile under the default's name for the implement App must set `LEGION_E2E_IMPLEMENT_APP_SECRET`:
the broker otherwise serves nothing under the name the default gave, and the check fails naming that role and the input to set.

Two key commands an operator might give, as examples and not as values any script here holds:

- from the deployment's own secret store, whose names this repository keeps out, so they stand in angle brackets:
  `gcloud secrets versions access latest --secret=<secret> --project=<project>`

- from a Secret of the cluster's `legion` namespace, whose name and key this repository neither creates nor names anywhere, so they stand in angle brackets too:
  `kubectl -n legion get secret <secret> -o jsonpath='{.data.<key>}' | base64 -d`

Either prints the PEM on stdout, which is all the run reads of it.
The run runs that command once, in `prerequisites`, before it writes anything;
the key file it writes then lasts the whole run, because the daemon runs the `cat` of it at every load of a configuration whose App credentials it resolves, which is every daemon start and not `legion config check` or `legion state --config` (`internal/config`, `Load` and `LoadForValidation`).
The operator's own command is run neither then nor by the check, so a command that works once in their shell is enough, and no environment of theirs stands between what `check_github_apps` proves and what the daemon loads.

`require_app_inputs ROLE...` reads each role's inputs, taking the default for an id or the implement secret that is unset, and fails naming the input that is set but malformed:
an id that is not a number of at most 12 digits, or a secret name that is not letters, digits and underscores of at most 64 (so it is safe in a shell command and as a variable name, and a pasted token is refused by its length).
A refusal never prints the value.
For the review role it applies the key command's own refusals above, and refuses a run that still exports the retired `LEGION_E2E_REVIEW_APP_SECRET`, naming the key command to set in its place.
With both roles read it also refuses one id for both Apps.
The proxy route's caller reads the implement role alone, since both roles act as that App there, and every other caller's read is unchanged by that route.
`app_token_command NAME` prints the token command for the profile `NAME`, `P=NAME${LEGION_GITHUB_READ_ONLY:+_READ}; agent-secrets "$P" --ttl 12h --reason=legion-live-proof-github-app-token ${LEGION_GITHUB_OWNER:+--target "$LEGION_GITHUB_OWNER"} -- printenv "$P"`, whose `${…}` expansions the daemon's `sh` expands:
the daemon sets `LEGION_GITHUB_OWNER` to the owner it needs a token for (empty for every installation), which `--target` narrows the profile to, and `LEGION_GITHUB_READ_ONLY` to `1` for a read-only token, which asks for the read profile `NAME_READ` and holds what that profile names, cut to what the installation holds, and it asks for no narrowing by repository, so a release reaches every repository the owner's installation holds.
The `--ttl 12h` is the deployment example's (`docs/deployment.md`): a deployment may hold a role's github-app secret at human tier, a request of one naming no lifetime gets 15 minutes, and the daemon renews a lease about 40 minutes after it mints one, so without the flag every renewal of such a run would wait for a person again, where with it the approver reads the twelve hours on the card and decides them for one profile and target.
The broker reuses a live grant only for the same profile and target, so a human-tier profile on such a command needs one decision per profile and owner, up to 2N+1 every twelve hours for N owners, and while one waits, the request for another owner is refused `REQUEST_PENDING`, which the daemon retries as it retries exit 75.
It depends on nothing but `NAME`.
`write_github_apps [--key-dir DIR | --proxy OWNER/REPO] ROLE...` writes `$work/github-apps.yaml`, the `github_apps` block a run's `legion.yaml` includes as it is:
each role gets an `app_id` and exactly one credential field, which is what the daemon admits (`packages/daemon/internal/config/stage3.go`, `readGitHubApp`).
Without `--proxy`, the implement App uses `app_token_command` and the review App uses a `private_key_command` that reads the run's own key file, `cat -- 'DIR/review/key.pem'`, in any POSIX `sh` (busybox's included).
The daemon never runs the operator's own key command.
A call that writes the review role must take the proxy route, which has no key file, or give its key directory with `--key-dir`.
A call naming both routes is refused before it writes anything.
`--key-dir DIR` resolves the key here:
this call runs `LEGION_E2E_REVIEW_APP_KEY_COMMAND` once, on the driver, in the caller's own environment, into `DIR/review/key.pem` (0600, in a directory of mode 0700, through `app_token_mint_key`), before a line of the block is written, so a key command that fails leaves no block behind either, and the implement App's `token_command` still runs `agent-secrets`.
`DIR` must be a path the caller's cleanup removes unconditionally, on every exit, since the App's private key is in it:
not the evidence directory, and not a workspace a failing run keeps for debugging — the rule [`lib/install-key-file-model-route.sh`](./install-key-file-model-route.md#libinstall-key-file-model-routesh)'s own `--key-dir` states for the model key, and the reason is the same.
`--proxy OWNER/REPO` is the proxy route, for a run whose secrets broker serves no review App, as a Legion issue pod's serves none, which [`claude-backend-tmux.sh`](../claude-backend-tmux.md#claude-backend-tmuxsh) takes where no review App key command is given:
every role acts as the implement App, whose inputs alone the last `require_app_inputs` must have read, and with both roles written the block sets `one_app_for_both_roles: true`, the daemon's setting that takes one App for both roles and refuses two ids under it (`stage3.go`, `readGitHubApps`).
Each role's `token_command` is `app_proxy_token_command`'s: for the account `OWNER`, which `LEGION_GITHUB_OWNER` names in any case or leaves empty for every installation, it runs a nested `agent-secrets GITHUB_WRITE --target OWNER/REPO --ttl 1h` run, or `GITHUB_READ` under `LEGION_GITHUB_READ_ONLY`, and prints `{"installations":{"OWNER":{"installation_id":1,"token":<that run's placeholder>,"expires_at":<now + 50 minutes>}}}`, and for any other account `{"installations":{}}`, asking the broker nothing.
The daemon checks no form of a release's token, and in token mode an installation id only counts rate use and finds a stale lease, so the fixed id serves;
the daemon renews a lease once fewer than 20 minutes remain on it, 30 minutes in, while the nested grant still holds.
`jq` prints the release from its own environment, so the placeholder is in no argv, and a run that set none fails naming the profile.
A placeholder works only through the airlock proxy of a run that holds it, its own or one it is nested in, so the caller's daemon runs inside an `agent-secrets GITHUB_WRITE --target OWNER/REPO` run, and `check_github_apps` runs its proof inside one of its own (below).
`OWNER` must be a GitHub login and `REPO` a repository's name, since the command carries both in its shell text, and the call sets `github_apps_proxy` to `OWNER/REPO`.
It refuses, writing nothing, a role the last `require_app_inputs` did not read, and the block it writes names commands, never a token and never a key.

On the key route, [`claude-backend-tmux.sh`](../claude-backend-tmux.md#claude-backend-tmuxsh) writes `$work/app-key/review/key.pem` with mode 0600 in a directory of mode 0700, and `$work` is a `mktemp -d` under `$TMPDIR` when set, or `/tmp` otherwise.
Owner-only there is the operator's own uid, so every process of that uid can read the key, the proof's agent panes included:
a pane runs as the operator, and an agent's own bash can `cat` that file.
The proof's `EXIT` trap removes the key directory first and unconditionally, before anything slower in the teardown can hang, and `app_key_left`, which the trap calls at its end, is what holds it to that:
the lib's own check that the directory the removal was to take is gone, failing the run when it is still there — `FAIL cleanup: the review App's private key remains in <dir>` on stderr.
A private key never expires, so a run that leaves one behind leaves a usable credential on the driver whatever else its teardown did, and fails itself for it.
A run killed outright — `SIGKILL`, a crashed host — runs no trap at all, so the key stays where it was written until a person removes it:
nothing later in that run removes it, that check never runs, and no run after it removes it either, since [`lib/leftovers.sh`](./leftovers.md#libleftoverssh) refuses an earlier driver's leftovers by naming what is still running and removes no directory.
An operator whose run died that way removes that run's `$work` themselves, the path the run prints when it keeps one.
The model key command under `$work/model-gateway-key` has had that same lifetime and that same reach all along ([`lib/install-key-file-model-route.sh`](./install-key-file-model-route.md#libinstall-key-file-model-routesh)):
it bakes in `--key-file`'s resolved path, so anyone who can run it reads that key, it sits in the same `$work` under the same uid, and the trap of each proof that installs that route removes it first and unconditionally, just above the key directory.
This is the same exposure an operator already takes for the model key, written here for the App key too.

The key passes from its command's `sh` child to a temporary file of the same directory, and `mv` renames it over the file, so a reader sees the whole old file or the whole new one;
a mint that fails or prints nothing leaves no temporary file, keeps the last good file, and fails the run naming the App by its role and id, the file the key was to be written to and what went wrong — never a byte of the key.
A `DIR` holding anything but letters, digits and `_ . / -` is refused by `write_github_apps --key-dir`, since the credential command carries it in its shell text.

`app_token_redact_key` relays the stderr of the key command `app_token_mint_key` runs, whole lines only and at most `app_token_release_limit` bytes.
A value that was a key itself rather than a command reaches `sh`, and `sh` echoes back the lines it cannot run.
It masks GitHub token forms, a PEM armour marker, `-----BEGIN…` or `-----END…`, whole or cut to its first word by the shell that echoed the line, and a run of base64 characters too long for an ordinary message to carry: 20 or more of them where the run holds an upper-case letter or a digit, as the base64 of a key does, and 40 or more otherwise, which leaves a lower-case path in a message as it is.
What is masked is settled by the text of a line and not by the shape of the value that produced it, and everything else of the line is passed on, so a command that failed still tells the operator what went wrong in its own words — a secret store's refusal, a missing file — which is all they have, since this script names no store of theirs.
A path or an identifier in a command's own error message can come back partly masked — `gcloud`'s `projects/1234/secrets/<name>` loses everything up to the name's first `-`, so `projects/1234/secrets/legion-review-key` reads `[redacted key]-review-key`, since `/` is a base64 character and the run holds a digit.
That is the relay doing its work on a run it cannot tell from a key's, not a value the run corrupted: the command received what the operator wrote, and the masking is of the message alone.

What the key relay does not mask is a run shorter than those bounds, and a key can end in one.
A PEM's last body line is `4*ceil((DER length mod 48)/3)` characters, so a key whose DER length leaves 12 bytes or fewer in its last group ends in a line of 16 characters or fewer, which this relay passes.
Measured, the RSA-2048 keys GitHub issues end in 24 characters (PKCS#8) to 56 (PKCS#1), RSA-3072 the same, RSA-4096 32 and 60, an EC P-256 key 36 (SEC1) or 56 (PKCS#8), and RSA-1024 PKCS#8 keys ended in 12 and in 16;
a key of its own carries a DER length of its own, which moves each of these a few characters.
A key re-wrapped below 20 columns, or broken up every 16 characters, passes line by line for the same reason.
A fragment that short rebuilds no key, and the bound stays at 20 rather than dropping lower, where the mask would take the ordinary words of a message instead.
So what a paste the guard misses costs the run is a masked line apiece for the lines a key is wrapped at — a PEM body line is 64 base64 characters and a `base64` line 76 — and, where that key ends in a line of 16 characters or fewer, that last line in the run's kept transcript.

When a line of the key command's stderr reaches the operator is decided by the stages between the command and the run's: where every stage is prompt — the probes below took their flags, or the awk refused one and reads a line at a time anyway — each line reaches the run's stderr as it is written, so a key command's first line reaches the operator while that command is still running, and otherwise it waits until the stage holding it fills its own buffer or the command exits.
`app_token_mint_command` builds the pipeline out of the `head -c` that cuts the stream at one byte past the limit, a NUL replacement, `app_token_stderr_bound` and `app_token_redact_key`, and each of those stages can hold a line it has already read until its own buffer fills or its writer closes:
`head` and `tr` write their stdout through stdio, which is fully buffered on a pipe, so each holds the first line until its buffer has filled or its input has ended, unless it is run under `stdbuf -o0`;
the bound and `app_token_redact_key` are awk, and mawk, which is awk on a Debian devbox and in this pod, reads a pipe a block at a time unless it is given `-W interactive`, the flag that has it read a line at a time and write each line out as it goes, where gawk and busybox awk read a line at a time already.
The buffers are in series, so one stage left buffered holds the line by itself, and each flag is taken by a probe of its own, `app_token_flag_taken`, which runs that flag exactly as the pipeline runs it, once where the lib is sourced, and takes it only when that run exits 0 and writes nothing at all to stderr — a warning is an answer that must be refused, since it would be a line of the relay's own in the channel it exists to keep readable.
Where a tool refuses its flag — an `awk` that answers `-W interactive` with a warning, as gawk and busybox awk do, or a host with no `stdbuf` for the probe to run — that tool is run bare and nothing says so: such an awk reads a line at a time anyway, and a `head` or `tr` left buffered holds a line until the stage holding it fills its own buffer or the command exits.
A `stdbuf` that cannot preload its libc shim into the host's libc (musl) is the quiet half of the same thing: it runs the program, exits 0, says nothing and leaves the stage buffered as before, so the probe takes a prefix that does nothing.

`app_token_stderr_bound` passes on whole lines while their bytes stay within the limit, drops the line that crosses it, reads nothing after it and leaves a marker, which `app_token_mint_command` turns into the status 123 the mint's refusal names (`app_token_mint_reason`).
The NUL replacement, a `tr '\000' '?'`, sits between that cut and the bound because mawk under `-W interactive` drops everything from a NUL byte to the end of its line and joins what is left to the next line:
without it the bound counts fewer bytes than arrived and reads a line that is two lines joined, so a command whose stderr holds NUL bytes writes far more than the limit with no overflow refusal, and the bound's promise that every line it passes is whole is not kept.
A credential command's stderr is not promised to be text, so those bytes are replaced rather than trusted to be absent, and that stage is unbuffered for the reason the cut before it is.

`check_github_apps ROLE...` runs [`lib/app-logins.ts`](./workflow.md#libworkflowsh) `--roles` over `$work/github-apps.yaml` and fails the check unless each App's one credential gives a token whose GraphQL viewer is an App's bot, `<slug>[bot]`, and GitHub's `GET /apps/<slug>`, under that token, answers the configured id and the write permission the role's work needs (the implement role's `contents`, the review role's `checks`):
a token GitHub does not take is refused by GitHub's 401, an answer naming another id is refused naming both ids, and an App without its role's write permission is refused by it.
Legion's own two Apps each hold `contents` and `checks` at write (GitHub's `GET /apps/<slug>` answered so for `legion-implementer` and `legion-reviewer`), so the configured id is what tells those two apart, and the implement App passes the review role's check where one App runs both roles.
Two roles on one App are refused, as the daemon refuses them at boot, unless the block sets `one_app_for_both_roles: true`.
Where `github_apps_proxy` is set, `lib/app-logins.ts` runs inside an `agent-secrets GITHUB_WRITE --target <that repository> --ttl 1h` run, since the placeholder each `token_command` prints works only through such a run's proxy, which Bun's `fetch` reaches by the run's `HTTPS_PROXY` and trust variables.
The implement App's `token_command` releases that token, and the review App's `private_key_command` prints the PEM that signs an RS256 App JWT, under which `GET /app/installations` names an installation of the App and `POST /app/installations/<id>/access_tokens` mints that installation's token, so a key-configured App is held to every observation a token-configured one is.
A broker that serves no github-app secret under the name the implement role gave refuses that role's token command outright (`UNKNOWN_SECRET`, `no agent secret has this name`), the one failure of this check whose fix is an input and not GitHub.
`lib/app-logins.ts` reads that refusal out of the run it already makes, asking the broker nothing of its own, since a probe of a human-tier secret would raise a person's approval card, and names the role and the input to set in place of its reason for that one failure:
`LEGION_E2E_IMPLEMENT_APP_SECRET` for the implement role, and for a review role, which a hand-written `github_apps.yaml` can still give a `token_command`, the key command `LEGION_E2E_REVIEW_APP_KEY_COMMAND` and the `private_key_command` that reads it, since that App asks the broker for nothing.
It reads the whole of the command's stderr, so a refusal the client prints under a line of its own is named the same way, and `agent-secrets`' own lines reach the run's output as they are written, redacted of every token form before anything sees one.
The key that command prints, and the App JWT it signs, stay in `lib/app-logins.ts`'s own memory: neither is printed, written to a file, or handed to another process.
No key enters the script's shell or an argv:
it passes from the command's stdout to an owner-only file under `$work/app-key`, and the command the block carries reads that file.
A run refuses before its first write anywhere:
the Claude Code backend proof checks both Apps (`read_app_logins`).
The checks run in the C locale whatever the caller's, so a UTF-8 locale does not admit fullwidth digits or accented letters.
`require_app_inputs` also fills `app_key_unsets`, the `env` argument list (`-u NAME` …) every proof passes to a process it starts, so no such process inherits an App credential, the proof human's included.
It strips the implement App's two profile names, the one the input names and its read profile, when that role is read — the review App has no broker secret — and the implement default's two;
`LEGION_REVIEW_APP`, the broker secret that released the review App's tokens before its key replaced them;
`GH_REVIEW_APP_PRIVATE_KEY_B64`, the variable an older recipe's `private_key_command` read that key out of;
`LEGION_E2E_REVIEW_APP_KEY_COMMAND`, which this lib alone reads and whose value may be a key itself, since the refusals above turn back the common pastes but a value that holds a key and still runs — a one-line `printf` of a PEM — is taken, and no process a run starts needs it;
and every exported variable whose name holds `PRIVATE_KEY`.
`lib/github-apps.test.ts` drives the functions under a stage script's shell options against a stand-in GitHub that serves GraphQL's viewer, `GET /apps/<slug>` and the two App-JWT routes a key proof takes, those two to a request signed with that App's own key, with a stand-in `agent-secrets`:
the defaults, an unset input taking its default, an empty one refused rather than read as a choice of the default, a malformed one refused by name with its value unprinted, the review App's key command required and an unset, empty or blank one refused by name, a run that still exports the retired review secret input refused by name, a key command that is the key itself refused with no part of the key printed and the same PEM behind a leading newline or space refused the same way, one that is the key as a single base64 word and one that is the key as `base64` wraps it at 76 columns each refused with no line of it printed, a command that reads the key between its PEM markers and one carrying a long base64 word each taken as the command it is, `app_token_command`'s text, the read profile it asks for and the `--target` it passes only when the daemon sets each variable, `write_github_apps` refusing an unread role and writing the daemon's block (the implement App's `token_command`, the review App's `private_key_command`), `app_key_unsets` leaving no App secret in a child's environment, an answer naming another App id refused naming both ids, a secret the broker does not serve failing the check by its role and its input, the same refusal below the first line of the command's stderr failing it the same way, no token and no key in any message, and a match accepted (`lib/app-logins.test.ts` holds the rows over the helper beneath them: a role's missing write permission refused, a failed token command named by its field, exit code and stderr, that command run without the NATS seeds and with owner, repositories and read-only empty, an App proved from its key, its two JWT routes asked before the viewer, refused there too for another id or a missing permission, and its key command named by its field, exit code and stderr when it fails or prints nothing, and two roles on one App taken where the block sets `one_app_for_both_roles: true` and refused where it sets it false or not at all; `lib/claude-backend-choices.test.ts` holds the proxy route's rows: its block, its token commands' releases, and its proof run inside a stand-in airlock run);
the six shapes a pasted key arrives in — quoted, behind a byte-order mark, its header line gone, behind `openssl`'s Bag Attributes, behind an `export`, and base64 in one word — each refused by name with no part of the key printed, a key quoted with `> ` before each line refused too with the directory the run ran from left empty, and the commands operators write taken whatever they mention, however many lines they have and whatever they redirect;
the same six put straight into the variable the key mint reads, as a guard that missed a shape would leave them, with no 20-character head of any line of the key, or of the key's `base64`, reaching the run's output or the file it wrote — 20 is the bound below which the key relay passes a run — and the key relay masking a line's PEM armour and base64 while the command's own words pass on;
the key command's first line reaching the run's stderr while that command is still running, read as it arrives rather than after the exit, with the key the command printed after it still reaching its file whole; the relay writing nothing of its own, the run's stderr holding the command's one masked line and nothing besides, proved behind a stand-in `awk` that warns when it is given `-W` and is the host's own awk otherwise, first on `PATH` for that row alone, since the awk here takes `-W interactive` without a word and a probe that wrongly accepted a warning would pass the row against it; and a key command whose stderr holds NUL bytes bounded at a megabyte all the same, refused with 123, leaving no key file, with the lines that fitted relayed and masked, no NUL byte in the run's stderr and the token the command wrote after them not relayed at all;
and `write_github_apps --key-dir` running the key command once, here, and writing a block that reads the file it wrote, a failed or empty key command leaving no file, a call that writes the review role without `--key-dir` refused naming the flag and writing nothing, the flag given twice refused, the key reaching its own file and nothing else, and a credential directory unsafe in shell text refused.
`app_key_left` names a key directory a teardown left behind on stderr, and says nothing once it is gone.
