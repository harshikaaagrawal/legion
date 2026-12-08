# lib/model-gateway-unserved.sh

Says whether the key command [`lib/install-model-gateway.sh`](./install-model-gateway.md#libinstall-model-gatewaysh) or [`lib/install-key-file-model-route.sh`](./install-key-file-model-route.md#libinstall-key-file-model-routesh) wrote left an agent without a key, and why.
Oh My Pi answers a call that gets no key in one of two ways, and neither says why the key was missing, so the run itself cannot say why it never got a model turn.
A provider with no key at all gets `No API key found for anthropic.` and exit 1 (and for `omp -p` on 18.2.9 no session file at all).
A key command (`!exec …`, as both installers write it) that prints nothing is run again three times, about 30 s apart, and the call then exits 1 after about 105 s with `The apiKey command for provider anthropic produced no key`: measured on 2026-11-19 on `18.18.6-sami.20261119-162325` and on `18.18.6-sami.20261117-013345`, which behave the same.

```sh
bash scripts/e2e/lib/model-gateway-unserved.sh --record "$run/model-gateway-calls"                                # a scorer: one agent run
bash scripts/e2e/lib/model-gateway-unserved.sh --notes "$evidence/model-gateway" "$check_started" "$check"  # a failed stage proof's EXIT trap
bash scripts/e2e/lib/model-gateway-unserved.sh --fresh "$evidence"                                         # a stage proof's setup
```

An agent is a working directory and an agent field together, so a relaunched pane, with its new generation, is a new agent.
An agent's last call decides whether it went without a key: Oh My Pi retries a failed key command 30 s later and after a 401.

`--record` scores one agent run from the `MODEL_GATEWAY_CALLS_FILE` a harness named in that agent's environment:
a file of the run's own, which does not exist before the run, so every line in it is that agent's.
The skill-scenario rig runs one `omp -p` per run, which keeps its key for the life of the process, so a starved run has no model turn and the record agrees with the outcome.
It exits 0 when the last call was served or the file holds none (no file included), `75` (`STARVED, not scored`:
rerun it) when that call ran out of time or had its mint killed, and `77` (`KEY FAILED, not scored`) when the mint failed otherwise, which a rerun does not fix.
A run from a checkout whose key command predates the record carries the same signal without the reason: no session file at all.

`--notes` is a stage proof's diagnostic:
the `EXIT` trap runs it once it has decided the run failed, guarded so that it never changes the exit status, and not after a hangup, an interrupt or a termination (129, 130, 143), which stopped the run rather than failed it;
a child a signal killed is a failure and still gets them.
It prints, after the check's own failure, each agent that could have failed the check for want of a key: when it last got none, from where, and why.

- **An agent whose last call got no key is still without one.**
  It is listed whenever that call came, marked when it came before the check began: it had no key when the check asked it.

- **An agent served again after its last starve recovered.**
  It is listed, with when it was first served again, when that starve came at or after `<since>` less 30 s.
  The 30 s is the wait Oh My Pi keeps before it runs a failed key command again (`COMMAND_FAILURE_RETRY_MS`, 30 s in the Oh My Pi `.omp-pin` names):
  a request inside it fails with no key and runs no command, so it leaves no line, and a check's first calls can fail on a starve from just before the check began.

- **An agent served again before that window** held a key through the whole check, and is left out.

A person then sees whether starvation could explain the failure.

`--fresh` is the refusal a proof can make first, before it writes anything into its evidence directory or sets any trap, when the operator's evidence directory exists and is not empty, or cannot be listed:
whatever it holds is an earlier run's, whether or not that run got as far as its key command, and this run must neither overwrite it nor read it as its own.
An absent directory, or an empty one it can list (every default), passes.

Every form exits 2 on an argument refusal (a `--record` in a directory that does not exist included), and `--record` and `--notes` 1 on a record line they cannot read.
