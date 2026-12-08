# register-gate-basis-across-projects.sh

- `register-gate-basis-across-projects.sh`

  `register-gate-basis.sh` across two projects through Dispatch's own parent route, on the Dispatch this checkout builds, which takes a parent of another project: each root of `LEGION` is set under its issue of `OTHR`, its registration on an approved issue of `OTHR` opens its step, a registration on an open approval request of `OTHR` opens at the one controller tick after the person approves, and a registration once that issue is accepted is refused with `BASIS_ACCEPTED`.
  This is the run of the cross-project gate `e2e.yaml` makes on a hosted runner.
  With `REGISTER_GATE_BASIS_DISPATCH_ROOT` at a checkout of the commit before the change that lets a parent be in another project, it fails at `world` with `400 PARENT_INPUT`.
  No GitHub, no cluster

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/register-gate-basis-across-projects.sh     # → "register gate basis e2e: PASS in <n>s", exit 0
```

[`register-gate-basis.sh`](./register-gate-basis.md#register-gate-basissh) with `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1` and `REGISTER_GATE_BASIS_LINK=route`, set whatever the caller's environment holds, and nothing else:
the steps, the checks, the evidence and the negative control are that section's.
It proves the cross-project gate end to end on the Dispatch this checkout builds, which takes a parent of another project through its own route, so `e2e.yaml` runs it on a hosted runner, from its row of `.github/e2e-scripts.json`.
On a Dispatch from before that change the run fails at `world`.
