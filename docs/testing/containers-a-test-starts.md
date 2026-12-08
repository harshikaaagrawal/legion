# Containers a test starts

Every container a test or a proof script starts carries a CPU limit and a memory limit sized to its work, and is removed when the test stops, except kind's node containers (`scripts/e2e/docs/overview.md` says why) and the Pulumi containers of `packages/envoy/infra/host/live_test.go`, whose released `Listener` component has no CPU or memory inputs.
Tests and the live proofs run on shared dev boxes as well as on CI runners, and an unlimited server can take every core and all the memory of a host that other work shares.

- In Go, set `Resources.NanoCPUs` and `Resources.Memory` in the container's host configuration:
  through `testcontainers.WithHostConfigModifier` for a `Run`, or as the request's
  `HostConfigModifier` for a `GenericContainer` (`packages/envoy/internal/testpg/testpg.go` is one).
  `WithHostConfigModifier` replaces any modifier an earlier option set, so a test that needs a host
  configuration of its own sets the limits in that same modifier.

- A test binary that starts itself again as a helper process links no testcontainers-go.
  That library's package init reads every process on the machine, which cost 7.6 to 11.5 s and 600 to 910 MB of allocation at each start of `internal/daemon`'s test binary on a box that ran 13,000 to 20,000 processes, and the binary pays it at each of its starts.
  Such a test drives its container through the docker CLI, with `--cpus` and `--memory` on `docker create`, as `packages/daemon/internal/testnats/container.go` does, whose reaper removes the containers of a test binary that is killed before it removes them.
  It publishes and dials on the machine of the daemon the docker CLI itself resolves (`docker context inspect`), so the order in which `DOCKER_HOST`, `DOCKER_CONTEXT` and the current context win is the CLI's, not a copy of it.
  `TestThisTestBinaryLinksNoTestcontainers` in the daemon's `cmd/legion`, `internal/daemon` and `internal/testnats` calls `internal/testbinary`'s `LinksNoTestcontainers`, which fails when the library is linked again;
  `.github/scripts/testcontainers_links.py` holds every command and every self-starting test binary of both modules to the same rule in CI and names the import chain.
  A developer container on the host's Docker socket reads that socket as its own machine, whose 127.0.0.1 is the container's:
  set `TESTCONTAINERS_HOST_OVERRIDE` to the host as the container reaches it (the bridge gateway, `host.docker.internal`).
  The fixture dials its ports there and publishes them on every interface of the host, as testcontainers-go does for the envoy module's tests under the same variable.

- In a script, `docker run` takes `--cpus` and `--memory` before the image.
  A Postgres whose data directory is a `tmpfs` mount counts that data against its memory limit.
  `scripts/e2e/docs/overview.md` lists each proof's container limits.

- Remove a container with its anonymous volumes: `docker rm -f -v`, since the Postgres images
  declare a `VOLUME` that a plain `docker rm -f` leaves on the host.
