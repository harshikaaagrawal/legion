# envoy-infra

Pulumi components that deploy Envoy, and a command for what they need outside Pulumi. The
components ship as an executable Pulumi plugin, `pulumi-resource-envoy-infra`, so a program in any
Pulumi language needs only the Pulumi CLI:

| Component | What it deploys |
| --- | --- |
| `envoy-infra:host:Listener` | An `envoy-listener` container on a Docker host: see [host:Listener](#hostlistener). |
| `envoy-infra:aws:NatsService` | A NATS server with JetStream on ECS Fargate, reachable in the VPC through Cloud Map and on a tailnet through a Tailscale sidecar: see [The AWS components](#the-aws-components). |
| `envoy-infra:aws:WebhookListener` | Envoy's webhook listener on ECS Fargate, behind your load balancer's target group, with an alarm on each log line that says a delivery or a start went wrong. |
| `envoy-infra:gcp:NatsHub` | A NATS server with JetStream on one Google Cloud VM that joins a tailnet, where its clients reach it: see [docs/nats-hub.md](docs/nats-hub.md), which says what it deploys, its inputs and how it is updated, with an example. |
| `envoy-infra:gcp:ClusteredNatsHub` | NATS with JetStream as three servers on a GKE cluster, one per zone, through the `nats` Helm chart, with an optional session listener, which the hub runs as a workload of its own, and an optional tailnet entry whose hosts forward the tailnet's connections to NATS and to that listener; without the tailnet entry the listener is reached inside the cluster alone: see [gcp:ClusteredNatsHub](#gcpclusterednatshub). |
| `envoy-infra:gcp:Dispatch` | Dispatch on GKE Autopilot, with Cloud SQL, served over a tailnet and, only to the namespaces `allowedNamespaces` names, inside its cluster; at `publicOrigin`, an address an entrance of the deployment's own serves, with Google sign-in, beside the tailnet name or alone, or behind Identity-Aware Proxy with the tailnet inputs unset; at the other addresses `servedOrigins` lists, and no more at the ones `formerOrigins` lists; inside that cluster alone with the tailnet inputs and `publicOrigin` unset, or the cluster alone with `clusterOnly`. It makes its own cluster and its own Cloud SQL instance, or uses a GKE cluster (`existingCluster`), a Cloud SQL instance (`existingDatabaseInstance`), or both, that another program makes: see [gcp:Dispatch](#gcpdispatch). |

The listener creates the `ENVOY_NOTIFICATIONS` stream and its key-value buckets itself when it
starts, so it needs only a NATS server with JetStream to reach. It creates them at the deployment's
replica count, `ENVOY_NATS_REPLICAS` (1 to 5, default 1), and raises one it finds with fewer
copies, at start and every 30 seconds after. The copies stay at that count only when every Envoy
program of the deployment carries the same value, so a clustered deployment sets it in every
listener and in the Dispatch server: JetStream's stream update has no compare-and-swap, and a
start with a lower or unset value can put the old copies back until the next pass raises them.
More than 1 needs a clustered NATS: a single server, which is what `aws:NatsService` and
`gcp:NatsHub` deploy, refuses it, and the listener's start then stops with an error naming
`ENVOY_NATS_REPLICAS`.

The command, `envoy-infra`, writes a NATS user's nkey seed into a secret store and checks the seed
stored there ([NATS seeds](#nats-seeds)), prints what the AWS components register for a program
that needs it outside Pulumi ([`envoy-infra render`](#envoy-infra-render)), and checks a
clustered hub's routes after its route authorization's rollout (`envoy-infra routes`,
[docs/nats-hub.md](docs/nats-hub.md#route-authorization)).

## Install

Each release is the GitHub release tagged `envoy-infra-v<version>`. For linux and darwin, each on
amd64 and arm64, it holds an archive of the plugin and one of the command, with `SHA256SUMS` and
a build provenance attestation for every archive.

### The plugin

Pulumi CLI 3.257.0 or later; the plugin is tested with 3.268.0. `pulumi package add` takes
`--server` from 3.256.0 on, and keeps it in `Pulumi.yaml` from 3.257.0 on.

The plugin runs on the machine that runs `pulumi`, and logs in to the Docker hosts it deploys to, so
verify an archive before installing it. Each release's archives carry build provenance from
`.github/workflows/release-envoy-infra.yaml` on `main`; `--repo` alone would accept an attestation
from any workflow of this repository, so the command pins the signer:

```sh
version=<version>
archive=pulumi-resource-envoy-infra-v$version-<os>-<arch>.tar.gz
gh release download "envoy-infra-v$version" --repo cybermonklabs/legion --pattern "$archive"
gh attestation verify "$archive" --repo cybermonklabs/legion \
  --cert-identity https://github.com/cybermonklabs/legion/.github/workflows/release-envoy-infra.yaml@refs/heads/main \
  --source-ref refs/heads/main --deny-self-hosted-runners
pulumi plugin install resource envoy-infra "$version" \
  --server 'https://github.com/cybermonklabs/legion/releases/download/envoy-infra-v${VERSION}' \
  --checksum "$(sha256sum "$archive" | cut -d' ' -f1)"
```

`--source-digest <the envoy-infra-v<version> tag's commit>` added to the `verify` pins the commit as
well. `--checksum` makes `pulumi` refuse a download whose SHA-256 is not the archive's you
verified. Then add the package to the project:

```sh
pulumi package add envoy-infra@<version> --server 'https://github.com/cybermonklabs/legion/releases/download/envoy-infra-v${VERSION}'
```

Keep the single quotes: Pulumi fills in `${VERSION}` itself and downloads
`pulumi-resource-envoy-infra-v<version>-<os>-<arch>.tar.gz` from the GitHub release tagged
`envoy-infra-v<version>`. The address after `--server` is the one the release built into the
plugin from the repository it ran in,
`https://github.com/cybermonklabs/legion/releases/download/envoy-infra-v${VERSION}` today.
`pulumi package add` records the package in `Pulumi.yaml`:

```yaml
packages:
  envoy-infra:
    source: envoy-infra
    version: <version>
    pluginDownloadURL: https://github.com/cybermonklabs/legion/releases/download/envoy-infra-v${VERSION}
```

It also generates an SDK for the project's language under `sdks/` and prints how to import it. A
TypeScript program imports `@sjawhar/envoy-infra`, which `package add` adds to `package.json`. A Go
program imports `github.com/sjawhar/envoy/infra/sdk/go/envoyinfra/host`, `.../envoyinfra/aws` and
`.../envoyinfra/gcp`. A Python program imports `sjawhar_envoy_infra`, the generated
`sjawhar-envoy-infra` package.

### The command

The command's archive is `envoy-infra-<os>-<arch>.tar.gz`, holding the `envoy-infra` binary and
its `THIRD_PARTY_NOTICES` in one directory, `envoy-infra-<os>-<arch>/`. The command writes seeds
with your cloud credentials, so check the archive's provenance before you install it. For linux on
amd64:

```sh
gh release download envoy-infra-v<version> --repo cybermonklabs/legion --pattern envoy-infra-linux-amd64.tar.gz
gh attestation verify envoy-infra-linux-amd64.tar.gz --repo cybermonklabs/legion \
  --cert-identity https://github.com/cybermonklabs/legion/.github/workflows/release-envoy-infra.yaml@refs/heads/main \
  --source-ref refs/heads/main --deny-self-hosted-runners
tar -xzf envoy-infra-linux-amd64.tar.gz
envoy-infra-linux-amd64/envoy-infra --version
```

`--cert-identity` pins the signer to this repository's `release-envoy-infra.yaml` read from `main`,
`--source-ref` to a run started on `main`, and `--deny-self-hosted-runners` to a GitHub-hosted
runner, so an archive attested by any other workflow, branch or runner in the repository fails;
`--repo` alone checks only the repository (`docs/kubernetes.md`, "Pin by digest, never by tag",
explains each flag). `--version` prints the release's version, `<version>`. Put the binary on your
`PATH`; the commands below call it `envoy-infra`.

To install it with mise, give it a tool alias: `github:cybermonklabs/legion` is also where the `legion`
command's releases come from, so a second pin of that repository needs a name of its own. Pin the
tag, and name each platform's archive with its digest, since each release holds the plugin's
archives beside the command's:

```toml
[tool_alias]
envoy-infra = "github:cybermonklabs/legion"

[tools.envoy-infra]
version = "envoy-infra-v<version>"
platforms.linux-x64   = { asset_pattern = "envoy-infra-linux-amd64.tar.gz", checksum = "sha256:<digest>" }
platforms.linux-arm64 = { asset_pattern = "envoy-infra-linux-arm64.tar.gz", checksum = "sha256:<digest>" }
platforms.macos-x64   = { asset_pattern = "envoy-infra-darwin-amd64.tar.gz", checksum = "sha256:<digest>" }
platforms.macos-arm64 = { asset_pattern = "envoy-infra-darwin-arm64.tar.gz", checksum = "sha256:<digest>" }
```

Each `<digest>` is the SHA-256 of that platform's archive: `sha256sum` of the one you verified
above, or GitHub's digest for it, which
`gh api repos/cybermonklabs/legion/releases/tags/envoy-infra-v<version> --jq '.assets[] | .name, .digest'`
lists. mise strips the archive's one directory, so `envoy-infra` lands at the top of the install
and on `PATH`.

## gcp:ClusteredNatsHub

`envoy-infra:gcp:ClusteredNatsHub` runs NATS with JetStream as a cluster of three nats-server pods
on a GKE cluster you already have, one pod per zone, through the NATS project's `nats` Helm chart,
version 2.15.1. With `tailnet` it also serves the hub on a tailnet as the Tailscale Service
`svc:<tailnet.serviceName>`, whose hosts forward the Service's port 4222 to NATS and its port 9020
to Envoy's session listener, which the hub runs as a workload of its own. It holds the users
`gcp:NatsHub` holds, rendered by the same function, so a hub moves from the VM to the cluster with
its users and their grants unchanged;
[The clustered hub](docs/nats-hub.md#the-clustered-hub-gcpclusterednatshub) in `docs/nats-hub.md`
says how running and updating it differ from the VM, and what its metrics are. The cluster, the
namespace, the priority class, the Tailscale Service, and the listener's seed or, for a listener
with `natsAudience`, its entry in the broker's `BROKER_NATS_SERVICES`, are the consumer's; the
component creates none of them (see [Before the first deployment](#before-the-first-deployment)).

A hub whose `name` is `<n>` registers these resources in `namespace`, each a child of the hub and
named after `<n>` rather than after the hub's own name:

| Resource | Purpose |
| --- | --- |
| Kubernetes provider `<n>-kubernetes` | The hub's own provider, built from `kubeconfig` with server-side apply and mutable ConfigMaps (see [Its own Kubernetes provider](#its-own-kubernetes-provider)). Every resource below runs on it. |
| PriorityClass read `<n>-priority-class` (only with `priorityClassName`) | Reads the class. The chart, the tailnet hosts and the session listener wait on the read, so a missing class fails the preview rather than the rollout. |
| Helm chart `<n>` (`kubernetes:helm.sh/v4:Chart`) | The bundled NATS chart, release `<n>`. It renders the protected StatefulSet `<n>` (see [The protected StatefulSet](#the-protected-statefulset)); the client Service `serviceName` on port 4222; the headless Service `<n>-headless`; the ConfigMap `<n>-config` with `nats.conf` and `auth.conf`; and the PodDisruptionBudget `<n>` with `maxUnavailable: 1`. It renders no nats-box Deployment or test Pod. |
| NetworkPolicy `<n>` | An Ingress policy on the hub pods: TCP 4222 from every pod of each `clientNamespaces` namespace, with `tailnet` from the tailnet hosts, which forward the tailnet's 4222, and with a session listener from the listener's pod; TCP 6222, the route port, from the hub pods alone; TCP 8222, monitoring, from each `monitorNamespaces` namespace, and from none without one; TCP 7777, the exporter, from each `metricsNamespaces` namespace. |
| PodMonitoring `<n>` (`monitoring.googleapis.com/v1`) | Google Managed Prometheus scrapes each hub pod's exporter on its port `prom-metrics` every 30 seconds, and keeps no `nats_consumer_*` series but those of the consumer `ossv-find-builder`, without their `consumer_desc` ([Metrics and alerts](#metrics-and-alerts)). |
| Secret `<n>-tailnet-authkey` (only with `tailnetAuthKey`) | `tailnetAuthKey`, under the key `TS_AUTHKEY`. |
| ConfigMap `<n>-tailnet` (only with `tailnet`) | The tailnet hosts' serve config, `serve.json`: the Service's port 4222 forwarded as TCP to `<serviceName>.<namespace>.svc.cluster.local:4222`, and its port 9020 to the session listener's own Service, `<n>-listener.<namespace>.svc.cluster.local:9020`. |
| ServiceAccount `<n>-tailnet` (only with `tailnet`) | The tailnet hosts' account. It mounts no token because no container calls the Kubernetes API. With `tailnetIdentity` it carries `iam.gke.io/gcp-service-account: <googleServiceAccount>`. |
| Deployment `<n>-tailnet` (only with `tailnet`) | `tailnet.replicas` tailnet hosts (see [The tailnet hosts](#the-tailnet-hosts)), rolled with `maxUnavailable: 0` and `maxSurge: 1`. It waits on the ConfigMap, the ServiceAccount and, if set, the priority class read. It waits on the auth-key Secret only with `tailnetAuthKey`. |
| PodDisruptionBudget `<n>-tailnet` (only with `tailnet`) | `maxUnavailable: 1` over the tailnet hosts. |
| ServiceAccount `<n>-listener` (only with a session listener: `listener` or `tailnet.listener`) | The session listener's account, which automounts no token: the listener calls no Kubernetes API. With `natsAudience` the listener pod projects one token of it, for that audience, as its NATS credential ([The session listener](#the-session-listener)). |
| Deployment `<n>-listener` (only with a session listener: `listener` or `tailnet.listener`) | One session listener pod (see [The session listener](#the-session-listener)), rolled with `maxUnavailable: 0` and `maxSurge: 1`; with `listener.replaceUnderHold: true` or `tailnet.listener.replaceUnderHold: true`, `Recreate` with no `rollingUpdate` block, and `pulumi.com/skipAwait: "true"` ([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)). It waits on the ServiceAccount and the priority class read. |
| Service `<n>-listener` (only with a session listener: `listener` or `tailnet.listener`) | Port 9020 to the listener pod's port 9020. Each tailnet host, with `tailnet`, forwards the Tailscale Service's port 9020 to it, and the pods of the listener's `clientNamespaces` dial it. |
| NetworkPolicy `<n>-listener` (only with a session listener: `listener` or `tailnet.listener`) | An Ingress policy on the listener's pods with one rule per source: TCP 9020 from the tailnet hosts' pods with `tailnet`, then TCP 9020 from every pod of each namespace the listener's `clientNamespaces` names, when it names one. A listener with neither is refused. Every other port of that pod is admitted to nobody. |
| PodDisruptionBudget `<n>-listener` (only with a session listener: `listener` or `tailnet.listener`) | `maxUnavailable: 1` over the one listener pod, so a node drain or an Autopilot upgrade moves it rather than stalling on it. |

Each hub pod runs nats-server at `natsCpu` and `natsMemory`, each its request and its limit, under
a `GOMEMLIMIT` (see [Sizing](#sizing)), beside the chart's config reloader at `50m` and `64Mi` and
its Prometheus exporter at `50m` and `128Mi`. The three servers form one cluster that advertises no
pod address to its clients (`no_advertise`), since every client reaches the hub through a Service.
JetStream keeps its file store on the pod's own claim, `<n>-js-<n>-<ordinal>`, of `diskSizeGb`, up
to `maxFileStoreGb`, with no memory store, and monitoring listens on 8222. The pods spread one per
zone, held hard (`topology.kubernetes.io/zone`, `maxSkew: 1`, `DoNotSchedule`, `minDomains: 3`), so
on a cluster with nodes in fewer than three zones a pod stays Pending rather than share a zone. A
change of `users` rewrites `auth.conf` alone, which the reloader applies without restarting a
server; while `authCallout` is set, only a change of a user's grant or name does, since a name is
only a comment in `auth.conf` and keeps its key in `auth_users`. Three changes restart the hub
pods one at a time instead, each through an annotation on the pod template, since nats-server
refuses to reload them: a change of `sessionUser` (a changed `no_auth_user`); a change of the
file store's limit, `maxFileStoreGb` given or derived (a lower `max_file_store` is refused, and a
refused reload blocks every later one, a `users` change's included, until the server restarts);
and, while `authCallout` is set, a change of the callout's lines (`core.Authorization.CalloutLines()`:
the `auth_callout` block, the ping lines and, beside `privateProjects`, the server tag), which a
change of `authCallout`, of `privateProjects`, of the keys in `users`, a user added or removed
among them, or of the session listener's key, its move between a seed and `natsAudience` included,
makes (`auth_users` lists every user's key, and a listener with `natsAudience` has none).
[A reload, not a replacement](docs/nats-hub.md#a-reload-not-a-replacement) says why a change of
the ping lines or the server tag, either of which nats-server can reload, rolls the pods too.
The StatefulSet carries `config.kubernetes.io/depends-on` naming the chart's ConfigMap
`<n>-config`, so Pulumi applies it only once the ConfigMap holding the new `nats.conf` and
`auth.conf` is applied, and every restarted pod starts on them.

### Inputs

| Input | Default | What it is |
| --- | --- | --- |
| `kubeconfig` | required | A secret: the kubeconfig of the cluster the hub runs on, from which the hub builds its Kubernetes provider. May come from another resource or stack. |
| `namespace` | required | The existing namespace every child is created in, a DNS label. The component never creates it. |
| `name` | required | The chart's release name and `fullnameOverride`, so the StatefulSet's name and every child's: a DNS-1035 label of at most 43 bytes, a letter first. The chart renders the Service `<n>-headless` and the component the Service `<n>-listener`, which Kubernetes holds to that shape, and `<n>-listener`, the longest name the hub derives, stays within the 52 bytes a StatefulSet's or Deployment's name may have. |
| `serviceName` | required | The in-cluster client Service's name, a DNS-1035 label (a letter first, at most 63 characters). Clients in `clientNamespaces` reach the hub at `nats://<serviceName>.<namespace>.svc.cluster.local:4222`. |
| `natsImage`, `reloaderImage`, `exporterImage` | required | nats-server, the chart's config reloader and its Prometheus exporter, each pinned by digest: `<name>@sha256:<64 lowercase hex digits>`. Chart 2.15.1 runs `nats:2.15.1-alpine`, `natsio/nats-server-config-reloader:0.24.0` and `natsio/prometheus-nats-exporter:0.20.2` by default, the versions the `gcp` `natslive` tests run the chart's configuration on; the `core` `natslive` tests run the rendered authorization on `nats:2.15.3-alpine` (`testnats.HubImage`) as well. Pin each image's digest. |
| `natsReplicas` | unset | Only with a session listener (`listener` or `tailnet.listener`): its `ENVOY_NATS_REPLICAS`, the copies JetStream keeps of every stream and bucket the listener creates, 1 to 3, since the hub runs three servers and JetStream refuses a stream with more copies than it has servers. Unset, the variable is unset and the listener keeps one copy. |
| `streamMaxBytes` | unset | The byte limit of the listener's notification stream, at least 1, rendered as the session listener's `ENVOY_STREAM_MAX_BYTES`. With or without `tailnet` it sizes `maxFileStoreGb`, `diskSizeGb` and `natsMemory` (see [Sizing](#sizing)). Unset, the variable is unset and the listener sets no limit, so a deployed stream keeps the one it has. |
| `maxFileStoreGb` | see [Sizing](#sizing) | JetStream's `max_file_store`, in whole GiB, below `diskSizeGb`. |
| `diskSizeGb` | see [Sizing](#sizing) | Each hub pod's claim, in whole GiB, above `maxFileStoreGb`. It is the StatefulSet's claim template: [The protected StatefulSet](#the-protected-statefulset) says how to grow it. |
| `storageClassName` | the cluster's default class | The claims' StorageClass, a DNS subdomain. |
| `natsCpu`, `natsMemory` | `1` and `2Gi`; with `streamMaxBytes`, `natsMemory` is larger (see [Sizing](#sizing)) | nats-server's container size, Kubernetes quantities, each rendered as both its request and its limit. |
| `priorityClassName` | none | The name, a DNS subdomain, of an existing PriorityClass that every pod of the component names, hub pods, tailnet hosts and the listener pod alike. The component reads the class and never creates it. |
| `clientNamespaces` | required | The namespaces admitted to NATS's client port, 4222: at least one, each a DNS label, none repeated. |
| `monitorNamespaces` | none | The namespaces admitted to NATS's monitoring port, 8222, with the same rules. Without one, no namespace is. Refused beside `privateProjects`: the port answers `/connz`, `/subsz` and `/jsz` with no authentication, naming every client's subjects, connections and consumers, a private project's among them. No reader needs it then: the kubelet probes from the pod's own node, which the NetworkPolicy does not fence; the exporter in each pod reads `localhost:8222`; `kubectl port-forward` and `exec` go through the API server; and Managed Prometheus reads the exporter's port. |
| `metricsNamespaces` | `gmp-system`, `gke-gmp-system` | The namespaces admitted to the exporter's port, 7777, with the same rules: by default Google Managed Prometheus's, whose collectors run in `gmp-system` on a Standard cluster and in `gke-gmp-system` on Autopilot. |
| `users` | none | The NATS server's nkey users, as `gcp:NatsHub`'s are (see [The hub's users](docs/nats-hub.md#the-hubs-users)). At least one is required unless the hub runs a session listener, which with a seed is a user of its own. A listener with `natsAudience` is no user, and the `authCallout` it needs names its `serviceUser` among `users`. |
| `sessionUser` | unset | `name` and `nkey`, the user a client presenting no credential becomes, granted `SessionPermissions()`, as for `gcp:NatsHub`. |
| `authCallout` | unset | The auth service's callout, a `nats:AuthCallout` (`issuer`, `xkey`, `serviceUser`, each required), as for `gcp:NatsHub` (see [The auth service](docs/nats-hub.md#the-auth-service)). The session listener, `listener` or `tailnet.listener`, stays beside it. With a seed the listener connects as a user with a stored seed, whose key is in `auth_users`, so it never reaches the auth service, and `privateProjects` refuses it; with `natsAudience` it connects through the auth service by a projected token of its own ServiceAccount, and the hub renders no user for it ([The session listener](#the-session-listener)). While `sessionUser` is set, a client presenting no credential still becomes the session user past the auth service. Set, `auth.conf` ends with the ping lines, followed beside `privateProjects` by the server tag ([NATS authorization](#nats-authorization)), and `nats.conf`'s `cluster` block keeps the routes' ping at `ping_interval: "30s"` and `ping_max: 2` ([routes](docs/nats-hub.md#two-ports-guarded-by-the-networkpolicy-alone)). The hub pods' annotation `envoy-infra.sjawhar.dev/auth-callout` is the SHA-256 of `core.Authorization.CalloutLines()`, the `auth_callout` block, the ping lines and, beside `privateProjects`, the server tag, so a change to `authCallout`, to the keys of `users` or the listener's key while it is set, the listener's move between a seed and `natsAudience` among them, to `privateProjects`, or to the ping lines rolls the hub pods ([why](docs/nats-hub.md#a-reload-not-a-replacement)). A change of a user's grant alone does not roll them. Unset, the hub renders exactly what it rendered before callouts existed. |
| `privateProjects` | `false` | The deployment may make a Dispatch project private, as for `gcp:NatsHub`: refused without `authCallout`, beside `sessionUser`, beside any entry of `users` but `authCallout.serviceUser`, beside the session listener (`listener` or `tailnet.listener`) with a seed, whose user connects by a stored seed, beside a `tailnet.listener` with `natsAudience` and no `clientNamespaces`, naming `tailnet.listener`, since that listener serves `/v1` with no credential and answers every project's sessions and messages to every caller the tailnet hosts forward, when `authCallout.serviceUser` is not a `permissions` entry or is granted more than the auth service's grant, and beside `monitorNamespaces`. A listener with `natsAudience` that requires every caller's token, the hub's own `listener` or a `tailnet.listener` with `clientNamespaces`, is taken. Set, the chart waits on the hub pods' NetworkPolicy, so no pod takes the server tag, by reload or by restart, before the policy that closes the monitoring port, 8222, is applied. Nothing orders its removal, so turn it off only after every project is public again, and give `monitorNamespaces` back only in a later apply, after the removal has restarted every hub pod on the untagged lines (see [The auth service](docs/nats-hub.md#the-auth-service)). |
| `routeAuthorization` | unset | The routes' credential: `secretName` and `secretKey`, an existing Kubernetes Secret in `namespace` and its key, holding the route password, which the component names by reference and never reads; and `stage`, `env`, `routes` or `authorization`, each one apply after the one before it has finished. `env` gives the nats container `NATS_ROUTE_PASSWORD` and `NATS_ROUTE_URLS` and rolls the pods, `routes` names `$NATS_ROUTE_URLS` as `nats.conf`'s cluster routes, and `authorization` names the user `route` and `$NATS_ROUTE_PASSWORD` as its authorization, each applied by the reloader. The password holds letters and digits only, a letter first, and at least 32 characters. Change `secretKey` only together with `stage: env`. Unset, routes carry no credential, as before. See [Route authorization](docs/nats-hub.md#route-authorization). |
| `listener` | unset | The session listener the hub runs as a workload of its own, declared beside the tailnet entry rather than inside it (see [The session listener](#the-session-listener)): the fields `tailnet.listener` takes, below. It always requires a credential of its callers: `oidcIssuer`, `oidcAudience` and `oidcAccounts` are required and `allowedHosts` is refused, and its `image` must be `legion-envoy-v30.32.0` or later, the first listener that reads `ENVOY_OIDC_ACCOUNTS`: an older one admits every subject the issuer signs for the audience. With `tailnet` the hosts forward the Service's port 9020 to it, and the hub renders what the same listener renders as `tailnet.listener` but for the listener container's token check; without `tailnet` it is reached inside the cluster alone, so `machineId` and at least one `clientNamespaces` entry are required. Refused beside `tailnet.listener`, since the hub runs one listener. Beside `authCallout` it connects by its seed and skips the callout, or, with `natsAudience`, by its projected token through the auth service, as `tailnet.listener` does. |
| `tailnet` | unset | The tailnet entry: `serviceName`, the Tailscale Service's name without `svc:`, under `gcp:NatsHub`'s `hostname` rule (2 to 26 lowercase letters, digits and hyphens, starting with a letter and not ending with a hyphen); `tailnetDnsName`, the tailnet's DNS name, such as `example-tailnet.ts.net`; `tags`, at least one `tag:<name>`, which every host joins with; `replicas`, the number of hosts, 2 by default and at least 2, so a drained host leaves another serving; `tailscaleImage`, pinned by digest; and `listener`, the session listener the hosts forward the Service's port 9020 to, unless the hub's own `listener` declares it. |
| `tailnet.listener` | required with `tailnet`, unless `listener` is set | The session listener the hub runs as a workload of its own, which the tailnet hosts forward the Service's port 9020 to (see [The session listener](#the-session-listener)): `image`, pinned by digest, and `legion-envoy-v30.32.0` or later wherever the listener requires a credential (with `clientNamespaces`), the first listener that reads `ENVOY_OIDC_ACCOUNTS`; `machineId`, `tailnet.serviceName` by default, which with a seed also names the listener's NATS user, so it must then be a valid NATS user name too: 1 to 48 lower-case letters, digits and hyphens, with no hyphen first or last, and so no dot or space, while with `natsAudience` it names no user, so a dotted one is taken and one holding a space, `*`, `>`, `/`, `=` or a control character, or the id `-`, which no `BROKER_NATS_SERVICES` entry can name, is refused; the listener's NATS credential, one of two: a seed, as `nkey`, the public key of the listener user's seed, and `seedSecretName` and `seedSecretKey`, an existing Kubernetes Secret in `namespace` and its key, which hold that seed and which the component mounts by reference and never reads, each required without `natsAudience`; or `natsAudience`, the audience of the projected token of the listener's own ServiceAccount, `<n>-listener`, that it presents to the auth service instead, which needs `authCallout`, is refused beside `nkey`, `seedSecretName` or `seedSecretKey`, and must equal the broker's `BROKER_NATS_K8S_AUDIENCE`, on a broker whose `BROKER_K8S_OIDC_ISSUER` is the issuer of the hub's cluster ([The session listener](#the-session-listener)); `clientNamespaces`, the namespaces whose pods reach the listener at its cluster Service, `<n>-listener.<namespace>.svc.cluster.local:9020`, beside the tailnet hosts, none by default, each a DNS label, none repeated; `oidcIssuer`, `oidcAudience` and `oidcAccounts`, the credential the listener requires of every caller, a projected ServiceAccount token `oidcIssuer` (an https URL with no user, query or fragment, an empty one included, such as the cluster's own `https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>`) signed for `oidcAudience`, of a subject `oidcAccounts` lists as `system:serviceaccount:<namespace>:<name>`, none repeated, all three required with `clientNamespaces` or as the hub's own `listener` and refused otherwise; `allowedHosts`, any further address a client dials a listener with no credential by, beyond `<tailnet.serviceName>.<tailnetDnsName>`, which it always serves, refused where the listener requires a credential, since it then serves any `Host`; and `cpu` and `memory`, the listener container's size, each its request and its limit, `500m` and `1Gi` by default. Two more inputs are optional: `senderMessagesPerMinute`, from 1 to 60000, and `senderMessageBurst`, at least 1 and only with a rate, the listener's limit on the messages each agent session sends ([The listener's sender limit](#the-listeners-sender-limit)). Two more prepare a replacement under the writer hold: `consumerNames`, `fixed` or `fresh`, and `replaceUnderHold`, `false` by default ([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)). |
| `tailnetAuthKey` | with `tailnet`, exactly one of `tailnetAuthKey` and `tailnetIdentity` | A secret: the Tailscale auth key the tailnet hosts join with, which [Before the first deployment](#before-the-first-deployment) says how to make. Refused without `tailnet`. May come from another resource or stack. |
| `tailnetIdentity` | with `tailnet`, exactly one of `tailnetAuthKey` and `tailnetIdentity` | The federated identity the tailnet hosts join with: `clientId`, the bare Tailscale federated identity's client ID, `audience`, the audience that identity trusts, and `googleServiceAccount`, the Google IAM service account's email. Each field is a required plain string and none is secret. Refused without `tailnet`. |

Only `kubeconfig` and `tailnetAuthKey` may come from another resource's output. Every other input
takes a value the program knows when it runs, and the plugin refuses an output there, naming the
input, so the chart's values, the users' `auth.conf` and the listener's environment are known at
preview.

The component refuses these before it registers anything, each a `core.InputError` naming the
input:

- an nkey seed (`bus.HoldsSeed`) in the hub's own name, first, then in any plain string input:
  `namespace`, `name`, `serviceName`, the images, `storageClassName`, `natsCpu`, `natsMemory`,
  `priorityClassName`, an entry of any of the three namespace lists, a user's `machineId`,
  `listenerMachineId` or `dispatchMachineId`, `routeAuthorization`'s `secretName`, `secretKey` and
  `stage`, and, of `tailnet`, `serviceName`, `tailnetDnsName`, `tailscaleImage`, a tag,
  and, of `listener` or `tailnet.listener`, `image`, `seedSecretName`, `seedSecretKey`, `natsAudience`, `machineId`,
  `cpu`, `memory`, `oidcIssuer`, `oidcAudience`, `consumerNames`, and `clientNamespaces`,
  `allowedHosts` and `oidcAccounts` entries, and `authCallout`'s `issuer`, `xkey` and
  `serviceUser`. The refusal's message names the input by its path and never its value;
  its `core.InputError` names an entry of a list by the list's own name (`clientNamespaces` for
  `clientNamespaces[1]`), as `gcp:NatsHub` and `gcp:Dispatch` do. A seed in
  a user's name, a rule entry or an `nkey` is refused by the authorization, as for `gcp:NatsHub`;
- an nkey seed in any of `tailnetIdentity`'s fields: `tailnetIdentity.clientId holds an nkey seed
  (not echoed)`, `tailnetIdentity.audience holds an nkey seed (not echoed)`, or
  `tailnetIdentity.googleServiceAccount holds an nkey seed (not echoed)`;
- no `kubeconfig`;
- a `name` that is not a DNS-1035 label or is over 43 bytes, a `namespace` that is not a DNS
  label, and a `serviceName` that is not a DNS-1035 label;
- an image that is not pinned by digest, the listener's and `tailscaleImage` included;
- a `natsReplicas` outside 1 to 3, and a `natsReplicas` without a session listener (`listener` or
  `tailnet.listener`), which alone takes it;
- a `streamMaxBytes` below 1;
- a `maxFileStoreGb` below 1, at or above `diskSizeGb`, or, with `streamMaxBytes`, below the store
  that limit needs (see [Sizing](#sizing)), naming both inputs; a `diskSizeGb` at or below the
  `maxFileStoreGb` it gives by default;
- a `natsCpu` or `natsMemory` that is empty or not a quantity, and a size at which Autopilot would
  not run the hub pod as rendered, and, with `streamMaxBytes`, a `natsMemory` below the memory that
  limit needs, naming both inputs (see [Sizing](#sizing));
- a `storageClassName` that is not a DNS subdomain, the empty string included;
- a `priorityClassName` that is empty, not a DNS subdomain, or in the `system-` prefix Kubernetes
  reserves for its own `system-cluster-critical` and `system-node-critical`;
- no `clientNamespaces`, and an entry of any namespace list that is not a DNS label or repeats an
  earlier one, named by its index;
- either credential without `tailnet`: `tailnetAuthKey is given without tailnet, the only part of
  the hub that joins the tailnet` or `tailnetIdentity is given without tailnet, the only part of
  the hub that joins the tailnet`;
- neither credential with `tailnet`: `tailnet requires exactly one of tailnetAuthKey and
  tailnetIdentity`;
- both credentials with `tailnet`: `tailnetAuthKey and tailnetIdentity cannot both be given with
  tailnet`;
- an invalid `tailnetIdentity` field: `tailnetIdentity.clientId must be nonempty and contain no
  whitespace, control characters, '?' or '&'`, `tailnetIdentity.audience must be nonempty and
  contain no whitespace or control characters`, or `tailnetIdentity.googleServiceAccount must be
  <account>@<project>.iam.gserviceaccount.com with valid Google IAM account and project ids`.
  Each ID has 6 to 30 characters: a lowercase letter first, a lowercase letter or digit last,
  and only lowercase letters, digits and hyphens between them;
- of `tailnet`: a `serviceName` or `tailnetDnsName` outside its rule, no `tags` or a tag outside
  Tailscale's rule, `replicas` below 2, and no listener in either place; a listener in both places
  (`listener` and `tailnet.listener`); of the listener, each refusal naming the path it is declared
  at: no `machineId` without `tailnet`, a `machineId` the shared machine-id rule refuses, an empty
  `nkey`, a `seedSecretName` that is not a DNS subdomain, a `seedSecretKey` that is no Secret's
  key (letters, digits, `-`, `_` and `.`, at most 253 characters, and neither `.` nor `..` nor
  one that begins with `..`), these three only without `natsAudience`, no `clientNamespaces` without `tailnet` and an entry that is not a DNS label
  or repeats an earlier one, an `allowedHosts` entry refused as `gcp:NatsHub`'s
  `listener.allowedHosts` entries are, a `senderMessagesPerMinute` outside 1 to 60000, a
  `senderMessageBurst` below 1 or without `senderMessagesPerMinute`, a `consumerNames` other than
  `fixed` or `fresh`, and a `cpu` or `memory` at which Autopilot would not run the listener pod as
  rendered (see [Sizing](#sizing)); of a listener with `natsAudience`, each naming
  `<l>.natsAudience`: no `authCallout`, a non-empty `nkey`, `seedSecretName` or `seedSecretKey`
  beside it, an audience holding whitespace or a control character anywhere, as an `oidcAudience`
  may not (the broker trims its own `BROKER_NATS_K8S_AUDIENCE`, so a token for an audience with
  leading or trailing whitespace would never verify), and one equal to the listener's own
  `oidcAudience` (the listener receives its callers' tokens for that audience, and the auth service
  admits a token by its account alone) or to its `oidcIssuer` (on GKE the cluster's API server
  takes its issuer's URL as an audience, so the NATS token would be spendable there and a token
  minted for the API server a bearer the auth service admits), and then a `machineId` holding a
  space, `*`, `>`, `/`, `=` or a control character, or the id `-`, naming `<l>.machineId`; of a listener
  that requires a credential (the hub's own `listener`, or a `tailnet.listener` with
  `clientNamespaces`): no `oidcIssuer`, `oidcAudience` or `oidcAccounts`, an `oidcIssuer` that is
  not an https URL with a host and no user, query or fragment, an `oidcAudience` holding whitespace
  or a control character, an `oidcAccounts` entry that is not `system:serviceaccount:<namespace>:<name>`
  or repeats an earlier one, and any `allowedHosts`; of a `tailnet.listener` with no
  `clientNamespaces`, any of `oidcIssuer`, `oidcAudience` and `oidcAccounts`;
- no `users` without a session listener, and a user refused as
  [The hub's users](docs/nats-hub.md#the-hubs-users) lists, a user whose machine id gives the
  session listener's durable among them, with a seed or with `natsAudience`; a listener with a seed
  has a user named after its machine id, so its `machineId` that is no valid NATS user name, such
  as a dotted one, is refused naming the input that declares the listener, `listener` or
  `tailnet.listener`, as `listener "envoy.hub": name must match ^[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?$`,
  though the shared machine-id rule takes it. A listener with `natsAudience` has no user, so a
  dotted `machineId` is taken there, as the auth service takes it.

Once each Pulumi input resolves, before any child takes it, it refuses a blank or
whitespace-only `kubeconfig` or `tailnetAuthKey`, or one holding an nkey seed, naming the input and
never echoing it.

### Its own Kubernetes provider

pulumi-kubernetes replaces a ConfigMap whose `data` changes unless its provider sets
`enableConfigMapMutable`, and it replaces a named object by deleting it before it creates the new
one. A users change rewrites the chart's ConfigMap, so under a provider without that setting it
would delete the ConfigMap under three running servers, and a hub pod scheduled in that window
could not mount its configuration. Only a provider the component builds can promise the setting,
so the hub takes `kubeconfig` and builds `<n>-kubernetes` from it, with `enableConfigMapMutable`
and `enableServerSideApply` both on, as `gcp:Dispatch` builds its own. Pass the hub no provider:
it requires none, and it creates every resource, the chart's included, through the one it builds.

The kubeconfig's identity is the one the deployment acts as in the cluster, so it needs the grants
[Before the first deployment](#before-the-first-deployment) lists. A kubeconfig that runs an exec
plugin, such as GKE's `gke-gcloud-auth-plugin`, needs that plugin on the machine that runs Pulumi.
The Kubernetes provider reads the chart from the local file the envoy-infra plugin supplies.
Rendering needs no access to the chart repository.

### The tailnet hosts

Each host pod of the Deployment `<n>-tailnet` runs every container as uid 999, the listener
image's own user, with no privilege escalation and every Linux capability dropped:

- `tailscale-state`, an init container that creates tailscaled's state directory on the pod's
  `emptyDir`;
- `tailscale`, Tailscale's containerboot in userspace, which logs in once with `tailnetAuthKey` or
  by the federated identity with `tailnetIdentity`. The node takes its pod's name and `tags`.
  It keeps its state on the `emptyDir`, so every new pod is a new node, and serves `serve.json`.
  It never advertises the Service by itself (`TS_EXPERIMENTAL_SERVICE_AUTO_ADVERTISEMENT=false`).
  Its readiness probe passes only while the advertiser's ready file exists, so the rollout and
  the budget count only hosts that serve the tailnet. Its preStop hook drains the Service from
  the node (bounded at 5 seconds), waits 20 seconds for clients to move to another host, and
  logs the node out (bounded at 5 seconds);
- `advertiser`, a script on the Tailscale image, which advertises `svc:<tailnet.serviceName>` as
  soon as the pod's node may advertise it. It writes the ready file once the node's
  `service-host` capability lists the Service, which is the tailnet's approval. A node
  advertised and not approved for 120 seconds is drained and, 15 seconds later, advertised again,
  the bound doubling up to 960 seconds: a node that advertised before the Service existed is never
  approved until it advertises anew. It exits at once on its SIGTERM, so it never holds the pod to
  the grace period.

With `tailnetIdentity`, containerboot reads `TS_CLIENT_ID` and `TS_AUDIENCE`, not `TS_AUTHKEY`.
The component sets `TS_CLIENT_ID` to `<clientId>?ephemeral=true&preauthorized=true`, adding both
attributes itself, and `TS_AUDIENCE` to `audience`. Containerboot gets the pod's Google identity
token from the GKE metadata server as the account named in the ServiceAccount's
`iam.gke.io/gcp-service-account` annotation. There is no stored auth key to expire or re-mint.

Nothing drains a host when NATS or the session listener is out of reach. A listener fault leaves
the hub's port 4222 on the tailnet, which is what the split is for. A listener that is down is
read from its own pod instead (see [Metrics and alerts](#metrics-and-alerts)).

The pod's termination grace period, 60 seconds, holds the tailscale side alone: the preStop hook's
30 seconds and then containerboot's own 25, 55 seconds together. The hosts spread one per node and
one per zone, held hard, with `minDomains` the lesser of `replicas` and 3. With
`priorityClassName`, every host names the class.

### The session listener

The Deployment `<n>-listener` runs Envoy's session listener as a workload of its own, in one pod,
rolled with `maxUnavailable: 0` and `maxSurge: 1`, or recreated with `pulumi.com/skipAwait: "true"`
under `<l>.replaceUnderHold: true` (below). The listener is declared once, as `listener`
or as `tailnet.listener`, and the hub renders the same objects either way but for the listener
container's token check, which a listener declared as `listener` always carries (below); `<l>`
stands for the path it is declared at. The pod runs under the ServiceAccount
`<n>-listener`, which automounts no token, since the listener calls no Kubernetes API. It runs as uid
999, the listener image's own user, with no privilege escalation and every Linux capability
dropped, and with `priorityClassName` it names the class. Its one container, `listener`, runs
`<l>.image` at `<l>.cpu` and `<l>.memory` (`500m` and `1Gi`
by default). With a seed, the NATS seed is mounted read-only at `/var/run/secrets/envoy/nats-seed`,
from the consumer's Secret by reference, with `defaultMode: 0440`, and the pod's `fsGroup` is 999,
the group the listener runs as: the kubelet gives the Secret's file to root and to group 999, so
the file is root's with mode `0440`, the listener reads it through its group, others cannot, and
nobody can write it. That is the mount a seed reader that checks the file's mode accepts for a
non-root reader of a root-owned file: readable by its group, closed to group write and to others.
The pod then also runs `seed-stat`, an init container that prints the file's type, owner, group
and mode before the listener starts ([What a mounted seed shows](#what-a-mounted-seed-shows)).
With `<l>.natsAudience` the pod mounts no Secret and runs no `seed-stat`: its one volume,
`nats-token`, projects one token of `<n>-listener` for `<l>.natsAudience`, with
`expirationSeconds: 3600`, read-only at `/var/run/secrets/envoy/nats-token`, and the kubelet
rewrites it before it lapses (below), and its pod sets no `fsGroup`.

A listener that requires a credential, one declared as `listener` or given `clientNamespaces`, must
run `legion-envoy-v30.32.0` or later. That release is the first whose listener reads
`ENVOY_OIDC_ACCOUNTS`; an older listener reads `ENVOY_OIDC_ISSUER` and `ENVOY_OIDC_AUDIENCE`, so it
requires a bearer, but takes no account list, and admits every subject the issuer signs a token
for the audience: any pod of a client namespace could then call `/v1` as any session. The
component cannot refuse an older image itself: `<l>.image` is a digest, and no input, label or
version it reads says which release built it, so this line is the guard. A listener with no
credential, a `tailnet.listener` with no `clientNamespaces`, runs on any release, unless it connects
to NATS with `<l>.natsAudience` (below).

The listener connects to NATS in one of two modes. With a seed, `<l>.nkey`, `<l>.seedSecretName`
and `<l>.seedSecretKey`, it connects as the user the hub renders for it, named after
`<l>.machineId` and granted `core.ListenerPermissions` for it, whose key is in `auth_users`, so beside
`authCallout` it never reaches the auth service. With `<l>.natsAudience`, which needs
`authCallout`, it presents the projected token above to the auth service as user `service`, and
the hub renders no user for it: `auth.conf` holds no `listener "<l.machineId>"` user and
`auth_users` no key of it. Its durable `listener-<l.machineId>` stays reserved all the same, so a
user of `users` whose machine id gives that durable is still refused. Its machine id names no NATS
user, so a dotted one is taken, as the auth service takes it, while one holding a space, `*`,
`>`, `/`, `=` or a control character, or the id `-`, is refused, since no `BROKER_NATS_SERVICES`
entry can name it: the broker cuts an entry at its first `=` and splits the part before it into
three parts at `/`, and reads a machine id of `-` as none. The auth service admits the listener as
`listener/<l.machineId>`, with the listener's grant for that machine id, only where four things
hold:

- the broker's `BROKER_NATS_SERVICES` lists the listener's account as a listener of that machine
  id, with `*`: `listener/<l.machineId>/*=system:serviceaccount:<namespace>:<n>-listener`. With
  `-` in place of `*` the auth service refuses the connection, since it cannot hold a listener's
  grant to projects. The grant it answers is the whole listener grant, held to no project, as the
  seeded listener's user is;
- `<l>.natsAudience` is the broker's `BROKER_NATS_K8S_AUDIENCE`. The component cannot read the
  broker's setting. It refuses an audience holding whitespace or a control character anywhere, as
  it refuses one in `<l>.oidcAudience`: the broker trims its own audience, so one with leading or
  trailing whitespace would never verify. It refuses one equal to `<l>.oidcAudience`, since the
  listener receives its callers' tokens for that audience and the auth service admits a token by
  its account alone, and one equal to `<l>.oidcIssuer`, since on GKE the cluster's API server takes
  its issuer's URL as an audience, so the NATS token would be spendable there and a token minted
  for the API server would be a bearer the auth service admits. The component does not compare
  `<l>.natsAudience` with the hub cluster's own issuer, which is not an input, unless
  `<l>.oidcIssuer` is that issuer, and a `tailnet.listener` with no `clientNamespaces` takes no
  `<l>.oidcIssuer`: do not give the cluster's own issuer as `<l>.natsAudience` either, since on GKE
  its API server takes that URL as an audience too;
- the broker's `BROKER_K8S_OIDC_ISSUER` is the issuer of the cluster the hub runs in, which GKE
  gives as `https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster name>`.
  The auth service picks the verifier of a token by the token's own `iss`, and its one Kubernetes
  issuer is that setting, so it refuses a token of any other cluster. The component cannot read
  this setting either. On a broker of another issuer the update below leaves the listener off
  NATS until it is rolled back: the auth service refuses the new pod's token, and the same update
  has taken the seeded listener's key out of `auth_users`, so the old pod's seed no longer admits
  it either;
- `<l>.image` is `legion-envoy-v32.9.0` or later, the first release whose listener reads
  `NATS_SERVICE_TOKEN_FILE`. An older listener ignores the variable and connects with no
  credential, which a hub with a `sessionUser` admits as that user, with a session's grant, and
  whose connection the auth service refuses on a hub without one. The component cannot refuse an
  older image, for the reason above.

Move a running listener to `<l>.natsAudience` in this order. First add its entry to the broker's
`BROKER_NATS_SERVICES` and let the broker roll out with it, so the entry is live before any
listener presents a token. Then, in one update, set `<l>.natsAudience` and unset `<l>.nkey`,
`<l>.seedSecretName` and `<l>.seedSecretKey`. That update rolls the listener pod onto the token,
and, since `auth_users` loses the listener's key, it changes the hub pods' callout annotation and
restarts them one at a time as well ([Inputs](#inputs), `authCallout`). With `privateProjects` a
listener with `<l>.natsAudience` is taken only where it requires a credential on `/v1`, the hub's
own `listener` or a `tailnet.listener` with `clientNamespaces`; a `tailnet.listener` with no
`clientNamespaces` is refused, naming `tailnet.listener`, since its `/v1` would answer every
project's sessions and messages, a private project's among them, to every caller the tailnet hosts
forward.

The component writes the pod count, one, and no input changes it. Two copies would contend for the
one durable `listener-<l.machineId>`: until cybermonklabs/legion#2404 gives the
listener a delivery lease, the second copy waits the listener's bind deadline
(`durableBindDeadline`, 135 seconds) for the durable the first copy holds, then exits, and is
restarted over and over. The rolling update's surge is the one window where two copies exist, and
with `maxUnavailable: 0` and `maxSurge: 1` it is longer than the old pod's stop: the new pod's
listener contends for the durable from the moment its `/v1` opens, right after which it starts
its bind, and the old pod is sent SIGTERM only once the new pod is Ready. The contention therefore
lasts the startup probe's lag behind that open, at most one 10-second period (below), plus the old
pod's 33 seconds, its 5-second preStop wait and its 28-second stop, and what has to hold it is the
new pod's own 135-second bind deadline, counted from its `/v1` open. A new pod that never becomes
Ready leaves the old one serving while the new one restarts on its bind deadline.

With `<l>.replaceUnderHold` the Deployment is recreated instead, so the old pod stops before the
new one starts, and the apply does not wait for the new pod
([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)).

Three more objects carry that pod:

- the Service `<n>-listener`, port 9020 to the pod's port 9020, which each tailnet host's serve
  config forwards the Tailscale Service's port 9020 to and the pods of `<l>.clientNamespaces`
  dial, at `http://<n>-listener.<namespace>.svc.cluster.local:9020`;
- the NetworkPolicy `<n>-listener`, an Ingress policy on the listener's pods with one rule per
  source: TCP 9020 from the tailnet entry's pods with `tailnet`, then TCP 9020 from the pods of
  each `<l>.clientNamespaces` namespace when it names one. A hub with neither is refused. Every
  other port of that pod is admitted to nobody;
- the PodDisruptionBudget `<n>-listener`, `maxUnavailable: 1`, so a node drain or an Autopilot
  upgrade moves the one pod rather than stalling on it.

The listener runs as machine `<l>.machineId`, `tailnet.serviceName` by default with `tailnet` and
required without it, and binds `0.0.0.0`, the address its own Service reaches it at. It connects
to NATS at `serviceUrl` with `ENVOY_ALLOW_REMOTE_NATS=1`.
`ENVOY_NATS_REPLICAS` and `ENVOY_STREAM_MAX_BYTES` are set exactly when `natsReplicas` and
`streamMaxBytes` are. `ENVOY_SENDER_MESSAGES_PER_MINUTE` and `ENVOY_SENDER_MESSAGE_BURST` are set
exactly when `<l>.senderMessagesPerMinute` and `<l>.senderMessageBurst`
are ([The listener's sender limit](#the-listeners-sender-limit)). Setting, changing or removing
either changes the pod's environment, so the update rolls the pod as above. `ENVOY_CONSUMER_NAMES`
is set exactly when `<l>.consumerNames` is, and a change to it rolls the pod the same way
([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)).
`NATS_NKEY_SEED_FILE` names the mounted seed, or, with `<l>.natsAudience`, `NATS_SERVICE_TOKEN_FILE`
names the projected token, `/var/run/secrets/envoy/nats-token`, in the same place among the
variables. There is no `ENVOY_API_TOKEN`.

How `/v1` admits a caller depends on who reaches the listener:

- **A `tailnet.listener` with no `clientNamespaces`**, which the tailnet hosts alone reach, carries
  `ENVOY_API_ALLOW_UNAUTHENTICATED=1`, which lets the API serve `/v1` off loopback with no
  credential, as it always has. The NetworkPolicy above is what decides who may call `/v1`, and it
  admits the tailnet entry's pods alone. `ENVOY_ALLOWED_HOSTS` is
  `<tailnet.serviceName>.<tailnetDnsName>`, then `<l>.allowedHosts`, and the listener's own `Host`
  check answers 421 to every name that is neither a loopback name or address nor one of them, as
  for `gcp:NatsHub`'s listener ([The hub's listener](docs/nats-hub.md#the-hubs-listener)); it stops
  a page that rebinds its own name, not a caller the NetworkPolicy already admits, which reaches
  `/v1` with `Host: localhost`.
- **The hub's own `listener`, or a `tailnet.listener` with `clientNamespaces`**, which pods of the
  cluster reach, requires a credential of every caller, a tailnet host's included: it carries
  `ENVOY_OIDC_ISSUER`, `ENVOY_OIDC_AUDIENCE` and `ENVOY_OIDC_ACCOUNTS` (`<l>.oidcAccounts` joined
  by commas) in place of the flag, and admits a request only with a projected ServiceAccount token
  `<l>.oidcIssuer` signed for `<l>.oidcAudience`, of a subject `<l>.oidcAccounts` lists; anything
  else gets 401, except a token it cannot yet check (below). A calling pod mounts such a token with
  a projected volume of its own (`serviceAccountToken` with `audience: <l>.oidcAudience`) and sends
  it as `Authorization: Bearer <token>`. The NetworkPolicy then narrows who may try, and is not the
  only guard. The listener renders no `ENVOY_ALLOWED_HOSTS`, since a listener that requires a
  bearer serves `/v1` to any `Host`, so `<l>.allowedHosts` is refused. The listener does not read
  the issuer's discovery document before it starts: it starts, reads the document in the
  background, and answers every projected token 503 with `Retry-After: 1` until it has read it.
  Its pod still needs egress to the issuer, such as GKE's cluster issuer,
  `https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>`:
  without it, or with a wrong `<l>.oidcIssuer`, the pod becomes Ready, the update replaces
  the old pod, and every `/v1` caller then gets that 503. `/healthz`'s `oidc` field reads `false`
  and `envoy_listener_oidc_issuer_discovered{issuer="cluster"}` reads `0` while the listener has
  not read the issuer. None of the probes below reads either, and this component renders no scrape
  of the listener's `/metrics` (its one `PodMonitoring` scrapes the hub's NATS pods), so the
  deployment that runs the listener adds a scrape of the listener's `/metrics` on 9020, which takes
  no credential, and an alert on that gauge reading `0`: without them nothing shows this state.

Three probes read the pod's own loopback, two routes between them:

- startup, `/bin/sh -c` of
  `curl -fsS --max-time 5 http://127.0.0.1:9020/metrics | grep -q '^envoy_active_interests '`
  every 10 seconds, with a 6-second timeout and 60 failures allowed: ten minutes for `/v1` to
  open, after which the kubelet restarts the container. `/v1` answers 503 `service starting`
  until its gate opens, and a listener that requires a credential refuses it to the probe, which
  holds none, while `/metrics` takes none. The listener writes the sample line
  `envoy_active_interests <n>` there only once that gate is open and the interest list can be
  served; the pattern matches that line and never the gauge's `# HELP` or `# TYPE` line, which
  every scrape carries. The kubelet runs neither of the other two probes, and the pod is not
  Ready, until this one has passed, so a new pod stays out of the Service until its `/v1`
  serves, and the rolling update keeps the old pod serving until then (under
  `<l>.replaceUnderHold` the Deployment is recreated instead). `/v1` opens without
  waiting for the durable consumer, which the old pod holds until it stops, so the gate cannot
  wait on the old pod. The listener writes the sample this way since `legion-envoy-v29.15.0`; an
  older listener writes it from its first answer, so there the probe passes at that answer, as
  the `/livez` startup probe before it did;
- liveness, `curl -sS -o /dev/null --max-time 8` of `http://127.0.0.1:9020/livez` every 10
  seconds, 6 failures allowed. The listener answers `/livez` 204 and reads no bus for it, and
  without `-f` curl exits 0 whatever the HTTP status, so any answer keeps the container running
  and only a minute of no answer at all restarts it;
- readiness, the same `curl -sS` of `/livez` every 10 seconds, 3 failures allowed, so only 30
  seconds of no answer at all takes the pod out of the Service. Readiness and liveness are
  status-blind, so a fault of the hub, which every pod shares, neither takes the one pod out of
  the Service nor restarts it.

The pod's preStop waits 5 seconds, the time its removal from the Service's endpoints takes to
reach every node's proxy, so a connection a node still forwards is still answered. That wait and
the listener's own stop of 28 seconds are 33 seconds together, inside the pod's grace period of
40 seconds, which leaves a margin of 7 seconds (`listenerGraceMargin`). The margin covers the
kubelet's own latency between the preStop hook's return and SIGTERM, the container's teardown
and a late tick on a loaded node. It does not cover a listener that runs over its own deadlines.
A hung pod holds its durable for the whole grace. The replacement's 135-second bind deadline
(`durableBindDeadline` in `cmd/listener/durable.go`) counts from its `/v1` open, right after
which the listener starts the bind, so what has to stay under it is the startup probe's lag
behind that open plus the old pod's stop. At a grace of 40 seconds that lag may be up to 95
seconds, and the probe's 10-second period keeps it at most 10.

One pod has one cost: while that pod is unready or restarting, the listener's port 9020 refuses
connections, the Tailscale Service's included. Port 4222 stays up through it, which is what the
split is for.

### The protected StatefulSet

A change to a StatefulSet's `volumeClaimTemplates`, `selector`, `serviceName` or
`podManagementPolicy` makes pulumi-kubernetes replace it, which stops all three servers at once. The
chart's one transform therefore protects the StatefulSet `<n>` with Pulumi's own `protect`, and
protects nothing else. A change of `diskSizeGb` or `storageClassName`, or a chart version that
changes one of those fields, makes the preview plan to replace the StatefulSet and fail, because it
is protected; nothing is applied. Pod-template changes (an image, a size, the session user, the
callout's lines, the priority class, the file store's limit) are updates, which roll the pods one
at a time, and are not affected.

The StatefulSet's claim template is fixed once Kubernetes has created the StatefulSet, and the
running claims, `<n>-js-<n>-0`, `-1` and `-2`, never follow a template change, so `diskSizeGb`
alone grows no disk. Grow the disks first, then bring the program's StatefulSet to the new size
without replacing the running pods, and raise the file store's limit after it, as an update of its
own that rolls them:

1. Check that the claims' StorageClass allows expansion:
   `kubectl get storageclass <class> -o jsonpath='{.allowVolumeExpansion}'` prints `true`
   (`kubectl -n <namespace> get pvc <n>-js-<n>-0 -o jsonpath='{.spec.storageClassName}'` names the
   class). Kubernetes never shrinks a claim, so a smaller `diskSizeGb` cannot be applied.
2. Expand each claim to the new size:

   ```sh
   for i in 0 1 2; do
     kubectl -n <namespace> patch pvc <n>-js-<n>-$i --type merge \
       -p '{"spec":{"resources":{"requests":{"storage":"<new>Gi"}}}}'
   done
   ```

   and wait until `kubectl -n <namespace> get pvc` shows `<new>Gi` as the capacity of all three.
   The pods keep running.
3. Delete the StatefulSet object alone, leaving its pods and claims running:
   `kubectl -n <namespace> delete statefulset <n> --cascade=orphan`. Until step 5, a hub pod that
   stops is not recreated, so run steps 3 to 5 together.
4. Take the deleted StatefulSet out of the stack's state. Its URN is the line of
   `pulumi stack --show-urns` whose type is `kubernetes:apps/v1:StatefulSet` and whose name ends in
   `<namespace>/<n>`; then `pulumi state unprotect '<urn>'` and `pulumi state delete '<urn>'`.
5. Set `diskSizeGb` to the new size. Without `streamMaxBytes` and `maxFileStoreGb`, the file
   store's limit follows `diskSizeGb` (⌊0.9 × `diskSizeGb`⌋), and the pods carry it in their
   annotation `envoy-infra.sjawhar.dev/max-file-store`: a new limit gives the new StatefulSet another
   pod template, whose controller then replaces the three running pods one at a time rather than
   adopt them. So, in the same update, set `maxFileStoreGb` to the limit the hub runs with now, the
   number in the pods' annotation
   (`kubectl -n <namespace> get pod <n>-0 -o jsonpath='{.metadata.annotations.envoy-infra\.sjawhar\.dev/max-file-store}'`).
   With `streamMaxBytes` set the limit does not follow `diskSizeGb` and nothing needs pinning. Run
   `pulumi preview`: it plans to create the StatefulSet `<n>` and nothing else. Change nothing else
   in the same update. `pulumi up` creates the StatefulSet, protected again, and Kubernetes'
   StatefulSet controller adopts the three running pods, which its selector matches and whose pod
   template it now has, with their claims, whose names its claim template gives.
6. To use the grown disks, raise the limit in an update of its own: set `maxFileStoreGb` to the new
   limit, or remove it to take the default for the new `diskSizeGb`. The preview updates the chart's
   ConfigMap (`max_file_store` in `nats.conf`) and the StatefulSet's pod annotation, and `pulumi up`
   rolls the pods one at a time, each starting on the new `nats.conf`. Every client of a restarted
   server reconnects, and a stream kept at one copy is unavailable while its server restarts.

A `storageClassName` change cannot be made this way, since a claim keeps its class: it takes new
claims, and so a new hub that the streams are moved to.

To delete the hub, a `pulumi destroy` or a program without it, first unprotect the StatefulSet:
`pulumi state unprotect '<urn>'`, with the URN found as in step 4; otherwise the destroy fails on
it. The claims outlive the StatefulSet (the chart sets no claim retention policy, so Kubernetes
keeps them), and with them the JetStream store, until
`kubectl -n <namespace> delete pvc <n>-js-<n>-0 <n>-js-<n>-1 <n>-js-<n>-2` deletes them.

### Before the first deployment

The component creates nothing outside `namespace` and reads only the PriorityClass. Before the
first `pulumi up`:

- The cluster enforces NetworkPolicy, as GKE Autopilot does with GKE Dataplane V2, and has nodes
  in three zones. The policy is what keeps a pod other than the hub's from joining the cluster on
  6222, since the routes carry no credential unless `routeAuthorization` has reached
  `authorization`. It is also what keeps every other pod of the cluster
  off the session listener's `/v1` on 9020 where that listener is a `tailnet.listener` with no
  `clientNamespaces`, which serves `/v1` with no credential at all
  (`ENVOY_API_ALLOW_UNAUTHENTICATED=1`, and the component takes no token input for it). A caller
  the policy admits reaches `/v1` with `Host: localhost`, so the listener's own `Host` check stops
  a page that rebinds its own name and not such a caller. A listener pods of the cluster reach
  requires their tokens as well ([The session listener](#the-session-listener)). A cluster whose
  network plugin does not
  enforce NetworkPolicy accepts both objects and admits every caller, and the deployment looks
  healthy either way. Google Managed Prometheus's managed collection is on, so the `PodMonitoring`
  kind exists.
- `namespace` exists, and so does the PriorityClass `priorityClassName` names, if any.
- The kubeconfig's identity may create, read (get, list, watch), update, patch and delete, in
  `namespace`: Deployments and StatefulSets (`apps`); Services, ConfigMaps, Secrets and
  ServiceAccounts; NetworkPolicies (`networking.k8s.io`); PodDisruptionBudgets (`policy`); and
  PodMonitorings (`monitoring.googleapis.com`). With `priorityClassName`, it may also get that
  PriorityClass (`scheduling.k8s.io`, a cluster-scoped grant). The disk-growth steps above also
  take patching the hub's PersistentVolumeClaims and deleting its StatefulSet with `kubectl`.

With `tailnet`, also:

- With `tailnetAuthKey`, mint a reusable, ephemeral, preauthorized key for `tailnet.tags`. Each
  new pod needs to log in without approval. The tailnet removes the node of a pod that stops
  without its preStop logout.
- The Tailscale Service `svc:<tailnet.serviceName>` exists, with TCP ports 4222 and 9020, and the
  tailnet policy auto-approves the `tags` as its hosts, before `tailnet` is set. A host is ready
  only once approved. The same policy decides which devices reach the Service's 4222 and 9020:
  `gcp:NatsHub`'s [listener](docs/nats-hub.md#the-hubs-listener) and
  [session user](docs/nats-hub.md#the-hubs-users) cautions hold for them as written.
- For a session listener with a seed, declared as `listener` or `tailnet.listener`, the Secret
  `<l>.seedSecretName` in `namespace` holds the listener user's seed under `<l>.seedSecretKey`, its
  public key being `<l>.nkey`. The listener's pod starts only once the Secret exists; the component
  never reads, creates or waits on it.
- For a session listener with `<l>.natsAudience`, the broker that runs the hub's auth service is
  running with `listener/<l.machineId>/*=system:serviceaccount:<namespace>:<n>-listener` in its
  `BROKER_NATS_SERVICES`, `<l>.natsAudience` as its `BROKER_NATS_K8S_AUDIENCE` and the issuer of
  the hub's cluster as its `BROKER_K8S_OIDC_ISSUER`, and `<l>.image` is `legion-envoy-v32.9.0` or
  later ([The session listener](#the-session-listener)). The component reads none of the three
  settings.

With `tailnetIdentity`, the consumer provides the following before the first apply. The component
creates neither the Google IAM binding nor the Tailscale federated identity.

- The cluster runs Workload Identity Federation for GKE. Autopilot always runs it.
- The Google service account `googleServiceAccount` exists and grants
  `roles/iam.workloadIdentityUser` to
  `serviceAccount:<cluster project>.svc.id.goog[<namespace>/<n>-tailnet]`.
  GKE gives the account's tokens to every container in the pod: `tailscale`, `advertiser`, and
  the `tailscale-state` init container. Each container could mint auth keys for `tailnet.tags`
  and get an access token for any IAM role the account holds. Use an account made only for this
  federation, with no IAM roles.
- A Tailscale federated identity with client ID `clientId` and audience `audience` trusts the issuer
  `https://accounts.google.com` and uses the Google service account's unique ID as the subject.
  It holds the `auth_keys` scope and may mint an auth key for every tag in `tailnet.tags`.

To move a running stack from the key to the identity, meet those three prerequisites first.
Set `tailnetIdentity` and unset `tailnetAuthKey` in one update. The change to the tailscale
container's environment rolls the Deployment with `maxUnavailable: 0` and `maxSurge: 1`.
Each new pod is a new node because its state is on its own `emptyDir`, and each old pod's
preStop hook logs its node out. Pulumi deletes the now undeclared Secret `<n>-tailnet-authkey`
at the end of the update, after the Deployment's rollout. The key you minted remains in
Tailscale until you delete it.

A hub may run without `tailnet` first and take it in a later update. A listener declared as
`listener` stays where it is when `tailnet` arrives: the hosts forward to it, its NetworkPolicy
gains the tailnet hosts' rule, its machine id stays the one it was given, and it keeps requiring a
token of every caller, the tailnet's clients included.

### Sizing

Without `streamMaxBytes`, each claim is 10 GiB (`diskSizeGb`), JetStream's file store
`⌊0.9 × diskSizeGb⌋` GiB and at least 1 (`maxFileStoreGb`, so 9 by default), and nats-server's
memory `2Gi`.

With `streamMaxBytes` L, the sizes follow the measurements of the listener's notification stream
in sjawhar/legion#2362 ("Sizing of ENVOY_STREAM_MAX_BYTES"): a stored message's mean size,
1,682,300 / 809 bytes (16,823 bytes per second over 8.09 messages per second); 172.9 bytes of heap
per retained message id in the stream's duplicate map; 1 GiB for the KV buckets; and 10% of the
limit for the Raft log. nats-server's idle memory is 38,486,016 bytes, its resident memory once a
three-server JetStream cluster of nats-server 2.15.1 formed.

- `maxFileStoreGb` holds S = 1.1 × L + 1 GiB, in GiB: ⌈S⌉ by default, and a value below S is
  refused, since JetStream refuses to create a stream past `max_file_store`.
- `diskSizeGb` is ⌈`maxFileStoreGb` / 0.9⌉ by default, and at least `maxFileStoreGb` + 1, so the
  filesystem's own overhead never fills the claim before JetStream's limit holds.
- `natsMemory` holds F = (L / the mean message size × 172.9 bytes + the idle memory) / 0.8: ⌈F⌉
  in whole Gi by default, never below `2Gi`, and a value below F is refused.

For `streamMaxBytes: 44023414784` (41 GiB), S = 1.1 × 41 + 1 = 46.1 GiB, so `maxFileStoreGb` 47
and `diskSizeGb` ⌈47 / 0.9⌉ = 53; the stream holds about 21.17 million messages at that limit,
whose ids take about 3.41 GiB, and with the idle memory over 0.8 F is about 4.31 GiB, so
`natsMemory` is `5Gi`.

nats-server runs with `GOMEMLIMIT` at ⌊80%⌋ of `natsMemory`, in whole MiB, as the chart's README
recommends: `4096MiB` for `5Gi`, `1638MiB` for `2Gi`, `3686MiB` for `4.5Gi`. Without it the Go
runtime lets the heap grow to about twice its live size before it collects, so a live duplicate
map of 3.4 GiB could reach the container's limit and have it OOM-killed; with it the runtime
collects before the heap reaches the limit, which is why F divides by 0.8.

Autopilot sizes a pod by its containers' sum, so the component holds each pod to Autopilot's
general-purpose bounds for a pod with neither pod anti-affinity nor the safe-to-evict annotation,
which none of the hub's pods carries (they spread by topology spread constraints alone): at least
`250m` and `512Mi`, the minimum on a cluster without bursting (one with bursting runs pods from
`50m` and `52Mi`), between 1 and 6.5 GiB of memory per CPU, and at most 30 CPU and `110Gi`
([Autopilot resource requests](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests)).
`gcp:Dispatch`'s pods carry pod anti-affinity, so their floor is `500m` instead. The tailnet host
pod has no sized input at all: its two fixed containers, the tailscale container's `250m` and
`512Mi` and the advertiser's `50m` and `64Mi`, make `300m` and `576Mi`, which clears the floors,
the ratio and the ceilings. The hub pod counts nats-server with the reloader's `50m`
and `64Mi` and the exporter's `50m` and `128Mi`, so `5Gi` at the default `natsCpu` of 1 makes a
pod of `1100m` and `5312Mi`, about 4.7 GiB per CPU, and a larger `natsMemory` may need `natsCpu`
raised with it: the refusal names `natsCpu` then. The listener pod holds the listener container
alone, so `<l>.cpu` and `<l>.memory` are that pod's whole request and
meet the floors, the ratio and the ceilings on their own. Each of those two refusals names the
listener pod and the input: `<l>.cpu` or `<l>.memory`, with `<l>` the path the listener is
declared at, `listener` or `tailnet.listener`.

### Metrics and alerts

Each hub pod's exporter runs with the chart's arguments (`-jsz=all -prefix=nats` among them) and
serves one series per stream for each server holding a copy of it, labelled with the server's and
the stream's names; it has no metric of whether a copy is current. An alert on a stream with fewer
than three current copies therefore counts the servers whose copy's `nats_stream_last_seq` equals
the stream's highest; a KV bucket is the stream `KV_<bucket>`, so the same query covers it. The
PodMonitoring drops every series named `nats_consumer_*`, each of which names a JetStream consumer,
but those of the OSS Verify find-index runner's consumer, `ossv-find-builder`, whose name carries
no project's text and which it keeps without their `consumer_desc`, so no other consumer's series
reaches Managed Prometheus; `-jsz=streams` would serve none of them, but no
`nats_stream_limit_bytes` or `nats_stream_limit_messages` either.
[Metrics and alerts](docs/nats-hub.md#metrics-and-alerts) in `docs/nats-hub.md` gives the metric
names, their labels and the PromQL. A pod that is down, a hub pod (container `nats`), a tailnet
host (container `tailscale`) or the session listener's pod (container `listener`), is read from
Cloud Monitoring's `kubernetes.io/container/*` metrics, which GKE reports whether or not the pod's
exporter runs.

### Outputs

`serviceUrl` is `nats://<serviceName>.<namespace>.svc.cluster.local:4222`; `podSelector` the hub
pods' selector labels, `app.kubernetes.io/name: nats`, `app.kubernetes.io/instance: <n>` and
`app.kubernetes.io/component: nats`, so a Service the consumer owns can select them;
`statefulSetName` is `<n>`. With `tailnet`, `tailnetNatsUrl` is
`nats://<tailnet.serviceName>.<tailnetDnsName>:4222` and `tailnetEnvoyUrl`
`http://<tailnet.serviceName>.<tailnetDnsName>:9020`; without it, both are null.

### YAML example

```yaml
resources:
  hub:
    type: envoy-infra:gcp:ClusteredNatsHub
    properties:
      kubeconfig: ${kubeconfig}
      namespace: envoy
      name: envoy-nats
      serviceName: envoy-nats
      natsImage: example/nats@sha256:<digest>
      reloaderImage: example/nats-server-config-reloader@sha256:<digest>
      exporterImage: example/prometheus-nats-exporter@sha256:<digest>
      natsReplicas: 3
      streamMaxBytes: 44023414784
      priorityClassName: example-critical
      clientNamespaces: [envoy, dispatch]
      users:
        - name: example-host-a
          nkey: <public key>
          machineId: example-host-a
      sessionUser:
        name: example-sessions
        nkey: <public key whose seed nobody keeps>
      tailnet:
        serviceName: envoy-hub
        tailnetDnsName: example-tailnet.ts.net
        tags: [tag:example-hub-host]
        tailscaleImage: example/tailscale@sha256:<digest>
        listener:
          image: example/envoy@sha256:<digest>
          nkey: <public key>
          seedSecretName: envoy-hub-listener-seed
          seedSecretKey: nats-seed
      tailnetAuthKey: ${tailnetAuthKey}
```

For the identity mode, replace the `tailnetAuthKey` line with these properties:

```yaml
      tailnetIdentity:
        clientId: "<client-id>"
        audience: "<audience>"
        googleServiceAccount: example-hub@example-project.iam.gserviceaccount.com
```

The hub takes no `providers` option. Its listener runs as machine `envoy-hub`, the default from
`tailnet.serviceName`, and clients on the tailnet reach `nats://envoy-hub.example-tailnet.ts.net:4222`
and `http://envoy-hub.example-tailnet.ts.net:9020`.

## gcp:Dispatch

`envoy-infra:gcp:Dispatch` deploys one private Autopilot cluster, its VPC and Cloud NAT, a
private-IP Cloud SQL for PostgreSQL instance, and the app Deployment `<hostname>`, which
runs `envoy-dispatch` beside the Cloud SQL Auth Proxy native sidecar.
The front door Deployment `<hostname>-tailnet` uses Tailscale to host `svc:<hostname>`.
The listener Deployment `<hostname>-listener` runs `envoy-listener` alone.
With `mergeWindowImage`, a separate Deployment runs the conflict worker.
`mergeWindowRepos` names the repositories whose merge window Dispatch runs.
It defaults to an empty list, which leaves the window off even if the worker runs.
`mergeWindowQueueCaps` gives each of those repositories its merge queue cap, and no repository has one by default.
Tailscale Serve on the front door is the tailnet ingress on port 443, and proxies to the app's
ClusterIP Service on port 8766, which also serves Dispatch's API in-cluster to the namespaces
`allowedNamespaces` names; a NetworkPolicy refuses every other namespace. The front door's SOCKS5
Service on port 1055, which only a deployment without `natsInCluster` has, and the listener's
Service on port 9020 are reachable only from the workloads their own policies name: the app and
the listener may dial the proxy, and the app alone may dial the listener. The front door is built
only where the tailnet inputs are set: with that whole group unset the component builds none, and
Dispatch is then reached at `publicOrigin`, whose entrance is the deployment's own (the public
origin, below), or, without it, at the app's own Service inside the cluster, by the namespaces
`allowedNamespaces` names alone (the sandbox, below).
Beside the front door, `publicOrigin` is a load balancer's address that Dispatch serves as its canonical address, and the tailnet name stays served ([Moving from the tailnet address to a load balancer's address](#moving-from-the-tailnet-address-to-a-load-balancers-address)).
With `clusterOnly` it deploys the cluster,
its VPC and Cloud NAT alone and none of the rest. The cluster and the Cloud SQL instance are the
component's own unless `existingCluster` or `existingDatabaseInstance` names one that another
program makes ([A cluster and a database instance the component does not
make](#a-cluster-and-a-database-instance-the-component-does-not-make)). The table below says which
resources each of those is, the sandbox and the public origin in the paragraph under it.

| Resource | Purpose | With `clusterOnly` |
| --- | --- | --- |
| VPC, subnetwork, router and Cloud NAT | Private Autopilot nodes can pull images and reach the tailnet control plane without public node addresses. The Cloud NAT gives each node 1,024 ports at least and more on demand, up to 65,536 (dynamic port allocation, with endpoint-independent mapping off). | Built |
| Private services access range and connection | Cloud SQL receives a private IP on the component's VPC. | Not built |
| Autopilot cluster | Enables the Secret Manager add-on, Secret Sync with rotation (GKE 1.33 or later; a new Secret Manager version reaches a synced Kubernetes Secret whose SecretProviderClass reads `versions/latest` without an apply), and Workload Identity. With `rbacSecurityGroup`, it names that security group for Google Groups for RBAC. | Built |
| Cloud SQL instance, database, user and generated password | PostgreSQL 18 by default (`databaseVersion`), private IP only, automated backups and point-in-time recovery. | Not built |
| Kubernetes namespace (not with `existingNamespace`), ServiceAccounts `<hostname>` and `<hostname>-listener`, Secrets, ConfigMap and SecretProviderClass | The app's account, `<hostname>`, which Workload Identity lets mount the NATS seed, or whose projected token for `natsAudience` the NATS auth service admits, and whose projected token the app presents to the listener, and the listener's own, `<hostname>-listener`, which Workload Identity lets mount the seed, or whose projected token for `natsAudience` the NATS auth service admits, and which holds nothing else, so no listener pod carries the app's account; the generated application secrets (`<hostname>-dispatch`), the listener's generated bearer in a Secret of its own (`<hostname>-listener`, one key `ENVOY_API_TOKEN`), the Serve configuration (ConfigMap `<hostname>-serve`, rendered from the component's own names and registered after the Tailscale Service), and the NATS seed mount, SecretProviderClass `<hostname>-nats-seed`, which is not registered with `natsAudience` (and, with `azureEmbedKeySecret`, a second SecretProviderClass, `<hostname>-azure-embed-key`, for the Azure embedder's key, and with `chatTokenSecret` a third, `<hostname>-chat-token`, for the answerer's bearer token). | Not built |
| Tailscale Service `svc:<hostname>` | The name every reader reaches Dispatch at, which the component declares itself through the `tailscale` provider it is given: one port, `tcp:443`, no tags, and a comment naming `<hostname>.<tailnetDnsName>`, the tailnet name it serves. It requests no tags because the OAuth client that creates it may not be allowed to set any, and Tailscale refuses a Service whose requested tags that client may not set; the hosts' own `tags` are what auto-approve them as the Service's hosts, and a tailnet policy grants the Service by its name. It is a tailnet resource and no child of the cluster, so it is parented on the component alone, its `protect` follows `deletionProtection` rather than being fixed (a child's explicit `Protect` overrides what it would inherit, so a fixed one could be changed only by a resource transform on the component or a state edit), and it is registered after the Cloud SQL instance. The provider's create is an upsert, so one that already exists under that name is adopted, its comment and ports overwritten; the request carries no tags, and Tailscale's API reference does not say whether the live Service keeps its own ([Moving a stack that declares the Service itself](#moving-a-stack-that-declares-the-service-itself)). | Not built |
| ServiceAccount `<hostname>-tailnet`, Role and RoleBinding `<hostname>-tailnet-tls` | The front door's pods run as an account of their own, which the Role lets `get` and `patch` the one Secret `<hostname>-tailnet-tls` and nothing else (no `create`, since the component creates it, and no `update`, since the pods send merge patches), so neither the app nor the listener, nor the account `serviceAccountSubject` names, can write the certificate. With `tailnetIdentity` the ServiceAccount carries `iam.gke.io/gcp-service-account: <googleServiceAccount>`. The pod does not automount the account's token: only `cert-publish`, which calls the API server, mounts it, so the tailnet-facing `tailscale` and `advertiser` containers hold no credential for the Secret. The RoleBinding names the Role by an output that waits on the Role's ID, so a preview that creates the Role leaves the name unknown and pulumi-kubernetes sends no server-side dry run of the binding, which an account without the `bind` verb would see refused as "not found" while the Role does not exist. | Not built |
| Secret `<hostname>-tailnet-auth-key` (only with `tailnetAuthKey`) | The front door's Tailscale auth key, under `TS_AUTHKEY`. | Not built |
| Secret `<hostname>-tailnet-tls` | The Tailscale Service's certificate, its key and the ACME account key (keys `tls.crt`, `tls.key` and `acme-account.key.pem`), which the front door's pods publish and seed from ([The front door](#the-front-door)). The component declares it with no data and ignores its contents, so a later preview never plans to undo what the pods wrote, and no pod template carries its checksum, so a renewed certificate rolls no pod. | Not built |
| Three ClusterIP Services and three NetworkPolicies (two Services with `natsInCluster`) | Dispatch's API on port 8766, to the `allowedNamespaces` and the front door; the front door's SOCKS5 proxy on port 1055, to the app and the listener, neither the Service nor that rule rendered with `natsInCluster`, which leaves the front door's policy admitting nothing; the listener's API on port 9020, to the app. Each policy admits those sources alone among pods (Kubernetes still admits each pod's own node). | Not built |
| Three Deployments | The app at `replicas` pods, the front door at `frontDoorReplicas` (2 by default) and the listener at `listenerReplicas` (1 by default), each `Recreate` at one pod and `RollingUpdate` (`maxUnavailable: 0`, `maxSurge: 1`) above one, by its own count. With `replaceUnderHold: true`, the app and the listener are `Recreate` at any count, with no `rollingUpdate` block, and carry `pulumi.com/skipAwait: "true"`; the front door keeps its strategy ([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)). Every pod carries required pod anti-affinity on `kubernetes.io/hostname` and a `topology.kubernetes.io/zone` spread with `minDomains: 2`, both over its own Deployment's pods, and every serving container a startup and a liveness probe ([The pods](#the-pods)). The app's pre-stop wait and termination grace period are `preStopSeconds` and `terminationGracePeriodSeconds`, 5 and 35 seconds by default, around the stop it is built for; the listener has a five-second pre-stop wait and a 40-second grace period for its own. The front door has 60 seconds, for its drain ([The front door](#the-front-door)). Every container has equal requests and limits. A pod template whose Deployment has no PodDisruptionBudget carries `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`; one whose Deployment has a budget does not. | Not built |
| Up to three PodDisruptionBudgets | `<hostname>` with `appPdbMinAvailable`, `<hostname>-tailnet` with `frontDoorPdbMinAvailable` and `<hostname>-listener` with `listenerPdbMinAvailable`, each over its own Deployment's pods (`app=<name>`) alone, with that `minAvailable` and Kubernetes' default `unhealthyPodEvictionPolicy`, so a drain cannot take that workload below that many ready pods. | Not built |
| With `mergeWindowImage` only: Deployment, ClusterIP Service and NetworkPolicy `<hostname>-merge-window` | The merge window's conflict worker, `envoy-merge-window` from the image `mergeWindowImage` pins by digest: one pod (16 CPU, 32Gi of memory and 1Gi of ephemeral storage, `Recreate`, probes on `/livez`; at 16 CPU the worker answered one base of cybermonklabs/legion, 14,960 questions, and one of the deployment repository, 8,871 questions, within the evaluator's 5-minute ask bound in each of four runs of each repository, as it did in three more runs on legion bases of 22,318 and 23,079 questions (eleven runs in all), each with a maintenance pass inside the base: `dispatchMergeWindowPod`) that runs as the image's non-root user with a read-only root filesystem, mounts no account token, and holds no Dispatch secret, since each request carries the fetch token it needs. Like the pods of the three Deployments above, it names `priorityClassName` when that input is set, carries the required anti-affinity on `kubernetes.io/hostname` and the `topology.kubernetes.io/zone` spread over its own Deployment's pods, and, with no PodDisruptionBudget, `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`. Its clones live on a generic ephemeral volume of 20Gi at `/var/lib/merge-window`, made and deleted with the pod by the cluster's default StorageClass, because Autopilot rejects a pod with more than 10Gi of ephemeral storage, an `emptyDir` included. The Service serves port 8780 and the policy admits the app's pods alone, since the worker's API has no authentication of its own. The app's `DISPATCH_MERGE_WINDOW_WORKER_URL` is `http://<hostname>-merge-window.<namespace>.svc.cluster.local:8780`. A non-empty `mergeWindowRepos` also renders `DISPATCH_MERGE_WINDOW_REPOS` in the app pod, with the entries joined by commas in input order, and a non-empty `mergeWindowQueueCaps` renders `DISPATCH_MERGE_WINDOW_QUEUE_CAPS` there, its `owner/name=<cap>` entries in the order of the names. The component renders no image pull secret, and the release's first push creates the GHCR package `ghcr.io/cybermonklabs/legion/envoy-merge-window` private, so an organization owner sets that package public after that first push; until then the pod's pull fails and so does the update that renders it. Without `mergeWindowImage`, the worker and the settings are absent. `clusterOnly` refuses `mergeWindowImage`, a non-empty `mergeWindowRepos` and a non-empty `mergeWindowQueueCaps`. | Not built |

Four inputs change what the first four rows register:

- With `existingCluster`, the component registers no Autopilot cluster.
- With `existingDatabaseInstance`, it registers no Cloud SQL instance, database or user. It keeps
  the generated passwords.
- With `regionalNetwork: false`, which only `existingCluster` allows, it registers no subnetwork,
  router or Cloud NAT.
- With `callerOwnsNetworkAdmissionAndSeedIam`, it registers no router, Cloud NAT or private
  services connection ([Network admission and the NATS seed's IAM that another program
  owns](#network-admission-and-the-nats-seeds-iam-that-another-program-owns)).

The VPC is registered in every mode. The private services access range is registered in every
mode but `clusterOnly`, which never had it, and so is its connection, but with
`callerOwnsNetworkAdmissionAndSeedIam`. So the network stays when the component's own cluster
goes, and the Cloud SQL instance keeps its private IP.

The ordering among them is the component's own. The Tailscale Service and the front door's
Deployment are registered after the Cloud SQL instance the component makes, since switching
`databaseAvailabilityType` updates that instance in place and restarts it and the tailnet name
must come back only once the database it fronts is back. With `existingDatabaseInstance` neither
waits for an instance: the component never changes that instance, so nothing of the component
restarts it. The Serve ConfigMap and the front door's Deployment are registered
after the Tailscale Service, since a node that advertises a Service before it exists is not
approved when the Service appears. With `tailnetIdentity`, the front door's Deployment also waits
on ServiceAccount `<hostname>-tailnet` for its Google service account annotation. Without
`natsInCluster` the listener's Deployment waits for the front door's pods and its SOCKS5 Service,
because `envoy-listener` exits when its first bus connection fails
(`packages/envoy/cmd/listener/main.go`). If a listener pod starts before the proxy exists, it
never goes ready and the rollout waits it out. The app's Deployment does not wait for
the front door: `envoy-dispatch` serves without the bus — its `/healthz` readiness reads Postgres
alone, reporting `nats` false meanwhile, and its bus clients connect in the background once the
proxy answers — and during a cutover the front door is deliberately away while the availability
type changes, so the server must come back inside that stop rather than behind the front door. It
still waits for the Cloud SQL instance the component makes, whose connection name is an argument
of the `cloud-sql-proxy` sidecar on its own pod. With `existingDatabaseInstance` it waits only for
the resources that input's value comes from.

The sandbox builds every resource of that table except the front door's: no Tailscale Service
`svc:<hostname>`, no `<hostname>-tailnet` Deployment, Service, NetworkPolicy or ServiceAccount,
no `<hostname>-tailnet-auth-key` or `<hostname>-tailnet-tls` Secret, neither the Role nor the
RoleBinding `<hostname>-tailnet-tls`, and no `<hostname>-serve` ConfigMap. Two Deployments
remain, the app and the listener, each with its Service, its NetworkPolicy and the budget its own
input turns on, and the app's policy admits the `allowedNamespaces` alone. The Secret
`<hostname>-dispatch` holds `DATABASE_URL`, `DISPATCH_SIGNING_KEY` and, unless `sharedAgentToken`
is `false`, `DISPATCH_AGENT_TOKEN`, and nothing else, since the mode takes no sign-in input.
A Dispatch at `publicOrigin` with the tailnet group unset builds what the sandbox builds but for its entrance's two inputs: with `networkEndpointGroupName` the app's Service carries
the `cloud.google.com/neg` annotation, and with `loadBalancerSourceRanges` the app's policy carries
a rule that admits those ranges to port 8766 ([Inputs](#inputs-1)). Its Secret adds
`DISPATCH_SIGNIN_CLIENT_SECRET` with the sign-in inputs.

### A cluster and a database instance the component does not make

Two inputs let the component run in a GKE cluster and on a Cloud SQL instance that another
program makes. A third, `regionalNetwork`, removes the regional part of the component's network
once nothing uses it. With the three unset, the component registers what it registered before
they existed.

`existingCluster` names a GKE cluster by its name and its location, a region or a zone:
`existingCluster: {name: example-cluster, location: us-central1}`. With it, the component
registers no Cluster and creates every Kubernetes object in the named cluster. It still registers
the Network `<hostname>-network`, the GlobalAddress and Connection `<hostname>-services`, and,
while `regionalNetwork` is true, the Subnetwork, Router and RouterNat `<hostname>`. Unset, the
component makes the Autopilot cluster `<hostname>`.

`existingDatabaseInstance` is the connection name, `<project>:<region>:<instance>`, of a Cloud SQL
instance. That is the form of the `databaseInstance` output, so a consumer can pass the
`connectionName` of its own replica. With it, the component registers no DatabaseInstance,
Database or User, and the app pod's `cloud-sql-proxy` sidecar connects to the named instance. It
still registers the network, every RandomPassword under the name it always had, the principal's
Secret Manager grants and every Kubernetes object. Unset, the component makes the Cloud SQL
instance `<hostname>`.

`regionalNetwork`, `true` when unset, controls the regional part of the network: the Subnetwork,
Router and RouterNat `<hostname>` in `region`. The component's own cluster takes its addresses
from that subnetwork, and its private nodes reach the internet through that router and Cloud NAT.
`false` registers none of the three. The Network, the GlobalAddress and the Connection stay as
they are, so the Cloud SQL instance keeps its private IP. Set it to `false`, beside
`existingCluster`, once nothing uses the subnetwork.

`existingCluster` and `existingDatabaseInstance` are independent: a stack can set one of them,
both or neither.

`existingCluster` is a plain object, because the component reads it before it registers anything
(below). The schema cannot mark an object input plain: pulumi-go-provider v1.7.0 serves an object
reference with no plain flag. So a generated SDK shows `name` and `location` as inputs. Pass both
as strings that the program knows. Construct refuses another resource's output there, naming
`existingCluster`, as it does for every plain input. `existingDatabaseInstance` is a Pulumi
input, since a consumer takes it from another resource or stack.

**The lookup.** After its providers check and before it registers anything, the component looks
the named cluster up. It calls `getCluster` as a plain invoke, through the consumer's `gcp`
provider, with the name and the location. It renders the kubeconfig from the endpoint and the CA
certificate that the lookup reports. It builds the issuer from the project, the location that the
lookup reports and the name. These are plain values, so the kubeconfig is known in each preview
of a stack whose Network exists.

**The grant.** Every identity that previews or applies the stack needs `container.clusters.get`
on the named cluster, since the lookup runs in each preview and each update.

**What the lookup refuses.** The component refuses a cluster that Dispatch cannot run in. Each
refusal is a `core.InputError` naming `existingCluster`, after the prefix
`envoy-infra:gcp:Dispatch <name>:`, and nothing registers:

- The lookup fails: `existingCluster: look up cluster <name> in <location>: <error>`.
- No endpoint: `existingCluster: cluster <name> in <location> has no endpoint, which the
  component's Kubernetes provider reaches it at`.
- No CA certificate: `existingCluster: cluster <name> in <location> has no CA certificate, which
  the component's Kubernetes provider trusts its endpoint by`.
- No Workload Identity pool: `existingCluster: cluster <name> in <location> has no Workload
  Identity pool: the pods' principal, and the NATS seed's grant to it, live in that pool`. With
  `natsAudience`, which grants no seed, the message ends `has no Workload Identity pool: the pods'
  principal lives in that pool`.
- The Secret Manager add-on off, while a pod mounts a Secret Manager secret through the add-on's
  CSI driver: `existingCluster: cluster <name> in <location> has the Secret Manager add-on off:
  every pod mounts the NATS seed through it`. With `natsAudience` no pod mounts the seed, and only
  the app's pod mounts a secret through the add-on: `azureEmbedKeySecret` when it is set, and
  `chatTokenSecret` when it is set. The message then ends `has the Secret Manager add-on off: the
  app's pod mounts <inputs> through it`, where `<inputs>` is each of the two that is set, joined
  by `and`. With `natsAudience` and neither of the two, the lookup takes a cluster with the add-on
  off.
- No NetworkPolicy enforcement, which is neither Dataplane V2 (`datapathProvider`
  `ADVANCED_DATAPATH`) nor network policy on: `existingCluster: cluster <name> in <location>
  enforces no NetworkPolicy: its datapathProvider is "<provider>", not ADVANCED_DATAPATH, and its
  network policy is off; the component's NetworkPolicies are its only fence`.

**The network check.** The cluster must run on the component's own Network, the VPC that the
component registers as `<hostname>-network`. The proxy sidecar runs with `--private-ip`, and it
reaches the instance's private address on that network. Once the Network's name resolves, the
component compares it with the last element of the cluster's `network` path. A cluster on another
network fails the preview or the update with `existingCluster: cluster <name> in <location> runs
on network <network>, not on the component's own network <network>: the Cloud SQL proxy reaches
the instance's private address on the component's network`. Pulumi names the Network with a
random suffix when it creates it, so only a stack whose Network exists can name a cluster on it.

**The Kubernetes provider.** With `existingCluster`, the component's Kubernetes provider carries
`clusterIdentifier`, set to the cluster's issuer. pulumi-kubernetes v4.34.2 then replaces the
provider, and so every Kubernetes object on it, only when the identifier changes. It does not
replace the provider when the cluster's CA or endpoint rotates, or when the kubeconfig is unknown
in a preview. pulumi-kubernetes does not use this rule when the identifier is added or removed. So
on the apply that first sets `existingCluster`, the change of the cluster that the kubeconfig names
replaces the provider ([Moving a running stack onto a cluster and a database instance it does not
make](#moving-a-running-stack-onto-a-cluster-and-a-database-instance-it-does-not-make)). The
component's own cluster gives no `clusterIdentifier`, so the provider of a stack without
`existingCluster` keeps the inputs it always had.

The identifier names the cluster by its project, location and name alone. So when another program
deletes the cluster and makes it again with the same name and location, the identifier does not
change: pulumi-kubernetes updates the provider and does not replace it, and Pulumi's state still
holds the Kubernetes objects that the new cluster does not have. An update does not make those
objects again while the state holds them.

**The database.** The component makes neither the database nor the login on an instance that
`existingDatabaseInstance` names. That instance must hold the database `dispatch` and the login
`dispatch`, whose password is the component's generated one. The RandomPassword
`<hostname>-password` keeps that password whatever `existingDatabaseInstance` says, and
`DATABASE_URL` carries it. No output carries the password. A promoted replica of the component's
own instance holds both, with that password.

The proxy sidecar runs with `--private-ip`, so the instance must have a private IP that the
cluster's pods reach. The instance must take its private IP through the private services
Connection of the component's own network. A promoted replica of the component's own instance
does. Cloud SQL gives an instance its private IP through private services access, which is a VPC
Network Peering. VPC Network Peering is not transitive. So a peering with another network does
not let the pods reach an instance that takes its private IP through that network's private
services access
([About private services access](https://docs.cloud.google.com/sql/docs/postgres/about-private-services-access)).

**Inputs refused beside them.** The component refuses each of these by name before it registers
anything:

- `databaseVersion`, `databaseTier`, `databaseAvailabilityType` and `databaseWaitsFor` beside
  `existingDatabaseInstance`, each as `<input> configures the Cloud SQL instance the component
  makes, which existingDatabaseInstance replaces: unset it, or unset existingDatabaseInstance`.
  Each would configure nothing, so the component refuses it instead of ignoring it.
- `regionalNetwork: false` without `existingCluster`, as `regionalNetwork false leaves the
  component's own cluster no subnetwork: set existingCluster, or unset regionalNetwork`.
- `rbacSecurityGroup` beside `existingCluster`, as `rbacSecurityGroup configures the cluster the
  component makes, which existingCluster replaces with a cluster the component does not make: set
  the security group in the program that makes that cluster, or unset rbacSecurityGroup`.
- `existingCluster` and `existingDatabaseInstance` under `clusterOnly`, which also refuses
  `regionalNetwork: false` ([Inputs](#inputs-1)).
- An `existingCluster.name` that is not a GKE cluster name, as `existingCluster.name "<name>" must
  be a GKE cluster name: a lowercase letter, then lowercase letters, digits and hyphens, ending in
  a letter or digit, at most 40 characters`.
- An `existingCluster.location` that is not a region or a zone, as `existingCluster.location
  "<location>" must be a region or a zone, such as us-central1 or us-central1-a`.
- An nkey seed in `existingCluster.name` or `existingCluster.location`, as in every plain string
  input.

Once `existingDatabaseInstance` resolves, the component refuses a seed in it. Then it refuses a
value that is not a connection name, as `existingDatabaseInstance must be a Cloud SQL instance's
connection name, <project>:<region>:<instance>, as its connectionName gives it: a project id, or a
domain-scoped one as <domain>:<project>, a region, and the instance's name, each in lowercase (not
echoed)`. Neither refusal quotes the value, which can come from another stack as a secret.

**Where the pods run.** The lookup checks each cluster feature that the component relies on:
Workload Identity, the Secret Manager add-on where a pod mounts a secret through it, NetworkPolicy
enforcement and the component's own network. It does not check where the pods can run. A
Standard cluster with node auto-provisioning off needs a node pool or a compute class that fits
the pods. A namespace's
`cloud.google.com/default-compute-class` label gives the pods a compute class, with no input here.
The component still holds the app pod to Autopilot's size bounds (`appCpu`, [Inputs](#inputs-1)),
which an Autopilot-mode compute class applies too.

**Outputs.** With `existingCluster`, `clusterName` is the name it gives, `kubeconfig` is the one
rendered from the lookup, and `serviceAccountIssuer` is the cluster's issuer.
`DISPATCH_OIDC_ISSUER` defaults to that issuer. `principal` is built from the pool that the lookup
reports, so a cluster in the same project gives the same principal. With
`existingDatabaseInstance`, `databaseInstance` is that input's value once it resolves.

### Network admission and the NATS seed's IAM that another program owns

`callerOwnsNetworkAdmissionAndSeedIam`, `false` by default, is for a deployment whose other
program owns what admits the component's network to the internet and to Google's services, and
the NATS seed secret's IAM. With it the component registers none of these seven children, and
every other one as it does without it, less any dependency on the seven:

- the Router and the RouterNat `<hostname>`, the Cloud NAT that private nodes reach the internet
  through;
- the Connection `<hostname>-services`, the private services peering. The GlobalAddress
  `<hostname>-services`, the range the peering reserves, stays the component's;
- the NATS seed's grants by name, `<hostname>-nats-seed-accessor` and
  `<hostname>-listener-nats-seed-accessor`;
- the NATS seed's grants by uid, `<hostname>-nats-seed-uid-accessor` and
  `<hostname>-listener-nats-seed-uid-accessor`, whatever `natsSeedGrantsByUid` says.

Nothing the component registers then depends on any of the seven: its own Cloud SQL instance
waits for no peering, and neither the app's nor the listener's Deployment waits for a seed grant.
So the other program must hold them before the component needs them.

The input is for a stack whose Network `<hostname>-network` exists already. The Router, the
RouterNat and the Connection sit on that Network, which Pulumi names with a random suffix when it
creates it and which no output gives, so the other program can put them there only once it
exists. A new deployment applies once without the input, then hands the seven over as below. On
a first apply with the input, nothing would give the component's own Cloud SQL instance a private
services connection or its private nodes a NAT.

The peering must exist before the component creates its own Cloud SQL instance, which takes its
private IP through it; an instance that exists already keeps that IP. Each grant by name must
exist before a pod mounts the seed; a pod that cannot mount restarts until it can. The two
accounts are two members, each under `<pool>`, the cluster's Workload Identity pool as the
`principal` output names it, which is that output without its `/subject/…` part:
`principal://iam.googleapis.com/projects/<project number>/locations/global/workloadIdentityPools/<project id>.svc.id.goog`
for the component's own cluster. By name, the app's is the `principal` output,
`<pool>/subject/ns/<namespace>/sa/<hostname>`, and the listener's is
`<pool>/subject/ns/<namespace>/sa/<hostname>-listener`, which no output gives, so build it from
that known form, and grant each its own member: the app's alone leaves the listener unable to
mount the seed. By uid, each is `<pool>/kubernetes.serviceaccount.uid/<uid>`, the app's with the
`serviceAccountUid` output and the listener's with `listenerServiceAccountUid`. Like every output
of the component, those two resolve only once every child has registered, the app's and the
listener's Deployments' readiness waits included, and those waits need the seed mounted already,
through the grants by name. So the other program holds both members' grants by name before the
apply that sets the input, and its grants by uid follow at its next apply, once the component's
apply has finished and the two outputs hold their uids. Grants that the other program keeps from
an earlier apply need neither step.

A stack that hands the seven to another program sets `retainOnDelete` on them first, through a
transform, and applies that. Then it sets the input. Its next update drops the seven from the
program and from its state and deletes none of them, and the other program imports each by its
cloud id. Without `retainOnDelete`, that update deletes each one.

`natsSeedGrantsByUid`, `true` by default, is the grants by uid alone. `false` registers neither,
and each Deployment that mounts the seed waits for its account's grant by name alone, as before
the grants by uid existed. Every other resource registers as it does with it `true`, less its
dependency on the grants by uid. It changes
nothing with `natsAudience`, where no seed is granted, or beside
`callerOwnsNetworkAdmissionAndSeedIam`. A consumer on a release before the grants by uid sets it
`false` to move to this release without creating them.

Both are plain booleans, and `clusterOnly` refuses both by name. With both unset, the component
registers what it registered before they existed: `gcp/testdata/production-render.golden`, which
holds each request production's calls make, gains only the new output in each call's state.

### Inputs

The schema requires `region` and `hostname` alone. Fourteen inputs that configure Dispatch itself
are optional in the schema, and the resolver is what requires them while `clusterOnly` is off.
Three of them — the digest-pinned images `envoyImage` and `cloudSqlProxyImage`, and `natsUrl` —
every deployment sets, and each missing one is refused by name as it always was. Of
`natsSeedSecret` and `natsAudience`, the pods' NATS credential, every deployment sets exactly one,
and with neither `natsSeedSecret` is refused by name, as `natsSeedSecret is required unless
natsAudience is set` (below). The other nine are two groups, each set whole or left wholly unset:
the tailnet group `tailnetDnsName`, `tags`, `tailscaleImage`, `frontDoorToolsImage` and exactly one
of `tailnetAuthKey` and `tailnetIdentity`, which builds the front door and serves Dispatch at its
tailnet name, and the sign-in group `signInClientId`, `signInClientSecret` and `signInDomain`,
which runs people's browser sign-in. With the tailnet group and `publicOrigin` unset the component
is the sandbox (below). With the sign-in group unset Dispatch takes agent tokens alone and
nobody signs in through a browser: no `DISPATCH_SIGNIN_*` variable is rendered, and the app refuses
every `dsession` cookie, one minted while sign-in was on included, since the deployment's own
`DISPATCH_SIGNING_KEY` goes on verifying such a cookie for its thirty days and nobody is left to
confirm the person is still a member. A personal agent token a person minted in Settings while
sign-in was on keeps acting for that person. With no sign-in nobody can sign in to revoke it,
so revoke those tokens before a stack drops its sign-in inputs. Such a stack also pins an
`envoyImage` built from a cybermonklabs/legion `main` commit at or after this change.
`envoy-dispatch` in an older image exits 1 when it is given
no `DISPATCH_SIGNIN_*` setting, so the app's pods never start.

A group set in part is refused by the per-input refusal, followed by a clause that names every
input of that group still unset. For example, when only `tags` and the credential are missing:
`(the tailnet inputs are set together or not at all; unset: tags,
tailnetAuthKey or tailnetIdentity)`.
The fourteen are optional in the schema because a generated SDK's constructor refuses a nil
required input. A cluster-only consumer, which sets none of them, could not call the component
while they stayed required. `tailnetAuthKey`, `natsUrl`, `natsSeedSecret`, `signInClientSecret`,
`iapAudience`, `databaseWaitsFor` and `existingDatabaseInstance` are Pulumi inputs and may come
from another resource or stack.
`signInClientSecret` is a secret. The tailnet group's two credential inputs are:

| Input | Default | What it is |
| --- | --- | --- |
| `tailnetAuthKey` | with the tailnet group, exactly one of `tailnetAuthKey` and `tailnetIdentity` | A secret: the Tailscale auth key the front door's nodes join with. |
| `tailnetIdentity` | with the tailnet group, exactly one of `tailnetAuthKey` and `tailnetIdentity` | The federated identity the front door's nodes join with: `clientId`, the bare Tailscale federated identity's client ID, `audience`, the audience that identity trusts, and `googleServiceAccount`, the Google IAM service account's email. Each field is a required plain string and none is secret. |

`mergeWindowRepos` is an optional list of GitHub repositories (`owner/name`).
The component renders the list in `DISPATCH_MERGE_WINDOW_REPOS`, in order and separated by commas.
An empty list is the default: the component omits the variable and the merge window stays off.
A non-empty list requires the digest-pinned `mergeWindowImage` and is refused with `clusterOnly`.
The component refuses invalid repository names and any entry that contains commas or whitespace.
Dispatch lowercases the names and ignores duplicates.

`mergeWindowQueueCaps` is an optional map of a repository's `owner/name` to its merge queue cap, a whole number of at least 1: the merge window frees a pull request for entry into that repository's queue only while the queue holds fewer entries than its cap, ready ones first, the highest delivery rank first.
The component renders the caps in `DISPATCH_MERGE_WINDOW_QUEUE_CAPS` as `owner/name=<cap>` entries, in the order of the names, separated by commas.
An empty map is the default: the component omits the variable and no repository has a cap.
Each name must be one of `mergeWindowRepos`, compared without case as Dispatch compares them, and named once; the component refuses any other name, a cap below 1, and the map with `clusterOnly`.
A change of a cap is a change of the app's environment, so the next update rolls the app, and the window judges by the new cap from its first pass after the restart.

`databaseVersion` defaults to `POSTGRES_18`, `databaseTier` to `db-custom-4-15360`, `namespace`
to `dispatch`, and `deletionProtection` to `true`; it sets both Pulumi's own guard and the Cloud SQL
instance's `deletionProtectionEnabled`, which refuses a delete from the API or the console too,
and the `dispatch` database's `deletionPolicy` `PREVENT` (otherwise `DELETE`), which keeps an
instance replacement from deleting the database first.
It guards only what the component makes: its own cluster, its own Cloud SQL instance and
`dispatch` database, and the Tailscale Service. A cluster that `existingCluster` names and an
instance that `existingDatabaseInstance` names keep only the protection that their own program
gives them.
`existingNamespace`, `false` by default, makes the component use
the namespace as it exists in the cluster rather than create it, for a deployment where another
program owns the namespace. On a stack that has already applied, turning it on removes the
Namespace from the program, and the next update deletes the namespace and everything in it, the
front door's certificate Secret included: first remove the Namespace from the stack's state
(`pulumi state delete <the Namespace's URN>`), so the update leaves it in the cluster. The flag is
for a cluster that already exists. Without `existingCluster`, a first apply creates the cluster,
so no other program can have made the namespace yet. With `existingCluster` the cluster exists
before the first apply, so another program may own the namespace from the start.
`allowedNamespaces`, empty by default, each a DNS label, names the in-cluster namespaces the
NetworkPolicy admits on port 8766.

`natsAudience`, unset by default, a plain string, moves both pods' NATS connections behind the
hub's NATS auth service. Unset, the app and the listener connect as the NATS user whose seed
`natsSeedSecret` holds. Set, each pod presents a projected token of its own ServiceAccount for that
audience instead, the app's `<hostname>` and the listener's `<hostname>-listener`, as user
`service`, and nothing of the seed is registered: no SecretProviderClass `<hostname>-nats-seed`
and no grant of the seed, by name or by uid ([The pods](#the-pods)). Both pods connect as Dispatch
of machine id `<hostname>`, with the one grant they share as they share the seed
(`natsgrant.Dispatch`), so the broker that runs the hub's auth service lists both accounts in its
`BROKER_NATS_SERVICES`, each with `*`:

```text
dispatch/<hostname>/*=system:serviceaccount:<namespace>:<hostname>
dispatch/<hostname>/*=system:serviceaccount:<namespace>:<hostname>-listener
```

Each entry is of kind `dispatch`, the listener's account's too: a `listener` entry would grant the
listener pod the session consumers' calls, which Dispatch's listener never had. With `-` in place
of `*` the auth service refuses the connection, since it cannot hold the grant to projects.
`natsAudience` must be the broker's `BROKER_NATS_K8S_AUDIENCE`, the broker's
`BROKER_K8S_OIDC_ISSUER` must be the issuer of the cluster Dispatch runs in, the
`serviceAccountIssuer` output, since the auth service picks a token's verifier by the token's own
`iss` and refuses both pods' tokens on a broker of another issuer, and `envoyImage` must be
`legion-envoy-v32.9.0` or later, the first release whose `envoy-dispatch` and `envoy-listener` read
`NATS_SERVICE_TOKEN_FILE`: an older one ignores the variable and connects with no credential, which
a hub with a session user admits as that user. The component reads neither the broker's settings
nor the image's release. Add both entries to the broker, and let it roll out with them, before the
update that sets `natsAudience` and unsets `natsSeedSecret`. That update rolls both Deployments onto
the token, and Pulumi deletes the seed's SecretProviderClass and its four grants, which the
component no longer registers. With `callerOwnsNetworkAdmissionAndSeedIam` the component holds
none of those grants, so that update deletes only the SecretProviderClass, and the other program
drops its own grants of the seed. The component refuses `natsAudience` beside `natsSeedSecret`, with
`clusterOnly`, holding whitespace or a control character, and equal to another audience the
component renders or to `oidcIssuer` (below). The cluster's own issuer, the `serviceAccountIssuer`
output, is known only once the cluster resolves, so the component does not compare `natsAudience`
with it: do not give it as `natsAudience` either.

`existingCluster` and `existingDatabaseInstance` run the component in a cluster and on a Cloud SQL
instance that another program makes, and `regionalNetwork` controls the regional part of its
network ([A cluster and a database instance the component does not
make](#a-cluster-and-a-database-instance-the-component-does-not-make)). `existingCluster`, unset
by default, is a plain object, `{name, location}`. `existingDatabaseInstance`, unset by default,
is a Pulumi input and may come from another resource or stack. `regionalNetwork`, `true` by
default, is a plain boolean. Beside `existingDatabaseInstance` the component refuses
`databaseVersion`, `databaseTier`, `databaseAvailabilityType` and `databaseWaitsFor`, each by
name, since each configures the instance the component no longer makes. Without `existingCluster`
it refuses `regionalNetwork: false`, since the component's own cluster takes its addresses from
that subnetwork.

`rbacSecurityGroup`, unset by default, a plain string, is the security group of Google Groups for
RBAC, `gke-security-groups@<domain>`. With it, the Autopilot cluster that the component makes
carries `authenticatorGroupsConfig.securityGroup` with that address, so a RoleBinding or a
ClusterRoleBinding whose `Group` subject names a Google group nested in that security group grants
that group's members ([Configure Google Groups for
RBAC](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/google-groups-rbac)). Without
it, the component sends the cluster no `authenticatorGroupsConfig`. Unsetting it on a cluster that
names a security group keeps that group: the provider's `authenticator_groups_config` is computed,
so a later apply leaves it, and no value of the input clears it. The component refuses it beside
`existingCluster` (above), since the program that makes that cluster sets its security group, and
refuses a value that is not `gke-security-groups@` followed by a lowercase domain name of two
labels or more, since GKE takes only the group named `gke-security-groups`:
`rbacSecurityGroup "<value>" must be gke-security-groups@ followed by a lowercase domain name of
two labels or more, such as gke-security-groups@example.com: GKE takes only the group named
gke-security-groups`. A seed in it is refused, as in every plain string input. Set on a stack whose
cluster exists, it updates that cluster in place: `pulumi-gcp` v10.1.0 bridges
`terraform-provider-google-beta` v8.6.0, whose `authenticator_groups_config` is not `ForceNew` and
is updated with one `UpdateCluster` call, the update that Google's page gives as
`gcloud container clusters update --security-group`. Google's page also says that a change of group
membership takes a few minutes to reach the cluster, and that the cluster caches a user's
credentials for about one hour.

`clusterOnly`, `false` by default, builds the cluster alone: the VPC, its subnetwork, the router,
Cloud NAT and the Autopilot cluster, and nothing else. It registers no private services access
range and no peering, no Cloud SQL instance, database or user, no generated password, no Secret
Manager grant, no Kubernetes provider and no Kubernetes object, so it requires a `gcp` provider
alone and no `random` one. Only `region`, `hostname`, `deletionProtection`, `regionalNetwork` and
`rbacSecurityGroup` come with it. `deletionProtection` guards the cluster, and `rbacSecurityGroup`
names its security group, as in the default mode. `regionalNetwork` shapes the network that
both modes build, but this mode always makes its own cluster on the subnetwork. So `true` changes
nothing, and the component refuses `false` as `regionalNetwork false leaves the cluster clusterOnly
builds no subnetwork: unset regionalNetwork`. It refuses every other input by name, as `<input>
configures Dispatch, which clusterOnly does not build: unset it, or unset clusterOnly`.
`existingCluster` and `existingDatabaseInstance` are among them, since this mode always makes its
own cluster and uses no database. It also refuses `tailnetAuthKey` and `tailnetIdentity` by their
own names. For example: `tailnetIdentity configures Dispatch, which clusterOnly does not build:
unset it, or unset clusterOnly`. `clusterName`, `kubeconfig` and `serviceAccountIssuer` carry the
cluster's own values; `url`, `databaseInstance`, `principal`, `agentToken`,
`serviceAccountSubject`, `serviceAccountUid` and `listenerServiceAccountUid` are an explicit empty
string, which is the same value in a preview and in an update. A stack already running Dispatch
cannot turn it on: such a
stack sets the inputs the mode refuses, so the update is refused before anything it would no
longer build is deleted.

With the tailnet group and `publicOrigin` unset the component is the sandbox: it builds its
network and its app as it always does, on its own cluster and database or on the ones
`existingCluster` and `existingDatabaseInstance` name, and no front door at all. The mode requires
`natsInCluster`, since the pods reach a tailnet NATS hub only through the front door's SOCKS5
proxy and no front door runs one here, and at least one `allowedNamespaces` entry, since the app's
NetworkPolicy is then its only ingress and a policy with no rule admits nobody; each missing one
is refused by name. It
refuses `frontDoorReplicas` and `frontDoorPdbMinAvailable`, which size and protect a front door it
does not build, and every sign-in input, since browser sign-in needs a redirect origin an OAuth
provider takes and an in-cluster `http://` address is not one. The `url` output and the app's
`DISPATCH_SERVER_URL` are then `http://<hostname>.<namespace>.svc.cluster.local:8766`, the app's
own ClusterIP Service, which terminates no TLS, so Dispatch is reached inside its own cluster
alone, by the pods of the namespaces `allowedNamespaces` names, with the agent tokens its API
takes. Its app gets no `DISPATCH_SIGNIN_*` setting, so nobody signs in through a browser and every
request that needs a person answers `401 NO_IDENTITY`, one carrying a `dsession` cookie minted
while a stack ran sign-in included: the deployment's own `DISPATCH_SIGNING_KEY` still verifies that
cookie for its thirty days, and no membership check is left behind it. A sandbox stack pins an
`envoyImage` built from a cybermonklabs/legion `main` commit at or after this change: `envoy-dispatch` in
an older image exits 1 when it is given no `DISPATCH_SIGNIN_*` setting, so the app's pods never
start.

`publicOrigin`, unset by default, is Dispatch's canonical address where the deployment serves it from an entrance of its own, such as a Google load balancer, which the deployment builds.
It is an `https` origin written as a browser writes it, under the rule the `outsideOrigin` paragraph below states for that origin (a trailing slash is trimmed), and it is the `url` output and the app's `DISPATCH_SERVER_URL`.
With the sign-in group its host must be one Google takes in a redirect URI, as `outsideOrigin`'s must, and the Google client lists `<publicOrigin>/auth/callback`.
Without the tailnet group the component builds what the sandbox builds and requires `natsInCluster`, refuses `frontDoorReplicas` and `frontDoorPdbMinAvailable`, as the sandbox does, and takes the sign-in group, `signInWorkspaceDomains`, `signInOutside`, `outsideOrigin` and `signInPasskey` as it takes them beside the front door.
`allowedNamespaces` is optional there: the entrance forwards to the app's Service `<hostname>` on port 8766, or straight to the app's pods, labelled `app=<hostname>`, through a network endpoint group of that Service.

Beside the tailnet group, `publicOrigin` is the canonical address too, and the front door's name, `https://<hostname>.<tailnetDnsName>`, is a served address, the first entry of `DISPATCH_SERVED_ORIGINS`.
Dispatch then serves both addresses, and a stack can move from one to the other ([Moving from the tailnet address to a load balancer's address](#moving-from-the-tailnet-address-to-a-load-balancers-address)).
No object of the front door reads Dispatch's address, so each one renders as it does without `publicOrigin`, and no front-door pod restarts.
The load balancer that serves `publicOrigin` there, its backend and the policy that admits it are the deployment's own.
So `loadBalancerSourceRanges` and `networkEndpointGroupName` are refused beside the tailnet group, each naming itself, and so is `iapAudience` (below).
With the sign-in group the Google client lists the front door's callback, `https://<hostname>.<tailnetDnsName>/auth/callback`, beside `<publicOrigin>/auth/callback`, since a sign-in at either address comes back to that address.

`servedOrigins` and `formerOrigins`, unset by default, list Dispatch's other addresses.
Dispatch serves a list of addresses, and the first is the canonical one: `publicOrigin` where it is set, else the front door's name, else, in the sandbox, the app's own Service.
The `url` output is that canonical address, and so is the app's `DISPATCH_SERVER_URL`.
Each entry of the two lists is an origin written as a browser writes it, `http` or `https` (a trailing slash is trimmed), since Dispatch compares the `Origin` a browser sends with it as a string.
With the sign-in group, each `servedOrigins` entry must also be `https`, as `publicOrigin` must, and its host one Google takes in a redirect URI.

`servedOrigins` lists the other addresses Dispatch serves.
It renders `DISPATCH_SERVED_ORIGINS` right after `DISPATCH_SERVER_URL`, the entries comma-joined in the order given, after the front door's name where that is served too.
A request whose `Host` names one of them is answered as that address: a browser write from a page there passes the origin check, the Google sign-in comes back to `<address>/auth/callback`, and a signed agent request may name it.
The session cookie there is the canonical address's cookie, host-only on that host.
A link at one is a reference.

`formerOrigins` lists the addresses Dispatch served before and serves no more.
It renders `DISPATCH_FORMER_ORIGINS` right after `DISPATCH_SERVED_ORIGINS`, or right after `DISPATCH_SERVER_URL` where that renders none.
A link written at one is still a reference, so it keeps its target.
A request at one is not served: `/auth/start` and `/auth/callback` answer 404, every write that carries a session cookie or an Identity-Aware Proxy assertion answers 403 `invalid request origin`, and a proof that names it is refused.
So a former address passes no cookie check, no sign-in and no proof check, and the Google client lists no callback of it.

No two of the canonical address, the front door's name, `servedOrigins` and `formerOrigins` share a host, compared by name at any port, as Dispatch compares them when it starts.
Dispatch refuses to start on each such pair, and on an entry spelt otherwise, so the component refuses each of them first, naming the input it resolves later, and renders no pod with a setting that stops it.
`outsideOrigin` keeps the rule of its own that its paragraph below states.
Each list is refused beside `clusterOnly`, as every input that configures Dispatch is, and an entry that holds an nkey seed is refused without echoing it.
With both unset, and no `publicOrigin` beside the front door, the component renders exactly what it rendered before they existed.
An `envoyImage` whose `envoy-dispatch` predates the two settings ignores them, and serves its canonical address alone.

`trustedProxyRanges`, unset by default, lists the proxies whose `X-Forwarded-For` Dispatch trusts, such as an internal Application Load Balancer's proxy-only subnet.
It renders `DISPATCH_TRUSTED_PROXY_RANGES` on the app's container, the entries comma-joined in the order given, in every mode that runs the app, after `DISPATCH_SERVER_URL`, the two address lists, `DISPATCH_OUTSIDE_ORIGIN` and `DISPATCH_SIGNIN_PASSKEY` where those render.
For a request whose connection comes from inside a listed range, Dispatch takes the client address that the proxy appended, the second entry from the right of the one `X-Forwarded-For` line, and an IPv6 client by its /64.
That address keys the broker token's introspection limit and is the `address` of the request's log line.
A request from such a proxy whose header the proxy could not have written is answered `400 FORWARDED_FOR_INVALID` (`packages/envoy/cmd/dispatch/README.md`, `DISPATCH_TRUSTED_PROXY_RANGES`).
Every other connection keeps the rightmost entry.
Each entry is a CIDR written as the network it names (`10.0.0.0/8`, not `10.0.0.1/8`), with a prefix longer than `/0`, as Dispatch refuses to start on any other.
An IPv4-mapped IPv6 prefix (`::ffff:10.129.0.0/119`) is refused too: Dispatch reads each peer's address as the IPv4 address it holds, so no peer is ever inside one; write it as an IPv4 prefix.
A range of `/0` (`0.0.0.0/0` or `::/0`) would trust every peer's `X-Forwarded-For`, so any caller would pick its own address.
Each refusal names `trustedProxyRanges` and the entry's index, and `clusterOnly` refuses the input.
Unset, it renders nothing, and Dispatch trusts no proxy.
An `envoyImage` whose `envoy-dispatch` predates the setting ignores it.

`conversationFrameOrigins`, unset by default, lists the sites that may frame an issue's conversation page (`/issues/<key>/conversation`), such as a dashboard that shows that page in a panel.
It renders `DISPATCH_CONVERSATION_FRAME_ORIGINS` on the app's container, the entries comma-joined in the order given with one trailing slash trimmed, in every mode that runs the app, right after `DISPATCH_TRUSTED_PROXY_RANGES`, or after the last of Dispatch's address settings where no range renders.
That page then answers `Content-Security-Policy: frame-ancestors` with these origins alone and no `X-Frame-Options`, and every other page answers `frame-ancestors 'none'` and `X-Frame-Options: DENY` whatever the input holds (`packages/envoy/cmd/dispatch/README.md`, `DISPATCH_CONVERSATION_FRAME_ORIGINS`).
Each entry is an `https` origin written as a browser writes it, on a host of none of Dispatch's own addresses (the canonical address, the front door's name, `servedOrigins` and `formerOrigins`, compared by name at any port), as Dispatch refuses to start on any other.
Each refusal names `conversationFrameOrigins` and the entry's index, and `clusterOnly` refuses the input.
Unset, it renders nothing, and the conversation page carries no frame protection, as before the input existed.
An `envoyImage` whose `envoy-dispatch` predates the setting ignores it, and sends no frame protection on any page.

`loadBalancerSourceRanges` and `networkEndpointGroupName`, unset by default, describe the entrance that serves `publicOrigin` without the tailnet group, and each needs `publicOrigin`.
Beside the tailnet group or in the sandbox each is refused,
naming it. `loadBalancerSourceRanges` is the CIDRs the entrance reaches the app's pods from, which
the component renders as `ipBlock` peers on port 8766 in the app's own NetworkPolicy, beside the
`allowedNamespaces` peers, so one policy selects the Dispatch pods; for a Google load balancer they
are its proxies' and health checks' ranges, `35.191.0.0/16` and `130.211.0.0/22`. Each is a CIDR
written as the network it names (`130.211.0.0/22`, not `130.211.1.2/22`). Unset, the app's policy
admits the `allowedNamespaces` alone, none when it names none, and a deployment admits its entrance
with a NetworkPolicy of its own, since policies add up. `networkEndpointGroupName` names the
[standalone network endpoint group](https://cloud.google.com/kubernetes-engine/docs/how-to/standalone-neg)
GKE makes for the app's Service on 8766, which the load balancer takes as its backend: the Service
carries `cloud.google.com/neg: {"exposed_ports":{"8766":{"name":"<name>"}},"zones":["*"]}`. The
`zones` wildcard has GKE pre-provision the group, empty until a pod runs there, in every zone of the
cluster's region, so the load balancer's backend service can name the group in each zone; without
it GKE makes the group only in zones that have nodes, and a backend naming another zone's group
names one that does not exist. Pre-provisioning needs GKE 1.36.2-gke.3104000 or later and is a
Preview feature; each empty group counts against the project's regional quota for network endpoint
groups. The name is a Compute Engine resource name, a lowercase letter, then up to 62 lowercase
letters, digits or hyphens, the last not a hyphen. With both unset, the component renders what it
rendered before they existed.

`iapAudience`, unset by default, turns on the IAP door: a browser reaches Dispatch through
[Identity-Aware Proxy](https://cloud.google.com/iap/docs/signed-headers-howto) on the
deployment's load balancer, and Dispatch names the person from the signed header IAP adds to
each request it lets through, `x-goog-iap-jwt-assertion`, which Dispatch verifies itself. It is the
audience that header's token carries for a backend service,
`/projects/<project number>/global/backendServices/<backend service id>`, both numbers, and may
come from another resource or stack, such as one built from the backend service's own id; once it
resolves, a value of any other form is refused naming `iapAudience`, and one holding an nkey seed
is refused without echoing it. It needs `publicOrigin`, the origin that load balancer serves, and
`signInDomain`, the Workspace domain whose accounts may use Dispatch, which Dispatch holds the
token's `hd` claim to.
The component refuses it beside the tailnet inputs, since the front door would serve Dispatch at its tailnet name too, where no request carries IAP's signed header.
It refuses `signInClientId`, `signInClientSecret`, `signInWorkspaceDomains`,
`signInOutside`, `signInPasskey` and `outsideOrigin`, since IAP signs a person in and a browser
reaches Dispatch through it alone. It renders `DISPATCH_IDENTITY=iap`,
`DISPATCH_IAP_AUDIENCE=<iapAudience>` and `DISPATCH_SIGNIN_DOMAIN=<signInDomain>` on the app's
container, in the place the sign-in variables hold, right before `DISPATCH_SERVER_URL`, and no
other `DISPATCH_SIGNIN_*` variable; the Secret
holds no client secret. Its `envoyImage` must be built from a cybermonklabs/legion `main` commit
whose `envoy-dispatch` takes `DISPATCH_IDENTITY=iap`: an older one refuses that identity mode at
boot, so the app's pods never start. With `iapAudience` unset none of the three variables
renders, and Dispatch keeps its default identity.

IAP guards only the requests that come through the load balancer. The pods of `allowedNamespaces`,
and the addresses of `loadBalancerSourceRanges`, reach the app's Service on 8766 directly, without
passing IAP, since the app's NetworkPolicy admits them there. So behind the IAP door a person's
identity is only as strong as Dispatch's own check of `x-goog-iap-jwt-assertion`: every request
without a header IAP signed for `iapAudience` is refused by that check, and nothing in front of the
app refuses it first. Keep `allowedNamespaces` to the namespaces whose pods call Dispatch, and
`loadBalancerSourceRanges` to the load balancer's own ranges; a `/0` range is refused.

`outsideOrigin` and `signInOutside`, both unset by default, are the component's part of sign-in
for people from outside the company. Neither is in a group, and with both unset the component
renders exactly what it rendered before they existed.
`outsideOrigin` is another origin Dispatch
is reached at: an `https` origin written as a browser writes it, with a lowercase scheme, no
`:443`, a port (if any) of 1 to 65535 with no leading zero, and no path, user, query or fragment
(a trailing slash is trimmed). Its host is not the front door's `<hostname>.<tailnetDnsName>`,
ends in a number only if it is an IPv4 address in its canonical form, and has every label a
lowercase DNS label that, where `--` is its third and fourth characters, is an `xn--` label the
IDNA lookup profile takes: RFC 5890 section 2.3.1 reserves that form, public certificate
authorities refuse to issue for its labels that do not begin with `xn--`, and an `xn--` label that
profile refuses is a Fake A-label. Dispatch compares the `Origin` a
browser sends with it as a string, so another spelling of the same origin is refused rather than
rewritten. It renders `DISPATCH_OUTSIDE_ORIGIN=<outsideOrigin>` on the app's container, right
after `DISPATCH_SERVER_URL` and the address lists that render after it, and nothing else.
Whatever serves that origin and forwards it to the
app's Service on port 8766 is the deployment's to build, whatever way the people it serves come
in by; if it runs in this cluster, name its namespace in `allowedNamespaces`, which admits that
namespace's pods to port 8766 and nothing else. With `outsideOrigin` and the sign-in inputs set,
and `signInPasskey` unset, the Google client `signInClientId` names must list the rendered
`DISPATCH_OUTSIDE_ORIGIN` followed by `/auth/callback` as an authorized redirect URI, beside
`https://<hostname>.<tailnetDnsName>/auth/callback`. So with the sign-in inputs the component
also refuses a host Google refuses there: a raw IP address, and one whose top-level domain is not
on the public suffix list, a single label among them ([Redirect URI validation
rules](https://developers.google.com/identity/protocols/oauth2/web-server)). With `signInPasskey`
the client lists no callback at that origin, and the check stays for the reason the
`signInPasskey` paragraph below gives.
`signInOutside: true` renders `DISPATCH_SIGNIN_OUTSIDE=1` right after `DISPATCH_SIGNIN_DOMAIN`,
which lets a verified Google account outside `signInDomain` sign in as a restricted member while
some project's owner or access list names its email directly, never through a group; with it,
that client's OAuth consent screen's audience must be External, since an Internal one admits no
account outside the organization. Both inputs need the tailnet group or `publicOrigin`, so the
sandbox refuses each by name, and `signInOutside` needs the sign-in group too, refused without it
with the clause naming each sign-in input still unset.
Without the tailnet group the outside origin's host is not `publicOrigin`'s, as beside the front door it is not the front door's.
An `envoyImage` whose `envoy-dispatch` predates the two
settings ignores both, as it ignores every variable its settings table
(`packages/envoy/cmd/dispatch/settings_<feature>.go`) does not list.

`signInPasskey`, unset by default, renders `DISPATCH_SIGNIN_PASSKEY=1` on the app's container,
right after `DISPATCH_OUTSIDE_ORIGIN`, which turns on Dispatch's passkey sign-in at `outsideOrigin`
for people from outside the company: the passkey's relying party is that origin, and its relying
party ID is that origin's host. It needs `outsideOrigin` and is refused without it, naming it. It
needs the sign-in group too, though it is not in that group: a person from outside enrolls a
passkey with an invitation a project owner makes while signed in through Google, so without that
group nobody could invite anyone, and it is refused with the clause naming each sign-in input
still unset. With it, Google signs in the Workspace's own people alone, and Dispatch answers
`/auth/start` and `/auth/callback` at `outsideOrigin` with 404, so the Google client lists no
`<outsideOrigin>/auth/callback`. Leave it out: Google refuses a redirect URI the client does not
list, so an `envoyImage` that predates the setting cannot sign anyone in through Google at that
origin either.
The outside origin's host is still held to the rule the `outsideOrigin` paragraph
states for a redirect URI's host, since the sign-in inputs are set, and that rule keeps it a
domain name, never an IP address: a passkey's relying party ID must be a domain name. List every
other domain the Workspace owns in `signInWorkspaceDomains` (below). Dispatch refuses an
invitation to an address on `signInDomain`, on a listed domain or on a subdomain of either, and
takes an address on a domain left out for an outside person's, so a Workspace account on that
domain could hold a passkey, which Workspace offboarding does not end: suspending or deleting the
account in the Workspace touches no passkey. It replaces the Google sign-in of people from
outside that `signInOutside` turns on, so the two are refused together. The sandbox refuses it by
name, as it refuses `outsideOrigin`, and so does `iapAudience`, since IAP signs a person in. With
it unset the component renders exactly what it rendered before it existed. An `envoyImage` whose
`envoy-dispatch` predates the setting ignores it, as it ignores every variable its settings table
does not list.

`signInWorkspaceDomains`, unset by default, lists the other domains the Google Workspace owns
beside `signInDomain`. It renders `DISPATCH_SIGNIN_WORKSPACE_DOMAINS` on the app's container, the
entries comma-joined in the order given, right after `DISPATCH_SIGNIN_DOMAIN`, or after
`DISPATCH_SIGNIN_OUTSIDE` when `signInOutside` is set. Dispatch treats an address on `signInDomain`,
on one of these domains, or on a subdomain of either as a Workspace address, which no invitation
or outside sign-in may use, so list every domain the Workspace owns. Dispatch reads the setting
only with Google sign-in, so the input needs the sign-in group, though it is not in that group. It
is refused without that group, with the clause naming each sign-in input still unset; the sandbox
and `iapAudience` refuse it by name. Each entry must be one Dispatch takes once it trims the
entry's surrounding whitespace, as it does: lowercase, taken by IDNA lookup, written in Unicode
(`bücher.example`) or as its A-labels (`xn--bcher-kva.example`), and then a DNS name of two labels
or more, each of at most 63 characters, at most 253 characters in all. The entries render trimmed.
An empty entry, or any other, is refused naming its index. With it unset the component
renders exactly what it rendered before it existed. An `envoyImage` whose `envoy-dispatch`
predates the setting ignores it.

`databaseVersion` defaults to `POSTGRES_18`; envoy-infra v2.9.1 and every release before this
change defaulted to `POSTGRES_16`. A stack that leaves `databaseVersion` unset is upgraded in place
from its current major version to PostgreSQL 18 at its first `pulumi up` after its `envoy-infra`
pin moves to a release that carries this default: the first `envoy-infra-v*` tag cut from a `main`
commit that contains sjawhar/legion#2364. That is a Cloud SQL major-version upgrade: Cloud SQL
makes the instance unavailable while it performs the upgrade, so Dispatch is down for that time,
and the upgrade cannot be reversed in place. Cloud SQL makes a pre-upgrade backup immediately
before it starts, and the way back to the earlier version is restoring that backup to a new
instance running it ([Upgrade the database major version
in-place](https://cloud.google.com/sql/docs/postgres/upgrade-major-db-version-inplace)). To keep
PostgreSQL 16, set `databaseVersion: POSTGRES_16` before moving the pin.

The component declares the Tailscale Service itself, so no input names it and a consumer has one
thing to apply: `svc:<hostname>`, the name the certificate and the URL carry, with its one port
`tcp:443`, no tags, and a comment naming the tailnet name it serves,
`<hostname>.<tailnetDnsName>`. What a consumer passes instead is a `tailscale` provider, which
the component requires wherever it builds the front door — every deployment but the sandbox and
`clusterOnly`, neither of which builds one — and the tailnet that provider is configured for is
the tailnet the Service is declared in. The Service is parented on the component, not on the
cluster, and its `protect` follows `deletionProtection`, the input that already guards the
component's own cluster and database, rather than being fixed: a child's explicit `Protect`
overrides what it would inherit, so a fixed one could be changed only by a resource transform on
the component ([Providers and transformations](#providers-and-transformations)) or by a state
edit, and a consumer that unprotects a Dispatch unprotects the Service with it.
The Serve ConfigMap `<hostname>-serve` and the front door's Deployment are both registered after
it, so on a fresh stack no pod advertises the Service before it exists: a node that advertises a
Service before it exists is not approved when the Service appears.

**The component adopts a Service that already exists under that name.** The Tailscale provider's
create is an upsert (`VIPServices().CreateOrUpdate`, a `PUT` of the Service), so a first apply
does not fail on a live `svc:<hostname>`: it takes the Service over and overwrites its comment
and its ports with the component's. It sends no tags: the provider's `tags` defaults to the
empty set, and its client leaves an empty list out of the request (`tags,omitempty` in
tailscale-client-go-v2 v2.9.0). Tailscale's API reference does not say whether a `PUT` without
`tags` keeps the tags a live Service already carries; the component's state records none either
way. A stack that declared that Service itself must therefore hand it over before the apply that
moves the pin, with `retainOnDelete: true` on its own declaration rather than a state edit
([Moving a stack that declares the Service itself](#moving-a-stack-that-declares-the-service-itself)
below); removing the declaration without that, while the component's own Service is in the same
apply, deletes the Service the component has just adopted, and readers lose
`<hostname>.<tailnetDnsName>`.

**The Service requests no tags.** Tailscale refuses a Service whose requested tags the OAuth
client creating it may not set (`requested tags ... are invalid or not permitted`), so a
consumer whose `services` client may set no tags could not create a Service that requested any.
The component's `tags` input is unchanged and still reaches the front door's nodes, which is
where it is needed: the nodes' own tag is what the tailnet policy's auto-approval names.

The tailnet policy is still the operator's. The Service's hosts are approved there, so give
`tags` an auto-approval for `svc:<hostname>` before an apply creates the front door's pods; that
auto-approval only lets those nodes host the Service, and gives no client access. A Tailscale
Service is a grant destination of its own
([Tailscale Services](https://tailscale.com/kb/1552/tailscale-services),
"Configure Service access"), so the tailnet policy also needs a grant that reaches it for every
client of Dispatch: one with `dst: ["svc:<hostname>"]` and `ip: ["443"]`. A grant whose `dst`
names `tags` does not reach a Service the component creates, which carries none, so name the
Service in the grant for an adopted Service too.

`frontDoorToolsImage`, one of the tailnet group and pinned by digest like the other three
images, is the image the front door's `cert-publish` container runs on. Its scripts call
`/bin/sh`, `curl`, `openssl` 3, `base64`, GNU `date`, `sed`, `grep` and `tr`, so the image must
carry them all; the envoy image does, and the Tailscale image, which is busybox with neither
`curl` nor `openssl`, does not. It is an input of its own rather than `envoyImage` so a release
of the app's image never rolls the front door: pin the envoy image here at a digest that moves
only on purpose. The container runs as uid 999, the envoy image's `envoy` user, which every
container of a front-door pod shares, since tailscaled writes its certificate cache readable by
its own uid alone.

`databaseTier`, `db-custom-4-15360` (4 vCPU and 15 GB) by default, is sized by connections. Cloud
SQL's default `max_connections` follows the instance's memory, and from 15 to under 30 GB it is
500 ([Configure database flags](https://cloud.google.com/sql/docs/postgres/flags),
`max_connections`). Every app pod opens up to `ConnectionsPerProcess` connections
(`packages/envoy/internal/dispatch/store/pool.go`: the sum of its counted pools and its permanent
`LISTEN` connections); the listener's and the front door's pods open none. During a roll, every
app pod that holds connections, the replicas, the surge pod and pods still terminating for up to
their grace period, times `ConnectionsPerProcess` must fit in the instance's `max_connections` less
PostgreSQL's 3 superuser-reserved slots, so a consumer sets `databaseTier` for its replica count.
The previous default was `db-custom-1-3840` (3.75 GB, 100 connections), whose one vCPU served
every query. A deployment that left `databaseTier` unset moves to the new default on its next
update; one whose instance runs another tier, set by hand, sets `databaseTier` to that tier so the
update does not resize it.

`databaseAvailabilityType` is the Cloud SQL instance's availability type: `ZONAL`, the default and
the instance's value before the input existed, keeps it in one zone, and `REGIONAL` keeps a
standby in a second zone that Cloud SQL fails over to. Any other value is refused by name before
the component registers a resource. Switching changes the instance in place, since the bridged
Terraform provider declares `settings.availability_type` without ForceNew
(`terraform-provider-google-beta` v8.6.0, which pulumi-gcp v10.1.0 bridges,
`google-beta/services/sql/resource_sql_database_instance.go:449-462`): Cloud SQL restarts the
instance once, which is a brief database outage, and the change cannot be stopped once started.
`REGIONAL` roughly doubles the instance's cost, since Cloud SQL bills the standby's CPU, memory
and storage as well ([Cloud SQL pricing](https://cloud.google.com/sql/pricing)).

`databaseWaitsFor`, unset by default, is a value of the resource whose update the Cloud SQL
instance's must follow, so that a step of the consumer's own — deleting the old tailnet device
before the front door comes back, for instance — runs before the instance restarts. The component
never reads the value and the value reaches no resource: only the resources it came from are
used, which is what the instance's `dependsOn` takes off it. It is refused once it resolves when
it holds an nkey seed, naming the input and never echoing the value, and `clusterOnly` refuses it
by name with every other input that configures Dispatch. It is the way to order the instance
after a consumer's own resource, and the only one: a consumer's `pulumi.DependsOn` on the
component does not reach the component's children, measured rather than read off the SDK
(`gcp/dispatch_construct_test.go`, `TestConstructComponentDependsOnDoesNotReachTheChildren`: the
instance's recorded dependencies never hold the URN the consumer's option named). Unset, the
instance waits for nothing of the consumer's.

`replicas`, `frontDoorReplicas` and `listenerReplicas` are the pod counts of the app, the front
door and the listener: 1, 2 and 1 by default, each refused by name below 1 before the component
registers a resource. Each Deployment takes its update strategy from its own count, but for the
app's and the listener's while `replaceUnderHold` is `true` ([The pods](#the-pods)). The front door
runs two by default, since with one pod every node drain,
upgrade or scale-down that moves it takes Dispatch off the tailnet until its replacement is ready.
Raise `replicas` above 1 only on an envoy image that meets "Running more than one process" in
`packages/envoy/cmd/dispatch/README.md` (below). Raise `listenerReplicas` above 1 only on an envoy
image whose listener holds a delivery lease: there a standby pod is ready and serves `/v1` and the
webhooks while only the lease holder delivers, a stopping holder hands the lease over in about a
second, and a killed holder's lease is taken over in about six.

`preStopSeconds` and `terminationGracePeriodSeconds`, 5 and 35 by default, are the app pod's pre-stop wait and its termination grace period ([The pods](#the-pods)).
A load balancer that takes longer than 5 seconds to stop sending requests to a stopping pod needs a longer wait, and a grace period raised with it.
The kubelet spends the wait and then the 30 seconds of `envoy-dispatch`'s shutdown inside the one grace period.
So the component refuses a `terminationGracePeriodSeconds` under `preStopSeconds` plus 30, set or defaulted, naming `terminationGracePeriodSeconds`.
It refuses a `preStopSeconds` below 1, or one whose sum with 30 overflows, naming `preStopSeconds`.
The listener's and the front door's pods keep their own, and `clusterOnly` refuses both inputs, as it refuses every input that configures Dispatch.
With both unset the app pod renders as it did before they existed.

`natsInCluster`, `false` by default, has the app's `envoy-dispatch` and the listener's
`envoy-listener` dial `natsUrl` themselves, at an address their own cluster resolves, rather than
through the front door's SOCKS5 proxy. Neither container then carries `ENVOY_NATS_SOCKS5_PROXY`,
the front door's pods run no proxy (no `TS_SOCKS5_SERVER`), the `<hostname>-tailnet` Service on
port 1055 is not registered, the front door's NetworkPolicy admits nothing, since port 1055 was
its only rule, and the listener's Deployment no longer waits for the front door, which the proxy
was the only reason it did (the app's waits for it in no mode). Both containers still carry
`NATS_URLS` and `ENVOY_ALLOW_REMOTE_NATS=1`. A `natsUrl` that names a local server is refused
once it resolves, naming `natsUrl`: the pods dial the URL themselves, so a loopback address would
have them dial themselves. Point it at the hub's own Service, such as
`nats://envoy-hub.envoy.svc.cluster.local:4222`, and change `natsUrl` in the same apply that sets
`natsInCluster`: with no proxy the pods resolve the URL with their cluster's own DNS, which answers
no tailnet name unless the cluster forwards it to Tailscale's. The hub must also admit the
namespace the pods run in to its client port before that apply (for `gcp:ClusteredNatsHub`, list
it in `clientNamespaces`): otherwise `envoy-listener` exits on its failed first connect and its
rollout stalls, while `envoy-dispatch` goes ready and serves without the bus. Unset, the SOCKS5
path renders exactly as it always did, for a deployment whose NATS hub is outside this cluster.

`natsReplicas` and `streamMaxBytes` are the two JetStream settings both NATS clients carry:
`ENVOY_NATS_REPLICAS` and `ENVOY_STREAM_MAX_BYTES` on the app's `envoy-dispatch` and the
listener's `envoy-listener` alike, since every Envoy program of one deployment reads them alike.
`natsReplicas` is the number of copies JetStream keeps of every stream and bucket. It is not
`replicas`, the app Deployment's pod count above: more than one copy needs a clustered NATS hub,
which no number of app pods gives. `streamMaxBytes` is the stream's byte limit, and a deployed
limit is never lowered, so programs carrying different limits leave the largest. Each is refused
by name before the component registers a resource: `natsReplicas` below 1 or above 5, the most
copies NATS keeps, and `streamMaxBytes` below 1. Set no more copies than the hub has servers
(`gcp:ClusteredNatsHub` runs three): JetStream refuses a stream with more copies than that, and
`envoy-listener` then exits at start, naming `ENVOY_NATS_REPLICAS`, rather than keeping fewer.
Each unset renders nothing, and the binaries then keep one copy and set no byte limit, a deployed
stream keeping the one it has. Both are independent of `natsInCluster`: a hub outside
this cluster can be clustered too.

`senderMessagesPerMinute` and `senderMessageBurst` are the listener's sender limit
([The listener's sender limit](#the-listeners-sender-limit)): `ENVOY_SENDER_MESSAGES_PER_MINUTE`
and `ENVOY_SENDER_MESSAGE_BURST`, each rendered only when its input is set, on the listener's
`envoy-listener` container alone, since the app does not read them. The rate is from 1 to 60000,
and the burst is at least 1 and only with a rate. Unset, the rate sets no limit and the burst
equals the rate. Each of the `listenerReplicas` pods keeps its own count for each session, so a
session whose requests reach more than one pod can send more than the rate in all. The component
refuses a rate outside 1 to 60000, a burst below 1 and a burst with no rate, each by name, before
it registers a resource, and `clusterOnly` refuses both inputs by name.

`consumerNames` and `replaceUnderHold` prepare a replacement under the writer hold
([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)):
`consumerNames`, `fixed` or `fresh`, is `ENVOY_CONSUMER_NAMES` on the app's `envoy-dispatch` and
the listener's `envoy-listener`, the two containers that create JetStream consumers, rendered only
when it is set. `replaceUnderHold`, `false` by default, recreates the app's and the listener's
Deployments at any replica count and lets the apply finish without waiting for them; the front door
keeps its own strategy. The component refuses a `consumerNames` other than `fixed` or `fresh` by
name before it registers a resource, and `clusterOnly` refuses both inputs by name.

`signingKeyGenerations`, `[0]` by default, is the ordered key set `DISPATCH_SIGNING_KEY` holds:
the first generation in the list signs every new session cookie and seals every new refresh
token, and every generation in it verifies a cookie and opens a seal. A generation names one
generated key: generation 0 is the `RandomPassword` `<hostname>-signing-key`, the key a running
deployment already has, and generation `n` above 0 is `<hostname>-signing-key-<n>`. One
generation renders that key alone, so a deployment running one key keeps the exact Secret data it
has; several render the generations' keys in the list's order, with exactly one space between
them. Only the generations the list names are registered, so one it drops is destroyed and that
key cannot come back. Before it registers a resource the component refuses a negative generation,
which names no resource, and a repeated one, which would render the same key twice and which the
server refuses at its boot; each refusal is a `core.InputError` naming `signingKeyGenerations`
and the position and generation it refuses. Rotating the key is three applies of this input,
under [The pods](#the-pods).

`sharedAgentToken`, `true` by default, gives Dispatch the shared agent token: the `RandomPassword`
`<hostname>-agent-token`, which the Secret `<hostname>-dispatch` holds as `DISPATCH_AGENT_TOKEN`,
the app's `envoy-dispatch` container reads and the `agentToken` output carries. `false` declares
no random password `<hostname>-agent-token`, puts no `DISPATCH_AGENT_TOKEN` in the Secret
`<hostname>-dispatch` or in any container, and makes the output `agentToken` the empty string, so
Dispatch accepts no shared agent token and every caller presents a credential of its own: a
personal token, a service-account token, a broker-issued token or a signed-in person's cookie.
Unset or `true`, the component renders exactly what it rendered before the input existed. On a
stack that has applied, turning it `false` deletes `<hostname>-agent-token` and rolls the app's
pods, and an agent that still sends the former token gets `401`, as any unknown bearer does;
turning it back generates a new token rather than the former one. An `envoyImage` whose
`envoy-dispatch` still requires `DISPATCH_AGENT_TOKEN`, one built before the Dispatch release that
makes the setting optional (its `envoy-dispatch settings` marks the setting required), refuses to
start with the input `false`, so the app's pods never start: set it `false` only with an
`envoyImage` that carries that release. `clusterOnly` refuses the input by name.

`appCpu` and `appMemory` size the app Deployment's `envoy-dispatch` container, and `proxyCpu` and
`proxyMemory` its `cloud-sql-proxy` sidecar: plain Kubernetes quantities (`2`, `1500m`; `8Gi`,
`6144Mi`), each rendered as both its request and its limit. `appCpu` and `appMemory` are 1 CPU and
`4Gi` by default, the size the container always had. `proxyCpu` and `proxyMemory` are 1 CPU and
`2Gi` by default: every database call of the pod passes through the proxy's TLS, up to the
connections of one pod's pools (above), and the proxy's own Kubernetes sidecar example requests 1
CPU, since its CPU use scales with the traffic between the database and the application, and
`2Gi`, since its memory scales with the active connections
([Run the Cloud SQL Auth Proxy as a sidecar](https://github.com/GoogleCloudPlatform/cloud-sql-proxy/blob/v2.26.3/examples/k8s-sidecar/README.md)).
One server pod's pools are that example's load. With the defaults the app pod requests 2 CPU and
`6Gi`. The front door and the listener keep their own sizes. Autopilot sizes the pod by the two
containers' sum, so before it registers a resource the component refuses, by name, a value that
is not a quantity, is empty or is not above 0, a decimal exponent outside `e-9` to `e18` (the
range the suffixes `n` to `E` cover; write a suffix instead), and sizes at which Autopilot would
not run the pod as rendered: a pod below `500m` or `512Mi` (the floor of a pod with pod
anti-affinity, which every Dispatch pod carries, and of a `safe-to-evict: "false"` pod) or outside
1 to 6.5 GiB of memory per CPU, which Autopilot raises, and a pod above 30 CPU or `110Gi`, which
Autopilot rejects; these are the bounds of Autopilot's default general-purpose compute class
([Resource requests in Autopilot](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests)).
The pod runs at exactly the rendered size only on a cluster that supports Pod bursting; on one
that does not, Autopilot also rounds the pod's CPU up to a multiple of 250m.
A change to any of the four replaces the app's pods as any change to its pod template does:
recreated at one replica, rolled above one.

`appEphemeralStorage` and `proxyEphemeralStorage` are the `ephemeral-storage` request and limit
of `envoy-dispatch` and of `cloud-sql-proxy`: plain Kubernetes quantities (`2Gi`, `256Mi`), the
disk a container's writable layer, temporary files and logs may use before the kubelet evicts the
pod. Each unset renders nothing, and Autopilot gives that container its default `1Gi`, so a
deployment that leaves both unset renders the pod it always had. Autopilot sizes the pod's
ephemeral storage by the two containers' sum, so before it registers a resource the component
refuses, by name, a value that is not a quantity, is empty or is not above 0, and a pair whose
sum, an unset container counted at Autopilot's `1Gi`, is below Autopilot's `10Mi` pod floor
(which Autopilot raises) or above its `10Gi` ceiling (which it rejects): `appEphemeralStorage` at
most `9216Mi` beside the proxy's default. A larger working set belongs in a
[generic ephemeral volume](https://cloud.google.com/kubernetes-engine/docs/how-to/generic-ephemeral-volumes),
not the container filesystem. A change to either replaces the app's pods as any change to its
pod template does.

`pprofPort`, unset by default, turns on `envoy-dispatch`'s Go profiler: the component sets
`DISPATCH_PPROF_PORT` to it on the `envoy-dispatch` container alone, and Dispatch serves
`net/http/pprof` on `127.0.0.1` at that port inside the pod. No Service, NetworkPolicy or other
container changes, so the profiler is reached only through `kubectl port-forward <pod>
<port>:<port>`, then `go tool pprof -seconds 30 http://127.0.0.1:<port>/debug/pprof/profile`
(`packages/envoy/cmd/dispatch/README.md`, "Profiling"). Unset, nothing is rendered, so a
deployment that leaves it unset renders the pod it always had. Before it registers a resource the
component refuses, by name, a value outside 1-65535 and the two ports the app pod already binds on
its loopback, `envoy-dispatch`'s `8766` and the `cloud-sql-proxy` sidecar's `5432`. Setting or
unsetting it replaces the app's pods as any change to its pod template does.

`apiV1End`, unset by default, is the instant Dispatch's `/api/v1` ends: an RFC 3339 time, with
its offset, such as `2027-01-01T00:00:00Z` or `2027-01-01T09:00:00+09:00`, as Go's `time.RFC3339`
parses it. The component sets `DISPATCH_API_V1_END` to it, as written, on the `envoy-dispatch`
container alone. While the instant is ahead, a `/api/v1` answer carries a `Sunset` header
(RFC 8594) naming it; once it has passed, a path under `/api/v1` answers `410` with the code
`API_V1_ENDED`, pointing to `GET /api/v2`, which lists every route. Dispatch reads the clock on
each request, so the end takes effect at that instant with no restart. Before it registers a
resource the component refuses, by name, a value that is not an RFC 3339 time, a date alone or a
time with no offset among them, since Dispatch refuses such a value at boot. Unset, nothing is
rendered and `/api/v1` has no end. Arming the end needs an `envoy-infra` release that carries the
input and no Dispatch release, but it takes effect only on an `envoyImage` whose `envoy-dispatch`
reads the setting, the first `legion-envoy` release that carries pull request #4274 or a later
one, the release that first serves `/api/v2`: an older one ignores it, as it ignores every
variable its settings table (`packages/envoy/cmd/dispatch/settings_<feature>.go`) does not list.
Whatever this input says, a `/api/v1` route's answer of such a release, and an unknown
`/api/v1` path's, carries a `Deprecation` header and a
`Link` header: a route's own answer names the `/api/v2` route that answers for it, or
`GET /api/v2`, and an unknown path's answer, the cookie-origin guard's refusal and, once the end
has passed, the `410` name
`GET /api/v2`. Arm the end only once no client the deployment runs still calls `/api/v1`: at that
release the web app, the `dispatch` command, the Oh My Pi, Claude Code and Codex plugins, the
Legion daemon and the secrets broker still do. The web app
sets no `User-Agent` of its own, so its requests carry its browser's and Dispatch's access log
does not name it.
Setting, changing or unsetting it replaces the app's pods as any change to its pod
template does.

`parentStatusRule`, `false` by default, turns on Dispatch's parent-status rule: `true` renders
`DISPATCH_PARENT_STATUS_RULE=on` on the `envoy-dispatch` container alone, in every mode that runs
Dispatch, right after `DISPATCH_SERVER_URL` and the variables that follow it:
`DISPATCH_SERVED_ORIGINS` and `DISPATCH_FORMER_ORIGINS` where a list renders, `DISPATCH_OUTSIDE_ORIGIN` with `outsideOrigin`, `DISPATCH_SIGNIN_PASSKEY` with `signInPasskey`, then `DISPATCH_TRUSTED_PROXY_RANGES` with `trustedProxyRanges` and `DISPATCH_CONVERSATION_FRAME_ORIGINS` with `conversationFrameOrigins`.
With it Dispatch refuses a write that leaves a parent's status out of line with
its children's, and at boot it runs the one-time fix of the parents and children that break the
rule. The fix runs once per database, so turning the input off and on again runs nothing: a
parent and a child that came to break the rule while it was off still break it once it is on
again, and each status move of that child is refused until a person takes the child off that
parent or closes it (`packages/envoy/cmd/dispatch/README.md`, the fix's bullet). Set
it only when two conditions hold. First, each Legion daemon that writes to this Dispatch runs
the releases with the daemon's side of the rule, which send the parent-status options. Second,
each project's instructions retry a failed root architect with a status write of `todo` alone,
not `backlog` and then `todo`, and that project's daemon and controller have read them. The
rule refuses that `backlog` while an issue under the root is in work. Set it with no process
of the earlier setting serving beside the new one ([The pods](#the-pods)). Unset, nothing is
rendered, so a deployment that leaves it unset renders the pod it always had. An `envoyImage`
whose `envoy-dispatch` predates the setting ignores it, as it ignores every variable its
settings table (`packages/envoy/cmd/dispatch/settings_<feature>.go`) does not list. Setting or
unsetting it replaces the app's pods as any change to its pod template does.

`legionStatusScope`, `false` by default, turns on Dispatch's refusal of three writes of a Legion
issue: `true` renders `DISPATCH_LEGION_STATUS_SCOPE=on` on the `envoy-dispatch` container alone,
in every mode that runs Dispatch, right after `DISPATCH_PARENT_STATUS_RULE` (or where that
variable would be). The three writes are a write of the issue's status, the removal of its
`legion` label, and a move that leaves it under no labelled issue. With it Dispatch refuses
them to a credential that holds neither the `person` scope nor `legion-status`, but for the
status write of the architect of an issue above, of the issue's own project. A Legion issue
carries the `legion` label, in any letter case, or is under an issue of its own project that
carries it. The setting's row in
`packages/envoy/cmd/dispatch/settings_legion.go`, which `envoy-dispatch settings` prints, is the one
place of the procedure: which releases to deploy first, and the four conditions on each project's
Legion daemon and controller under which an operator sets the input. The refusal needs no
one-time step and no crossing: a pod with the setting off beside one with it on takes those writes
until the roll ends. Unset, nothing is rendered, so a deployment that leaves it unset renders the
pod it always had. An `envoyImage` whose `envoy-dispatch` predates the setting ignores it, as it
ignores every variable its settings table (`packages/envoy/cmd/dispatch/settings_<feature>.go`)
does not list. Setting or unsetting it replaces the app's pods as any change to its pod
template does.

`priorityClassName`, `appPdbMinAvailable`, `frontDoorPdbMinAvailable` and
`listenerPdbMinAvailable` protect the pods from being displaced; with none set the component
renders no priority class and no budget.

`priorityClassName` applies to the app, front door, listener and optional merge window worker.
It names a PriorityClass, a DNS subdomain, that already exists in the cluster. The component
reads the class once. Every Deployment waits for that read. Kubernetes refuses
every pod that names a class the cluster does not have, and at one replica `Recreate` would
already have stopped the old pod, so a missing class fails the update, and the preview too once
the cluster exists (on a first deploy the cluster's provider is unknown at preview, so the read
waits for the update), instead of leaving a workload down. Create the class before, or outside,
the program that sets the name. The `system-` prefix is refused: Kubernetes reserves it for
`system-cluster-critical` and `system-node-critical`, which outrank every workload so the
cluster's own components are placed first. A pod's priority decides which pods the scheduler may
preempt to place it, when its class allows preemption, and, among pods that alike exceed (or
alike stay within) their requests, decides which a node under memory or disk pressure evicts
first. Changing it replaces the pods of each Deployment.

`appPdbMinAvailable`, from 1 to `replicas`, registers the PodDisruptionBudget `<hostname>` over
the app's pods; `frontDoorPdbMinAvailable`, from 1 to `frontDoorReplicas`, registers
`<hostname>-tailnet` over the front door's; and `listenerPdbMinAvailable`, from 1 to
`listenerReplicas`, registers `<hostname>-listener` over the listener's. Each selects its own
Deployment's `app` label alone and sets that `minAvailable`. A Deployment with a budget loses the
`safe-to-evict` annotation ([The pods](#the-pods)): the budget bounds every voluntary eviction,
the cluster autoscaler's scale-down among them, and lets the autoscaler move those pods as far as
the budget allows. It also makes a drain wait, a manual upgrade, a node repair or an auto-upgrade
among them, and at its Deployment's replica count it refuses every voluntary eviction. So at one
replica with a budget of 1, every drain of that pod's node waits: `kubectl drain` waits with no
limit (until its own `--timeout`, if one is given), and a GKE upgrade waits up to an hour (below).
Each keeps Kubernetes' default `unhealthyPodEvictionPolicy`, `IfHealthyBudget`, so it holds a pod
that is not ready too while the budget is not met: `envoy-dispatch` reports not ready whenever
Postgres is briefly out of reach (a Cloud SQL failover, the proxy sidecar restarting) and
`envoy-listener` whenever NATS is (without `natsInCluster`, a front-door pod's own eviction in the
same drain is one way), and evicting one then would turn that into a cold restart. A front-door pod
is ready only while it hosts the Service ([The front door](#the-front-door)), so the front door's
budget counts only pods that serve. A drain of a pod that stays broken waits the longer for it:
GKE respects a budget for up to an hour while it drains a node for an upgrade and then evicts anyway
([Autopilot cluster upgrades](https://cloud.google.com/kubernetes-engine/docs/concepts/cluster-upgrades-autopilot)).
A budget never slows its Deployment's own rollouts, which Kubernetes does not run through the
eviction API. Delete every budget made by hand over the component's pods (`kubectl -n <namespace>
delete pdb <name>`) just before the first update that sets the matching input, one already named
`<hostname>`, `<hostname>-tailnet` or `<hostname>-listener` included: the component's Kubernetes
provider does not adopt an object that already exists, so the update fails with the budget's
`AlreadyExists`, and a hand-made budget under another name would select the same pods, which makes
the eviction API refuse every eviction of them.

The component refuses, each by name, before it registers a resource, a `priorityClassName` that
is empty, not a DNS subdomain or has the `system-` prefix, and a budget below 1 or above its
Deployment's replica count.

Two optional groups each come as all their inputs or none. Neither takes a secret value: the
broker relay's credential is a token the kubelet mints and the App key is read at run time, so no
broker credential or App key ever enters the component or its Pulumi state. Both reach the app's
`envoy-dispatch` container alone; the front door and the listener are the same with them as
without.

`agentSecretsUrl` with `agentSecretsAudience` (both plain) turns on Dispatch's secrets-broker
relay: the URL must be absolute http(s) with a host and no path, as Dispatch requires of
`DISPATCH_AGENT_SECRETS_URL` (a trailing slash is trimmed, as Dispatch trims it), and is rendered
as that plain env var. Dispatch calls the broker as its own Kubernetes ServiceAccount,
`system:serviceaccount:<namespace>:<hostname>`, never with a bearer it shares with the broker: the
app pod gets a projected volume of its own, `agent-secrets-account-token`, whose one source is a
`serviceAccountToken` for the audience `agentSecretsAudience` names, with `expirationSeconds: 3600`
(the broker refuses a token living longer than an hour from its issue), written to the file
`agent-secrets-account-token` and mounted read-only into `envoy-dispatch` at
`/var/run/secrets/dispatch`; `DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE` names
`/var/run/secrets/dispatch/agent-secrets-account-token`. The kubelet rewrites that file in place
before the token expires and Dispatch reads it on every call, so nothing stores the token, no
rotation restarts a pod, and no Secret Manager secret, grant or SecretProviderClass exists for it.
The URL must be reachable from the app pod's own network, because Dispatch's broker client dials
it directly, never through the front door's SOCKS5 proxy, which only the NATS clients use and only
without `natsInCluster`: an Internet host through Cloud NAT, an in-cluster Service, or a name a
private DNS zone on the cluster's VPC resolves to one. A name only the tailnet resolves fails at
request time, not at boot. The URL is rendered as a plain environment variable, so one carrying a
user, a password, a query or a fragment is refused, and no refusal quotes it.

The broker accepts that token only once its own configuration names it, so the broker's
deployment changes in the same deploy as this component's:

- `BROKER_K8S_OIDC_AUDIENCE` lists the value given here as `agentSecretsAudience`;
- `BROKER_K8S_OIDC_ISSUER` is the issuer of this component's cluster, which GKE gives as
  `https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster name>`,
  the `serviceAccountIssuer` output (below);
- `BROKER_API_ACCOUNTS` lists Dispatch's account, as
  `dispatch=system:serviceaccount:<namespace>:<hostname>`, in place of the `BROKER_UI_TOKEN` it
  once shared with Dispatch.

A broker started with `BROKER_UI_TOKEN` or `BROKER_UI_TOKEN_FILE` set refuses it by name, as
Dispatch refuses `DISPATCH_AGENT_SECRETS_TOKEN` and `DISPATCH_AGENT_SECRETS_TOKEN_FILE`, and a
Dispatch whose account the broker does not list is answered 403 `ACCOUNT_NOT_LISTED` on every
call, so move the component, the Envoy image and the broker's configuration together. A stack that
set the removed `agentSecretsTokenSecret` sets `agentSecretsAudience` in its place; its next update
deletes the SecretProviderClass `<hostname>-agent-secrets-token` and the grant
`<hostname>-agent-secrets-token-accessor`, and the Secret Manager secret that held the old bearer
is the consumer's to delete.

`oidcAudience` (plain) turns on the other direction, Dispatch verifying a caller's own projected
ServiceAccount token: `DISPATCH_OIDC_AUDIENCE` is the audience such a token must carry and
`DISPATCH_OIDC_ISSUER` the issuer that signed it, which is this component's cluster
(`https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster name>`,
the `serviceAccountIssuer` output) unless `oidcIssuer` names another cluster's. Dispatch refuses
to boot holding one of the pair alone, so the component renders both or neither, and an
`oidcIssuer` with no `oidcAudience` is refused. The secrets broker's judge needs this: it reads
Dispatch with its own pod's token. Turning it on opens Dispatch to every workload that can get a
token for that audience under that issuer — such a caller reaches every one of Dispatch's
`authAny` routes as a service actor, the writes among them (an issue's create and status, a
message), and that actor holds no scope and has a subject Dispatch does not check against any
list, so the audience is the whole of the bound. Pick one no other workload of the cluster asks the
kubelet for, and leave `oidcAudience` unset where no caller needs it, which is how Dispatch
behaves today: neither variable renders and no token is verified.

`projectOwnerFallback` (plain) renders `DISPATCH_PROJECT_OWNER_FALLBACK`: the lowercase email of a
full member, whom Dispatch makes, at boot, the owner of every project the migration left without
one. Unset, nothing renders.

`appClientId`, `appId` (the App's numeric ID, as a string of digits), `appPrivateKeySecretName`
and `appPrivateKeySecretKey` (plain: the name and key of an existing Kubernetes Secret in the
component's namespace holding the App's PEM private key, as GKE SecretSync copies it from Secret
Manager, or the base64 of that PEM) turn on Dispatch's GitHub App: `DISPATCH_APP_CLIENT_ID` and
`DISPATCH_APP_ID` are plain env vars, and `DISPATCH_APP_PEM_B64` is a `secretKeyRef` to that Secret
and key. The component never creates that Secret and the Deployment does not wait on it: GKE
SecretSync creates it at run time from Secret Manager, so the pod starts once the Secret exists.
The key is never parsed here; Dispatch checks it at boot (an RSA private key, PKCS#1 or PKCS#8).
Setting the App also starts Dispatch's webhook redelivery sweep, which needs the NATS redelivery
bucket the hub's Dispatch user is granted (`DispatchPermissions`): a pod whose NATS user lacks it
exits at boot. With either group unset, nothing renders and the app's pod template is unchanged.

`verdictAppId` (plain, optional, with the App) is the id of the App that writes `legion-verdict`,
rendered as `DISPATCH_VERDICT_APP_ID` after the App's three variables and only when given: Dispatch's
CI reconcile pass, which the App's key runs, records a `tester` or `architect` check run only from
that App and no `legion-verdict` run from any App, and leaves that App's check suites out of the CI
record, as the listener does under its verdict App. Set this one to the listener's verdict
App id: `aws:WebhookListener`'s `verdictAppId`, or its `reviewerAppId` where `verdictAppId` is not
given, since the listener then reads `ENVOY_REVIEWER_APP_ID` as its verdict App, so Dispatch's CI
reconcile pass accepts the same App's `tester` and `architect` check runs as the listener.

`mergeGroupCancels`, `cancelAppClientId`, `cancelAppId` (the cancel App's numeric ID), `cancelAppPrivateKeySecretName` and `cancelAppPrivateKeySecretKey` (all plain) turn on Dispatch's merge-group cancel.
Each entry of `mergeGroupCancels` is `<owner>/<repo>/<workflow file>`, such as `acme/widgets/ci.yaml`: a workflow whose runs of a replaced or removed merge group Dispatch cancels from GitHub's `merge_group` webhook.
The component renders the list in `DISPATCH_MERGE_GROUP_CANCELS`, in order, as given and separated by commas.
The cancel runs under a GitHub App of its own, never the App above: `DISPATCH_CANCEL_APP_CLIENT_ID` and `DISPATCH_CANCEL_APP_ID` are plain env vars, and `DISPATCH_CANCEL_APP_PEM_B64` is a `secretKeyRef` to the key `cancelAppPrivateKeySecretKey` of the existing Kubernetes Secret `cancelAppPrivateKeySecretName` in the component's namespace, which holds that App's PEM private key or the base64 of that PEM.
As with the App's key, the component never creates that Secret, the Deployment does not wait on it, and the key never enters Pulumi config, an output or the state: the component holds the Secret's name and key alone.
The cancel App's three variables follow the App's three (and `DISPATCH_VERDICT_APP_ID` when given) on the app's `envoy-dispatch` container alone, after the list when it is given, and render only when the cancel App's inputs are set; unset, the app's pod template is unchanged.
The four cancel App inputs are set all four or none, and a list needs them.
The cancel App renders without a list too, and Dispatch builds no cancel from it, so unsetting `mergeGroupCancels` alone turns the cancel off.
The component holds the list, whether the cancel App is set and its ID to the rules Dispatch's boot reads them by: the boot trims each value, counts a blank one as unset and takes a repeated entry once.
Two refusals of the list are the component's own, since each element of Pulumi's list is one entry: a lone blank element, which the boot reads as no list (it refuses a blank entry beside others), and an element holding a comma, which the boot splits at its commas.
The cancel App's key is never parsed here; Dispatch parses it at boot whenever the cancel App's three variables are set, with or without a list.
So after the cancel is turned off by unsetting only `mergeGroupCancels`, the Secret must still exist and its key must still parse, or Dispatch does not start.
The component renders these inputs whether or not the App above is set, but the cancel runs only where the Dispatch process also has its primary GitHub App, from the App's inputs or the data dir's `app.json`: that App's delivery intake records the `merge_group` events the cancel acts on, and without it the process logs `dispatch: merge group cancel off` and starts no cancel.
`clusterOnly` refuses each of the five.

The Azure embedder's inputs are another optional group, which takes no secret value either, and
which reaches the app's `envoy-dispatch` container alone. `azureEmbedEndpoint` turns meaning search
onto Azure AI Foundry: `DISPATCH_EMBEDDER=azure` and `DISPATCH_AZURE_EMBED_ENDPOINT`, the base URL
the embeddings route is appended to (`https://<resource>.services.ai.azure.com/models`). It comes
with `azureEmbedTokensPerMinute` (plain, a positive integer, the deployment's quota, rendered as
`DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE`), may come with `azureEmbedDeployment`
(`DISPATCH_AZURE_EMBED_DEPLOYMENT`; unset, Dispatch's default `embed-v-4-0`), and takes exactly one
credential form. The key form is `azureEmbedKeySecret`, a Secret Manager secret's resource path
holding the deployment's API key, read at run time as the NATS seed is: through the
SecretProviderClass `<hostname>-azure-embed-key` and its own CSI volume, mounted read-only at
`/var/run/secrets/azure-embed`, whose file `key` `DISPATCH_AZURE_EMBED_KEY_FILE` names, under a
grant of its own (`<hostname>-azure-embed-key-accessor`) the app Deployment waits for. The keyless
form is `azureTenantId` with `azureClientId`, an Azure managed identity's tenant and client ids,
rendered as `DISPATCH_AZURE_TENANT_ID` and `DISPATCH_AZURE_CLIENT_ID`: the kubelet projects a
service-account token for the audience `azureFederationAudience` (plain; unset,
`api://AzureADTokenExchange`), valid for an hour and rotated before it runs out, into the volume
`azure-federation` at `/var/run/secrets/azure-federation/token`, which
`DISPATCH_AZURE_FEDERATED_TOKEN_FILE` names, and Dispatch exchanges it with Microsoft Entra for an
access token on every renewal. Those three variables are the Azure sign-in the embedder and the
answerer share, read by whichever of them is on Azure, so either `azureEmbedEndpoint` or
`azureChatEndpoint` (below) accepts `azureTenantId`, `azureClientId` and
`azureFederationAudience`, and with neither endpoint each is refused. The endpoint, the
deployment, the key secret's path and the two ids
are Pulumi inputs and may be another resource's outputs (an Azure program's, for the endpoint and
the identity). Every replica gets the same values, which Dispatch requires: one deployment runs
one embedder configuration, and a model change on Azure takes a new `azureEmbedDeployment`, since
the vectors' identity names the deployment, not the model (`packages/envoy/cmd/dispatch/README.md`,
"Search"). Without `azureEmbedEndpoint`, Dispatch embeds on Bedrock as it always did, and nothing
of the embedder's own inputs renders.

The answerer's inputs are a fourth optional group, which names the model Dispatch generates text
with and reaches the app's `envoy-dispatch` container alone. Either of its two endpoints turns it
on, and the two are refused together, since one deployment names one answerer.
`azureChatEndpoint` is a chat deployment of an Azure AI Foundry resource:
`DISPATCH_ANSWERER=azure` and `DISPATCH_AZURE_CHAT_ENDPOINT`, the base URL `/chat/completions` is
appended to. It comes with `azureChatTokensPerMinute` (plain, a positive integer, the deployment's
quota, rendered as `DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE`) and `azureChatDeployment`
(`DISPATCH_AZURE_CHAT_DEPLOYMENT`, the name each request sends as its model), and may come with
`azureChatApiVersion` (`DISPATCH_AZURE_CHAT_API_VERSION`; unset, a request sends no `api-version`)
and `azureChatScope` (`DISPATCH_AZURE_CHAT_SCOPE`; unset, the scope the embedder asks for), both
plain, since one Foundry resource serves two inference families whose route, `api-version` and
token scope differ and which of them a deployment serves is named by that deployment. Its one
credential is the shared keyless sign-in, `azureTenantId` with `azureClientId`: the Azure chat
form takes no API key, so the endpoint is refused without them, and a deployment that embeds on
Bedrock and answers on Azure is what that sharing is for. `chatEndpoint` is the other form, any
OpenAI-shaped chat completions service: `DISPATCH_ANSWERER=endpoint` and `DISPATCH_CHAT_ENDPOINT`,
with `chatModel` (plain, `DISPATCH_CHAT_MODEL`, the model each request names) and
`chatTokenSecret`, this group's one secret input: a Secret Manager secret's resource path whose
value is the bearer token every call presents, read at run time as the Azure key is, through the
SecretProviderClass `<hostname>-chat-token` and its own CSI volume, mounted read-only at
`/var/run/secrets/chat-token`, whose file `token` `DISPATCH_CHAT_TOKEN_FILE` names, under a grant
of its own (`<hostname>-chat-token-accessor`) the app Deployment waits for. Dispatch re-reads that
file on every call, so a new token version needs no restart. The two endpoints, the Azure chat
deployment and the token's secret path are Pulumi inputs and may be another resource's outputs.
With neither endpoint nothing of this group renders: Dispatch then configures no model, and its
server starts and says so.

Every image must be pinned by SHA-256 digest. Verify an `envoyImage` digest from
`ghcr.io/cybermonklabs/legion/envoy` before pinning it, with the `gh attestation verify` command
[Running Dispatch](https://cybermonklabs.github.io/legion/dispatch/running-dispatch/) gives. The
component refuses invalid hostnames, and holds `hostname` to the rule the `outsideOrigin`
paragraph above states for each label of that origin's host, since the front door puts
`<hostname>.<tailnetDnsName>` on a certificate. It refuses a hostname that breaks that rule in
every mode, so a stack in the cluster-only mode or the sandbox keeps a hostname a front door can
later serve, and before any resource registers. The component also refuses invalid tailnet DNS
names, tags, image references, a `signInDomain` Dispatch would refuse at its boot (any whose text,
trimmed of surrounding whitespace as Dispatch trims it, is not a lowercase DNS name in ASCII of two
labels or more, each of at most 63 characters, at most 253 in all, the rule `signInWorkspaceDomains`
entries are held to once IDNA lookup has made them ASCII; the domain renders trimmed), a
`signInClientId` of whitespace alone, which Dispatch trims to nothing and refuses to boot without,
namespaces, allowed namespaces, an `appCpu`, `appMemory`, `proxyCpu`, `proxyMemory`,
`appEphemeralStorage` or `proxyEphemeralStorage` outside
Autopilot's bounds for the app pod (above), a `pprofPort` outside 1-65535 or on a port the app pod
already binds (above), an `apiV1End` that is not an RFC 3339 time (above), a `replicas`,
`frontDoorReplicas` or `listenerReplicas` below 1, a
`natsReplicas` outside 1 to 5 or a `streamMaxBytes` below 1, a `senderMessagesPerMinute` outside
1 to 60000, a `senderMessageBurst` below 1 or without `senderMessagesPerMinute`, a `consumerNames`
other than `fixed` or `fresh`, a `priorityClassName` that is empty, not a DNS subdomain or a
`system-` class, an
`appPdbMinAvailable`, `frontDoorPdbMinAvailable` or `listenerPdbMinAvailable` outside 1 to its
Deployment's replica count, a `databaseAvailabilityType` other than `ZONAL` or `REGIONAL`, a
negative `signingKeyGenerations` entry, which names no resource, or a repeated one, which would
render the same key twice and which the server refuses at its boot, missing inputs, and nkey
seeds in its own name and in plain inputs before it registers a resource; it refuses the two NATS
credentials together and neither of them: `natsAudience` beside `natsSeedSecret`, naming
`natsAudience`, and neither, naming `natsSeedSecret` (`natsSeedSecret is required unless
natsAudience is set`); it refuses a `natsAudience` holding whitespace or a control character
anywhere, as a clustered hub listener's `oidcAudience` is refused (the broker trims its own
`BROKER_NATS_K8S_AUDIENCE`, so a token for an audience with leading or trailing whitespace would
never verify), and a `natsAudience` equal to another audience the component renders, since a
token minted for one would be spendable at the other, or to `oidcIssuer`, whose URL the API
server of its cluster takes as an audience on GKE, each naming `natsAudience`, the second also
naming the other: `agentSecretsAudience`, the
listener's own audience (its URL, `http://<hostname>-listener.<namespace>.svc.cluster.local:9020`),
`oidcAudience`, `oidcIssuer`, or the keyless Azure form's (`azureFederationAudience`, or
`api://AzureADTokenExchange` while that is unset); it
refuses an `agentSecretsUrl` or an `agentSecretsAudience` whose partner input is missing, an
`oidcIssuer` with no `oidcAudience`, an `outsideOrigin` that breaks the rule the paragraph on it
above states, a `publicOrigin` that breaks the rule its own paragraph states or is set beside the
tailnet inputs and `iapAudience`,
a `servedOrigins` or `formerOrigins` entry that is not an origin written as a browser writes it or that shares a host name with another address of Dispatch's (the canonical address, the front door's name, or an entry before it in either list),
a `servedOrigins` entry that is `http` or whose host Google refuses in a redirect URI while the sign-in inputs are set,
a `trustedProxyRanges` entry that is no CIDR written as its network, is an IPv4-mapped IPv6 prefix or is `/0`,
a `conversationFrameOrigins` entry that is not an `https` origin written as a browser writes it or that shares a host name with an address of Dispatch's (the canonical address, the front door's name, a `servedOrigins` or a `formerOrigins` entry),
a `preStopSeconds` below 1, a `terminationGracePeriodSeconds` under `preStopSeconds` plus 30,
a `loadBalancerSourceRanges` or `networkEndpointGroupName` beside the tailnet inputs,
an `iapAudience` without `publicOrigin` or `signInDomain` or beside
`signInClientId`, `signInClientSecret`, `signInWorkspaceDomains`, `signInOutside`, `signInPasskey`
or `outsideOrigin`, and, once it resolves, an `iapAudience` of another form than a backend
service's, a `signInOutside` without the sign-in inputs, a `signInPasskey` without `outsideOrigin`
or the sign-in inputs or beside `signInOutside`, a `signInWorkspaceDomains` without the sign-in
inputs or with an entry Dispatch would refuse, an
`appClientId`, `appId`, `appPrivateKeySecretName` or `appPrivateKeySecretKey` set without the
others (each missing input named), an `appId` that is not digits or is outside 1 to
9223372036854775807 (Dispatch reads it as an int64), an
`appPrivateKeySecretName` that is not a DNS subdomain, an `appPrivateKeySecretKey` that is no
Secret's key (as `seedSecretKey`'s rule above), a `verdictAppId` without the App, blank, or not a
GitHub App id (a whole number above 0 with no leading zero),
a `mergeGroupCancels` entry (named by its index) that is blank, that is not `<owner>/<repo>/<workflow file>`, whose repository `mergeWindowRepos` would refuse, or whose workflow is no file name ending in `.yaml` or `.yml` (letters, digits, `_`, `.` and `-`, starting with neither `.` nor `-`, with at most 251 characters before that ending), each checked with the whitespace around it trimmed,
a `mergeGroupCancels` without the cancel App, a cancel App set in part (each missing input named, a blank value counting as unset), a `cancelAppId` that Dispatch does not read as a decimal number from 1 to 9223372036854775807 (a signed 64-bit integer), a `cancelAppPrivateKeySecretName` that is not a DNS subdomain, a `cancelAppPrivateKeySecretKey` that is no Secret's key,
and an `agentSecretsUrl` that is not an absolute http(s) URL with no path; and,
of the Azure embedder's group, any `azureEmbed` input without `azureEmbedEndpoint`, an endpoint
without `azureEmbedTokensPerMinute` or with one below 1, both credential forms or neither,
`azureTenantId` or `azureClientId` without the other, an `azureFederationAudience` without them or
empty, and any of the three without `azureEmbedEndpoint` and `azureChatEndpoint` alike, since the
sign-in is shared; and, of the answerer's group, any `azureChat` input without
`azureChatEndpoint` and any `chat` input without `chatEndpoint`, the two endpoints together, an
`azureChatEndpoint` without `azureChatTokensPerMinute` (or with one below 1), without
`azureChatDeployment` or without the keyless sign-in, a `chatEndpoint` without `chatTokenSecret`
or `chatModel`, and an empty `azureChatApiVersion`, `azureChatScope` or `chatModel`.

With the tailnet group otherwise complete, the component refuses these before registering
anything:

- Neither credential: `one of tailnetAuthKey or tailnetIdentity is required (the tailnet inputs
  are set together or not at all; unset: tailnetAuthKey or tailnetIdentity)`.
- Both credentials: `tailnetAuthKey and tailnetIdentity cannot both be set`.
- An invalid `tailnetIdentity` field: `tailnetIdentity.clientId must be nonempty and contain no
  whitespace, control characters, '?' or '&'`, `tailnetIdentity.audience must be nonempty and
  contain no whitespace or control characters`, or `tailnetIdentity.googleServiceAccount must be
  <account>@<project>.iam.gserviceaccount.com with valid Google IAM account and project ids`.
  Each ID has 6 to 30 characters: a lowercase letter first, a lowercase letter or digit last,
  and only lowercase letters, digits and hyphens between them.

An nkey seed in any `tailnetIdentity` field is refused even when the group is incomplete:
`tailnetIdentity.clientId holds an nkey seed (not echoed)`,
`tailnetIdentity.audience holds an nkey seed (not echoed)`, or
`tailnetIdentity.googleServiceAccount holds an nkey seed (not echoed)`.

Setting `tailnetIdentity` alone in an otherwise valid sandbox sets the tailnet group in part.
The component refuses it as `tailnetDnsName "" must match
^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.ts\.net$ (the tailnet inputs are set together or not at all;
unset: tailnetDnsName, tags, tailscaleImage, frontDoorToolsImage)`.

Once each Pulumi input resolves, before any child takes it, it refuses a seed in
`tailnetAuthKey`, `signInClientSecret`, `natsSeedSecret`, `databaseWaitsFor`, `azureEmbedEndpoint`,
`azureEmbedDeployment`, `azureEmbedKeySecret`, `azureTenantId`, `azureClientId`,
`azureChatEndpoint`, `azureChatDeployment`, `chatEndpoint`, `chatTokenSecret` and
`existingDatabaseInstance`; a blank or
whitespace-only `tailnetAuthKey` or `signInClientSecret`, neither of which can work blank (the
front door cannot join the tailnet, Dispatch refuses a blank sign-in secret at boot) — each a
refusal naming the input and never echoing it; and a `natsUrl` that holds a seed, is local
(without `natsInCluster` the pods reach NATS only through the front door's SOCKS5 proxy, and
with it they dial the URL themselves, so a loopback address would have them dial themselves), is
empty, or holds a comma or a control character, each a refusal naming `natsUrl`. It requires
both `gcp` and `random` providers, a `tailscale` provider too wherever it builds the front door,
and with `clusterOnly` a `gcp` provider alone. It creates its Kubernetes provider from the
cluster's stable exec-plugin kubeconfig, so the machine running Pulumi needs
`gke-gcloud-auth-plugin`; with `clusterOnly` it creates no Kubernetes provider and needs no
plugin for one.
The kubeconfig is the component's own cluster's, or the one it renders from the lookup of the
cluster `existingCluster` names. With `existingCluster` the provider also carries
`clusterIdentifier`, the cluster's issuer. The refusals of `existingCluster`,
`existingDatabaseInstance` and `regionalNetwork`, and the reason for each, are under [A cluster
and a database instance the component does not
make](#a-cluster-and-a-database-instance-the-component-does-not-make).

The generated `principal` output is the Kubernetes service account's Workload Identity principal,
`principal://iam.googleapis.com/projects/<project number>/locations/global/workloadIdentityPools/<project id>.svc.id.goog/subject/ns/<namespace>/sa/<hostname>`,
built from the cluster's own Workload Identity pool, so it resolves only once the cluster that
creates the pool exists. The pool is the component's own cluster's, or the one the lookup reports
for the cluster `existingCluster` names, which exists already. The app's Cloud SQL Auth Proxy
needs `roles/cloudsql.client` on the
project for that principal, which the component does not write, since writing a project IAM
member needs `resourcemanager.projects.setIamPolicy`: the consumer grants it from a program whose
identity holds that permission, building the member from the principal's known form rather than
from the `principal` output, which resolves only once every child has registered, the app
Deployment's readiness wait included, and that wait needs the grant already in place. Whether IAM
accepts that member before the project's first Workload Identity cluster creates its pool is
unproven (`docs/plans/2026-10-14-dispatch-gcp-plan.md`, the hardening ledger); if it refuses it,
the first apply stops at the app's readiness wait, and a grant made then lets the next apply
finish. The component itself grants that
principal `roles/secretmanager.secretAccessor` only on the NATS seed secret (and on the Azure key
secret when `azureEmbedKeySecret` is set, and on the chat token's secret when `chatTokenSecret`
is), and grants the listener's own account, `<hostname>-listener`, the same role on the NATS seed
secret alone (`<hostname>-listener-nats-seed-accessor`). It grants each of the two accounts the
NATS seed a second time by its uid,
`principal://iam.googleapis.com/projects/<project number>/locations/global/workloadIdentityPools/<project id>.svc.id.goog/kubernetes.serviceaccount.uid/<uid>`
(`<hostname>-nats-seed-uid-accessor` and `<hostname>-listener-nats-seed-uid-accessor`), a member
that only the account its cluster's API server gave that uid holds, where the member by name is
held by an account of that namespace and name in any cluster of the project's pool. Each takes its
account's `metadata.uid`, so it registers after that account, and an account made again under a
new uid replaces it. An update in which an account has no uid fails, naming the account. A preview
that cannot dry-run an account's create (a namespace the same update creates, as when Dispatch is
turned on after `clusterOnly`, on the move onto `existingCluster` without `existingNamespace` and
on a change of `namespace`; a cluster the preview cannot reach; server-side apply's
`AlreadyExists`) shows that grant's member as unknown. This release keeps the grants by name
beside them, so a running pod mounts the seed through either while a consumer moves; a later
release drops the grants by name. With `natsAudience` none of these four seed grants is
registered, by name or by uid, since no pod mounts the seed: neither account can read it, the
listener's account holds no grant at all, and the listener's uid is not read. With
`callerOwnsNetworkAdmissionAndSeedIam` none of the four is registered either, the consumer's other
program granting the seed, and with `natsSeedGrantsByUid: false` neither grant by uid is
([Network admission and the NATS seed's IAM that another program
owns](#network-admission-and-the-nats-seeds-iam-that-another-program-owns)). Without
`natsAudience`, the app and the listener, which mount the seed, each wait for their own account's
grants that the component registers, as
the app waits for the Azure key's and the chat token's. IAM can take minutes to apply
a new binding (Google cites typically two, sometimes seven or more), and a pod restarts until it
can mount. Each pod runs as an account of its own: the app as `<hostname>`, the listener as
`<hostname>-listener` and the front door as `<hostname>-tailnet`, so only the app's pods can
project a token naming `<hostname>`, the one account the listener takes a send's role mark from.
The app's and the listener's accounts hold no Role: no pod creates a Secret, since each front-door
node keeps its tailnet state on its own pod's `emptyDir`, and the front door's account's Role lets
it `get` and `patch` only the Secret `<hostname>-tailnet-tls`, so no account of the component may
create a pod or a service-account token.

The `serviceAccountIssuer` and `serviceAccountSubject` outputs are the issuer and subject of the
app's Kubernetes service-account tokens (the listener's and the front door's pods run as accounts
the subject never names): the cluster's own issuer,
`https://container.googleapis.com/v1/projects/<project id>/locations/<location>/clusters/<cluster name>`,
and `system:serviceaccount:<namespace>:<hostname>`. For the component's own cluster, `<location>`
is `region` and `<cluster name>` is `hostname`. With `existingCluster` they are the location that
the lookup reports and the name that `existingCluster` gives. The keyless Azure form rests on
them, for the embedder and the answerer alike: the
managed identity `azureClientId` names holds a federated identity credential whose issuer is
`serviceAccountIssuer`, whose subject is `serviceAccountSubject` and whose audience is
`api://AzureADTokenExchange` (or the `azureFederationAudience` set), which admits the app pods'
projected tokens and no other, and the identity needs a role on the Azure AI Foundry resource that
lets it call each deployment it is given, the embedding deployment's and the chat deployment's.
The component writes nothing in Azure: the consumer's Azure program
declares the credential and the role from these two outputs.

The `serviceAccountUid` output is the `metadata.uid` of the app's ServiceAccount `<hostname>`, as
the cluster's API server gave it: in the uid form above it names the app's pods and no account of
the same namespace and name in another cluster of the project's pool, which `principal` names
too. Like every output of the component it resolves only once every child has registered, the
app Deployment's readiness wait included. So a consumer grants by it only a role the app does not
need to become ready; `roles/cloudsql.client`, which that wait needs, stays on the principal's
known form, as above. In a preview that creates the account it is the uid the API server's dry
run of the create answers, which the create replaces, or unknown where no dry run can be made.
With `clusterOnly` it is `""`.

The `listenerServiceAccountUid` output is the `metadata.uid` of the listener's ServiceAccount
`<hostname>-listener`, read as `serviceAccountUid` is, where the listener's pods mount the NATS
seed. A consumer that grants the seed itself names the listener's pods by it in the uid form above,
once an apply has finished: like `serviceAccountUid`, it resolves only after the Deployments'
readiness waits, which need the seed's grants by name already in place.
With `natsAudience`, where no pod mounts the seed and nothing reads that uid, and with
`clusterOnly`, it is `""`.

### The pods

The front door's pods are the tailnet nodes ([The front door](#the-front-door)). Each serves
`https://<hostname>.<tailnetDnsName>` for the Tailscale Service and proxies it to the app's
Service. Without `natsInCluster` it also offers tailnet egress as its own node through its
userspace SOCKS5 proxy, which binds `0.0.0.0:1055` since its callers are pods of their own rather
than containers beside it: the app and the listener reach the NATS hub at its tailnet name through
that proxy's Service, and the policy admits those two alone, since whatever reaches the proxy
leaves the cluster as a front-door node. With `natsInCluster` no pod runs the proxy, the app and
the listener dial `natsUrl` in their own cluster, and the front door serves the tailnet name
alone.

The app pod runs `envoy-dispatch` with the Cloud SQL Auth Proxy native sidecar, which listens only
on `127.0.0.1:5432` with `--private-ip`. The listener pod runs `envoy-listener` as its one
container, bound to `0.0.0.0:9020` rather than to loopback, so its API demands a bearer. It
verifies the app's own projected service-account token: `ENVOY_OIDC_ISSUER` is the cluster's
issuer (the `serviceAccountIssuer` output), `ENVOY_OIDC_AUDIENCE` the listener's own URL,
`http://<hostname>-listener.<namespace>.svc.cluster.local:9020`, and `ENVOY_OIDC_ACCOUNTS` and
`ENVOY_DISPATCH_PRINCIPAL` both `system:serviceaccount:<namespace>:<hostname>`, so that branch
admits the app's account alone, and every send's source `dispatch` and a send's role mark (the
role a message for a `role:` route is sent for) are taken from that account alone. The app pod
mounts that token, minted by the kubelet for the listener's URL with `expirationSeconds: 3600` and
rewritten before it expires, read-only at `/var/run/secrets/envoy-listener/token`, which
`ENVOY_ACCOUNT_TOKEN_FILE` names and Dispatch reads at every listener call. The component also
generates a shared bearer, keeps it in the Secret `<hostname>-listener`, and gives it to the
listener as `ENVOY_API_TOKEN` and to `envoy-dispatch` as `ENVOY_TOKEN`, which Dispatch presents
only on a read or an unsubscribe that the listener refused `401` on the account token twice: a
listener of the release before this one verifies no account token, and the app does not wait for
the listener's rollout (in the SOCKS5 mode the listener waits for the front door, which the app
must come back without), so while both roll a new app pod can reach an old listener pod, and such
a call is made again on the shared token rather than refused. No send is ever made on it: one an
old listener refuses fails its attempt, which the delivery records. The listener runs as machine
`<hostname>`, so the hub's user for this deployment sets `dispatchMachineId` to the component's
`hostname`, or, with `natsAudience`, the broker's two
`dispatch/<hostname>/*` entries name it ([Inputs](#inputs-1)). Both Envoy containers mount the NATS
seed at `/var/run/secrets/envoy/nats-seed`, which `NATS_NKEY_SEED_FILE` names; the seed remains
outside Pulumi state. The seed reaches both through the Secret Manager add-on's CSI driver, and
the component sets only the fields the add-on's documentation names: the volume's driver,
`readOnly` and SecretProviderClass, and the class's `resourceName` and `path`. It sets no mode, file
permission or group for the seed, since the managed add-on documents none, and the kubelet applies
no `fsGroup` of its own to a read-only CSI volume (Kubernetes v1.36.5,
`pkg/volume/csi/csi_mounter.go`, `supportsFSGroup`), so the file's owner, group and mode are
whatever the managed driver gives, which nothing here measures. With the seed each pod runs
`seed-stat` first, the app's before the proxy, which prints those attributes before
`envoy-dispatch` or `envoy-listener` starts ([What a mounted seed shows](#what-a-mounted-seed-shows)).
With `natsAudience` each mounts in its place the projected token of its own
pod's ServiceAccount for that audience, `expirationSeconds: 3600`, rewritten by the kubelet before
it lapses, read-only at `/var/run/secrets/envoy/nats-token`, which `NATS_SERVICE_TOKEN_FILE` names,
and there is no seed and no `seed-stat`. With
`agentSecretsUrl` set, the `envoy-dispatch` container alone also mounts its projected
ServiceAccount token, read-only, at `/var/run/secrets/dispatch/agent-secrets-account-token`; with
`azureEmbedKeySecret`, the Azure key at `/var/run/secrets/azure-embed/key`; with the keyless
Azure form, which `azureChatEndpoint` takes too, the projected token at
`/var/run/secrets/azure-federation/token`; and with `chatTokenSecret`, the answerer's bearer token
at `/var/run/secrets/chat-token/token`.

With `replaceUnderHold` unset or false, each Deployment takes its update strategy from its own
replica count. At one pod it is recreated, stopping the old pod before the new one starts: a roll
would run the outgoing and the incoming builds together, which is safe only once the outgoing
build follows the rules for two builds running side by side and keeps its assets in the shared
store, and a one-pod release cannot know that of the build it replaces. Above one pod it rolls,
with `maxUnavailable: 0` and `maxSurge: 1`, so a new pod is ready before any old one goes down: an
operator who runs a workload above one pod runs such builds and wants no gap in service. So at one
replica an input or image update recreates that workload's one pod, which is a brief outage, and
the front door, at its default of two, rolls. The one input that sets a strategy is
`replaceUnderHold`: with `true`, the app and the listener are recreated at any count and carry
`pulumi.com/skipAwait: "true"`, for a replacement under the writer hold, and the front door keeps
the strategy its count gives it
([The consumer-name mode and the writer hold's update rule](#the-consumer-name-mode-and-the-writer-holds-update-rule)).

Every pod carries two rules over its own Deployment's pods, at any replica count. Required pod
anti-affinity on `kubernetes.io/hostname` puts at most one of them on a node, so a node's loss
takes one pod. A spread over `topology.kubernetes.io/zone` with `maxSkew: 1`, `whenUnsatisfiable:
DoNotSchedule` and `minDomains: 2` leaves a pod Pending rather than stacking a zone; `minDomains`
is what makes the spread hold on Autopilot, which creates nodes on demand while the scheduler
counts only zones that already have nodes, so without it two pods could satisfy the spread in one
zone. Old and new revisions count together, so a surge pod lands in another zone and on another
node than the pods it replaces. Autopilot raises a pod with pod anti-affinity to at least 500m CPU
and 512Mi memory, which is why the component refuses an app pod below that (above) and the
listener requests 500m and 512Mi.

A pod template whose Deployment has no PodDisruptionBudget carries
`cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`: without it the cluster autoscaler
evicts the pod whenever it consolidates the pod's node. Autopilot honours the annotation as
[extended-duration](https://cloud.google.com/kubernetes-engine/docs/how-to/extended-duration-pods)
protection: for up to seven days, from scale-down and node auto-upgrade only (node repair, Compute
Engine maintenance and drains still evict), with each such pod on a node of its own whenever
possible and raised to at least 500m CPU and 512Mi memory. A template whose Deployment has a budget
(`appPdbMinAvailable`, `frontDoorPdbMinAvailable`, `listenerPdbMinAvailable`) carries no
annotation: the budget bounds every voluntary eviction, the autoscaler's among them, and lets the
autoscaler move those pods as far as the budget allows.

Every serving container has a startup and a liveness probe, and a liveness probe fails only when
the process does not answer at all. `envoy-dispatch`'s and `envoy-listener`'s run
`curl -sS -o /dev/null --max-time 8` against their own `/livez` on loopback (ports 8766 and
9020), with a 9-second timeout. `/livez` reads nothing: `envoy-dispatch` and `envoy-listener`
each answer it `204`. Without `-f`, curl exits 0 whatever the status, so any answer passes:
unlike `/healthz`, which reads Postgres (`envoy-dispatch`) or NATS (`envoy-listener`) on every
call, the probe neither fails during a
dependency outage nor waits on a slow hub, so neither restarts every pod. Liveness asks every 10
seconds, and three missed answers in a row restart the container.
Startup asks the same question for longer before liveness takes over: 30 minutes for
`envoy-dispatch` (180 tries 10 seconds apart), since it migrates the database before it listens
and nothing bounds a migration's run time, and 5 minutes for `envoy-listener` (60 tries 5 seconds
apart). The `cloud-sql-proxy` sidecar runs with `--health-check` and serves its health endpoints
on port 9801: its startup probe (`/startup`, once a second for up to a minute) gates
`envoy-dispatch`'s start, and its liveness probe (`/liveness`, every 10 seconds, three failures)
restarts a hung proxy rather than leaving the pod unready for ever. The kubelet probes from the
pod's own node, which the app's NetworkPolicy does not fence, and no other pod reaches port 9801.
The front door's `tailscale` container's liveness probe runs
`tailscale --socket=<socket> version --daemon`, which asks tailscaled's LocalAPI for its status,
answered in every backend state: a node logged out, waiting for login or unapproved is alive, and
a restart would not help it, so only a minute with no answer (every 10 seconds, six failures)
restarts the container. Its startup probe is containerboot's `/healthz`, which answers once the
node has its tailnet addresses, given 3 minutes for a first login. `cert-seed` runs to completion
before tailscaled starts, and `cert-publish` and the advertiser have no liveness probe: they serve
no traffic, their loops log a failure and try again, and `cert-publish` exits on the one state it
cannot recover from, a certificate cache it cannot read.

Readiness is the other question. `envoy-dispatch` is ready while `curl -fsS` of its `/healthz`
succeeds (every 10 seconds, three failures), which Postgres alone decides: the server serves while
NATS is down. `envoy-listener` is ready while `curl -fsS` of its `/healthz` succeeds every 5
seconds, two failures in a row taking it out; that endpoint answers within 5 seconds, so the probe
allows 6. A front-door pod is ready while it hosts the Service ([The front door](#the-front-door)).
Without `natsInCluster` the app and the listener reach NATS only through the front door's SOCKS5
proxy, so with no front-door pod ready the listener fails readiness within its probe's window (10
seconds) and leaves its Service, while the app stays ready, and the in-cluster `allowedNamespaces`
consumers keep it, with its NATS traffic paused (no outbox publish, no delivery intake) until it
reconnects through the proxy and the outbox catches up. It heals itself once a front-door pod is
ready again, since `internal/bus` reconnects without limit (`MaxReconnect = -1`) and no liveness
probe reads NATS. One case does not: a front-door pod whose advertiser spent all 6 certificate
orders waits unready for ever while its liveness probe passes, so if every front-door pod reaches
that state the SOCKS5 Service has no endpoint until someone deletes those pods (`kubectl -n
<namespace> delete pod -l app=<hostname>-tailnet`), whose replacements start over. With
`natsInCluster` neither one's NATS path passes through the front door, so a front door with no
ready pod takes the tailnet name down and leaves their NATS traffic alone.

A stopping app or listener pod keeps serving for a wait after it is told to stop, which is the window its removal from routing has to propagate, and is what its pre-stop wait (`sleep 5` by default) is for.
The app's wait is `preStopSeconds`, 5 seconds by default, and the listener's is its own 5 seconds.
The kubelet runs that wait inside the pod's one `terminationGracePeriodSeconds` and signals the container only once it returns, so each pod asks for the wait plus its own stop, and the two ask for different numbers.
The app asks for `terminationGracePeriodSeconds`, 35 seconds by default: the 5 of the wait added to the thirty `envoy-dispatch`'s own shutdown is built for (`stopGrace` in `packages/envoy/cmd/dispatch/shutdown.go`) rather than taken out of them.
The component refuses a `terminationGracePeriodSeconds` under `preStopSeconds` plus 30, a copy of `stopGrace` that `TestDispatchPodGracePeriodCoversStopGrace` in `packages/envoy/cmd/dispatch` holds to it.
So a deployment whose load balancer needs a longer wait raises both: a wait the grace period does not cover is paid for out of the server's drain, which spends its document service's reserve and kills a slow write mid-commit.
The listener asks for 40 seconds: the five of the wait added to its own stop of 28 seconds, with a
margin of 7 seconds (`listenerGraceMargin`) for the kubelet's own latency between the pre-stop
hook's return and SIGTERM, the container's teardown and a late tick on a loaded node. Whether
five seconds is enough to lose no request across a real release is unmeasured; the consuming
stack's release measures it, with a poll every 250 milliseconds. The front door drains its node
instead ([The front door](#the-front-door)).

Above one replica the app runs that many `envoy-dispatch` processes against one Postgres and one
NATS, and a rolling update runs the previous build beside the new one: "Running more than one
process" in `packages/envoy/cmd/dispatch/README.md` holds the preconditions. The component meets
the first, since every pod reads the one `DISPATCH_SIGNING_KEY` in the Secret
`<hostname>-dispatch`. The second bounds what a migration may change, since the rolling update
runs the new image's migrations while the previous build is still serving: "Database migrations"
in the same README holds the rule. The events outbox publishes from one process at a time, under
a hold another process takes over when its holder stops or loses it (the same README's "Running
more than one process"). A build from before that hold (#2395) takes none and publishes
beside the holder, so the roll that first brings the hold, at more than one replica, runs both
publishers until the last old pod stops; deploy that release at one replica, which recreates the
pod, and raise the count afterwards. Event writes on different issues commit out of id order, and
a process reads the event log for its live readers only up to the safe horizon below which every
event is final. A build from before that change (#2392) reads past an event still open below the
newest one, so during a roll that first brings the change, at more than one replica, an old pod's
live stream and delivery hub can skip an event a new pod commits out of id order; deploy that
release at one replica, which recreates the pod, and raise the count afterwards.
`parentStatusRule` makes a crossing too: a process with the rule off still takes writes that
break it after the one fix at boot has run, and the fix does not run again. So no process of the
earlier setting may serve once a process of the new one does, whether the apply changes the input
or first brings an image that reads it. At one replica the app's `Recreate` strategy stops the
old pod before the new one starts; at more replicas, scale the app to zero before that apply.
Each process closes a client connection after its next response once the connection is 60
seconds old, so after a roll the front door's and the in-cluster callers' keep-alive connections
spread onto the pods that have just come up.

Every container reads its environment once, at start, and Dispatch reads the Azure key file and
the NATS seed once, at boot, as the listener reads the seed, so a pod boots on a secret's new value
only when it restarts. The answerer's bearer token is the exception among the mounted files:
Dispatch reads `DISPATCH_CHAT_TOKEN_FILE` on every call, so a new version of `chatTokenSecret`
reaches a running pod on its own, as the projected tokens do. The component's own Secrets restart
their readers by themselves: each pod
template carries a `checksum/<secret>` annotation holding the resourceVersion of every component
Secret its environment reads, `<hostname>-dispatch` and `<hostname>-listener` on the app,
`<hostname>-listener` on the listener, and `<hostname>-tailnet-auth-key` on the front door only
with `tailnetAuthKey`. The Kubernetes provider replaces a Secret whose data changes, so a new
value (a new `signInClientSecret` or `tailnetAuthKey`, a replaced generated secret) gives the
Secret a new resourceVersion and rolls the pods that read it once the new Secret exists, and
an unchanged Secret never rolls a pod. The listener's bearer, `ENVOY_API_TOKEN` in
`<hostname>-listener`, is on both templates, since the listener serves with it and
`envoy-dispatch` sends it as `ENVOY_TOKEN`:
the two Deployments roll in the same update, and until both have, a call from the app to a
listener pod on the other token is refused. `DISPATCH_AGENT_TOKEN` is also the `agentToken`
output, so a consumer that hands it to its agents passes them the new value too. With
`sharedAgentToken: false` there is no such value: no Secret and no container carries
`DISPATCH_AGENT_TOKEN`, and `agentToken` is the empty string.
`<hostname>-tailnet-tls` carries no checksum: a renewed certificate rolls no pod.

`DISPATCH_SIGNING_KEY` rotates by a roll too, but the variable holds a key set rather than one
key, and which keys it holds is `signingKeyGenerations` ([Inputs](#inputs-1)): the list's
generations' keys, in the list's order, one space between them. Only the Secret
`<hostname>-dispatch` carries that variable, so the `checksum/<hostname>-dispatch` annotation on
the app's pod template is what rolls the app's pods when the set changes; the listener's and the
front door's templates do not carry it, and their pods do not roll. A rotation from the single
key a deployment already has is three applies — `[0]` to `[0, 1]` to `[1, 0]` to `[1]` — each
replacing the app's pods alone, and nobody is signed out at the add or the promote:

1. `[0, 1]` adds generation 1. The app's pods roll onto a set holding both keys: every pod still
   signs with generation 0, and every pod now verifies generation 1.
2. `[1, 0]` promotes it. The pods roll again, signing with generation 1 and still verifying
   generation 0, so every cookie and every refresh token made under the old key keeps working.
3. `[1]` drops generation 0, no sooner than 30 days after step 2, and signs out whoever still
   held a cookie under it.

Each apply leaves the incoming pods' key set sharing its current key with the pods still serving,
which is what lets the roll pass the check that refuses a server whose keys a running server does
not share. These are the three steps of
[Changing the session key](https://cybermonklabs.github.io/legion/dispatch/running-dispatch/#changing-the-session-key),
which states the server-side rule the applies implement.

The component sees one state and never the one before it, so the rest is the operator's to keep:
these are preconditions of that procedure, not guarantees the component makes.

- Never skip the add step. `[0]` to `[1]` gives the incoming pod a key set sharing no current key
  with the pods still serving, which refuse to start beside each other, so above one replica the
  roll stalls and the new pod crash-loops while the old ones keep serving; at one replica, whose
  Deployment strategy is `Recreate`, the running pod is gone before the new one starts, so that
  apply signs everyone out instead. `[0, 1]` to `[1]` is the same skip from the other end: the
  old key is dropped in the very apply that promotes the new one.
- Never drop the old generation sooner than 30 days after the promote, a session cookie's whole
  life: every cookie and every refresh token still under that key dies with it.
- A generation the list drops is destroyed, and the random provider never brings its key back, so
  a rollback to that generation is not possible: an apply naming it again registers a new key,
  not the one that signed those cookies.
- What the component does refuse, before it registers a resource, is only a list holding a
  negative generation or a repeated one.

The projected tokens need no restart either: the kubelet rewrites them in place, and Dispatch
reads the broker token on every call, the keyless Azure form's token on every exchange with
Entra — the answerer's sign-in as much as the embedder's — and the answerer's bearer token on
every call; with `natsAudience` each pod's NATS connection moves to the newer copy of its token
ten minutes before the one it connected with lapses. The secrets the component does not own carry
no checksum, so after rotating one, restart
the Deployments that read it, once the synced Kubernetes Secret or the mounted file holds the new
value:

- the NATS seed: the app's `envoy-dispatch` and the listener's `envoy-listener` each read it once,
  at start
  (`kubectl -n <namespace> rollout restart deployment/<hostname> deployment/<hostname>-listener`);
- the GitHub App key and the Azure key: the app alone reads them, each once at boot
  (`kubectl -n <namespace> rollout restart deployment/<hostname>`). Rotate the App key by adding a
  new key to the App and writing it to the Secret Manager secret SecretSync copies, restarting the
  app, and only then deleting the old key from the App: GitHub accepts every key the App holds,
  and a pod keeps signing with the key it booted with until it restarts.

The front door reads none of these. A region change replaces the component's networked
resources. Keep `deletionProtection` enabled outside deliberate teardown-and-rebuild work:
deleting the Cloud SQL instance deletes its backups. A teardown therefore takes an `up` with
`deletionProtection: false` before `destroy`.

Before an image update, run two of its subcommands against the database, neither of which writes:
`envoy-dispatch census`, which reports what its pending migrations will touch, and
`envoy-dispatch versions`, which says what its next boot would do with each recorded version and
exits 1 where a version would be refused or has no file in that image. Each reaches the database
as the app does, so run it in a one-off pod built from the app's own pod template: its account,
its Cloud SQL Auth Proxy sidecar, the init container `cloud-sql-proxy`, and `DATABASE_URL` as the
app's container reads it. The one-off pod mounts none of the app's volumes, so it takes that init
container alone and not the seeded app's `seed-stat`, which mounts the seed. Run it with a login
that may create pods in `<namespace>`, `IMG` the image by
its digest, and `RUN` either subcommand. The pod gets a name of its own (`generateName`), so a pod
an earlier run left is never read as this one; nothing runs after a failed create; and once the
pod exists, its logs and its exit code are printed and it is deleted:

```sh
IMG=<envoyImage> RUN=versions
P=$(kubectl -n <namespace> get deployment <hostname> -o json | jq --arg img "$IMG" --arg run "$RUN" '
  .spec.template.spec as $app
  | {apiVersion: "v1", kind: "Pod",
     metadata: {generateName: ("dispatch-" + $run + "-"), namespace: .metadata.namespace},
     spec: {serviceAccountName: $app.serviceAccountName, restartPolicy: "Never",
       activeDeadlineSeconds: 600, securityContext: $app.securityContext,
       initContainers: [$app.initContainers[] | select(.name == "cloud-sql-proxy")],
       containers: [$app.containers[] | select(.name == "envoy-dispatch")
         | {name: $run, image: $img, command: ["/usr/local/bin/envoy-dispatch", $run],
            securityContext, env: [.env[] | select(.name == "DATABASE_URL")]}]}}' |
  kubectl create -o name -f -) && P=${P#pod/} && {
  until phase=$(kubectl -n <namespace> get pod "$P" -o jsonpath='{.status.phase}') &&
    { [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; }; do sleep 5; done
  kubectl -n <namespace> logs "$P" -c "$RUN"
  kubectl -n <namespace> get pod "$P" \
    -o jsonpath='{.status.containerStatuses[?(@.name=="'"$RUN"'")].state.terminated.exitCode}{"\n"}'
  kubectl -n <namespace> delete pod "$P"
}
```

### The front door

The front door is built only where the tailnet group is set: `tailnetDnsName`, `tags`,
`tailscaleImage`, `frontDoorToolsImage` and exactly one of `tailnetAuthKey` and `tailnetIdentity`.
With that group unset the component registers none of the front door's pods, Services, policies,
accounts, Secrets or ConfigMap. The rest of this section is about a deployment that has one.

The front door's `frontDoorReplicas` pods each run a tailnet node of their own, registered under
the pod's name (`TS_HOSTNAME` from `metadata.name`), and all of them host one Tailscale Service,
`svc:<hostname>`, so `https://<hostname>.<tailnetDnsName>`, and without `natsInCluster` the SOCKS5
proxy too, answer while any one pod serves. No node holds the name `<hostname>`: it belongs to the
Service. Each pod keeps its node's state (machine key, node key, certificate cache) on its own
`emptyDir`, with `TS_KUBE_SECRET` set empty so containerboot keeps no Kubernetes state Secret,
which every pod would share: a restarted `tailscale` container comes back as the same node, and a
new pod is a new node. Every container of the pod runs as uid 999, since tailscaled writes its
state and certificate cache readable by its own uid alone and grants LocalAPI write access to its
own uid, and drops every Linux capability, since tailscaled runs in userspace.

With `tailnetAuthKey`, each new node logs in once with the key (`TS_AUTH_ONCE`). Mint it reusable,
since every new pod logs in with it, preauthorized, since a node waiting for an admin's approval
never serves, and ephemeral, so the control server removes a node that stopped without logging
out. Mint it with `tags`, which the Service's auto-approval names. Note its expiry and re-mint
it before then, since a pod started after it cannot join. A new `tailnetAuthKey` replaces the
Secret `<hostname>-tailnet-auth-key` and rolls the front door through the pod template's checksum
of that Secret. The Secret and its checksum exist only with `tailnetAuthKey`.

With `tailnetIdentity`, each new node logs in once by the federated identity. Containerboot reads
`TS_CLIENT_ID` and `TS_AUDIENCE` instead of `TS_AUTHKEY`. The component sets `TS_CLIENT_ID` to
`<clientId>?ephemeral=true&preauthorized=true`, adding both attributes, and `TS_AUDIENCE` to
`audience`. Containerboot gets the pod's Google identity token from the GKE metadata server as
the account named in the ServiceAccount's `iam.gke.io/gcp-service-account` annotation. There is
no stored auth key to expire or re-mint.

Before the first apply with `tailnetIdentity`, provide the following. The component creates
neither the Google IAM binding nor the Tailscale federated identity.

- The cluster runs Workload Identity Federation for GKE. Autopilot always runs it.
- The Google service account `googleServiceAccount` exists and grants
  `roles/iam.workloadIdentityUser` to
  `serviceAccount:<cluster project>.svc.id.goog[<namespace>/<hostname>-tailnet]`.
  GKE gives the account's tokens to every container in the pod: `cert-seed`, `tailscale`,
  `cert-publish`, and `advertiser`. Each container could mint auth keys for `tags` and get an
  access token for any IAM role the account holds. Use an account made only for this federation,
  with no IAM roles.
- A Tailscale federated identity with client ID `clientId` and audience `audience` trusts the issuer
  `https://accounts.google.com` and uses the Google service account's unique ID as the subject.
  It holds the `auth_keys` scope and may mint an auth key for every tag in `tags`.

To move a running stack from the key to the identity, meet those three prerequisites first.
Set `tailnetIdentity` and unset `tailnetAuthKey` in one update. The tailscale container's
environment changes and the checksum annotation goes. The Deployment uses `Recreate` at one
pod and `RollingUpdate` with `maxUnavailable: 0` and `maxSurge: 1` above one. Each new pod
is a new node because its state is on its own `emptyDir`, and each old pod's preStop hook logs
its node out. Pulumi deletes the now undeclared Secret `<hostname>-tailnet-auth-key` at the end
of the update, after the Deployment replaces its pods. The key you minted remains in Tailscale
until you delete it.

In either mode the component declares the Service itself. The Serve ConfigMap and the Deployment
are registered after it, so no apply creates a pod before the Service exists. Set the tailnet
policy's auto-approval for `tags` before that apply ([Inputs](#inputs-1)).

No pod advertises the Service by itself (`TS_EXPERIMENTAL_SERVICE_AUTO_ADVERTISEMENT` is `false`).
Each pod's advertiser, a script on the Tailscale image in a container of its own, advertises it
once the pod's certificate gate lets it (below), watches every 5 seconds for the control server's
approval, then orders the Service name's certificate (up to 6 failed orders, with a jittered
backoff; a pod whose orders are spent drains the Service and stays unready), and writes the ready
file once the node is approved and tailscaled holds the certificate. The `tailscale` container's
readiness probe passes only while that file exists, so a pod counts toward a rolling update and
the budget, and receives SOCKS5 traffic where that proxy runs, only while it hosts the Service. A
node still unapproved after 120 seconds is drained, and advertised again 15 seconds later, its
bound doubling up to 16 minutes: that recovers a node that advertised before the Service existed.
The advertiser removes the ready file and starts over when the node changes, logs out or stops
advertising the Service.

Every pod serves the Service name's certificate, and Let's Encrypt issues at most 5 certificates
for one exact set of names in 7 days, from every account together
([Rate limits](https://letsencrypt.org/docs/rate-limits/)). tailscaled caches the certificate in
its state directory and renews it at two thirds of its life, but a new pod starts with an empty
`emptyDir`, so without more every roll would order one per pod. The Secret
`<hostname>-tailnet-tls` keeps one for the pods instead:

- `cert-seed`, an init container on the Tailscale image, copies the published certificate, its key
  and the ACME account key into tailscaled's cache before tailscaled starts;
- the claim gate, in `cert-publish`, lets the pod advertise only with a certificate for the
  Service's name more than 31 days from its end (one no pod renews yet), cached or published, or
  with one of 3 claims per 7 days recorded in the Secret's `legion.dev/certificate-claims`
  annotation, each write conditional on the resourceVersion it read so two pods never take one
  claim. Three leaves room under Let's Encrypt's five for an operator's own order or a retried
  apply. A pod that finds no claim left does not advertise, so orders nothing, and stays unready,
  asking again every 30 seconds. The gate also records each pod's node in the
  `legion.dev/front-door-nodes` annotation. Its read every 30 seconds asks for the Secret's
  metadata alone (`PartialObjectMetadata`), never its certificate key;
- `cert-publish`'s loop, every 60 seconds, writes the pod's own cached certificate into the Secret
  when it ends later than the published one for the same name, so the next pod finds it. The
  claim gate runs beside that loop in the same container, and the first pass that finds the gate
  gone, within about 60 seconds, ends the container with status 1, so the kubelet restarts both
  and the pod's restart count shows it, rather than leaving the pod with nothing deciding. Until
  `cert-publish` runs again (a repeated restart waits longer, under CrashLoopBackOff) the pod is
  not ready, so without `natsInCluster` it leaves the `<hostname>-tailnet` SOCKS5 Service's
  endpoints and the app's and the listener's NATS connections move to the other pods, while its
  advertiser may still host the Tailscale Service.

A renewal is outside the claim budget: each pod's tailscaled renews its own cached certificate at
two thirds of its life, and pods seeded from one certificate reach that point together, so
`frontDoorReplicas` pods order that many certificates at about the same time. Above 5 pods, or
fewer in a week whose orders were already spent, Let's Encrypt refuses some of them; a refused pod
keeps serving its old certificate, which still has a third of its life, and tailscaled tries again
later. Raise `frontDoorReplicas` above 5 only with that in mind.

Without `natsInCluster`, every front-door pod runs tailscaled's SOCKS5 proxy on `0.0.0.0:1055`,
and the Service `<hostname>-tailnet` sends the app's and the listener's NATS connections to
whichever pods are ready. Readiness, which hosting the Service decides, gates the proxy too, so a
pod that cannot host the Service (its claims spent, the Tailscale Service missing or unapproved)
also carries no NATS traffic. That coupling is accepted where it holds: in steady state at least
one pod is ready, and `natsInCluster` ends it, since the app and the listener then dial the hub's
in-cluster Service themselves and no front-door pod runs a proxy or carries NATS traffic.

The front door's grace period is 60 seconds. Its `tailscale` container's preStop hook takes the
node out of the Service and off the tailnet before the pod goes, so a replaced pod leaves no
offline node approved behind: it marks the node as draining and removes the ready file, runs
`tailscale serve drain svc:<hostname>` (at most 5 seconds), waits 20 seconds for clients to stop
choosing this host (containerboot's own figure: about 15 for the control server to choose a new
primary and 5 to spare), and runs `tailscale logout` (at most 5 seconds). Those 30 seconds and
containerboot's own shutdown, at most 25, leave 5 seconds of the 60 for tailscaled to exit before
the kubelet's SIGKILL.

### First deployment

The first Google Cloud deployment proves the Autopilot admission of both native sidecars, the
Secret Manager CSI mount, the Auth Proxy's private-IP connection, the cluster's IP allocation,
tailnet Serve for HTTPS and websockets, the SOCKS5 connection to the hub (the NATS path without
`natsInCluster`), the non-root image user, and the exec-plugin credentials on the machine that
runs Pulumi. It also verifies that the pod is ready, Dispatch reports a schema version, the site
signs in through the configured client, and the database retains backups and point-in-time recovery.

### Moving from a single front-door node

A deployment applied before the front door hosted a Tailscale Service runs one front-door pod
whose node holds the name `<hostname>` and keeps its state in the runtime Secret
`<hostname>-tailscale-state`. The move is an outage, from the moment the old node is gone until a
new pod hosts the Service. The update itself deletes the Role and RoleBinding
`<hostname>-tailscale-state` and changes Deployment `<hostname>-tailnet` in place, since its name
and selector are unchanged. Before it:

1. Prepare the tailnet policy: an auto-approval for `svc:<hostname>` to the front door's `tags`,
   and access for every client of Dispatch. A Tailscale Service is a grant destination of its
   own, so a grant reaches it with `dst: ["svc:<hostname>"]` and `ip: ["443"]`; the Service
   carries no tags, so a grant whose `dst` names `tags` does not reach it. Without a grant of
   that shape, no client reaches Dispatch after the move.
2. Delete the tailnet machine that holds the name `<hostname>`: Tailscale refuses a Service whose
   name a machine holds. Dispatch is off the tailnet from here on.
3. Pass the stack a `tailscale` provider for the tailnet: the component declares `svc:<hostname>`
   itself, with its port `tcp:443` and no tags, after the Cloud SQL instance, and the Serve
   ConfigMap and the front door's Deployment wait for it.
4. Set `frontDoorToolsImage`. Set either `tailnetAuthKey` to a key minted as the front door needs
   it or `tailnetIdentity` after meeting the prerequisites in [The front door](#the-front-door).
5. Optionally seed `<hostname>-tailnet-tls`, so the first pods order no certificate; unseeded,
   they spend one or two of the three weekly claims. The component creates that Secret empty, and
   its provider does not adopt one made by hand, so create it first with an update that targets it
   alone (`pulumi up --target '<the Secret's URN>'`), then write into it, from
   `<hostname>-tailscale-state`, the value of `<hostname>.<tailnetDnsName>.crt` as `tls.crt`,
   `<hostname>.<tailnetDnsName>.key` as `tls.key` and `acme-account.key.pem` as
   `acme-account.key.pem` (the keys tailscaled writes them under in a Kubernetes state Secret).
   The component ignores the Secret's contents, so the full update keeps them.
6. Before the update that sets `appPdbMinAvailable`, delete any budget made by hand named
   `<hostname>` (`kubectl -n <namespace> delete pdb <hostname>`): the component's app budget takes
   that name, and its provider does not adopt an object that already exists.
7. Back up, then delete, the runtime Secret `<hostname>-tailscale-state`, which Pulumi never owned
   and no pod reads any more.
8. Before switching `databaseAvailabilityType` in the same update, set `databaseTier` to the tier
   the instance actually runs, so the instance update does not also resize it.

### Moving a stack that declares the Service itself

Every release with a `tailnetService` input had the consumer declare `svc:<hostname>` in its own
program and pass that Service's `Name`. This release declares the same Service inside the
component, so one tailnet Service would have two owners. Make the move in this order, and never
in one apply:

1. On the old pin, set `retainOnDelete: true` on the consumer's own `tailscale.Service` and
   apply. If that resource is protected, set `protect: false` on it in the same program change
   (`false`, not just no `protect`, when it inherits protection from a protected parent): a
   protected resource is not deleted even with the retain, so the apply that removes it would be
   refused, and a `pulumi state unprotect` run before this apply does not last, since every
   apply writes the program's `protect` back to state. Nothing changes in the tailnet here; the
   stack still owns the Service, and now its delete would drop the state entry alone.
2. In the next apply, remove that resource and the `tailnetService` argument from the program and
   pass the component a `tailscale` provider. The component registers the Service without the
   consumer's dependency, its create is an upsert, so it adopts the live `svc:<hostname>` and
   writes the component's comment and port `tcp:443` over it, sending no tags; the consumer's
   retained delete then removes its own state entry and leaves the Service where it is.

Do not reach for `pulumi state delete` on the consumer's Service instead. A stack that passed
that Service's `Name` as `tailnetService` has the component depending on it — the SDK puts the
input's dependency in the Construct request's `Dependencies`, which becomes the component's own
`DependsOn` — and `pulumi state delete` refuses a resource something in state depends on. The
`--target-dependents` the CLI suggests there removes the Dispatch component and every child of
it from state, which is far worse than the problem.

Removing the consumer's declaration without the retain deletes the Service in that same apply,
after the component has adopted it: readers lose `<hostname>.<tailnetDnsName>`, and the
component's state still records a Service that is gone, so the next `up` plans nothing until a
`pulumi refresh`. Keeping both declarations is no better: two resources then own one Service and
each apply overwrites what the other declared.

### Moving a running stack onto a cluster and a database instance it does not make

A stack that runs on the component's own cluster and Cloud SQL instance can move onto a cluster
and an instance that another program makes. The move takes two or three applies. This section
says what each apply registers, and what Pulumi then does.

**Before the switch.**

- Give every identity that previews or applies the stack `container.clusters.get` on the new
  cluster. The lookup runs in each preview and each update.
- Make sure that the new cluster passes the lookup and runs on the component's Network ([A
  cluster and a database instance the component does not
  make](#a-cluster-and-a-database-instance-the-component-does-not-make)). On a Standard cluster
  with node auto-provisioning off, give the pods a node pool or a compute class that fits them.
- Create the PriorityClass that `priorityClassName` names in the new cluster. With
  `existingNamespace`, create the namespace there too, since the component then makes none.
- With `natsInCluster`, make sure that `natsUrl` names an address that the new cluster resolves
  and reaches, and that the hub admits the namespace of the pods there to its client port. The
  pods dial `natsUrl` with the DNS of the cluster they run in, so the name of a Service in the old
  cluster does not resolve in the new one.
- Move each caller in a namespace that `allowedNamespaces` names to the new cluster, or give it
  another way to Dispatch. The app's Service and its NetworkPolicy move to the new cluster, so a
  pod in the old cluster no longer reaches Dispatch at that Service.
- Make sure that the new instance holds the database `dispatch` and the login `dispatch` with the
  component's password, on a private IP that the pods reach. A promoted replica of the
  component's own instance does.
- Make every federated credential that trusts `serviceAccountIssuer`, such as the Azure
  embedder's and the answerer's, trust the new cluster's issuer too. The new issuer is
  `https://container.googleapis.com/v1/projects/<project id>/locations/<location>/clusters/<name>`.
- With `rbacSecurityGroup`, set the security group on the new cluster in the program that makes
  it: the component's input reaches only the cluster the component makes.

**What the switch stops registering.** Naming `existingCluster` stops the component registering
its Cluster. Naming `existingDatabaseInstance` stops it registering its DatabaseInstance, Database
and User. Pulumi deletes what a program no longer registers. With `deletionProtection` true, each
of those deletes is refused or does harm:

- The Cluster's `deletionProtection` refuses its delete.
- The instance's `deletionProtection` and `deletionProtectionEnabled` refuse its delete. So does a
  `protect` option that a consumer sets on it with a transform.
- The Database's `deletionPolicy` `PREVENT` refuses its delete.
- The User's delete drops the login `dispatch` from the old instance.

With `deletionProtection` false, the apply deletes them. So keep them in state, by adoption or by
retention. `pulumi state delete` alone does not work: it refuses a resource that others in state
depend on. The Kubernetes objects depend on the Cluster, and the Database and the User depend on
the instance.

- **Adoption.** In the switching change, the consumer's program declares each of these resources
  at its root, with an alias to the child's old URN and with a `protect` option of its own.
  Nothing leaves state. The consumer's transforms on those children move onto the root
  declarations.
- **Retention.** An apply before the switch gives each of these resources `retainOnDelete: true`
  and `protect: false`, through a stack transform. Pulumi refuses to remove a protected resource
  even with `retainOnDelete`, so `protect` must go too. The switch then drops them from state, and
  they keep running.

**The applies.**

1. With retention only: the apply that sets `retainOnDelete` and lifts `protect`, as above. It
   changes nothing in Google Cloud.
2. The switch: set `existingCluster`, `existingDatabaseInstance` or both. With `existingCluster`,
   unset `rbacSecurityGroup`, which the component refuses beside it; the old cluster keeps its
   security group, since the provider's field is computed. With `existingDatabaseInstance`,
   unset `databaseVersion`, `databaseTier`, `databaseAvailabilityType` and `databaseWaitsFor`,
   which the component refuses beside it. With adoption, add the root declarations in this same
   change.
3. Later, with `existingCluster` set and once nothing uses the subnetwork: set
   `regionalNetwork: false`. That apply deletes the Subnetwork, Router and RouterNat `<hostname>`.
   It keeps the Network, the GlobalAddress and the Connection.

**What the switch replaces.** Naming `existingCluster` changes the cluster that the kubeconfig
names. So pulumi-kubernetes replaces the component's Kubernetes provider, and every Kubernetes
object on it. Pulumi creates each object in the new cluster first and deletes it from the old
cluster last. Both clusters run the objects for the length of the apply. In that apply:

- The component creates the front door's Secret `<hostname>-tailnet-tls` empty in the new
  cluster, so the front door there orders a new certificate ([The front door](#the-front-door)).
- Pulumi deletes a Namespace that the component made (without `existingNamespace`) from the old
  cluster, with everything in it.
- A consumer that builds its own Kubernetes provider from the stack's last `kubeconfig` output
  still reaches the old cluster.

Naming `existingDatabaseInstance` alone replaces no Kubernetes object. It changes the
`cloud-sql-proxy` argument, which replaces the app's pods as any change to its pod template does.

**After the switch.**

- `clusterName`, `kubeconfig` and `serviceAccountIssuer` name the new cluster.
- `databaseInstance` is the value of `existingDatabaseInstance`.
- `principal` stays the same for a cluster in the same project.
- With `agentSecretsUrl`, the secrets broker's `BROKER_K8S_OIDC_ISSUER` must name the new issuer,
  since Dispatch's account token now comes from the new cluster.
- With `natsAudience`, the broker that runs the hub's NATS auth service must name the new issuer
  as its `BROKER_K8S_OIDC_ISSUER` too, since both pods' NATS tokens now come from the new cluster.
- With `oidcAudience` and no `oidcIssuer`, `DISPATCH_OIDC_ISSUER` is the new issuer, so a caller's
  token must come from the new cluster.

**Before each apply.** Run `pulumi preview` on the stack. Then check two things in its output:

- The Network, the GlobalAddress and the Connection show no step.
- The preview deletes or replaces only the resources that this section names.

The transition tests (`gcp/dispatch_network_test.go`) derive these operations from the
component's registrations, an inference about the Pulumi engine, so the real stack's preview is
the check.

### YAML

```yaml
resources:
  gcp:
    type: pulumi:providers:gcp
  random:
    type: pulumi:providers:random
  tailscale:
    type: pulumi:providers:tailscale
  dispatch:
    type: envoy-infra:gcp:Dispatch
    properties:
      region: <region>
      hostname: example-dispatch
      tailnetDnsName: example-tailnet.ts.net
      tags: [tag:example-dispatch]
      tailnetAuthKey: ${tailnetAuthKey}
      envoyImage: example/envoy@sha256:<digest>
      tailscaleImage: example/tailscale@sha256:<digest>
      cloudSqlProxyImage: example/cloud-sql-proxy@sha256:<digest>
      frontDoorToolsImage: example/envoy@sha256:<digest>
      natsUrl: ${hub.natsUrl}
      natsSeedSecret: projects/example-project/secrets/example-nats-seed
      signInClientId: <client-id>
      signInClientSecret: ${signInClientSecret}
      signInDomain: example.com
    options:
      providers:
        - ${gcp}
        - ${random}
        - ${tailscale}
```

A deployment whose NATS hub answers at an address the app's and the listener's own cluster
resolves sets `natsInCluster` and points `natsUrl` at that address instead, and may set the two
JetStream numbers both containers carry; every other property above is unchanged:

```yaml
      natsUrl: nats://envoy-hub.envoy.svc.cluster.local:4222
      natsInCluster: true
      natsReplicas: 3
      streamMaxBytes: 1073741824
```

A deployment that lets people from outside the company sign in names the second origin they reach
it at and turns outside sign-in on; every other property above is unchanged:

```yaml
      outsideOrigin: https://dispatch-outside.example.com
      signInOutside: true
      # Only where what serves that origin runs in this cluster: its namespace.
      allowedNamespaces: [example-outside]
```

Its app then carries `DISPATCH_OUTSIDE_ORIGIN=https://dispatch-outside.example.com` and
`DISPATCH_SIGNIN_OUTSIDE=1` ([Inputs](#inputs-1)). A deployment that signs them in with a passkey
instead sets `signInPasskey: true` in place of `signInOutside: true`; the component refuses the
two together. Its app then carries `DISPATCH_SIGNIN_PASSKEY=1` right after
`DISPATCH_OUTSIDE_ORIGIN`, and no `DISPATCH_SIGNIN_OUTSIDE`. Either deployment lists the other
domains its Workspace owns, so that Dispatch treats an address on any of them as the Workspace's:

```yaml
      signInWorkspaceDomains: [example.net, example.org]
```

Its app then also carries `DISPATCH_SIGNIN_WORKSPACE_DOMAINS=example.net,example.org`.

A sandbox stack sets neither the tailnet group nor the sign-in group, and sets the two inputs the
mode then requires: `natsInCluster`, since no front door runs a proxy to a tailnet hub, and
`allowedNamespaces`, which is the app's only ingress.

```yaml
resources:
  gcp:
    type: pulumi:providers:gcp
  random:
    type: pulumi:providers:random
  dispatch:
    type: envoy-infra:gcp:Dispatch
    properties:
      region: <region>
      hostname: example-dispatch
      envoyImage: example/envoy@sha256:<digest>
      cloudSqlProxyImage: example/cloud-sql-proxy@sha256:<digest>
      natsUrl: nats://envoy-hub.envoy.svc.cluster.local:4222
      natsInCluster: true
      natsSeedSecret: projects/example-project/secrets/example-nats-seed
      allowedNamespaces: [example-agents]
    options:
      providers:
        - ${gcp}
        - ${random}
```

Its `url` output is `http://example-dispatch.dispatch.svc.cluster.local:8766`, and the pods of the
namespace `example-agents` are the only readers the app's NetworkPolicy admits. They read it with
agent tokens: its app has no `DISPATCH_SIGNIN_*` setting, so nobody signs in through a browser and
every request that needs a person answers `401 NO_IDENTITY`, one carrying a `dsession` cookie from
a stack that ran sign-in before included.

A stack behind the IAP door sets no tailnet input and no Google client, and sets `publicOrigin`,
the origin its own load balancer serves, `loadBalancerSourceRanges`, the ranges that load
balancer's proxies and health checks reach the app's pods from, `networkEndpointGroupName`, the
group its backend service takes as its backend, `iapAudience`, the audience of that backend
service, and `signInDomain`, the domain whose accounts may use Dispatch:

```yaml
resources:
  gcp:
    type: pulumi:providers:gcp
  random:
    type: pulumi:providers:random
  dispatch:
    type: envoy-infra:gcp:Dispatch
    properties:
      region: <region>
      hostname: example-dispatch
      envoyImage: example/envoy@sha256:<digest>
      cloudSqlProxyImage: example/cloud-sql-proxy@sha256:<digest>
      natsUrl: nats://envoy-hub.envoy.svc.cluster.local:4222
      natsInCluster: true
      natsSeedSecret: projects/example-project/secrets/example-nats-seed
      publicOrigin: https://dispatch.example.com
      loadBalancerSourceRanges: [35.191.0.0/16, 130.211.0.0/22]
      networkEndpointGroupName: example-dispatch
      iapAudience: /projects/<project number>/global/backendServices/${backendService.generatedId}
      signInDomain: example.com
      allowedNamespaces: [example-agents]
    options:
      providers:
        - ${gcp}
        - ${random}
```

Its `url` output is `https://dispatch.example.com`, and its app carries `DISPATCH_IDENTITY=iap`,
`DISPATCH_IAP_AUDIENCE` and `DISPATCH_SIGNIN_DOMAIN=example.com` and no other `DISPATCH_SIGNIN_*`
setting. The app's NetworkPolicy admits the two ranges to port 8766 beside the pods of
`example-agents`, and the app's Service carries the `cloud.google.com/neg` annotation that has GKE
make the group `example-dispatch` in each zone of the cluster's region. The load balancer, its
backend service with IAP on, whose backends are that group in each zone, and its certificate are
the stack's own ([Inputs](#inputs-1)).

One `pulumi up` cannot build all of this. Pulumi registers a component only once each of its
inputs resolves, so Dispatch waits for the backend service whose id `iapAudience` holds. The
backend service's backends are the group in each zone, which GKE makes only once Dispatch's
Service carries the annotation, within a few minutes of it, and Compute Engine answers a reference
to a group that does not exist with
`Error 404: The resource '…/networkEndpointGroups/<name>' was not found`. A backend that waits for
Dispatch instead closes a dependency cycle. So the stack applies twice:

1. The first `pulumi up` creates the backend service with no backend yet, and then Dispatch with
   the inputs above. GKE then makes the group `example-dispatch` in each zone of the cluster's
   region. Until the second apply no request through the load balancer reaches Dispatch, since its
   backend service has no backend.
2. Once `gcloud compute network-endpoint-groups list --filter=name=example-dispatch` lists the
   group in every zone of the region, add one backend per zone to the backend service in the
   stack, and run `pulumi up` again. Each backend names its zone's group by URL in `group`,
   `projects/<project>/zones/<zone>/networkEndpointGroups/example-dispatch`, and sets
   `balancingMode: RATE` and a `maxRatePerEndpoint`, since a network endpoint group does not take
   the provider's default mode, `UTILIZATION`
   ([Utilization balancing mode](https://cloud.google.com/load-balancing/docs/backend-service#utilization_balancing_mode)).
   Dispatch's inputs do not change, so this apply leaves Dispatch as it is.

Do not create the groups in the stack instead: GKE syncs no endpoint into a group of that name
that it did not make itself
([NEG is not synced with Service](https://cloud.google.com/kubernetes-engine/docs/how-to/standalone-neg#neg_is_not_synced_with_service)).

A stack that runs Google sign-in at its own origin instead sets the sign-in group in place of
`iapAudience`, and its Google client lists `https://dispatch.example.com/auth/callback`.

### Moving from the tailnet address to a load balancer's address

A stack that serves Dispatch at its tailnet name can serve a load balancer's address beside it, and later serve the load balancer's address alone.
The load balancer, its certificate, its DNS name, its backend and a NetworkPolicy that admits it to the app's pods on port 8766 are the stack's own.
Steps 1 and 3 are each one `pulumi up`.

1. Serve both addresses.
   Set `publicOrigin` to the load balancer's address, and keep every tailnet input of the stack in the YAML above:

   ```yaml
         publicOrigin: https://dispatch.example.com
         trustedProxyRanges: [10.129.0.0/23]
   ```

   The canonical address, the `url` output and the app's `DISPATCH_SERVER_URL` are then `publicOrigin`.
   The front door's name, `https://example-dispatch.example-tailnet.ts.net` for the hostname and tailnet name above, is a served address, rendered as `DISPATCH_SERVED_ORIGINS`, so Dispatch serves both addresses.
   List the callback of each address in the Google client before this apply: `https://dispatch.example.com/auth/callback` and `https://example-dispatch.example-tailnet.ts.net/auth/callback`.
   Set `trustedProxyRanges` to the load balancer's proxy-only subnet, so that Dispatch reads the client address the balancer appends.
   Set `preStopSeconds` and `terminationGracePeriodSeconds` where the load balancer needs more than the default 5 and 35 seconds to stop sending requests to a stopping pod.
   The front door renders as before, so no front-door pod restarts, and the app's pods roll once, since their environment changes.
   `iapAudience`, `loadBalancerSourceRanges` and `networkEndpointGroupName` are refused beside the tailnet inputs.
   `envoy-dispatch` keeps an idle client connection open for 650 seconds, above the 600 seconds an internal Application Load Balancer keeps an idle connection to a backend, so no input sets that timeout.

2. Read the access log.
   Each `dispatch: request` line names the `Host` the request came to in its `host` field (`packages/envoy/cmd/dispatch/README.md`, "Access log"), so the lines show which callers still use the tailnet name.

3. Serve the load balancer's address alone.
   When no caller that matters uses the tailnet name, unset the tailnet inputs, and list the tailnet name in `formerOrigins`.
   A stack without the tailnet inputs requires `natsInCluster`, with a `natsUrl` its own cluster resolves (above):

   ```yaml
         publicOrigin: https://dispatch.example.com
         natsUrl: nats://envoy-hub.envoy.svc.cluster.local:4222
         natsInCluster: true
         formerOrigins: [https://example-dispatch.example-tailnet.ts.net]
         trustedProxyRanges: [10.129.0.0/23]
   ```

   A link written at the tailnet name stays a reference, and Dispatch serves no sign-in, no cookie write and no proof there.
   The component builds no front door, so this apply deletes the front door's objects.
   With `deletionProtection` true, its default, the Tailscale Service `svc:<hostname>` is protected, and Pulumi refuses to delete a protected resource: unprotect that one resource first, with `pulumi state unprotect` and its URN.
   `loadBalancerSourceRanges`, `networkEndpointGroupName` and `iapAudience` are allowed beside `publicOrigin` again.

## host:Listener

### What `host:Listener` deploys

A listener named `<name>` registers these resources, each a child of the listener:

| Resource | Type | What it is |
| --- | --- | --- |
| `<name>-image` | `docker:index/remoteImage:RemoteImage` | Pulls `image`, and leaves it on the host when the resource is deleted (`keepLocally`). |
| `<name>-container` | `docker:index/container:Container` | The listener: see below. |
| `<name>-watchdog` | `command:remote:Command` | Only with `watchdog`: see [The watchdog](#the-watchdog). |

The container is named `containerName` and runs `/usr/local/bin/envoy-listener` on the host's
network, with:

- restart policy `unless-stopped`;
- 30 seconds to stop after `SIGTERM` (`stopTimeout` and `destroyGraceSeconds`);
- log options `max-file=5` and `max-size=20m`;
- a Docker health check, `curl -f http://127.0.0.1:<port>/healthz` every 10 s, with a 3 s timeout,
  3 retries and a 30 s start period;
- `wait: true` with a 90 s `waitTimeout`, or `wait: false` and no `waitTimeout` under
  `waitForHealthy: false` (see [Readiness](#readiness));
- `deleteBeforeReplace`: a change that replaces the container removes the old one before it
  creates the new one, since both take the same name, so the listener is down in between.

Its environment comes from the inputs:

| Variable | Value |
| --- | --- |
| `PORT` | `port` |
| `ENVOY_MACHINE_ID` | `machineId` |
| `NATS_URLS` | `natsUrls`, joined with commas |
| `ENVOY_ALLOW_REMOTE_NATS` | `1` when any URL in `natsUrls` names a host other than `localhost` or a loopback address. The URL is read, never resolved. |
| `ENVOY_SENDER_MESSAGES_PER_MINUTE` | `senderMessagesPerMinute`, when set |
| `ENVOY_SENDER_MESSAGE_BURST` | `senderMessageBurst`, when set |
| `NATS_NKEY_SEED` | `seed`, when set. The whole environment is then a secret in the stack's state. |

The listener serves on the host's loopback, `127.0.0.1:<port>`. This version sets no listen host,
no API token and no webhook routes. The listener's other settings are on the documentation site's
[Envoy page](https://cybermonklabs.github.io/legion/dispatch/envoy/#running-the-listener).

The listener's outputs are `containerName` and `port`.

### Inputs

| Input | Default | What it is |
| --- | --- | --- |
| `machineId` | required | The listener's name, `ENVOY_MACHINE_ID`. It names the durable consumer `listener-<machineId>` and queue group `envoy-listener-<machineId>`; an interior ordinary space becomes a hyphen in both names, and a `.`, `*`, `>`, `/` or `\` becomes `%` and two hex digits, so `host.example.internal` names `listener-host%2Eexample%2Einternal`. |
| `natsUrls` | required | The NATS servers to connect to. May come from another resource or stack. |
| `image` | required | The listener image, such as `ghcr.io/cybermonklabs/legion/envoy:<tag>`. |
| `containerName` | `envoy-listener` | The container's name. |
| `port` | `9020` | The port the listener serves and the health check calls. |
| `senderMessagesPerMinute` | unset | `ENVOY_SENDER_MESSAGES_PER_MINUTE`, from 1 to 60000: how many messages one agent session may send through the listener in a minute. Unset, there is no limit. See [The listener's sender limit](#the-listeners-sender-limit). |
| `senderMessageBurst` | unset | `ENVOY_SENDER_MESSAGE_BURST`, at least 1 and only with `senderMessagesPerMinute`: how many of those messages one session may send at once. Unset, it equals the rate. |
| `seed` | unset | A secret: the nkey seed of the NATS user the listener connects as. May come from another resource or stack. |
| `waitForHealthy` | `true` | Whether `pulumi up` waits on the container's health check. See [Readiness](#readiness). |
| `watchdog` | unset | `{host}`: deploys the watchdog on that SSH address. See [The watchdog](#the-watchdog). |
| `adopt` | unset | `{container, image, watchdog}`: root-level resources this listener takes over. See [Moving an existing deployment onto it](#moving-an-existing-deployment-onto-it). |

Only `natsUrls` and `seed` may come from another resource's output. Every other input takes a value
the program knows when it runs, and the plugin refuses an output there, naming the input.

To run two listeners on one host, for two deployments, give each its own `containerName`, `port`
and `machineId`.

`seed` sets `NATS_NKEY_SEED`, the seed itself. Read it from your secret store at deploy time, or
from a secret config value, so it is held only in your stack's encrypted state. Give a listener a
seed only once its NATS server has nkey users: a server with none sends no nonce, and the
listener's NATS client then refuses to connect rather than connect without the seed
(`packages/envoy/deploy/README.md`).

The listener refuses these before it registers anything, with an error naming what is wrong:

- an nkey seed of any type, in any spelling listed under "What `check` and `verify` print",
  anywhere in its name or in any input but `seed`: `machineId`, `image`, `containerName`,
  `watchdog.host`, `adopt.container`, `adopt.image` or `adopt.watchdog`. The error
  names the input and never the value, as `envoy-infra:host:Listener example-host-a: image holds an
  nkey seed (not echoed)`, since each would reach a resource's inputs, an alias or another refusal.
  `seed` is the one input that is a seed;
- an empty `machineId`, one with leading or trailing whitespace, or one holding `%`, a control
  character, or whitespace other than an interior ordinary space, or one whose durable
  `listener-<machineId>` is over 255 bytes, each escape counted as three (a plain id of up to 246
  bytes fits). The listener refuses the same `%` and the same over-long durable at start, since an
  id holding `%` could give the names of another id. It escapes every other character NATS refuses
  in its durable and queue group names, so the control characters and the other whitespace are
  refused here because a hub's grant entries or the watchdog's heredoc and environment file cannot
  carry them. The listener trims leading and trailing whitespace, which would change both names;
- a `port` outside 1-65535, a `senderMessagesPerMinute` outside 1 to 60000, a
  `senderMessageBurst` below 1, or a `senderMessageBurst` without `senderMessagesPerMinute`;
- `watchdog` with a `containerName` other than `envoy-listener`;
- `watchdog` with `seed`;
- a `watchdog.host` containing `@` or `://`;
- `watchdog` on a listener whose name contains `"`, `$`, a backtick, `\` or a line break, since the
  watchdog's script echoes the name in double quotes;
- `adopt.watchdog` without `watchdog`, since nothing would take the old command over and the
  update would delete it;
- a missing provider (see [Providers](#providers)).

`natsUrls` and `seed` may come from another resource or stack, so the listener checks them only when
it computes the container's environment. That happens at preview, unless they are not known until
the update. It refuses an empty `natsUrls`, a URL in it that is blank, contains a comma (commas
separate the URLs in `NATS_URLS`), holds a control character or holds an nkey seed anywhere, as a
password in its userinfo or a host split across DNS labels would, and a blank `seed`.

The watchdog writes the environment, one variable per line, into a heredoc of a script it runs as
root on the host, so a line break in a value could end the heredoc and run what follows as a
command. That is why no value may hold a control character, even one the program reads from
another stack.

### Providers

A component creates its resources only with providers you pass it in its `providers` resource
option. The listener takes a `docker` provider always, and a `command` provider too when
`watchdog` is set; the hub takes a `gcp` provider; `gcp:Dispatch` takes `gcp` and `random`
providers, a `tailscale` provider too wherever it builds the front door, which is every
deployment but the sandbox, since it declares the Tailscale Service itself, and with
`clusterOnly` a `gcp` provider alone, since it registers no `RandomPassword` and no tailnet
resource.
Their resources use those providers at the version and with the configuration you give
them: a docker provider's `host` decides which Docker daemon the listener runs on, and a gcp
provider's `project` which project the hub or Dispatch is created in. `gcp:Dispatch` creates its
Kubernetes provider from the cluster it creates, so no default Kubernetes provider is used; with
`clusterOnly` it creates no Kubernetes provider at all. The plugin never falls back to a default
provider of its own. Without one, the component fails before it registers anything:

```text
envoy-infra:host:Listener needs a "docker" provider in its providers option
envoy-infra:gcp:NatsHub needs a "gcp" provider in its providers option
envoy-infra:gcp:Dispatch needs a "random" provider in its providers option
```

### Readiness

By default the docker provider waits up to 90 seconds for the container's health check to pass,
and `pulumi up` fails if it does not. The check passes once `/healthz` answers `200`, which it does
from `starting` on, before the listener has connected to NATS. A listener is connected when
`/healthz` answers `"status":"healthy"` or `"status":"degraded"`: a degraded answer is a
dependency that repairs itself, such as a role claim view whose first scan has not delivered every
claim, and the listener behind it is connected and serving. The answers are listed under
[Health and readiness](https://cybermonklabs.github.io/legion/dispatch/envoy/#health-and-readiness).

`waitForHealthy: false` creates the container without waiting on its health check. Use it for a
listener that cannot reach its NATS server when the stack is applied: Docker restarts the listener
until it connects.

### The watchdog

`watchdog: {host: <address>}` installs a systemd timer on the host that checks the
`envoy-listener` container 30 seconds after boot and every 60 seconds after that. When the
container is not running, the timer's script runs `docker start` on it if it is `exited` or
`created`, recreates it if it is missing, and removes and recreates it in any other state but
`paused`, such as `restarting`. A `paused` container stays paused: the script runs `docker start`
on it too, which Docker refuses, so every run fails until someone unpauses it. The script's text
is fixed, since any change to it reruns the create command on every host.

`<name>-watchdog` installs it over SSH from the machine running Pulumi, logging in as root, so
`host` is the bare SSH address with no user and no scheme. The component gives the SSH connection
nothing but that address: no key, no password and no host key. pulumi-command v1.2.1 then
authenticates with the keys of the SSH agent at `SSH_AUTH_SOCK` on that machine, and accepts any
host key (`provider/pkg/provider/remote/connection.go`, `SSHConfig`). So that agent must hold a key
root on the host accepts, or the host must accept the login without a key, as Tailscale SSH does.
A key file that the docker provider's `ssh://` connection reads is not enough. The host needs
systemd, Docker and `jq`. Its create command writes:

- `/etc/envoy/listener.env`, the container's environment;
- `/etc/envoy/watchdog.json`, the image, network and health check to recreate the container with;
- `/usr/local/bin/envoy-watchdog`, the script;
- `/etc/systemd/system/envoy-watchdog.service` and `envoy-watchdog.timer`.

Deleting it stops and disables the timer and removes those files.

These files and units are one set per host and name the container `envoy-listener`, so a watchdog
needs that `containerName`. It recreates a removed container from the environment file, which
holds no secret, so a listener with a `seed` cannot have a watchdog: the recreated listener would
come back without its seed.

The create command's text holds the listener's environment, image, port and name, so changing any
of them is an update that runs the create command on the host again.

### Moving an existing deployment onto it

`adopt` names resources at the root of the stack that this listener's resources take over:

| `adopt` field | Takes over | Becomes |
| --- | --- | --- |
| `container` | a `docker:index/container:Container` | `<name>-container` |
| `image` | a `docker:index/remoteImage:RemoteImage` | `<name>-image` |
| `watchdog` | a `command:remote:Command` | `<name>-watchdog` |

Each of the listener's resources gets an alias to the named resource with no parent, so Pulumi
moves that resource's state onto it instead of deleting one and creating the other. The move
changes nothing on the host only when the listener's inputs reproduce the existing resources
exactly, as listed under [What `host:Listener` deploys](#what-hostlistener-deploys), and the
provider you pass it is the one that manages them now or is configured like it.

For a container `listener-example-host-a` and an image `envoy-image-example-host-a` at the root of a
YAML program, the listener that takes both over reads:

```yaml
  example-host-a:
    type: envoy-infra:host:Listener
    properties:
      # ...the inputs that reproduce the existing container...
      adopt:
        container: listener-example-host-a
        image: envoy-image-example-host-a
    options:
      providers:
        - ${docker-example-host-a}
```

[A preview proves the move](#proving-a-move-with-a-preview).

### Examples

The examples use placeholders: `example-host-a`, `example-project`, the `*.internal.example` hosts
and each `<...>` stand for your own values. The hub's example is in
[docs/nats-hub.md](docs/nats-hub.md#a-nats-hub-in-yaml).

#### YAML

The whole `Pulumi.yaml` of a project with one listener, reading its seed from a secret config
value:

```yaml
name: envoy-listeners
runtime: yaml
packages:
  envoy-infra:
    source: envoy-infra
    version: <version>
    pluginDownloadURL: https://github.com/cybermonklabs/legion/releases/download/envoy-infra-v${VERSION}
config:
  natsSeed:
    type: string
    secret: true
resources:
  docker-example-host-a:
    type: pulumi:providers:docker
    properties:
      host: ssh://root@example-host-a.internal.example
    options:
      version: 4.11.0
  example-host-a:
    type: envoy-infra:host:Listener
    properties:
      machineId: example-host-a
      natsUrls:
        - nats://nats.internal.example:4222
      image: ghcr.io/cybermonklabs/legion/envoy:<tag>
      seed: ${natsSeed}
    options:
      providers:
        - ${docker-example-host-a}
outputs:
  containerName: ${example-host-a.containerName}
  port: ${example-host-a.port}
```

In the project's directory, with your Pulumi backend selected:

```sh
pulumi stack init <stack>
pulumi config set --secret natsSeed <seed>
pulumi preview
```

The preview plans `+ 5 to create`: the stack, the docker provider `docker-example-host-a`, the
listener `example-host-a`, and the listener's `example-host-a-image` (a `RemoteImage`) and
`example-host-a-container` (a `Container`). Its outputs are `containerName: "envoy-listener"` and
`port: 9020`. `pulumi up` then applies it.

#### TypeScript

A listener with a watchdog, taking its NATS URLs from another stack's output. It has no seed,
since a watchdog cannot have one:

```ts
import * as pulumi from "@pulumi/pulumi";
import * as command from "@pulumi/command";
import * as docker from "@pulumi/docker";
import * as envoyInfra from "@sjawhar/envoy-infra";

const nats = new pulumi.StackReference("<organization>/<nats-project>/<stack>");

const dockerHost = new docker.Provider("docker-example-host-a", {
  host: "ssh://root@example-host-a.internal.example",
});
const commandHost = new command.Provider("command-example-host-a");

const listener = new envoyInfra.host.Listener(
  "example-host-a",
  {
    machineId: "example-host-a",
    natsUrls: nats.requireOutput("natsUrls"),
    image: "ghcr.io/cybermonklabs/legion/envoy:<tag>",
    watchdog: { host: "example-host-a.internal.example" },
  },
  { providers: [dockerHost, commandHost] }
);

export const containerName = listener.containerName;
```

## The AWS components

`aws:NatsService` and `aws:WebhookListener` run Envoy on ECS Fargate in a VPC you already have.
Your network, ECS cluster, roles, security groups, private DNS namespace, load balancer and alarm
topic stay in your program; the components take them as inputs. A program usually runs both, the
listener connecting to the NATS service's `internalUrl`, as the [Python example](#python-example)
does.

### What `aws:NatsService` deploys

A NATS service named `<N>` registers these resources, each a child of the component:

| Resource | Type | What it is |
| --- | --- | --- |
| `<N>-efs` | `aws:efs/fileSystem:FileSystem` | JetStream's store: encrypted, `generalPurpose`, `elastic` throughput. |
| `<N>-efs-sg` | `aws:ec2/securityGroup:SecurityGroup` | Its mount targets' group, in `vpcId`. |
| `<N>-efs-ingress`, `<N>-nfs-egress` | `aws:ec2/securityGroupRule:SecurityGroupRule` | NFS (TCP 2049) from `securityGroupId` into that group, and out of `securityGroupId` to it. |
| `<N>-efs-mt-<i>` | `aws:efs/mountTarget:MountTarget` | One in each subnet of `subnetIds`, `<i>` its index there. |
| `<N>-efs-ap` | `aws:efs/accessPoint:AccessPoint` | `/nats-data`, owned by uid and gid 1000 (the `nats` image's user), mode 755. |
| `<N>-log-group` | `aws:cloudwatch/logGroup:LogGroup` | `logGroupName`, kept `logRetentionDays` days. |
| `<N>-tsnet-efs`, `-tsnet-efs-sg`, `-tsnet-efs-ingress`, `-tsnet-nfs-egress`, `-tsnet-efs-mt-<i>`, `-tsnet-efs-ap` | as above | The sidecar's tailnet state, so its node keeps its identity across tasks: the same shape, with the access point at `/tsnet-state`, owned by root, mode 700. |
| `<N>-task` | `aws:ecs/taskDefinition:TaskDefinition` | `family`, `cpu` and `memory` on Fargate (`awsvpc`), with the two containers below and both file systems mounted through their access points with transit encryption. |
| `cloudMapServiceLogicalName` | `aws:servicediscovery/service:Service` | `cloudMapServiceName` in the namespace: an `A` record, TTL 10 s, `MULTIVALUE`. |
| `<N>-service` | `aws:ecs/service:Service` | One task on Fargate `platformVersion`, in `subnetIds` with `securityGroupId` and no public address, registered in Cloud Map, with ECS Exec on, created after every mount target. It deploys at 0% minimum and 100% maximum, so the old task stops before the new one starts: two tasks would share the JetStream store and the tailnet node. |
| `<prefix>-route-disconnect-filter`, `-slow-consumer-filter`, `-jetstream-error-filter`, `-auth-error-filter` | `aws:cloudwatch/logMetricFilter:LogMetricFilter` | `<prefix>` is `metricFilterLogicalNamePrefix`; see below. |

Each tagged child carries `baseTags` and a `service` tag: `<N>` on the JetStream file system and
its access point, the log group, the task definition, the Cloud Map service and the ECS service;
`<N>-efs` on the JetStream group; `<N>-tsnet`, `<N>-tsnet-efs` and `<N>-tsnet-ap` on the
tailnet-state file system, group and access point. The rules, mount targets and filters carry none.

The task runs two containers, both logging to the log group through `awslogs` in `region`:

- `nats`, `natsImage`: clients on 4222, cluster routes on 6222 and monitoring on 8222, JetStream's
  store at `/data`, and a health check fetching `http://localhost:8222/healthz`, or
  `http://127.0.0.1:8222/healthz` beside `privateProjects`, where monitoring listens on loopback alone. Without
  `authorization` the image's entrypoint runs `nats-server` with `serverArgs`. With it, `/bin/sh -c`
  runs a start script that writes the rendered configuration, public keys only
  ([NATS authorization](#nats-authorization)), to `configPath` and execs
  `nats-server --config <configPath>` with `serverArgs`.
  [`envoy-infra render nats-start-script`](#nats-start-script) prints that script.
- `tailscale-sidecar`, `tailscaleImage`: serves the NATS client port on the tailnet as
  `tailnetHostname`, advertising `tailnetTags`, with its state at `/var/lib/tailscale`. Its auth key
  is the OAuth client secret at `tailnetClientSecretArn`, which ECS injects, with
  `?ephemeral=<tailnetEphemeral>&preauthorized=true` appended.

The filters count nats-server's own log lines into metrics in `metricNamespace`, 1 for each
matching line and 0 for a period whose lines all miss:

| Filter | Pattern | Metric |
| --- | --- | --- |
| `route-disconnect` | `"Router connection closed"` | `RouteDisconnections` |
| `slow-consumer` | `"Slow Consumer Detected"` | `SlowConsumers` |
| `jetstream-error` | `?"JetStream out of" ?"JetStream failed to store" ?"JetStream being DISABLED" ?"NO quorum, stalled"` | `JetStreamErrors` |
| `auth-error` | `?"authentication error" ?"Subscription Violation" ?"Publish Violation"` | `AuthErrors` |

Its outputs are `serviceArn` (the ECS service's ARN), `serviceName`, `efsId` (JetStream's file
system), `logGroupName`, `taskDefinitionArn`, `metricNamespace` and `internalUrl`,
`nats://<cloudMapServiceName>.<cloudMapNamespaceName>:4222`.

### `aws:NatsService`'s inputs

| Input | Default | What it is |
| --- | --- | --- |
| `authorization` | unset | The server's nkey authorization, an `aws:Authorization` ([NATS authorization](#nats-authorization)): `users`, `noAuthUser`, the auth service's `callout`, a `nats:AuthCallout` (`issuer`, `xkey`, `serviceUser`, each required), and `privateProjects`, refused without `callout`, beside `noAuthUser`, beside any user but `callout.serviceUser`, and when `callout.serviceUser` is granted more than the auth service's grant. With `privateProjects` the start script binds nats-server's monitoring to `127.0.0.1`, whatever port `serverArgs` open it on: the port answers `/connz`, `/subsz` and `/jsz` with no authentication, naming every client's subjects, connections and consumers, and the task's port mapping and the consumer's security group would otherwise let a peer in the VPC read them. Beside `privateProjects` the container's health check reads `127.0.0.1:8222` (`core.PrivateMonitorHost`), since busybox `wget` on the image takes `::1` for `localhost` whenever the task's loopback has IPv6, and nothing listens there; without it the check reads `localhost:8222`, as before. Unset, NATS runs with no authorization block. |
| `configHeader` | with `authorization` | The rendered configuration's header lines, each written as a `# ` comment; `[]` for none. Required with `authorization` and refused without it, since only its start script writes a configuration. |
| `serverArgs` | required | `nats-server`'s arguments: JetStream, its store directory, the ports. With `authorization` they follow `--config <configPath>`. |
| `configPath` | with `authorization` | Where the start script writes the configuration in the container. Required with `authorization` and refused without it. |
| `natsImage`, `tailscaleImage` | required | The two containers' images. |
| `tailnetHostname` | required | The sidecar's node name, `TS_HOSTNAME`. |
| `tailnetTags` | required | The tags the node advertises, joined with `,` into `--advertise-tags`: at least one, since an auth key made from an OAuth client must advertise one. |
| `tailnetClientSecretArn` | required | The secret holding the tailnet OAuth client secret. |
| `tailnetEphemeral` | `false` | Whether the node's auth key is ephemeral. |
| `region` | required | The containers' `awslogs-region`. |
| `vpcId` | required | The VPC the file systems' groups are in. |
| `subnetIds` | required | The task's subnets, at least one. Each file system has a mount target in each, named by its index. |
| `securityGroupId` | required | The NATS task's group, which you build. |
| `clusterArn`, `executionRoleArn`, `taskRoleArn` | required | The ECS cluster and the task's two roles. |
| `cloudMapNamespaceId`, `cloudMapNamespaceName` | required | The private DNS namespace the service registers in. |
| `cloudMapServiceName` | required | The service's name in it. |
| `cloudMapServiceLogicalName` | required | The Cloud Map service's logical name. |
| `family`, `cpu`, `memory`, `platformVersion` | required | The task definition's family and size, and the service's Fargate platform version. |
| `logGroupName`, `logRetentionDays` | required | The log group. |
| `baseTags` | required | Tags on every tagged child, beside `service`, which the component sets. |
| `metricNamespace` | required | The namespace of the filters' metrics. |
| `metricFilterLogicalNamePrefix` | required | What the filters' logical names start with. |
| `waitForSteadyState` | unset | The ECS service's `waitForSteadyState`, set only when given. |
| `adopt` | `false` | See [Moving an existing deployment onto them](#moving-an-existing-deployment-onto-them). |

### What `aws:WebhookListener` deploys

A listener named `<N>` registers these resources, each a child of the component:

| Resource | Type | What it is |
| --- | --- | --- |
| `<N>-log-group` | `aws:cloudwatch/logGroup:LogGroup` | `logGroupName`, kept `logRetentionDays` days. |
| `cloudMapServiceLogicalName` | `aws:servicediscovery/service:Service` | `cloudMapServiceName` in the namespace: an `A` record, TTL 10 s, `MULTIVALUE`. |
| `<N>-execution-api-token-read` | `aws:iam/rolePolicy:RolePolicy` | On `executionRoleName`: `secretsmanager:GetSecretValue` on `apiTokenSecretArn`. |
| `<N>-execution-nats-nkey-seed-read` | `aws:iam/rolePolicy:RolePolicy` | The same on `seedSecretArn`, only when it is given. |
| `<N>-task` | `aws:ecs/taskDefinition:TaskDefinition` | `family`, `cpu` and `memory` on Fargate (`awsvpc`), with the one container below, created after both policies and after `apiTokenSecretVersionId`'s resource. |
| `<N>-service` | `aws:ecs/service:Service` | One task in `subnetIds` with `securityGroupId` and no public address, its port 9020 in `targetGroupArn`, registered in Cloud Map, with ECS Exec on, created after `natsServiceArn`'s resource. It deploys at 100% minimum and 200% maximum, so a healthy target stays in the target group; the circuit breaker rolls back a replacement that keeps failing to start, the service waits for steady state, ECS ignores load-balancer health for 120 s while a task starts, and create and update time out after 15 minutes. |
| `<N>-<filter>` | `aws:cloudwatch/logMetricFilter:LogMetricFilter` | Nine, on the log group; `envoy-infra render metric-filters` prints them. |
| `<N>-<alarm>` | `aws:cloudwatch/metricAlarm:MetricAlarm` | Six, below. |

The log group, the Cloud Map service, the task definition, the service and the alarms carry
`baseTags` and `service: <N>`; the policies and the filters carry none.

The container, `envoy-listener`, runs `/usr/local/bin/envoy-listener` from `image` on port 9020.
Its health check fetches `/healthz` on the task's own address, the one the target group probes. Its
environment, in this order:

| Variable | Value |
| --- | --- |
| `PORT` | `9020` |
| `ENVOY_LISTEN_HOST` | `listenHost` |
| `ENVOY_MACHINE_ID` | `machineId` |
| `NATS_URLS` | `natsUrls`, joined with commas |
| `ENVOY_ALLOW_REMOTE_NATS` | `1` when any URL names a host other than `localhost` or a loopback address |
| `ENVOY_SENDER_MESSAGES_PER_MINUTE` | `senderMessagesPerMinute`, when set |
| `ENVOY_SENDER_MESSAGE_BURST` | `senderMessageBurst`, when set |
| `ENVOY_NATS_REPLICAS` | `natsReplicas` |
| `ENVOY_WEBHOOKS` | `webhooks`, joined with commas, when it lists one |
| `ENVOY_GITHUB_MENTION_TRIGGER`, `ENVOY_REVIEWER_APP_ID` | `mentionTrigger`, `reviewerAppId`, with `github` |
| `ENVOY_VERDICT_APP_ID` | `verdictAppId`, with `github`, only when given |

ECS injects its secrets from their ARNs: `ENVOY_GITHUB_WEBHOOK_SECRET` with `github`,
`ENVOY_SLACK_SIGNING_SECRET` with `slack`, `ENVOY_API_TOKEN`, and `NATS_NKEY_SEED` with
`seedSecretArn`.

Each alarm pages `alarmTopicArn` on one matching line in five minutes (`Sum` over 300 s at least 1,
missing data not breaching) and sends the OK transition there too, so the channel sees the signal
stop: `<N>-publish-failure` (a JetStream publish that did not complete), `<N>-webhook-refused` (a
delivery NATS can never take, answered 422), `<N>-reconnect-hooks-stalled` (a KV watch rebuild that
has not succeeded for a minute after a NATS reconnect, so the listener's caches serve what they
last held and `/healthz` answers 200 `degraded`), `<N>-stream-subject-dropped` (a start that
dropped another deployment's overlapping stream subject), `<N>-durable-refused` (a start that
refused its durable consumer, or whose NATS grant refused the durable's read, create or update)
and `<N>-subscribe-exhausted` (a start that gave up binding its durable subscription).
`<N>-publish-failure` and `<N>-webhook-refused` count a GitHub delivery's
first failure or refusal in each listener task: a later one of the same delivery, such as each of
the redeliveries Dispatch's sweep asks for over 72 hours, is logged
`redelivery <delivery>: <action> refused` (or `failed`), which no filter counts, so one delivery
pages once per task, and again after a restart. Each description names `logGroupName` as the log
to read, and assumes the wiring of the deployment the alarms were written for: that GitHub
deliveries come from Dispatch's GitHub App (`legion-envoy`), whose redelivery sweep retries them,
and that Slack retries an event three times.
A listener fed otherwise pages the same way, with descriptions that overstate what is retried.

Its outputs are `serviceArn`, `serviceName`, `logGroupName`, `taskDefinitionArn` and
`internalUrl`, `http://<cloudMapServiceName>.<cloudMapNamespaceName>:9020`.

### `aws:WebhookListener`'s inputs

| Input | Default | What it is |
| --- | --- | --- |
| `machineId` | required | `ENVOY_MACHINE_ID`, the listener's name. It names the durable consumer `listener-<machineId>` and queue group `envoy-listener-<machineId>`; an interior ordinary space becomes a hyphen in both names, and a `.`, `*`, `>`, `/` or `\` becomes `%` and two hex digits. |
| `natsUrls` | required | The NATS servers. May come from another resource as an output of the whole list, such as `nats.internal_url.apply(lambda url: [url])`. |
| `image` | required | The listener image, such as `ghcr.io/cybermonklabs/legion/envoy@sha256:<digest>`. |
| `region` | required | The container's `awslogs-region`. |
| `apiTokenSecretArn` | required | The secret holding the listener's API token. |
| `apiTokenSecretVersionId` | required | The token's secret version. The component only orders the task definition after it, so pass your `SecretVersion`'s `versionId` output: a literal orders nothing. |
| `seedSecretArn` | unset | The secret holding the seed of the NATS user the listener connects as. Unset, it connects with none. |
| `webhooks` | required | The webhooks the listener serves: `["github", "slack"]`, or `[]` for none. With `[]` the container carries no webhook's setting or secret, and the listener mounts no webhook route. This version takes no other list. |
| `githubWebhookSecretArn`, `reviewerAppId`, `mentionTrigger` | with `github` | Required while `webhooks` lists `github`, refused while it does not. `reviewerAppId` stays required beside `verdictAppId`: an earlier listener requires `ENVOY_REVIEWER_APP_ID` whatever `ENVOY_VERDICT_APP_ID` holds, so a rollback to one needs it. |
| `verdictAppId` | optional, with `github` | The verdict App: the listener records a `tester` or `architect` check run only from it and no `legion-verdict` run from any App, and leaves its own check suites out of the CI record. Not given, the listener reads `reviewerAppId`'s `ENVOY_REVIEWER_APP_ID` in its place. Written only when given; refused blank, refused when it is not a GitHub App id (a whole number above 0 with no leading zero), and refused while `webhooks` does not list `github`. Give Dispatch the listener's verdict App id, this input or `reviewerAppId` where this is not given (`envoy-infra:gcp:Dispatch`'s `verdictAppId`, or `DISPATCH_VERDICT_APP_ID`), so Dispatch's CI reconcile pass accepts the same App's `tester` and `architect` check runs as the listener. |
| `slackSigningSecretArn` | with `slack` | Required while `webhooks` lists `slack`, refused while it does not. |
| `clusterArn`, `executionRoleArn`, `taskRoleArn` | required | The ECS cluster and the task's two roles. |
| `executionRoleName` | required | The execution role's name, which the read policies attach to. |
| `subnetIds` | required | The task's subnets, at least one. |
| `securityGroupId` | required | The listener task's group, which you build. |
| `targetGroupArn` | required | Your load balancer's target group. |
| `cloudMapNamespaceId`, `cloudMapNamespaceName`, `cloudMapServiceName`, `cloudMapServiceLogicalName` | required | As for `aws:NatsService`. |
| `family`, `cpu`, `memory` | required | The task definition's family and size. |
| `logGroupName`, `logRetentionDays` | required | The log group, which the filters read and the alarms' descriptions name. |
| `listenHost` | required | `ENVOY_LISTEN_HOST`. The listener binds `127.0.0.1` when it is blank, where the target group cannot reach it. |
| `natsReplicas` | required | `ENVOY_NATS_REPLICAS`, from 1 to 5: the deployment's replica count, which the listener creates its stream and buckets at and raises them to, at start and every 30 seconds after. Every Envoy program of the deployment carries the same value. More than 1 needs a clustered NATS; `aws:NatsService` runs one server. |
| `senderMessagesPerMinute` | unset | `ENVOY_SENDER_MESSAGES_PER_MINUTE`, from 1 to 60000: how many messages one agent session may send through the listener in a minute. Unset, there is no limit. See [The listener's sender limit](#the-listeners-sender-limit). |
| `senderMessageBurst` | unset | `ENVOY_SENDER_MESSAGE_BURST`, at least 1 and only with `senderMessagesPerMinute`: how many of those messages one session may send at once. Unset, it equals the rate. |
| `alarmTopicArn` | required | The SNS topic the alarms page and clear on. |
| `baseTags`, `metricNamespace` | required | As for `aws:NatsService`. |
| `natsServiceArn` | required | The NATS service's ARN. The component only orders its ECS service after it, so the listener rolls out after NATS, which by then holds the key the listener presents: pass the `NatsService`'s `serviceArn` output, not a literal. |
| `adopt` | `false` | See [Moving an existing deployment onto them](#moving-an-existing-deployment-onto-them). |

### What the AWS components refuse

Each component refuses these before it registers anything, with an error naming the component and
the input:

- Either, first: a name, or any plain string input, that holds an nkey seed of any type and in any
  spelling (`bus.HoldsSeed`), named by its path (`authorization.users[1].name`, `tailnetTags[1]`,
  `baseTags[env]`, or `a key of baseTags`) and never quoted, as `<path> holds an nkey seed (not
  echoed)`. Every one of them reaches a refusal, a registered name, tag or alias, a resource's
  inputs or the container definitions. An authorization's `nkey` is such an input too, and core
  also refuses any nkey that is not a user public key without quoting it.
- `aws:NatsService`: a `configHeader` or `configPath` missing while `authorization` is given (an
  empty `configPath` counts as missing) or given while it is not, each checked before the
  authorization; then, as `StartScript` checks them (see
  [NATS authorization](#nats-authorization)), an `authorization` it refuses, a `serverArgs` entry
  that sets nats-server's `-c`, `-config`, `-user`, `-pass`, `-auth`, `-cluster`,
  `-cluster_listen` or `-routes`, and a `configHeader` line holding a line break; an empty
  `subnetIds`; an empty `tailnetTags`; a `baseTags` holding `service`.
- `aws:WebhookListener`: a `webhooks` not given at all (give `[]` for a listener with no webhook);
  a webhook's input missing while `webhooks` lists it (a blank `reviewerAppId` or `mentionTrigger`
  counts as missing) or given while it does not, each input checked before the list; then a
  `webhooks` other than `[]` or exactly `["github", "slack"]`, then a `senderMessagesPerMinute`
  outside 1 to 60000, a `senderMessageBurst` below 1 or one without `senderMessagesPerMinute`; an
  empty `machineId`, one with leading or trailing whitespace, or one holding `%`, a control
  character, or whitespace other than an interior ordinary space, or one whose durable
  `listener-<machineId>` is over 255 bytes, each escape counted as three; a `listenHost` holding
  a control character; a blank `listenHost`; a `natsReplicas` below 1 or above 5; an empty
  `subnetIds`; a `baseTags` holding `service`.
- Either, without an `aws` provider (see [Providers and transformations](#providers-and-transformations)).

`natsUrls` may come from another resource, so the listener checks it when the container's
definitions are computed, at preview unless it is not known until the update: it refuses an empty
list, and a URL that is blank, holds a comma or holds a control character. An optional secret ARN
that is given but resolves to no value is refused the same way. Every input that takes an output,
the secret ARNs included, is refused once it resolves to a value holding a seed, naming its path,
so no child is registered with it.

### Inputs that take an output

The inputs a program takes from its other resources are Pulumi inputs: the IDs, ARNs and names of
your resources, the optional secret ARNs, `natsUrls`, and each element of `subnetIds`. Every other
input takes a value the program knows when it runs, and the plugin refuses another resource's
output there, naming the input, before the component registers anything. The schema marks those
inputs `plain`, but only partly: pulumi-go-provider's inference marks a list's or a map's elements
and not the list or map, and nothing in an object type. So a generated SDK takes an output for
`authorization`, `configHeader`, `serverArgs`, `tailnetTags`, `webhooks` and `baseTags`, and the
plugin refuses it:

```text
envoy-infra:aws:NatsService resource 'example-nats' has a problem: failed to copy inputs for example-nats (envoy-infra:aws:NatsService): copying input "configHeader": expected destination type to implement pulumi.Input or pulumi.Output, got []string
```

`subnetIds` is a list of inputs, not an input of a list: each subnet ID may be an output, but the
list itself must be known when the program runs, since each component counts the subnets to name
their mount targets and place the service. The generated SDK accepts one output for the whole
list, such as `subnet_ids=vpc.private_subnet_ids`, and the plugin refuses it:

```text
copying input "subnetIds": expected destination type to implement pulumi.Input or pulumi.Output, got []pulumi.StringInput
```

Pass a list with one entry per subnet, each entry a subnet's ID or its output.

### Secrets stay yours

The components take each secret as the ARN of a Secrets Manager secret you declare: the
listener's API token, the NATS user's seed, the webhook secrets and the tailnet OAuth client. They
create no secret and no random value, and no secret's value passes through their inputs or Pulumi
state: ECS injects each into its container from the ARN. The listener's policies let its execution
role read the token and, with `seedSecretArn`, the seed. The execution roles must already be able to
read the others: the tailnet OAuth client and the GitHub and Slack secrets.

### Every deployment value is an input

The components hold no deployment's names. Each child's logical name comes from the component's
name, the Cloud Map services' from `cloudMapServiceLogicalName` and the NATS filters' from
`metricFilterLogicalNamePrefix`; physical names, tags, metric namespaces and the configuration's
header lines are inputs. What Envoy fixes stays fixed in the component: the ports, the containers'
names, commands and health checks, the volumes and mount paths, the sidecar's script, the filters'
patterns and the alarms' shape and text.

The AWS provider normalises the order and whitespace of a task definition's
`containerDefinitions`, but compares each string in them byte for byte. The components write the
container definitions as Python's `json.dumps` writes them, and the start script, the sidecar's
script and the health checks exactly as the deployment they were written for writes them, so that
deployment's task definitions preview as `same` once it moves onto them.

### Providers and transformations

Each component creates its resources with the `aws` provider you pass it in its `providers`
option, at the version and with the configuration you give it, and never falls back to a default
provider of the plugin's own SDK version. Without one, it fails before it registers anything:

```text
envoy-infra:aws:NatsService needs a "aws" provider in its providers option
```

A component's children are registered by the plugin, not by your program. `protect` on the
component reaches each of them, since a child inherits it, and so does a resource transform
(`transforms`, or `register_resource_transform` in Python). A stack transformation registered with
the legacy API (`transformations`, `register_stack_transformation`) runs only on your program's
own resources, so write an option meant for a child as a transform or on the component.

### Moving an existing deployment onto them

With `adopt: true`, each child gets an alias to the root-level resource of its own name and type,
with no parent, so Pulumi moves that resource's state onto the child instead of deleting one and
creating the other. The move changes nothing in AWS only when:

- each child's logical name is the existing resource's: the component's name, and
  `cloudMapServiceLogicalName` and `metricFilterLogicalNamePrefix`, reproduce the existing names;
- `subnetIds` lists the subnets in their existing order, since subnet `<i>`'s mount targets are
  `<N>-efs-mt-<i>` and `<N>-tsnet-efs-mt-<i>`;
- every input reproduces the existing resources, the container definitions byte for byte;
- the `aws` provider you pass is configured exactly as the one that manages them now. Moving a
  resource from the default provider to an explicit one is decided by the explicit provider's diff
  of its configuration, so give it every setting the default provider has, its region included.
  The preview then also creates that provider, which exists only in Pulumi state.

[A preview proves the move](#proving-a-move-with-a-preview).

### Moving back

The move is one-way. After an update with `adopt: true`, the stack's state holds only the
children, so a program that drops the component and declares the old root-level resources again
plans to create each of them and delete each child, both EFS file systems included. To move back,
either:

- give each root-level resource an alias to its child: the same name and type, with the component
  as its parent (in Python, `pulumi.Alias(parent="<the component's URN>")`); or
- move the children's state out and back with `pulumi state move`: to a scratch stack, where each
  becomes a root-level resource, then back to the stack. Moving them within one stack
  (`--source` and `--dest` the same) removes them from its state.

Prove either with a preview, as for the move onto the components. Until you no longer need a way
back, set `protect` on the component: each child inherits it, so Pulumi refuses to delete one.
Before the move back, unprotect the component alone (`pulumi state unprotect <its URN>`), so the
update can delete it from state.

### Python example

A program running both components, with its own API token. The `example-*` values and the
`*.internal.example` hosts stand for your own; each string standing for one of your network's,
cluster's, roles' or load balancer's resources would be that resource's output:

```python
import pulumi
import pulumi_aws as aws
import sjawhar_envoy_infra as envoy_infra

config = pulumi.Config()
region = pulumi.Config("aws").require("region")

# Configure this provider as your default aws provider is configured.
aws_provider = aws.Provider("envoy-aws", region=region)
components = pulumi.ResourceOptions(providers=[aws_provider])

arn = f"arn:aws:secretsmanager:{region}:000000000000:secret:example/envoy/"
cluster_arn = f"arn:aws:ecs:{region}:000000000000:cluster/example-cluster"
execution_role_arn = "arn:aws:iam::000000000000:role/example-execution"
task_role_arn = "arn:aws:iam::000000000000:role/example-task"
subnet_ids = ["subnet-0example0000000a", "subnet-0example0000000b"]
base_tags = {"project": "example-project", "env": "example-env"}

api_token = aws.secretsmanager.Secret("example-api-token", name="example/envoy/api-token")
api_token_version = aws.secretsmanager.SecretVersion(
    "example-api-token-version",
    secret_id=api_token.id,
    secret_string=config.require_secret("apiToken"),
)

nats = envoy_infra.aws.NatsService(
    "example-nats",
    authorization=envoy_infra.aws.AuthorizationArgs(
        users=[
            envoy_infra.aws.UserArgs(
                name="example-listener",
                nkey="UBERXOSHFHFLL7YEXXH7RYEJLK455TF4BOZLIHD5R6NF5FFISNHEXIZO",
                publish=envoy_infra.nats.RulesArgs(allow=[">"]),
                subscribe=envoy_infra.nats.RulesArgs(allow=[">"]),
                has_seed=True,
            ),
        ],
    ),
    config_header=["Rendered by envoy-infra.", "Public keys only."],
    server_args=["--jetstream", "--store_dir", "/data", "--port", "4222", "--http_port", "8222"],
    config_path="/tmp/nats-server.conf",
    nats_image="example.registry/nats:<tag>",
    tailscale_image="example.registry/tailscale:<tag>",
    tailnet_hostname="example-bus",
    tailnet_tags=["tag:example-bus"],
    tailnet_client_secret_arn=arn + "tailnet-oauth",
    region=region,
    vpc_id="example-vpc",
    subnet_ids=subnet_ids,
    security_group_id="example-nats-sg",
    cluster_arn=cluster_arn,
    execution_role_arn=execution_role_arn,
    task_role_arn=task_role_arn,
    cloud_map_namespace_id="example-namespace-id",
    cloud_map_namespace_name="example-namespace.internal.example",
    cloud_map_service_name="example-bus",
    cloud_map_service_logical_name="example-nats-cloudmap",
    family="example-nats",
    log_group_name="/ecs/example-nats",
    log_retention_days=30,
    cpu="256",
    memory="1024",
    platform_version="LATEST",
    base_tags=base_tags,
    metric_namespace="example/NATS",
    metric_filter_logical_name_prefix="example-nats",
    opts=components,
)

listener = envoy_infra.aws.WebhookListener(
    "example-listener",
    machine_id="example-fargate",
    nats_urls=nats.internal_url.apply(lambda url: [url]),
    image="example.registry/envoy@sha256:<digest>",
    region=region,
    api_token_secret_arn=api_token.arn,
    api_token_secret_version_id=api_token_version.version_id,
    seed_secret_arn=arn + "nats-nkey-seed-example-listener",
    webhooks=["github", "slack"],
    github_webhook_secret_arn=arn + "github-webhook",
    slack_signing_secret_arn=arn + "slack-signing",
    reviewer_app_id="1234567",
    mention_trigger="@legion",
    cluster_arn=cluster_arn,
    execution_role_arn=execution_role_arn,
    execution_role_name="example-execution",
    task_role_arn=task_role_arn,
    subnet_ids=subnet_ids,
    security_group_id="example-listener-sg",
    target_group_arn=f"arn:aws:elasticloadbalancing:{region}:000000000000:targetgroup/example-hooks/0123456789abcdef",
    cloud_map_namespace_id="example-namespace-id",
    cloud_map_namespace_name="example-namespace.internal.example",
    cloud_map_service_name="example-hooks",
    cloud_map_service_logical_name="example-listener-cloudmap",
    family="example-listener",
    log_group_name="/ecs/example-listener",
    log_retention_days=30,
    cpu="256",
    memory="512",
    listen_host="0.0.0.0",
    nats_replicas=1,
    alarm_topic_arn=f"arn:aws:sns:{region}:000000000000:example-alarms",
    base_tags=base_tags,
    metric_namespace="example/EnvoyListener",
    nats_service_arn=nats.service_arn,
    opts=components,
)

pulumi.export("natsUrl", nats.internal_url)
pulumi.export("listenerUrl", listener.internal_url)
```

With `aws:region` and the secret `apiToken` set, `pulumi preview` plans `+ 47 to create`: the stack,
the explicit provider, the token's secret and version, the two components and their 22 and 19
children. Its outputs are `natsUrl: "nats://example-bus.example-namespace.internal.example:4222"`
and `listenerUrl: "http://example-hooks.example-namespace.internal.example:9020"`.

## Proving a move with a preview

A preview proves a move onto a component. Apply it only when the preview:

- shows every adopted resource as `same`, and no step for its old root-level name;
- updates, replaces and deletes nothing;
- creates only what exists only in Pulumi state: the components themselves, and provider resources
  (`pulumi:providers:*`) such as an explicit provider you pass a component and the plugin's own
  default provider, `pulumi:providers:envoy-infra`;
- changes no stack output.

This lists every step that is not `same`:

```sh
pulumi preview --json --show-sames | jq -r '.steps[] | select(.op != "same") | "\(.op) \(.urn)"'
```

It does not show a changed stack output, since that leaves the stack's own step `same`. A plain
`pulumi preview` lists each changed output under `Outputs:`.

## `envoy-infra render`

`envoy-infra render` prints what the AWS components register, for a program that needs it outside
Pulumi, such as a check that runs a real NATS server on the start script or one that tests the
filters' patterns against log lines. Each subcommand builds its output with the function the
component builds it with, and a flag sets the component's input its `--help` names. A value the
component refuses is refused, naming the flag, as `refused: --<flag>: <reason>` with exit 2; a usage
error prints the usage and exits 2. It reads only its flags and the file `--authorization-file`
names, and calls no API.

An nkey seed of any type is never echoed. A flag value that holds one (`bus.HoldsSeed`: whole or
inside it, in either case, split over `.`, `-`, `_` or whitespace, percent-encoded or not) is
refused before anything reads it, naming the flags and never the value (`refused: --<flag>: an nkey
seed, which is never an argument`). So is a seed anywhere in the `--authorization-file`, naming
its field (`users[0].name`, `users[0].publish.allow[0]`), or the object whose key holds it. A flag
the command does not take, and a value a numeric or boolean flag cannot parse, are reported
without quoting what was given, as `envoy-infra seed` reports them.

### nats-start-script

```text
envoy-infra render nats-start-script --authorization-file <json> [--config-header <line>]... [--server-arg <arg>]... --config-path <path>
```

Prints the script `aws:NatsService`'s `nats` container runs under `/bin/sh -c`, exactly as the
component registers it, with no newline after it. The file holds the component's `authorization`
input as JSON, keyed as the schema spells it (`users`, each with `name`, `nkey`, `publish` and
`subscribe` with `allow` and `deny`, and `hasSeed`; `noAuthUser`), and `core.Authorization`'s
`callout` (with `issuer`, `xkey` and `serviceUser`) and `privateProjects` (see
[NATS authorization](#nats-authorization)); a key it does not have, a key in another letter case,
or anything after the one JSON value, is refused. Give `--config-header` once per line, none for
the component's `configHeader: []`, and `--server-arg` once per argument, in order. For a file with
one user:

```json
{"users": [{"name": "example-listener", "nkey": "UBERXOSHFHFLL7YEXXH7RYEJLK455TF4BOZLIHD5R6NF5FFISNHEXIZO", "publish": {"allow": [">"]}, "subscribe": {"allow": [">"]}, "hasSeed": true}]}
```

```text
$ envoy-infra render nats-start-script --authorization-file authorization.json --config-header 'Rendered by envoy-infra.' --server-arg --jetstream --server-arg --store_dir --server-arg /data --config-path /tmp/nats-server.conf
set -eu; printf '%s' '# Rendered by envoy-infra.
authorization {
  users: [
    # example-listener
    {"nkey": "UBERXOSHFHFLL7YEXXH7RYEJLK455TF4BOZLIHD5R6NF5FFISNHEXIZO", "permissions": {"publish": {"allow": [">"]}, "subscribe": {"allow": [">"]}}}
  ]
}
' > /tmp/nats-server.conf; exec nats-server --config /tmp/nats-server.conf --jetstream --store_dir /data
```

### webhook-listener-env

```text
envoy-infra render webhook-listener-env --machine-id <id> --nats-url <url>... [--webhook <name>]... [--reviewer-app-id <id>] [--verdict-app-id <id>] [--mention-trigger <t>] --listen-host <h> --nats-replicas <n> [--sender-messages-per-minute <n>] [--sender-message-burst <n>]
```

Prints `aws:WebhookListener`'s container environment, one `KEY=value` line per variable in the
container's order. The secrets ECS injects are not printed. It refuses what the component refuses of
these inputs, and a value holding a line break, which no line could carry:

```text
$ envoy-infra render webhook-listener-env --machine-id example-fargate --nats-url nats://example-bus.example-namespace.internal.example:4222 --webhook github --webhook slack --reviewer-app-id 1234567 --mention-trigger @legion --listen-host 0.0.0.0 --nats-replicas 1
PORT=9020
ENVOY_LISTEN_HOST=0.0.0.0
ENVOY_MACHINE_ID=example-fargate
NATS_URLS=nats://example-bus.example-namespace.internal.example:4222
ENVOY_ALLOW_REMOTE_NATS=1
ENVOY_NATS_REPLICAS=1
ENVOY_WEBHOOKS=github,slack
ENVOY_GITHUB_MENTION_TRIGGER=@legion
ENVOY_REVIEWER_APP_ID=1234567
```

With no `--webhook`, it prints no `ENVOY_WEBHOOKS` line and no GitHub lines, as the component writes
none for `webhooks: []`, and refuses `--reviewer-app-id` and `--mention-trigger`.

Without `--reviewer-app-id`, it prints
`refused: --reviewer-app-id: reviewerAppId is required with webhook "github"` and exits 2.

`--verdict-app-id` sets `verdictAppId` and prints `ENVOY_VERDICT_APP_ID` after the other GitHub
lines; left out, it prints none.

`--sender-messages-per-minute` and `--sender-message-burst` set `senderMessagesPerMinute` and
`senderMessageBurst`. Each prints its variable, `ENVOY_SENDER_MESSAGES_PER_MINUTE` or
`ENVOY_SENDER_MESSAGE_BURST`, only when the flag is given, before `ENVOY_NATS_REPLICAS`, as the
component writes it. Without either flag the output is the one above. A value the component
refuses is refused naming its flag, so `--sender-message-burst 8` with no
`--sender-messages-per-minute` prints
`refused: --sender-message-burst: senderMessageBurst is given without senderMessagesPerMinute, and the listener refuses a burst with no rate when it boots`
and exits 2.

### metric-filters

```text
envoy-infra render metric-filters --component nats-service|webhook-listener --metric-namespace <ns> --logical-name-prefix <p> --json
```

Prints a component's log metric filters as a JSON array, in the order the component registers
them, each with its `logicalName`, `pattern`, `metricName` and `metricNamespace`.
`--logical-name-prefix` is what their logical names start with: an `aws:NatsService`'s
`metricFilterLogicalNamePrefix`, an `aws:WebhookListener`'s own name. `--json` is required: JSON is
the one output format. The listener's first filter, for a listener named `example-listener`:

```json
{
  "logicalName": "example-listener-publish-failure-filter",
  "pattern": "{ $.level = \"ERROR\" && $.msg = \"listener exception publish failed\" }",
  "metricName": "PublishFailures",
  "metricNamespace": "example/EnvoyListener"
}
```

## The listener's sender limit

Each component that runs a listener takes two optional inputs, `senderMessagesPerMinute` and
`senderMessageBurst`: `host:Listener`, `gcp:NatsHub` under `listener`, `gcp:ClusteredNatsHub`
under `listener` or `tailnet.listener`, `gcp:Dispatch` and `aws:WebhookListener`. They limit how many messages
one agent session sends through the listener, on `/v1/messages/send` and `/v1/messages/publish`
together. The component renders `ENVOY_SENDER_MESSAGES_PER_MINUTE` and
`ENVOY_SENDER_MESSAGE_BURST` only when its input is set. An unset rate sets no limit, and an unset
burst equals the rate.

The component refuses these before it registers anything, each with an error that names the
input's path, as `tailnet.listener.senderMessageBurst is given without
tailnet.listener.senderMessagesPerMinute, and the listener refuses a burst with no rate when it
boots`:

- a `senderMessagesPerMinute` outside 1 to 60000. The listener reads 0 as no limit, but a
  component refuses it, because an unset rate is how an operator sets no limit.
- a `senderMessageBurst` below 1.
- a `senderMessageBurst` with no `senderMessagesPerMinute`, which the listener refuses when it
  starts.

The listener keeps one count for each sending session. The count starts at the burst and gains
one message every 60 seconds divided by the rate, up to the burst. The counts are the listener
process's own. So each listener keeps its own counts, each of `gcp:Dispatch`'s `listenerReplicas`
pods included, and a restart fills each count again.

The sender is the session that a secrets-broker token proves, else the request's
`source_session`. The listener does not count a message with another `source`, such as
`dispatch` or `envoy`. It does not count a message with no sender either, which is how the Legion
daemon sends its notices.

A secrets-broker token names the session that the listener counts. A caller that presents one
and names another session in the body gets `403`. A caller that the listener admits on a bearer, or
with no credential where `/v1` is open, names the sender itself in `source_session`. Such a caller
can send under another session's id and spend that session's count, which then takes up to
`burst × 60 ÷ rate` seconds to fill again. That caller can already send messages as that session.

A token does not make a message with another `source` count. The agents' own Envoy tools send
the source `agent` and give the agent no argument for it, so the limit counts each of their
messages that has a sender. A caller that writes its own request can give another source, so the
limit is not a security boundary.

A message that finds its sender's count at 0 is answered HTTP `429`. The listener does not store
it, keep it for a later holder of a role or report a wake for it. `Retry-After` gives the whole
seconds, rounded up and at least 1, until the count holds one message again. The JSON body holds
`reason: "sender_rate_limited"`, `retry_after_seconds`, `messages_per_minute`, `burst`, and an
`error` that is this sentence with the values filled in:

```text
Your sending is rate limited. This message was not sent. This listener lets one session send <rate> messages a minute and <burst> at once. You can send it again after <seconds> seconds.
```

Where a value in the sentence is 1, its noun is singular: `1 message a minute`, `after 1 second`.
The request's log line has the outcome `sender_rate_limited` and the field `sender`. The clients
show the sentence and do not send the message again by themselves. The one exception is the
Legion stall notice, whose sender waits the seconds and sends it again, at most 3 times.

A counted message costs one when the listener stores it, may have stored it (any answer after an
earlier forward of the same role send, or a `503` after the listener sent the message to the
stream and the write's acknowledgement did not arrive in time) or reports a wake for it. A role
send's `504` costs one whether or not a forward went out, also when the window ended before the
first forward. The listener does not tell a `504` that forwarded nothing from one whose forward
the stream may hold. A refusal before any store or wake report, such as a `400`, `403`, `413` or
a `503` before the listener sent anything (one while it waits for NATS to reconnect), costs
nothing. A repeat the listener recognises costs nothing too: the stream's `duplicate` answer, a
repeat of a role message kept for the role's next holder, and a repeat of a role forward the route
made in the last 10 minutes. So does an echo, a role message from the session that holds the role.
A `duplicate` that answers the listener's own second send, made after its connection to NATS
closed under the first, costs one, since the first may have stored the message. A role send's
echo, repeat or `403` costs nothing only while the send has made no forward, since an earlier
forward may have stored the message. A repeat that finds the count at 0 is refused as a new
message is. The listener's own two settings are on the documentation site's
[Envoy page](https://cybermonklabs.github.io/legion/dispatch/envoy/#the-sender-limit).

## The consumer-name mode and the writer hold's update rule

Two optional inputs prepare a deployment for a replacement under the writer hold, which refuses
every NATS client but the operator's. `gcp:ClusteredNatsHub` takes them under `listener` or
`tailnet.listener`, and `gcp:Dispatch` takes them as its own inputs. The components that take
them render something only where an input is set, so a deployment that sets neither renders
exactly what it rendered before.

`consumerNames` is how each consumer creator names the JetStream consumers it creates: `fixed`,
one name for each consumer, or `fresh`, a new physical name at each creation behind a selection
record. The component renders it as `ENVOY_CONSUMER_NAMES` on each creator: the hub's listener
container, and Dispatch's `envoy-dispatch` and `envoy-listener` containers. Dispatch's front door
creates no consumer and gets nothing. Unset, the component renders nothing, and a creator runs
`fixed`. A creator reads the setting only at its start, so a change rolls its pod; a creator built
before the setting existed reads no such variable and runs as it always did. The component refuses
any other value before it registers anything, with an error that names the input and quotes the
value, as `tailnet.listener.consumerNames "Fresh" must be "fixed" or "fresh"
(ENVOY_CONSUMER_NAMES); leave it unset for fixed`. Case and surrounding whitespace count.

`replaceUnderHold`, `false` by default, is the update rule of each creator's Deployment for that
replacement. Under the hold a new pod cannot connect to NATS, so it does not become ready: the hub
listener's startup probe passes only once its `/v1` serves, and a rolling update keeps the old pod
beside a new pod that never becomes ready. With `true`:

- each creator's Deployment uses `strategy: {type: Recreate}`, with no `rollingUpdate` block, at
  any replica count, so every old pod stops before a new one starts;
- each creator's Deployment carries the annotation `pulumi.com/skipAwait: "true"` on its own
  metadata, so the apply does not wait for its rollout. A check of the running pods, not the
  apply, shows the replacement.

The creators are the hub's listener, `<n>-listener`, and Dispatch's app, `<hostname>`, and
listener, `<hostname>-listener`. The pod template does not change, so the rule by itself rolls no
pod. Dispatch's front door keeps the strategy its replica count gives it. With `false` every
Deployment renders exactly as before: the hub's listener rolls with `maxSurge: 1` and
`maxUnavailable: 0`, and each Dispatch Deployment is recreated at one replica and rolls with those
bounds above one. Each of those rolling strategies writes its bounds itself, so the component's
field manager owns `rollingUpdate`, and server-side apply removes it when `true` stops rendering
it. Set `replaceUnderHold` back to `false` once the hold is released: under Recreate every later
release stops every pod before its replacement serves.

## NATS seeds

A NATS client authenticates as an nkey user with that user's seed, and the server knows the user
by its public key alone. `envoy-infra seed` keeps the two apart: it writes a new user's seed
straight into a secret store and prints the public key, so the stack that runs the NATS server
holds public keys only. The seed is never an argument, an environment variable, an output, a log
line or part of an error. It has two stores, AWS Secrets Manager and Google Cloud Secret Manager:

```text
envoy-infra seed {check|generate|verify} --store aws-secrets-manager --name <secret id> [--region <r>] [--expect-account <id>] [--public-key U…]
envoy-infra seed {check|generate|verify} --store gcp-secret-manager --name projects/<project>/secrets/<secret> [--public-key U…]
```

With `aws-secrets-manager`, the command runs under your own AWS configuration, as the AWS SDK loads
it: the environment, then the shared configuration and credentials files. `--region` overrides the
region it names. Before any request or credential retrieval, it refuses a seed anywhere in that
configuration or in the endpoints it resolves from it, without echoing it (see "What `check` and
`verify` print"); then a Secrets Manager endpoint you configure (`AWS_ENDPOINT_URL`,
`AWS_ENDPOINT_URL_SECRETS_MANAGER` or a profile's `services` section) that is not `https`, unless
it is this machine's loopback address, since a seed would cross the network in plain text; and it
retrieves your credentials, and with none it can use, it stops with
`refused: <name>: no usable AWS credentials …`. With `--expect-account`, it then asks STS whose
credentials they are and refuses, before any other call, unless they are that account's; an empty
`--expect-account`, as `--expect-account "$ACCOUNT"` becomes with the variable unset, is a usage
error, never a skipped check. STS and Secrets Manager each resolve their own endpoint, so the
secret is checked too: `DescribeSecret`, every mode's first call, answers the secret's ARN, and the
command refuses a secret in another region than the one it sends to, and with `--expect-account`
one in another account, before it reads or writes a seed.
Pass `--expect-account` whenever you name a secret, so that a seed is never written to, or read
from, a secret of the same name in another account.

With `gcp-secret-manager`, `--name` is the secret's whole name, which names its project, so the
store refuses `--region` and `--expect-account`, and has no flag of its own to expect a project:
every call names the secret by that name, so no call reaches a secret of another project. It checks
the name's form before anything else and refuses a name of any other form, such as a regional
secret's, without printing it, since a seed pasted there must not reach the terminal. It runs under
your
[Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials):
the key file `GOOGLE_APPLICATION_CREDENTIALS` names, then the credentials
`gcloud auth application-default login` saved, then the service account of the Google Cloud
machine it runs on. When `GOOGLE_OAUTH_ACCESS_TOKEN` is set, it runs under that access token
instead, such as one `gcloud auth print-access-token` prints. It calls Secret Manager's gRPC API at
`secretmanager.googleapis.com`, or at the endpoint `SECRET_MANAGER_ENDPOINT` names as
`https://<host>[:<port>]`, a test or private endpoint, whose TLS certificate this machine must
trust. It refuses any other form before any call, `http` on this machine's loopback included: the
client speaks TLS to every endpoint, so a seed is never sent in plain text.

### Making a seed

1. Declare the secret in the consumer's stack, with no value: a secret and no secret version.
   In a Pulumi YAML program:

   ```yaml
   resources:
     nats-seed-example-host-a:
       type: aws:secretsmanager:Secret
       properties:
         name: example/envoy/nats-nkey-seed-example-host-a
   ```

   Apply it. The stack then owns the secret, and no seed ever passes through its state.
2. Check that the secret exists and holds no seed:

   ```sh
   envoy-infra seed check --store aws-secrets-manager --name example/envoy/nats-nkey-seed-example-host-a --expect-account 000000000000
   ```

   ```text
   example/envoy/nats-nkey-seed-example-host-a: present; AWSCURRENT: no
   ```

3. Generate the seed:

   ```sh
   envoy-infra seed generate --store aws-secrets-manager --name example/envoy/nats-nkey-seed-example-host-a --expect-account 000000000000
   ```

   ```text
   public key: U<55 more characters>
   version id: <version id>
   ```

   `generate` makes a new nkey user and writes its seed as the secret's first version. It refuses a
   secret that is absent, is scheduled for deletion or holds any version: the version
   `DescribeSecret` names as `AWSCURRENT`, before it lists any, so even when the versions listing,
   which Secrets Manager answers eventually consistently, does not show it yet, and otherwise any
   the listing shows, deprecated ones included, so it never replaces a seed a client may already
   read. Every write uses one fixed `ClientRequestToken`, so a second run's first-version write with
   another seed, racing this one, is refused (`ResourceExistsException`, exit 2) rather than written
   beside it, and the key that run printed is not stored. It prints the public key just before the
   write, so the key is on your terminal whatever happens next, and the version id once the write
   answers. If it cannot print the key, it writes nothing and exits 2. With stdout on the null
   device it refuses before any call, exit 2, since the key would be lost: `>/dev/null`, and a
   closed stdout, which a Go program sees as `/dev/null`. After the write it lists the versions again
   and reads back the version Secrets Manager serves by default (`AWSCURRENT`), which must be the
   one it wrote and derive the public key it printed. Secrets Manager's reads are eventually
   consistent, so while the listing shows no version yet, or no version is `AWSCURRENT`, it looks
   again after pauses of 0.25, 0.5, 1, 2 and 4 seconds; if the write is still not shown, it stops
   with an error after writing. More than one version, or another version served by default, is
   another writer's race.
4. Put the public key into the NATS server's authorization as that user's `nkey`: on a
   `gcp:NatsHub` user (see [The hub's users](docs/nats-hub.md#the-hubs-users)), or with `hasSeed`
   set in an authorization (see [NATS authorization](#nats-authorization)). It is public, so it may
   sit in the stack's configuration in plain text.
5. Verify that the secret serves the seed of that key:

   ```sh
   envoy-infra seed verify --store aws-secrets-manager --name example/envoy/nats-nkey-seed-example-host-a --expect-account 000000000000 --public-key <the public key generate printed>
   ```

   ```text
   example/envoy/nats-nkey-seed-example-host-a AWSCURRENT (version <version id>) derives <the public key>: yes
   ```

On Secret Manager the steps are the same. Declare the secret with no secret version:

```yaml
resources:
  nats-seed-example-host-a:
    type: gcp:secretmanager:Secret
    properties:
      project: example-project
      secretId: envoy-nats-seed-example-host-a
      replication:
        auto: {}
```

and name it in full in each command:

```sh
envoy-infra seed check --store gcp-secret-manager --name projects/example-project/secrets/envoy-nats-seed-example-host-a
envoy-infra seed generate --store gcp-secret-manager --name projects/example-project/secrets/envoy-nats-seed-example-host-a
envoy-infra seed verify --store gcp-secret-manager --name projects/example-project/secrets/envoy-nats-seed-example-host-a --public-key <the public key generate printed>
```

```text
projects/example-project/secrets/envoy-nats-seed-example-host-a: present; latest: no
public key: U<55 more characters>
version id: 1
projects/example-project/secrets/envoy-nats-seed-example-host-a latest (version 1) derives <the public key>: yes
```

`generate` refuses a secret set to expire, since Secret Manager deletes it with every version when
its `expire_time` comes, and a secret that holds any version, whatever its state, destroyed ones
included. Secret Manager's listings and `latest` are eventually consistent with a new version, and
only an access by version number is not
([resource consistency](https://cloud.google.com/secret-manager/docs/access-secret-version)). So
it refuses, naming the version, when `latest` names one, as
`refused: <name> already serves version <n> by default (latest) …`, or, for a version that is not
enabled, `refused: <name> already holds version <n>, which latest names though it is <STATE> …`;
otherwise when the listing shows any; and, when it shows none, when an access of `versions/1`, the
number every secret's first version gets, finds a version in any state. Its write reads `versions/1`
by number once more just before `AddSecretVersion`, and refuses, writing nothing, when another
`generate` wrote this secret's first version after those checks:
`refused: add-secret-version <name>: <name>/versions/1 already exists; another generate wrote this
secret's first version, with another seed; nothing was written, and the public key above is not
stored`, exit 2, as Secrets Manager's `ResourceExistsException` is. It then reads version 1 back by
number, which must be the value it wrote, then `versions/latest`, the version Secret Manager serves
by default, which must be the one it added; while the listing shows no version yet, or `latest`
names none, it waits as it does on Secrets Manager. A `latest` that names a version it will not
serve, such as a disabled one, is no wait but an error after writing.

Secret Manager has no conditional add: `AddSecretVersion` takes no request id and no precondition.
So one window stays open, between a run's read of `versions/1` and its add, a single round trip:
when two `generate` runs for one secret both read in it before either adds, both adds land, the
first as version 1 and the other as version 2, which `latest` names and serves. `latest` is the
most recently created version whatever its state, so disabling or destroying version 2 alone leaves
no seed served. What each run reports:

- The run whose add landed as version 2 always stops with an error after writing, exit 1, that
  says what happened (another `generate` wrote version 1 first, so this run's version 2 is the one
  `latest` serves), what it means (the key the other run printed does not derive the served seed),
  and the commands that recover: keep this run's seed, by putting the key it printed in the NATS
  authorization and destroying version 1, or keep the other run's, by copying version 1 to a new
  version, as below, and destroying version 2; then `check`, and `verify` with the key kept.
- The run whose add landed as version 1 stops with an error after writing, exit 1, if its read-back
  sees version 2 (`<name> now holds 2 version(s), not only version 1: another writer raced this
  one`, or `latest` serving version 2); if version 2 lands after its read-back, it succeeds, and
  only the other run's message tells you its key is not the one served.

The copy, which pipes the seed between the two commands and prints nothing, is gcloud's own raw
read of a version:

```sh
gcloud secrets versions access <name>/versions/1 --format='get(payload.data)' \
  | tr '_-' '/+' | base64 -d \
  | gcloud secrets versions add <name> --data-file=-
```

The store takes that window over closing it with a claim on the secret, such as an
etag-guarded `UpdateSecret` before the add: the claim would need `secretmanager.secrets.update`,
beyond the roles below, and a run that died holding it would leave it for someone to clear before
any later `generate` could write.

The client reads the seed from the store when it is deployed, such as into `host:Listener`'s
`seed` input.

### What `check` and `verify` print

`check` reads the secret's metadata and no value. On AWS Secrets Manager it prints one of:

| Line | The secret |
| --- | --- |
| `<name>: absent` | does not exist. |
| `<name>: present, scheduled for deletion (<date>)` | is deleted and waiting out its recovery window. The date is in this machine's time zone, as `2026-11-01 12:00:00+00:00`, with microseconds after the seconds when it has any. |
| `<name>: present; AWSCURRENT: no` | exists and serves no version by default. `generate` writes to it unless it holds another version, which `check` does not list. |
| `<name>: present; AWSCURRENT: yes (version <id>)` | serves version `<id>` by default. `generate` refuses it. |

On Secret Manager it prints one of:

| Line | The secret |
| --- | --- |
| `<name>: absent` | does not exist. |
| `<name>: present, scheduled for deletion (<date>)` | is set to expire at `<date>`, given as on Secrets Manager: Secret Manager deletes it, with every version, then. `generate` and `verify` refuse it. |
| `<name>: present; latest: no` | exists, and `latest` names no version: it holds none, or `latest` has not caught up with one just added. `generate` writes to it unless a version is listed, or `versions/1` is found. |
| `<name>: present; latest: yes (version <n>)` | serves version `<n>`, its newest, by default. `generate` refuses it. |
| `<name>: present; latest: version <n> is <STATE>` | its newest version, `<n>`, is `DISABLED` or `DESTROYED`. Secret Manager's default, `versions/latest`, names the newest version whatever its state, so the secret serves no value by default, even when an older version is enabled. `generate` refuses it. |

`verify` reads the version the store serves by default, whose label `<label>` is `AWSCURRENT` or
`latest`, and prints one of:

| Line | Exit |
| --- | --- |
| `<name> <label> (version <id>) derives <key>: yes` | 0: the stored seed is the seed of `<key>`. |
| `<name> <label> (version <id>) derives <key>: no` | 1: it is the seed of another user. |
| `<name> <label> (version <id>) is not an nkey user seed: <reason>` | 1: the stored value is no user seed, such as a public key, a seed of another kind or a seed with a line break after it. The reason never quotes the value. |
| `<name>: present; latest: version <n> is <STATE>` | 1, on Secret Manager: the newest version is not enabled, so there is no value to check. `verify` prints this before it reads the value, or, when the version is disabled or destroyed after `verify` looked, once the read is refused for that version's state. |

`verify` refuses a `--public-key` that is not a user public key without printing it, since a seed
pasted there must not reach the terminal. Before any store opens, the command refuses a flag whose
value holds an nkey seed, in any of the spellings below (`--name`, `--region`, or any other),
naming the flag and not the value: `--name` is every line's subject and the secret id the store is
sent, and `--region` names the endpoint the SDK resolves. An unknown mode, an argument after the
flags and a flag the command does not take are not echoed either.

The AWS store refuses a seed anywhere the AWS configuration carries one into a client, the
configuration before any client is built and the endpoints before any request:

- any `AWS_` environment variable, every one the SDK reads among them (`AWS_REGION`,
  `AWS_PROFILE`, `AWS_CONFIG_FILE`, `AWS_ENDPOINT_URL` and `AWS_ENDPOINT_URL_<SERVICE>`,
  `AWS_ACCESS_KEY_ID`, `AWS_SESSION_TOKEN`, `AWS_ROLE_ARN`, `AWS_SDK_UA_APP_ID`,
  `AWS_CONTAINER_CREDENTIALS_FULL_URI` and the rest), and `_X_AMZN_TRACE_ID`, which the SDK sends
  as a header on Lambda;
- the default paths of the shared config and credentials files, under `$HOME`;
- every value of the shared config profile the SDK reads, and of each `source_profile` it names:
  `region`, `source_profile`, `role_arn`, `role_session_name`, `external_id`, `mfa_serial`,
  `credential_source`, `credential_process`, `web_identity_token_file`, `sso_session` and its
  `sso-session` section's `sso_region` and `sso_start_url`, `endpoint_url` and each `services`
  section's `endpoint_url`, the credentials file's keys, `sdk_ua_app_id`, `ca_bundle`, and any
  other;
- the Secrets Manager and STS endpoints, as the SDK resolves them.

A seed of any nkey type (operator, server, cluster, account, user or curve) is found in any
spelling a reader or a decoder takes for it: whole or inside a longer value, such as a path or any
part of a URL; in either case; with its last character's two unused bits changed, which nkeys
itself reads; padded with `=`; split by `.`, `-`, `_` or whitespace, as across DNS labels or
wrapped lines; or percent-encoded up to three times, which covers a URL nested in a URL. A seed
percent-encoded more often, split over two values, or split by any other character, is not found:
the check decodes three times at most, so its cost stays linear in the value, and neither part of
a split seed decodes as a seed. The refusal names where the value came from, never the value, as
`refused: <name>: AWS_ENDPOINT_URL: an nkey seed, which is never AWS configuration (not echoed)`
or `refused: <name>: the shared config's profile "example": source_profile: …`.

The Secret Manager store refuses a seed, before any call, in each variable whose value it, or a
library it calls, sends in a request, dials as a host or quotes in an error:
`GOOGLE_OAUTH_ACCESS_TOKEN` (the bearer token), `GOOGLE_APPLICATION_CREDENTIALS` (quoted when the
file cannot be opened), `GOOGLE_CLOUD_QUOTA_PROJECT` (sent as `x-goog-user-project`),
`GOOGLE_CLOUD_UNIVERSE_DOMAIN` and `GCE_METADATA_HOST` (hosts it dials), and
`SECRET_MANAGER_ENDPOINT`. As for the AWS store, a seed is found anywhere in the value: whole,
inside a path, a token, a host or a project, or percent-encoded, as in an endpoint's path or query.
The refusal names the variable, as `refused: <name>: GOOGLE_APPLICATION_CREDENTIALS: an nkey user
seed, which is never Google Cloud configuration (not echoed)`.

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Done: `check` printed its line, `generate` wrote the seed, read it back and printed the public key and version id, or `verify` printed that the stored seed derives the key. A result that cannot be printed on stdout is never exit 0. |
| 1 | `verify` found another key, no seed, or a newest Secret Manager version that is not enabled; or `generate` failed after it began its write, including a version id it could not print, but not a write the store refused, which is exit 2. A version may then exist: `generate` has printed the public key, then the version id, `version id: unknown` when the write never answered, then `error after writing: <what failed>`. An interrupt (Ctrl-C) or `SIGTERM` during the write ends it the same way. Run `check`, and `verify` with that key, before anything else. |
| 2 | Refused before any write, printed as `refused: <reason>`, or a usage error. Nothing was written, so fix what the message names and run it again. A store call that fails before the write, such as one the credentials are not allowed, is a refusal naming the call, the secret and the error's code, AWS's or Secret Manager's gRPC status code, as `refused: describe-secret <name> failed: AccessDeniedException` or `refused: get-secret <name> failed: PermissionDenied`. So is a result `check` or `verify` cannot print, and a public key `generate` cannot print, which stops it before the write: `refused: <name>: could not print the public key: <error>; nothing was written`. So is the first write the store refuses because another `generate` already wrote this secret's first version, Secrets Manager's `ResourceExistsException` or Secret Manager's `versions/1` found just before the add: it comes after the public key is printed, but no version holds that key, and no `version id` line follows: `refused: put-secret-value <name> failed: ResourceExistsException; another generate wrote this secret's first version, with another seed; nothing was written, and the public key above is not stored`, or `refused: add-secret-version <name>: <name>/versions/1 already exists; …` on Secret Manager. Run `check`, then `verify` with the other run's key. |

### The calls each mode makes

A run that is not refused makes exactly these calls, in this order, so its credentials need
exactly these permissions on the secret. On AWS Secrets Manager:

| Mode | Calls | Permissions |
| --- | --- | --- |
| `check` | `DescribeSecret` | `secretsmanager:DescribeSecret` |
| `verify` | `DescribeSecret`, `GetSecretValue` | `secretsmanager:DescribeSecret`, `secretsmanager:GetSecretValue` |
| `generate` | `DescribeSecret`, `ListSecretVersionIds`, `PutSecretValue`, then `ListSecretVersionIds`, and `GetSecretValue` once a version is listed, again after each pause while Secrets Manager has not caught up with the write | `secretsmanager:DescribeSecret`, `secretsmanager:ListSecretVersionIds`, `secretsmanager:PutSecretValue`, `secretsmanager:GetSecretValue` |

So a read-only check of a deployment's seed, `check` and `verify`, needs only `DescribeSecret` and
`GetSecretValue`. `--expect-account` adds `sts:GetCallerIdentity` before them, which needs no
permission ([GetCallerIdentity](https://docs.aws.amazon.com/STS/latest/APIReference/API_GetCallerIdentity.html)).
A secret encrypted with a customer managed KMS key, rather than `aws/secretsmanager`, also needs
`kms:Decrypt` on that key to read it (`verify`, `generate`) and `kms:GenerateDataKey` to write it
(`generate`), as [Secrets Manager's encryption](https://docs.aws.amazon.com/secretsmanager/latest/userguide/security-encryption.html)
describes.

On Secret Manager, where a version call names `versions/latest` unless the table names
`versions/1`:

| Mode | Calls | Permissions |
| --- | --- | --- |
| `check` | `GetSecret`, `GetSecretVersion` | `secretmanager.secrets.get`, `secretmanager.versions.get` |
| `verify` | `GetSecret`, `GetSecretVersion`, `AccessSecretVersion`; when `AccessSecretVersion` answers `FAILED_PRECONDITION`, `GetSecretVersion` again | `secretmanager.secrets.get`, `secretmanager.versions.get`, `secretmanager.versions.access` |
| `generate` | `GetSecret`, `GetSecretVersion`, `ListSecretVersions`, `AccessSecretVersion` on `versions/1`, and again just before `AddSecretVersion`, `AccessSecretVersion` on `versions/1`, then `ListSecretVersions` and `AccessSecretVersion`, with `AccessSecretVersion` on `versions/1` between them when the listing shows no version, again after each pause while Secret Manager has not caught up with the write, and `GetSecretVersion` when the last answers `FAILED_PRECONDITION` | `secretmanager.secrets.get`, `secretmanager.versions.get`, `secretmanager.versions.list`, `secretmanager.versions.add`, `secretmanager.versions.access` |

Each permission is the one the API reference names for its call:
[GetSecret](https://cloud.google.com/secret-manager/docs/reference/rest/v1/projects.secrets/get),
[GetSecretVersion](https://cloud.google.com/secret-manager/docs/reference/rest/v1/projects.secrets.versions/get),
[ListSecretVersions](https://cloud.google.com/secret-manager/docs/reference/rest/v1/projects.secrets.versions/list),
[AddSecretVersion](https://cloud.google.com/secret-manager/docs/reference/rest/v1/projects.secrets/addVersion)
and [AccessSecretVersion](https://cloud.google.com/secret-manager/docs/reference/rest/v1/projects.secrets.versions/access).
`verify` stops after `GetSecretVersion` when the newest version is not enabled. When
`AccessSecretVersion` answers `FAILED_PRECONDITION`, the newest version was disabled or destroyed
since: one `GetSecretVersion` names it, for its `is <STATE>` line, exit 1. Any other failed read is
refused, exit 2. Of the
[predefined roles](https://cloud.google.com/secret-manager/docs/access-control), Secret Manager
Viewer (`roles/secretmanager.viewer`) holds `check`'s permissions, `verify` also needs Secret
Manager Secret Accessor (`roles/secretmanager.secretAccessor`), and `generate` needs both and Secret
Manager Secret Version Adder (`roles/secretmanager.secretVersionAdder`).

### What a mounted seed shows

Every pod of this module that mounts an nkey user seed as a file runs `seed-stat` first: the
session listener of `gcp:ClusteredNatsHub` with a seed, and the app and the listener of
`gcp:Dispatch` without `natsAudience`. A pod in the token mode mounts no seed and runs none.
`seed-stat` is an init container that runs once, to its end, before the pod's other containers,
the app's Cloud SQL Auth Proxy sidecar included. It takes from the container that reads the seed
(`listener`, `envoy-dispatch` or `envoy-listener`) its image, by the digest the component deploys,
its `resources` and its `securityContext` where it has one, so it runs as that reader's uid and
groups and adds no image of its own. It mounts the seed's volume alone, read-only, where the
reader mounts it, and sets nothing else: no environment, no probe and no `restartPolicy`. As the
hub listener's pod renders it:

```yaml
initContainers:
  - name: seed-stat
    image: <the reader's image, by its digest>
    command:
      - /bin/sh
      - -c
      - |-
        printf 'seed-stat reader uid=%s groups=%s\n' "$(id -u)" "$(id -G)"; for path do stat -L -c 'seed-stat path=%n type=%F uid=%u gid=%g mode=%a' "$path" 2>/dev/null || printf 'seed-stat path=%s stat=failed\n' "$path"; done; exit 0
      - seed-stat
      - /var/run/secrets/envoy/nats-seed
    resources: <the reader's resources>
    securityContext: <the reader's securityContext; the Dispatch readers have none>
    volumeMounts:
      - name: nats-seed
        mountPath: /var/run/secrets/envoy
        readOnly: true
```

The command replaces the image's entrypoint. `/bin/sh` runs the one line with `seed-stat` as `$0`
and each seed path as an argument after it, so a pod that mounts more seed files names each one
there. The line reads no file's content, sets no shell option, and ends in `exit 0` whatever `stat`
answers, so the container always succeeds and never holds its pod. It needs `sh`, `stat` and `id`,
which the envoy image's last stage, `debian:bookworm-slim`, holds. It prints one line for itself and
one for each path, the file read through the Secret volume's symlink to its target (`stat -L`):

```text
seed-stat reader uid=<uid> groups=<gid> <gid> …
seed-stat path=<path> type=<file type> uid=<uid> gid=<gid> mode=<octal mode>
seed-stat path=<path> stat=failed
```

The type is GNU `stat`'s `%F`, such as `regular file`, and can hold a space; the mode is `%a`,
octal with no leading zero, such as `440`. The last form is a path it could not stat. Read the
lines with `kubectl -n <namespace> logs <pod> -c seed-stat`, or in Cloud Logging under the
container name `seed-stat`.

`seed-stat` reports and decides nothing: the reader's own check of the file decides whether it
starts. On the hub listener's Secret route, Kubernetes' source (v1.36.5,
`pkg/volume/secret/secret.go` and `pkg/volume/volume_linux.go`, `changeFilePermission`) gives the
file to root and to the pod's `fsGroup`, 999, and adds read for owner and group to its mode, which
`defaultMode: 0440` already holds, so the seed's line should read
`type=regular file uid=0 gid=999 mode=440` for a reader of uid 999 in group 999: a root-owned seed
its non-root reader reads through its group, closed to group write and to others, the mount a reader
that holds such a file to the mask `0027` accepts. This module renders that mount and does not
measure it. On Dispatch's CSI route the component sets no mode, file permission or group
([The pods](#the-pods)), and the line is the only record of what the managed driver gives.

## NATS authorization

`core.Authorization` is a NATS server's nkey authorization: the users it knows by public key, what
each may publish and subscribe to, the user a client presenting no credential becomes, and, with
a callout, the auth service that admits every
other client. A NATS server's configuration is rendered from it, so it holds public keys only.
`aws:NatsService` takes it as its `authorization` input, an `aws:Authorization` of `aws:User`s,
with the properties below; `envoy-infra render nats-start-script` reads the same from its file,
keyed the same way. A user's `publish` and `subscribe` are each a `nats:Rules`, the one rules type
every NATS component takes, whatever its cloud: `nats.RulesArgs` in the Python and Go SDKs; the
callout is a `nats:AuthCallout` alike. `gcp:NatsHub` and `gcp:ClusteredNatsHub` render their
server's from their `users`, `listener` and `sessionUser`, with `authCallout` and
`privateProjects` as `callout` and `privateProjects` (see
[The hub's users](docs/nats-hub.md#the-hubs-users) and
[The auth service](docs/nats-hub.md#the-auth-service)). A hub's own listener stays beside
`authCallout`. With a seed it connects as a user whose seed the hub stores, so its key is in
`auth_users` and it never reaches the auth service, and `privateProjects` refuses it, as every
user but the service's. `gcp:ClusteredNatsHub`'s listener with `natsAudience` connects through the
auth service instead, by a projected token of its own ServiceAccount, so the hub renders no user
for it, `auth_users` holds no key of it, and `privateProjects` has no user of it to refuse
([The session listener](#the-session-listener)). With `privateProjects`, a hub also refuses an
`authCallout.serviceUser` that names an entry of `users` other than a `permissions` entry
(`privateProjects: authCallout.serviceUser "<name>" names users[<i>], a
<machineId|listenerMachineId|dispatchMachineId|daemon> user, whose seed its client stores; the auth
service connects as a permissions user of its own`). `host:Listener` runs no NATS server and takes
none.

| Input | What it is |
| --- | --- |
| `users[].name` | The user's name: lowercase letters, digits and hyphens, 1 to 48 characters, starting and ending with a letter or digit. |
| `users[].nkey` | The user's public key, `U` and 55 more characters, as `envoy-infra seed generate` prints it. Empty for a pending user. |
| `users[].publish`, `users[].subscribe` | Each an `allow` list and an optional `deny` list of subject patterns. A subscribe `allow` entry may instead be `<subject> <queue>`, which scopes it to that queue group. |
| `users[].hasSeed` | The consumer stores a seed for this user. |
| `noAuthUser` | Optional: the name of a keyed user without a seed, whom a client presenting no credential becomes. |
| `callout.issuer` | With a callout: the public key of the account, `A` and 55 more characters, whose seed signs the auth service's answers. The server admits only a user whose JWT that key issued. |
| `callout.xkey` | With a callout: a curve public key, `X` and 55 more characters. The server seals each request to the auth service with it, so only the service reads a client's token. Required: without it nats-server sends each connecting client's token to the auth service unsealed, on `$SYS.REQ.USER.AUTH`. |
| `callout.serviceUser` | With a callout: the name of the keyed user the auth service connects as. |
| `privateProjects` | Optional: the deployment may make a Dispatch project private, as its own requirement for private projects asks. It needs `callout`, no user but the auth service's, and that user granted no more than the auth service's grant. |

A user with no `nkey` is pending: it stands for a seed whose key the server is not told yet, such
as one whose secret is declared but not yet written. It needs `hasSeed`, takes no rules and is not
rendered.

An authorization is refused, with an error naming the field and, for a user's field, the user as
`users[<index>] "<name>"`, when it has:

- a name, an `allow` or `deny` entry (a queue group included) or a `noAuthUser` that holds an nkey
  seed, in any spelling listed under "What `check` and `verify` print". This is checked first, and
  the error names the field by its path and never the value, as `users[0] "example-listener":
  publish.allow[1] holds an nkey seed (not echoed)`, or `users[0]: name holds …` for a name: every
  other refusal quotes a name or an entry, and the block writes them;
- no users, or only pending ones: nats-server reads an authorization block with no users as no
  authentication at all;
- a name that is not of the form above, or a name or a key two users share;
- a pending user without `hasSeed`, or with `publish` or `subscribe`;
- a keyed user without `publish` or without `subscribe`;
- an `nkey` that is not a user public key: `U` and 55 base32 characters, whose bytes are the user
  prefix, the key and a valid CRC-16 checksum. A seed given there is refused too;
- an empty `allow`: nats-server reads an empty subscribe allow list as no restriction. Write
  `[">"]` to mean everything;
- an entry that is neither a subject pattern nor `<subject> <queue>`. A pattern is dot-separated
  tokens, none empty, with `*` and `>` only as whole tokens and `>` only last, and no whitespace
  or control character anywhere;
- a `<subject> <queue>` entry under `publish`, since a queue group scopes only subscriptions;
- a `<subject> <queue>` entry in `subscribe.deny`, which nats-server before 2.15 enforces more
  loosely than it reads: beside a plain deny of the same subject it re-allows every other queue
  group, and alone it misses a wildcard subscription that covers its subject. Deny the plain
  subject, or narrow `subscribe.allow`;
- a `noAuthUser` that names no user, a pending user or a user with `hasSeed`;
- a `callout.issuer`, `callout.xkey` or `callout.serviceUser` that holds an nkey seed, checked with
  the names and entries above and refused the same way, as `callout.issuer holds an nkey seed (not
  echoed)`;
- a `callout.issuer` that is not an account public key, or a `callout.xkey` that is not a curve
  public key: each is checked as a user's `nkey` is, and neither is quoted;
- a callout without `callout.xkey` (`callout.xkey is required: without it nats-server sends each
  connecting client's token to the auth service unsealed, on $SYS.REQ.USER.AUTH`);
- a `callout.serviceUser` that names no keyed user, or that names the `noAuthUser`, as whom a client
  presenting no credential would answer every other client's authorization;
- `privateProjects` without `callout`; beside a `noAuthUser` (`privateProjects: users[<i>] "<name>"
  is noAuthUser: a client presenting no credential would become it while a project is private`);
  beside any user but `callout.serviceUser`, a pending one included (`privateProjects: users[<i>]
  "<name>": a stored client seed while a project is private`, or `a static client user` for one
  without `hasSeed`); or with a `callout.serviceUser` granted more than the auth service's own
  grant, which subscribes `$SYS.REQ.USER.AUTH`, alone or with a queue group, and publishes only its
  replies, under `$SYS._INBOX.`: a subscribe `allow` entry other than those, or a publish `allow`
  entry not under `$SYS._INBOX.`, is refused (`privateProjects: callout.serviceUser "<name>":
  <publish|subscribe>.allow[<i>] "<entry>" is wider than the auth service's grant, which subscribes
  $SYS.REQ.USER.AUTH and publishes only its replies under $SYS._INBOX.; with a wider grant the
  service user is a client that connects past the auth service`). While a project is private,
  every client connects through the auth service, which gives each connection only what its
  token's projects allow, so the server keeps no user a client could become or authenticate as
  past it.

Each refusal of the callout is a `core.InputError` naming `callout`, except the refusal of a seed in
one of its fields, and each of `privateProjects` one naming `privateProjects`, so a component that
carries them under its own names, as the hubs' `authCallout`, names its own input.

`Render` writes the header lines it is given, each as a `# ` comment, which may not hold a line
break or an nkey seed. Then comes the block: a comment naming each keyed user, in order, and
the user as one JSON object, with keys sorted, non-ASCII characters as they are, and `deny` only
when it names an entry. With a callout, one block follows the users inside the authorization
block:

```text
  auth_callout {
    issuer: "A…"
    auth_users: ["U…", "U…"]
    xkey: "X…"
  }
```

`issuer` and `xkey` are the callout's. `auth_users` is the key of every keyed user, in order, and
is never given: the server sends a keyed user it does not list to the auth service, even one whose
nkey signature is valid, and the auth service knows no static client. The authorization block sets
no `timeout`, so nats-server's default authorization timeout of 2 s (`AUTH_TIMEOUT` in its
server/const.go) bounds its wait for the auth service's answer to a client, and the auth service
must answer within 1.5 s. A longer timeout would not give it longer: the server sends a client its
first PING after 2 s plus up to 20% (nats-server's server/client.go `setFirstPingTimer`), even
while the client's CONNECT still waits for the callout, and a Go client (nats.go) reads anything
but PONG there as an error, `nats: expected 'PONG', got 'PING'`, so it fails at about 2 s whatever
the timeout. No nats-server 2.15.1 setting delays that first PING past 2 s (a `ping_interval`
below 2 s moves it earlier). Measured on the hub's image of that time (nats-server 2.15.1, nats.go v1.53.1):
under an authorization timeout of 5 s, an answer after 3.5 s failed the client at 2.1 s. The
TypeScript client the plugins use (nats.js 2.29.3) waits that PING out: on nats-server 2.15.1 it
was admitted on answers at 1.0 s and 1.8 s under the default timeout and at 3.5 s under 5 s, while
nats.go was admitted at 1.0 s and 1.8 s and failed at 3.5 s. nats.go v1.55.0 still rejects an
unexpected first protocol response during connection initialization (`nats.go:2942-3306`). So the
1.5 s budget is the Go client's. Without a callout the text is byte for byte what it was before callouts existed. With a
`noAuthUser`, `no_auth_user` follows the authorization block, naming that user's key.

With a callout, the text then ends with three top-level lines, after the authorization block and
after `no_auth_user`, and beside `privateProjects` with two more after them (below). Without a
callout, none of them is rendered.

```text
# a replica of the auth service that answers nothing is dropped from the callout's queue group within 80 s
ping_interval: "20s"
ping_max: 2
```

A replica of the auth service that hangs keeps its place in the callout's queue group until the
server closes its connection, and each client the server sends to it meanwhile is refused.
nats-server v2.15.1 closes it from the connection's ping timer (server/client.go
`processPingTimer`, `:5943-6001`), which fires every `ping_interval`. For a client, the server
skips the PING if it read messages, subscriptions or a client PING within the interval
(`:5970-5978`, `:1684-1688`, `:2814-2818`); a PONG does not count. It also sends a PING until it has
measured the client's round trip, and once an hour after that (`:5966`, `const.go:224`). The tick
closes the connection as "Stale Connection" when one more PING would exceed `ping_max`
(`:5983-5993`), and the replica's queue subscription goes with it. So a hung replica leaves the
queue group 40 to 80 s after it hangs: after 2 to 3 intervals if it sent nothing in the interval
before, after 3 to 4 if it sent data up to the hang. Under nats-server's defaults (`ping_interval`
2 minutes, `ping_max` 2: `const.go:120-123`) it is 4 to 8 minutes. `core/nats_ping_live_test.go`
measures it on `testnats.HubImage` (nats-server 2.15.3), with the control that under the
defaults the hung replica keeps its place and clients are refused. The ping is the hub's
backstop for a replica that stops reading its connection, because its process froze or
its node lost its network. The auth service must give the auth service a liveness probe
that restarts a replica whose process stops answering, which acts in seconds. A liveness
probe does nothing when a replica's node loses its network: then only these lines act, in
40 to 80 s. The lines do not catch a replica whose request handler deadlocks while its
process runs, since nats.go answers a PING from its read loop (nats.go v1.55.0 `processPing`,
called at `nats.go:4278`, from `parser.go:324`). Neither the ping nor the pod's readiness takes such a replica out of the queue
group: a queue subscriber leaves the group only when the service itself unsubscribes or closes its
connection, so the auth service must do that when its handler stops answering.

The two options apply to every client connection on the server. A client whose event loop blocks,
or whose link stalls, keeps its connection through any stall shorter than 40 s, and is closed as
stale after one longer than 40 to 80 s; under the defaults, 4 to 8 minutes (the same test file
keeps a client through a 15 s stall). envoy-client's settings read no longer blocks: a `!` token
command runs while the client's event loop goes on serving (`runCommand` in
`packages/envoy-client/src/envoy-config.ts`). A client that sends nothing for
a whole 20 s interval while the server's queue to it takes more than about 40 to 60 s to drain is
closed as stale 40 to 60 s in, where under the defaults the server kept it 4 to 6 minutes; no hub
client is known to read that slowly. All in-cluster sessions reach
the hub through one bridge pod, so a stall of that pod longer than 40 s closes every idle session
at once. Each reconnects. Core messages published in the gap are lost. The relay redelivers from
its acknowledgement floor. While a session is away, a `connected_only` send is refused with 409.

Three clients ping the server every 1 s: the Legion daemon, on every connection its `Connect` opens
(`packages/daemon/internal/natsauth/natsauth.go`, `detectSilentCuts`), and Dispatch's server and the
session listener's stream connection, through `bus.WithSilentCutDetection`
(`packages/envoy/internal/bus/nats.go`), which Dispatch sets in `serverBus`
(`packages/envoy/cmd/dispatch/startup_message_bus.go`) and the listener in `listenerStreamOptions`
(`packages/envoy/cmd/listener/main.go`). The TypeScript plugins ping every 10 s
(`packages/envoy-client/src/nats-connection.ts`, `NATS_PING_INTERVAL_MS`). Each client PING sets
the server's `lastIn`, so while these connections are up the server skips the 20 s PING. The 1 s
ping is opt-in: the listener's role-lane connection (`bus.ConnectRoleLane`, opened in the
listener's `main.go`) and session-consumer connection (`bus.ConnectSessionConsumers`, opened in
`connectSessionDelivery`, `packages/envoy/cmd/listener/session_delivery.go`) and other Go clients
keep nats.go's 2-minute default, so the server pings each of them when it is idle for a whole
interval: `envoy-mcp` (`main` in `packages/envoy/cmd/mcp/main.go`), `natstail` (`tail` in
`packages/envoy/cmd/natstail/main.go`) and Dispatch's `redeliver-webhooks` (`redeliverWebhooks` in
`packages/envoy/cmd/dispatch/redeliver.go`). Apart from that, the server pings every client
once an hour to measure the round trip (`client.go:5966`, `const.go:224`). An idle client
exchanges a PING and a PONG every 20 s instead of every 2 minutes: about 600 B/s of payload for
1,000 idle clients.
Each PING and each PONG travels in its own TCP segment with 40 to 52 B of headers, plus the PONG's
ACK, and over the tailnet WireGuard adds about 60 B per packet. On the wire that is about 14 to 29
times the payload: about 8 to 17 KB/s. The first PING to a new client stays at 2 s
(`client.go:7128-7142`, `server.go:60` `firstClientPingInterval`), so the answer budget above is
unchanged.

Beside `privateProjects`, the server tag's two lines follow the ping lines and end the text:

```text
# this hub is rendered with privateProjects: nats-server names this tag in each authorization request it sends the auth service
server_tags: ["envoy-private-projects"]
```

nats-server v2.15.1 copies its tags into every authorization request it sends the auth service
(`server/auth_callout.go:377`). The request's server claim also carries the server's name, host,
id, version, cluster and xkey, and none of those says how the hub was rendered, so the tag,
`natsgrant.PrivateProjectsServerTag`, is how a request can show that its hub was rendered with
`privateProjects`. The auth service does not read it yet: its private-hub admission, which is to
admit Dispatch's hub-admission proof, and a listener only in required privacy mode, only on a
request that carries the tag, is later work. The comment line says only what the tag is, so it
stays true then. Without `privateProjects` no line holds `server_tags`.
`core/nats_server_tags_test.go` reads the tag off a request an in-process server sends.

`core.Authorization.CalloutLines()` is every line the callout adds: the `auth_callout` block, the
ping lines and, beside `privateProjects`, the server tag's lines, or `""` without a callout.
`gcp:ClusteredNatsHub` rolls its pods when that text changes, so that each server takes a change
at one known moment, its restart, after the chart's ConfigMap is applied. nats-server also
reloads `server_tags`, so a change of the tag alone reaches a pod by its reloader before the roll
restarts it, when the kubelet updates the mounted file, which nothing orders. Each reload decides
every callout connection again: it closes each client the auth service named, which reconnects
through the callout. Beside a callout the hub keeps its routes' own ping at 30 s, since the
top-level `ping_interval` also governs routes (see the hub's
[reload](docs/nats-hub.md#a-reload-not-a-replacement) and
[routes](docs/nats-hub.md#two-ports-guarded-by-the-networkpolicy-alone)).

For three keyed users, a pending `example-pending` and `noAuthUser` `example-fallback`, `core`'s
tests pin this text:

```text
# Rendered by envoy-infra from placeholder inputs.
# Public keys only.
authorization {
  users: [
    # example-listener
    {"nkey": "UBERXOSHFHFLL7YEXXH7RYEJLK455TF4BOZLIHD5R6NF5FFISNHEXIZO", "permissions": {"publish": {"allow": ["envoy.example.>"], "deny": ["envoy.example.private"]}, "subscribe": {"allow": ["_INBOX.>", "notifications.café.>"]}}}
    # example-daemon
    {"nkey": "UCYF4CJJNU55NFRALQXGPOAZRM5R5JBXI6OAZB2BHWJ4QTTB5XHFENDG", "permissions": {"publish": {"allow": ["$JS.API.>"]}, "subscribe": {"allow": ["_INBOX.>", "legion.work workers"]}}}
    # example-fallback
    {"nkey": "UDCQRANOFSHHJXENVBTXNFSRUDIUXGXPNWC5ABJFJ7GBPO27F7UIBVXD", "permissions": {"publish": {"allow": [">"]}, "subscribe": {"allow": [">"]}}}
  ]
}
# example-fallback: a client presenting no credential becomes this user
no_auth_user: "UDCQRANOFSHHJXENVBTXNFSRUDIUXGXPNWC5ABJFJ7GBPO27F7UIBVXD"
```

`StartScript` wraps that text in the `sh -c` script a NATS container runs: it writes the text to a
path and execs `nats-server --config <path>` with the server's own arguments. It refuses a path or
an argument that holds an nkey seed, which the script would carry, naming it and never the
value, and an argument that sets `-c`, `-config`, `-user`, `-pass`, `-auth`, `-cluster`,
`-cluster_listen` or `-routes` (with one dash or two, and with or without `=`), naming its index:
nats-server takes the last value of a flag, so a later `-c` would load another file in place of
the rendered one; `-user`, `-pass` and `-auth` would add a credential beside its nkey users; and
the rendered block has no cluster authorization, so a route the last three open or solicit would
be unauthenticated, and a server routed to it would see every message its users publish. With
`privateProjects`, the written text ends with a comment and `http: "127.0.0.1:0"`, which binds
nats-server's monitoring to loopback: the `http` key sets the monitoring host, which no flag sets,
so a server argument's `-m` or `--http_port` opens monitoring on its port, on `127.0.0.1` alone,
and port 0 opens no listener where no argument opens one (nats-server v2.15.1 `server/opts.go`
1278-1286, 5987-5989 and 6068-6070; `server/server.go` 3060 and 3150). The hubs write no such line,
since their monitoring answers health checks from outside the server, which their own rules bound.
Each of its refusals is a `core.InputError` naming the input it refuses: `authorization`,
`configPath`, `serverArgs` or `configHeader`.

### Permission sets

`core` also hands out the grants Envoy's own clients need, so no consumer spells Envoy's subjects.
Each is a `core.Permissions`, a publish and a subscribe `Rules` that a user takes as its `Publish`
and `Subscribe`, each an allow list and a deny list. The grants themselves are `natsgrant`'s
(`packages/envoy/natsgrant`), built from Envoy's own names (`packages/envoy/internal/bus`,
`packages/envoy/internal/contracts` and `packages/envoy/legiontasks`), and `core` wraps each. The
NATS auth service answers each connection it admits with a grant of the same table
([The auth service](docs/nats-hub.md#the-auth-service)),
so a hub's static user and an admitted connection of the same kind hold the same lists, deny
lists included. Below, `<m>` is the machine id as `bus.ListenerDurable` spells it: each space as
`-`, and each character NATS refuses in a consumer name as `%` and two hex digits.

`ListenerPermissions(machineID)` is what `envoy-listener` needs as that machine. Every entry below
but the session consumers' and the task bucket's is the base `HostPermissions` and
`DispatchPermissions` are built from.
It publishes to:

- every notification topic, `notifications.>`: the subjects of the `ENVOY_NOTIFICATIONS` stream,
  the role lanes, every exception lane, and every other `notifications.` topic a caller may
  publish straight onto NATS (one the stream does not capture), but the two lanes its publish
  deny names (below);
- the stream's `$JS.API.STREAM.INFO`, `CREATE` and `UPDATE`, its stored-message get
  `$JS.API.STREAM.MSG.GET.ENVOY_NOTIFICATIONS`, its durable consumer `listener-<m>`'s
  `$JS.API.CONSUMER.INFO` and `CREATE`, the durable's acknowledgements
  `$JS.ACK.ENVOY_NOTIFICATIONS.listener-<m>.>`, and `$JS.API.INFO`. The stored-message get reads
  one stored message at a time and can create, change or
  delete nothing. `HostPermissions` and `DispatchPermissions` hold it through those same base
  entries; `SessionPermissions` does not, so a session holding that set alone reads no stored
  message itself and takes its own from the consumer its listener relays;
- for each key-value bucket, `envoy_interests`, `envoy_roles`, `envoy_sessions`,
  `envoy_known_sessions`, `legion_agents` (the Legion agent registry), `envoy_ci_state` and
  `envoy_dpop_proofs`, the calls nats.go's key-value store makes: the info, create and update of
  the bucket's stream `KV_<bucket>`, its direct and stream message gets, `$KV.<bucket>.>`, and its
  watchers' consumer create and delete and their flow-control replies.
  The update is the raise a
  start, or the listener's keeper every 30 seconds after, sends when it finds a bucket with fewer
  copies than `ENVOY_NATS_REPLICAS` (for `envoy_known_sessions` the keeper alone, since a start
  opens that bucket as it finds it); neither writes fewer copies than it found, and a grant without
  it makes that raise time out after 10 seconds with
  `raise KV_<bucket>: ENVOY_NATS_REPLICAS=<n>: context deadline exceeded`. A listener whose grant
  lacks `legion_agents`, one whose image is newer than the release that applied its grant, serves
  everything else and answers 503 on the registry routes (`/v1/legion/agents`) while it retries
  the open in the background (1 s doubling to 1 min, and at once after each NATS reconnect), so
  the routes serve once the grant reaches it, by a reload or a reconnect, without a restart.
  A listener whose grant lacks `envoy_known_sessions` logs one WARN naming that bucket and serves
  everything else: a publish answers no recipient count, and a send to a session with no registry
  entry answers 404. It records no session's principal, so it admits each registration, heartbeats
  included, with a warning that says so (one more WARN line a minute at most), refuses every
  claim's handover of a replaced session's messages with a warning, and names no successor on
  `GET /v1/sessions/{session_id}/successors`.
  That WARN is the store's own line, not the whole log a missing grant leaves: the server refuses
  each open attempt's publish to `$JS.API.STREAM.INFO.KV_envoy_known_sessions`, which the
  connection reports as one `envoy nats async error` at ERROR per attempt (`options`' async error
  callback, `internal/bus/connect.go`).
  It retries the open in the background (1 s doubling to 5 min, and at once after each NATS
  reconnect), so it takes the grant without a restart;
- for the bucket `envoy_listener` (for a machine's delivery lease, the hand-back marks of its
  stopping pods and its delivery ledger), the nine subjects that the calls of a listener that
  opens the bucket send, and no wider one (`natsgrant.ListenerState`, whose doc names the function
  behind each call), where `<u>` is `listener-<m>` as the bucket's keys spell it
  (`bus.ListenerLeaseKey`): each byte other than `-`, `/`, `_`, `=`, a letter or a digit, the `%`
  of each of `<m>`'s escapes among them, is written as `/` and two upper-case hex digits, so the
  durable `listener-host%2Eexample` is `listener-host/252Eexample` there.
  No listener of this release opens the bucket yet: the listener of dispatch://INFRA-557 and
  dispatch://INFRA-6344 will, and the grant is shaped to its calls:
  - `$JS.API.STREAM.INFO.KV_envoy_listener`: the open's lookups and its read of a found bucket,
    the copy and leader waits, the read of an age raise and the keeper's raise;
  - `$JS.API.STREAM.CREATE.KV_envoy_listener`: the create of an absent bucket;
  - `$JS.API.STREAM.UPDATE.KV_envoy_listener`: the copy raise, the age raise, the keeper's raise
    and nats.go's update of a bucket another pod created first;
  - `$JS.API.DIRECT.GET.KV_envoy_listener.$KV.envoy_listener.lease.<u>` and
    `$KV.envoy_listener.lease.<u>`: the lease's reads (`Get`) and its create, renewal and release
    (`Create`, `Update`);
  - `$JS.API.DIRECT.GET.KV_envoy_listener.$KV.envoy_listener.handback.<u>.*` and
    `$KV.envoy_listener.handback.<u>.*`: a clean-hand-back mark, written (`Put`) when a pod of
    that listener stops gracefully and read (`Get`) by the pod that takes its lease, one token
    after the prefix, the revision the mark vouches for;
  - `$JS.API.DIRECT.GET.KV_envoy_listener.$KV.envoy_listener.delivery.<u>.*.*` and
    `$KV.envoy_listener.delivery.<u>.*.*`: the delivery ledger's attempt (`Create`, `Get`,
    `Update`), record (`Put`) and clear (`Delete`), two tokens after the prefix, the digest and
    the session token.

  A read is a direct get of the key's own subject, which a `Get` sends, and so does nats.go's
  `Create` after a write that failed. The entry holds no other call on the bucket: no get by
  revision, history, key list or watch, so no stream message get, no consumer create or delete
  and no flow-control reply, and one machine's user cannot write another machine's lease,
  hand-back marks or ledger by a key write, nor request a read of one by a direct get.
  That is a subject's reach, and it does not make the bucket a machine's own: NATS grants act on
  subjects, not on headers or stream configuration. Every listener user of the fleet can purge
  the shared bucket through a rollup header (a write to its own key carrying `Nats-Rollup: all`,
  which the bucket's stream takes and answers by purging every machine's keys), change its
  configuration, its limits included, through `$JS.API.STREAM.UPDATE.KV_envoy_listener`, which
  the raises need, and read every reply through `_INBOX.>`, another machine's direct-get answer
  included. So the bucket trusts all listener users of the fleet, as their shared `_INBOX.>`
  subscription already trusts them with every reply.
  An edge listener's grant (`EdgePermissions`, below) never holds the bucket;
- for the bucket `envoy_last_seen` (for every session's last-seen record), the five subjects that
  the calls of a listener that opens the bucket send, and no wider one (`natsgrant.LastSeen`),
  the same for every machine.
  No listener of this release opens this bucket yet either; the same listener of
  dispatch://INFRA-557 and dispatch://INFRA-6344 will:
  - `$JS.API.STREAM.INFO.KV_envoy_last_seen`: the open's lookups and its read of a found bucket,
    the copy and leader waits, the read of an age raise and the keeper's raise;
  - `$JS.API.STREAM.CREATE.KV_envoy_last_seen`: the create of an absent bucket;
  - `$JS.API.STREAM.UPDATE.KV_envoy_last_seen`: the copy raise, the age raise, the keeper's raise
    and nats.go's update of a bucket another pod created first;
  - `$JS.API.DIRECT.GET.KV_envoy_last_seen.$KV.envoy_last_seen.seen.*` and
    `$KV.envoy_last_seen.seen.*`: every session's last-seen record, which that listener will
    write when a session registers (`Put`) and read for a lapsed session (`Get`), one token after
    the prefix, the session token.

  The keys are not scoped to the reading or writing machine because that listener will read them
  across machines: a role claim names its holder session and no machine, so that listener will
  answer a lapsed holder's `last_seen` out of that session's record on whichever machine is asked
  about the role, not only on the one the holder registered through. So the grant gives no
  machine keys of its own there: every listener user of the fleet may write and read all of it,
  and can purge it or change its configuration as it can `envoy_listener`'s.
  A hub's users gain these subjects only when envoy-infra renders their grant again.
  An edge listener's grant (`EdgePermissions`, below) never holds the bucket;
- `$JS.API.STREAM.PURGE.KV_envoy_interests`, which the interest bucket's delete-marker collection
  sends, and `$JS.API.STREAM.PURGE.KV_envoy_known_sessions`, which the known-session store's
  purge of its replaced chunks' markers sends every five minutes (a user without it keeps those
  markers for the bucket's 30-day MaxAge, and its listener logs one WARN and serves on).
  NATS grants a purge by stream alone: the subject a purge filters to is in the request, not in
  the subject the grant matches, so each entry lets its user purge any key of that bucket.
  That removes nothing the user's `$KV.<bucket>.>` write could not: a delete or a rollup purge
  of a key already removes its record and its history and leaves one marker, and the stream purge
  removes that marker too.
  Its one difference is that a purge of a live record leaves no marker a watcher is delivered, so
  a running listener keeps serving that record until it reads the bucket again.

Each bucket in the entries above is granted to every user built on this set: the listener's own,
the host user a host's sessions share (`HostPermissions`) and Dispatch's.
So every session on a host can write another session's record in any of the seven key-value
buckets from `envoy_interests` to `envoy_dpop_proofs`, its session entry in `envoy_sessions` and
its known-session record in `envoy_known_sessions` among them, and any session's last-seen record
in `envoy_last_seen`.
In `envoy_listener` it can write, by a key write, the keys of the machine its host user names,
and no other machine's.
The auth service's per-session credentials, which give each session a NATS user of its own, are what narrow
that reach; nothing here can, since one user serves every session on the host.

Its publish deny names the two lanes of `notifications.>` that one user alone publishes, so the
server refuses both to every other set built on these entries:

- `notifications.dispatch.>`, Dispatch's lane. Only Dispatch's user publishes it: `envoy-dispatch`'s
  outbox publishes every issue, document and project event there. `DispatchPermissions` takes
  this lane off its deny.
- `notifications.github.>`, GitHub's lane. Only the user of the listener that receives GitHub's
  webhook publishes it: that listener's webhook route and CI summary loop publish every GitHub
  event there. `WebhookListenerHostPermissions` takes this lane off its deny, and so does the auth
  service's `webhook-listener` kind (`natsgrant.WebhookListener`). Its `listener` kind keeps the
  deny.

The Legion daemon trusts an event on Dispatch's lane as Dispatch's, and it applies a merge and a
deciding review from an event on GitHub's lane. The deny refuses a direct publish on either lane by
a session on a host. A caller of a listener's `/v1/messages/publish` publishes with the listener's
user, so the deny covers that caller too, except on the two listeners whose user publishes the
lane: the listener beside `envoy-dispatch`, which shares Dispatch's user, and the webhook listener.
No grant can refuse that caller there, so the route refuses a topic under `notifications.dispatch.`
or `notifications.github.` on every listener: it answers `400` naming the lane and publishes
nothing. No grant reads an envelope's `source` either, and a session shows a message under source
`dispatch` or `github` as that publisher's own, so the listener's routes refuse those sources on
every topic: `/v1/messages/publish` answers `400` naming `source`, but for Dispatch's delivery of
a post (`dispatch_post`) from Dispatch's own principal; `/v1/messages/send` answers `400` naming
`source` for `github` and takes `dispatch` from the principal `ENVOY_DISPATCH_PRINCIPAL` names
alone, answering every other caller `403` naming `source`. A Dispatch whose own listener names no
`ENVOY_DISPATCH_PRINCIPAL`, or that presents no identity of its own (`ENVOY_ACCOUNT_TOKEN_FILE` or
`ENVOY_ACCOUNT_GOOGLE_AUDIENCE`), therefore sends no direct message through the listener's send
route. A message to a session that no store of the listener knows still goes, since Dispatch
publishes it on the session's subject itself, with its own NATS user (`queueForUnknownSession`).

The deny alone does not stop a session on a shared host user from posing as Dispatch or as
GitHub. The base entries keep the stream's create and update,
`$JS.API.STREAM.CREATE.ENVOY_NOTIFICATIONS` and `$JS.API.STREAM.UPDATE.ENVOY_NOTIFICATIONS`, so
every set built on them but the edge listener's holds both: `ListenerPermissions`,
`ListenerHostPermissions`, `WebhookListenerHostPermissions`, `DispatchPermissions` and
`HostPermissions`, and the auth service's `listener`, `webhook-listener` and `dispatch` kinds.
`EdgePermissions` and the `edge-listener` kind take both off. No session shares the user of any
of them but `HostPermissions`, which the host's listener and every session on the host share.
Such a session can update the stream to add a subject transform, or a `Sources` entry with
transforms, and then publish on a subject the deny allows. The stream stores that message under
Dispatch's lane or GitHub's, and the daemon trusts it there. No other session can:
`SessionPermissions`, the hub's shared session user, and `natsgrant.Session`, the grant of a
session the auth service admits, hold no stream call. The gap stays open for a host's sessions
until they connect through the auth service in place of the shared host user.

It subscribes to `_INBOX.>`, and to the role lanes in the queue group every listener shares,
`notifications.role.> envoy-roles`, so each role message is forwarded once whichever machine's
listener takes it, and in the machine's own group, `notifications.role.> envoy-listener-<m>`, which
a listener of an earlier release subscribes in and a listener refused the shared group falls back
to.

After those entries, and in `ListenerPermissions`, `ListenerHostPermissions` and
`WebhookListenerHostPermissions` alone, come the
calls of the session consumers, one durable pull consumer per session named `s-<session id>`
(`bus.SessionConsumers`), on any consumer of the stream: `$JS.API.CONSUMER.CREATE` (with and
without a filter subject in its subject), `INFO`, `DELETE` and `MSG.NEXT` on
`ENVOY_NOTIFICATIONS.*`, the acknowledgements `$JS.ACK.ENVOY_NOTIFICATIONS.*.>`, and the stream's
consumer list `$JS.API.CONSUMER.LIST.ENVOY_NOTIFICATIONS`, which a listener that starts relaying
every session at once reads instead of one info per session (a grant without it costs that
listener one info per session). A NATS wildcard is a whole token, so these entries reach every
consumer of the stream, other listeners' durables and Dispatch's included, and let the listener
create a push consumer that delivers the stream's messages to any subject. That reach is why only
a user no session shares holds them: `HostPermissions` and `DispatchPermissions` keep the
per-durable scope of the base entries above. A listener connecting as one of those users keeps its
own durable alone; the server refuses its consumer calls, so it refuses every registration that
asks for consumer delivery `503 no_grant` (one probe and one refusal per ten-minute
episode), writing nothing, and a session registering through it is not registered at all and
receives nothing until that user's grant carries the session consumers.

After the session consumers' calls, and in `ListenerPermissions`, `ListenerHostPermissions` and
`WebhookListenerHostPermissions` alone, come the reads of the Legion daemons' task bucket
`legion_tasks`, which holds each Legion
claim's current task number as the delivered copy of the daemon's record, with the daemon as its
one writer: the info of its stream `$JS.API.STREAM.INFO.KV_legion_tasks` (the open, and the
bucket's epoch, the stream's creation time), its direct and stored-message gets
`$JS.API.DIRECT.GET.KV_legion_tasks.>` and `$JS.API.STREAM.MSG.GET.KV_legion_tasks`, its watch's
consumer create and delete `$JS.API.CONSUMER.CREATE.KV_legion_tasks.>` and
`$JS.API.CONSUMER.DELETE.KV_legion_tasks.>`, and their flow-control replies
`$JS.FC.KV_legion_tasks.>`. With them the listener that gives a session consumer delivery watches
the bucket and relays each claim's value to the session holding the claim's role. They hold no
create or update of the bucket's stream and no publish to its keys, so the server refuses the
listener every write of a value. The bucket is not one of the listener's buckets above, so
`HostPermissions`, `DispatchPermissions` and `SessionPermissions` hold nothing of it: a session
reads its value from the relay frame its listener publishes, never from the bucket.

`SessionPermissions()` is what any agent session needs, with `*` for the session id. It publishes
to `_INBOX.>`, for the replies to a session consumer's
relay frames, and `agentstream.*.frames`, and subscribes to its own relay subject
`notifications.envoy.deliver.*` and its agent stream's control subject `agentstream.*.control`,
and to nothing else — no other `notifications.` subject,
so a session can read no topic the listener does not relay to it. While sessions share one user,
each holds the same set, so the relay subject carries `*` and one session can read another's
relay frames. A session the NATS auth service admits holds `natsgrant.Session` instead, which
names its own id alone and publishes its replies under `_INBOX.*.<session id>.>` alone
(`bus.SessionReplies`).
It does not
subscribe to `_INBOX.>`, so a client holding this set alone may answer a request but not make one:
sessions that share one user holding it, as a `gcp:NatsHub`'s `sessionUser` does, would otherwise
each receive every other session's replies, so request/reply from such a session is refused by
design.
The listener's connection probe of a session needs no rule of its own: it is a request on that
same relay subject, which the session's relay subscription receives and answers under this set's
`_INBOX.>` publish, and the listener's `notifications.>` publish and `_INBOX.>` subscribe carry the
listener's side. Its reply subject names the session, `<reply inbox>.<session id>.<random token>`
(`bus.SessionReplySubject`: a new reply inbox of the listener's, the session's id, and 128 random
bits), as each relay frame's does under the relay's one reply inbox. The probe waits only on the
subject it made for that session, and the relay moves a frame only on a reply whose subject names
the session the frame was sent to: a reply naming another session changes nothing.
A host's user, holding `HostPermissions`, subscribes to `_INBOX.>` for its listener.

`HostPermissions(machineID)` is the grant of a host's one NATS user, which its listener and every
session on the host share: in each direction the listener's base entries, the session consumers'
and the task bucket's left out, then each of the session's the base lacks, and `notifications.>`
itself, which keeps a shared host user's sessions at today's reach until the auth service's
per-session credentials;
a listener connecting as this user can give its sessions no consumer, so it refuses their
registrations `no_grant`. Its publish direction keeps the base entries' deny of Dispatch's lane
and GitHub's lane, so no session on the host publishes directly on either. A session on the host
can still have a message stored under either lane, by a stream update that adds a subject
transform, until the host's sessions connect through the auth service (see the base entries'
deny above). A
`gcp:NatsHub` user with `machineId` holds it, and a hub's own `listener` holds
`ListenerPermissions` for the hub's hostname. Sharing one user makes the host one
trust domain: any process that reaches the server as it, a listener's own process or any session on
the host, holds the whole grant above, host sessions included, since sessions run as the Unix user
that already reads the host's seed. This repository's listener and a session, connected as one
user holding `HostPermissions`, and connected as a user holding `ListenerPermissions` beside a
credential-free session user holding `SessionPermissions`, are checked against real nats-server
2.10 and 2.15.1 servers, the session user's refusal of the stream's stored-message get included,
as are a
session consumer the listener's user creates, pulls, acks, restarts and deletes, both of its role
lane queue groups, and the session user's refusal of a consumer create, in
`core/permissions_live_test.go` under the `natslive` tag; "Changing the module", below, gives the
command that runs it.

`ListenerHostPermissions(machineID)` is the grant of a listener's own NATS user, one no session
shares: `ListenerPermissions(machineID)`, the session consumers' calls and the task bucket's reads
included, then a plain `notifications.>` subscribe that no Envoy program uses any more. A
`gcp:NatsHub` user with
`listenerMachineId` holds it, for a listener whose process is the only thing holding that seed: a
session connecting as it could create, pull and delete any session's consumer. A host whose
sessions share the listener's user takes `machineId` and `HostPermissions` instead, whose
listener can give its sessions no consumer and so refuses their registrations `no_grant`. The two
sets therefore allow the same calls a listener makes; the
subscribe stays rather than being dropped because a change to a set rewrites every hub's rendered
authorization, which replaces a VM hub's instance and reaches a clustered hub only as a live
reload. This repository's listener runs under this set against the real servers below: it answers
a registration `consumer` and relays a send on the session's relay subject, with no refusal. It
keeps the base entries' deny of Dispatch's lane and GitHub's lane.

`WebhookListenerHostPermissions(machineID)` is the grant of the user of the listener that
receives GitHub's webhook, whose `ENVOY_WEBHOOKS` names `github`: `ListenerHostPermissions(machineID)`
with GitHub's lane, `notifications.github.>`, taken off its publish deny. It still denies
Dispatch's lane. A `gcp:NatsHub` user with `listenerMachineId` and `githubWebhook: true` holds it.
The auth service answers such a listener, listed as a `webhook-listener` entry of
`BROKER_NATS_SERVICES`, with the same grant in its `ListenerPermissions` form,
`natsgrant.WebhookListener`. A listener that receives GitHub's webhook under any other set or
kind has every GitHub event it publishes refused, its webhook deliveries and its CI settlements
alike.

`EdgePermissions(machineID, projects)` is the grant of an edge listener's own NATS user: the
listener that serves the sessions of an outside person's projects (`ENVOY_EDGE_PROJECTS`), which no
session and no other listener shares. It is `ListenerPermissions(machineID)` with these changes and
no other, its publish deny included: it denies Dispatch's lane and GitHub's lane, as every set
built on the listener grant does, since an edge listener publishes neither. Its publish list names
neither lane, so the deny refuses nothing that list admits today; it keeps both lanes refused if
the list grows.
It holds none of the subjects of the listener state bucket `envoy_listener` or of the last-seen
bucket `envoy_last_seen`, which `ListenerPermissions` holds.
It refuses a machine id that holds a wildcard, white space, a control character or
`%`, and a project list that is empty or not project keys, sorted, each once. It takes a dotted
machine id, such as a fully qualified host name, as a listener's durable does: its inbox prefix and
its relay receipts spell the id as the durable spells it, each dot as `%2E`, so each is one subject
token. An id with none of the characters that spelling escapes (a dot, `/` or `\` among those it
takes) keeps its prefix byte for byte. In place of `notifications.>` it publishes this list and
no other notification topic: `notifications.agent.>` (a send); `notifications.role.<KEY>.>` for
each project (a role message in the form that names the project); `notifications.envoy.deliver.*`
(a relay frame); `notifications.envoy.relayreply.>` (every edge machine's relay receipts, since the
listener serving a session's relay socket answers on the family of the machine holding the
session's consumer); `notifications.envoy.resume.>` (where a deleted session consumer stopped); and
`notifications.envoy.exceptions.notifications.agent.>` and
`notifications.envoy.exceptions.notifications.role.<KEY>.>` for each project (a failed delivery's
report, and an unheld role's refusal). So a direct publish of the edge's reaches no Dispatch,
GitHub, Slack, team or Legion event, no other project's role lane and no role lane in the form
that names no project, nothing on the kept role lane `notifications.envoy.kept.>` and no other
exception lane. A message on a role lane of its own project that names a role of another project
is the shared listeners' role lane to refuse, which it does with the edge mode of #4810
(`roleLaneProjectError`). It holds no `$JS.API.STREAM.CREATE` or `UPDATE` of
`ENVOY_NOTIFICATIONS` or of any bucket's stream (`KV_<bucket>`), and no `$JS.API.DIRECT.GET` of any
bucket, so it can change no stream's subjects, limits or republish:

- A republish to a `$JS.API.…` subject is a JetStream API request in the stream's account, with
  the stored value as its body. On nats-server 2.15.1 an empty value republished to a stream delete
  deletes the stream, and a non-empty one is refused as that request's body; nats-server 2.15.3
  suppresses a republish there. That is why the edge holds no stream update.
- The stream itself answers a direct get, on whatever reply subject the request names and with the
  stored value as its body, so a direct get aimed at `$JS.API.…` is such a request too: on
  nats-server 2.15.1 a value written as a stream update changes that stream, and an empty one aimed
  at a stream delete deletes it; nats-server 2.15.3 refuses the request at its publish. So an edge
  listener reads its buckets with stream message gets (`$JS.API.STREAM.MSG.GET.KV_<bucket>`).
  Their answer is the API's own, and aimed at the API it takes no action there, nor does a stream
  info answer or a stored publish's acknowledgement.
- On nats-server 2.15.1 a holder of this set could, though, delete any stream of its account
  without changing it: a `no_wait` pull on a consumer with nothing to deliver is answered a
  `404 No Messages` status, and a synchronous ack an empty reply, each with no body on whatever
  reply subject it names and needing no other client, so one aimed at `$JS.API.STREAM.DELETE.<s>`
  deletes stream `<s>`. That reach is availability only - no message of any project crosses it -
  and was accepted for day one until the hub that renders this set ran nats-server 2.15.3, which
  refuses every publish whose reply is under `$JS.`. That is met: the deployment renders this set
  on the clustered hub alone, which runs 2.15.3, so no deployed edge has the reach.

It holds none of the task bucket's reads that `ListenerPermissions` adds, and an edge listener runs no task relay: one bucket holds every project's claims, under keys no subject can hold to the edge's projects, and those reads carry the bucket's direct get, which the edge holds of no bucket.
So a session at the edge that holds a claim's role is relayed no task value.

An edge listener reads the stream and its start ends, naming the stream, on a server that has
none. It finds each bucket it opens: the interest, role, session and DPoP-proof buckets end its
start, naming the refused create or raise, when the server lacks one or holds it at fewer copies
than `ENVOY_NATS_REPLICAS`. The Legion agent bucket's open logs one ERROR and is retried in the
background, and so is the known-session bucket's, which raises no bucket it finds with fewer
copies. Every listener on this build that is not an edge listener creates the DPoP-proof bucket
`envoy_dpop_proofs` at its start, whether or not it takes broker tokens, so a full listener on
this build starts before an edge listener does. It subscribes its own machine's inbox prefix
`_INBOX_envoy_edge_<machine id>.>` in place of `_INBOX.>`, so one edge machine is delivered no
other machine's replies, every session's relay subject `notifications.envoy.deliver.*`, its own
machine's relay receipts `notifications.envoy.relayreply.<machine id>.>`, the machine id in both
spelled as its durable spells it, so no edge machine
subscribes another machine's receipts, and no stream it reads captures them, and no role lane: every
connection of an edge listener names its inboxes under that prefix, and a shared listener forwards
a role message held at the edge to the holder's agent subject. Its lists name no `agentstream.`
subject.

The relay receipts, and the subscription to the relay subjects, are the relay socket's
(`cmd/listener/relay_socket.go`): the replica serving a session's socket subscribes the session's
relay subject and publishes each receipt the client sends on the receipt subject of the machine
that relayed the frame, under which that machine's session relay names it. Since every edge machine
publishes every machine's receipts and subscribes every session's relay subject, which carries
each frame's receipt subject, one edge machine can forge a receipt for another machine's frame. It
is not the only user that can: every grant built on the listener grant (`Listener`,
`ListenerHost`, `Dispatch` and `Host`) publishes all of `notifications.>`, the receipt family
included, and `ListenerHost` and `Host` also subscribe `notifications.>`, so they read each frame's
receipt subject as it is relayed and can answer it too. A forged `done` acknowledges a frame its
session then never receives. For an edge machine and a `ListenerHost` user that adds nothing past
the reach below, since each can already update or delete any session consumer; a `Host` user holds
no session-consumer call, so for it the receipt is reach it would not have otherwise, which a deny
of `notifications.envoy.relayreply.>` on every grant but the edge's would take away.

An edge listener holds itself to that list. It keeps no role message for a role's next holder and
hands no kept lane over, so a publish to a role no session holds is answered 404 with its refusal's
exception, and the shared listeners' sweeps, every five minutes, hand the kept lane of a role held
at the edge to its holder. A claim at the edge that takes a role from another session writes no
takeover record and runs no takeover pass, and its session relay copies no role message to a kept
lane: a frame of a role another session holds goes to the edge session as every frame does. Two
limits of edge mode follow from that, against the role takeover's promise that a session taking a
role receives what the previous holder had not read. When a claim lands at the edge, the role's
new holder does not receive the role messages its previous holder had not read: they stay on the
previous holder's own subject, which that session receives if it comes back and nothing else
reads. And a role message forwarded to an edge session that has since lost the role still reaches
that session, while a takeover pass a shared listener runs for the new holder copies it to the new
holder too, so both sessions receive it (read from the code, not run). A
delivery exception whose lane the list does not hold, such as the
report of a refused GitHub or Dispatch event a session follows, is not published: the message is
acknowledged undelivered to that session and counted on
`envoy_edge_exceptions_withheld_total{topic_prefix, reason}`.

What the lists do not hold back:

- The session consumers' calls name the consumer by `*`, since each session's consumer is named
  for its session. A NATS wildcard matches a whole token and a consumer name is one token, so no
  permission can hold these calls to the edge's own consumers. The edge can create, update,
  delete, read and pull any consumer of the stream, every other listener's durable, Dispatch's
  and every session's consumer among them. By updating another listener's durable it can take
  that listener's push deliveries, and a consumer it creates on any filter reads any stored
  message, another project's Dispatch event among them.
- nats-server checks a push consumer's deliver subject against no permission, only that the
  stream does not carry it, and delivers only where a client subscribes. A delivery is sent under
  the message's own stream subject, not the deliver subject: each subscription matching the
  deliver subject receives it as a message of the stream's subject. So through a consumer it
  creates, the edge can hand any message it stored, or any message of the stream, to any
  subscriber of any subject the stream does not carry: every project's role lanes and their
  exception lanes, any reply inbox, and the agent stream subjects. A deliver subject the stream
  carries is refused as a cycle: the agent subjects, Dispatch, GitHub, Slack, Legion, Ghostwispr,
  WhatsApp and team topics, the exception lanes of the agent subjects and of team topics, the
  kept lane, the resume lane and the takeover lane.
- A push consumer's delivery takes no JetStream API action: the API's import sees the stream
  subject, not `$JS.API.`, so a delivery to `$JS.API.STREAM.DELETE`, `PURGE` or `UPDATE` of a
  stream, or to the delete of a bucket's stream, leaves the stream as it was. A stream whose
  subjects take the deliver subject - another stream of the account, a key-value bucket's stream
  among them - stores the delivery under its stream subject, as a message of that stream and
  never as a key, and counts it toward that stream's limits. Both need some other client to
  subscribe the deliver subject. A consumer created with an idle heartbeat also sends heartbeats,
  empty status messages that carry no stored subject, to its deliver subject while a client
  subscribes it; on nats-server 2.15.1 such a heartbeat aimed at a stream delete deletes the stream,
  and nats-server 2.15.3 refuses the create of a push consumer delivering under `$JS.API.`
  (`TestAPushConsumersHeartbeatAimedAtAStreamDeleteWhileAClientSubscribesIt`). No Envoy client
  subscribes a `$JS.API.` subject, and the edge's own grant subscribes none.
- nats-server (2.15.1 and 2.15.3) admits a subscription to `notifications.envoy.deliver.>` under the
  allow entry `notifications.envoy.deliver.*`, and delivers it a subject two tokens past the prefix.
  No Envoy program publishes such a subject: a relay subject names its session by one token.
- Today's agent, relay and resume subjects name no project, so an edge listener can publish on
  any session's.
- Its key-value calls write every record of the seven listener buckets: interests, roles,
  sessions, known sessions, Legion agents, CI state and DPoP proofs. They include a consumer on
  each bucket's stream, which does not carry the notification subjects, so such a consumer can
  deliver a bucket's message onto the Dispatch, GitHub, Slack, Legion, team, kept, resume and
  takeover subjects wherever a client subscribes them: the cycle refusal above holds only for the
  notification stream's own consumers. No row creates such a consumer: this one is read from the
  server's rule above.

Its read is the whole bus until subjects and keys name their project, and its writes through the
consumer calls are as wide until something other than the edge creates its consumers. The auth
service answers an `edge-listener` entry of `BROKER_NATS_SERVICES` with the same set for the
projects the entry lists, and the deployment repository's hub user for an edge listener copies it
entry for entry from `packages/envoy/natsgrant/testdata/edge.golden.json`, rendered for machine `m`
and project `PRIV`.

Under the `natslive` tag, against the clustered hub's image (`testnats.HubImage`, nats-server
2.15.3), `natsgrant/natsgrant_live_test.go` publishes on each subject of the list and on the kept
lane, another project's role, a role that names no project, the Legion wake topic, a Slack topic
and a GitHub exception lane, and the server refuses exactly the second group.
`TestAnEdgeMachineAnswersAnotherMachinesFrameAndReadsOnlyItsOwnReceipts` there has one edge
machine answer another machine's frame on that machine's receipt subject, and be refused a
subscription to that machine's receipts. `TestTheEdgeGrantsConsumerCallsReachPastItsPublishList`
pins the notification stream's consumer reach above: a push consumer of the edge's delivers on
another project's role subject, a consumer of the edge's reads another project's stored Dispatch
event, a deliver subject the stream carries is refused as a cycle, the edge updates and deletes
another listener's durable, and a subscription under `deliver.>` is delivered a two-token subject.

`natsgrant/natsgrant_jsapi_live_test.go` holds five rows that aim a server's own answer at the
JetStream API, each run on nats-server 2.15.1 (`testnats.VMHubImage`) and on 2.15.3
(`testnats.HubImage`). `TestAnEdgePushConsumerDeliveringOnItsAccountsJetStreamAPI` pins the
JetStream API and capture outcomes on scratch streams and buckets of the edge's account, and the
stream subject a delivery is received under, and
`TestAPushConsumersHeartbeatAimedAtAStreamDeleteWhileAClientSubscribesIt` the heartbeat's.
`TestTheEdgeCannotSetABucketToRepublishIntoTheJetStreamAPI` has the server refuse the edge's update
of a bucket's stream, and its control an administrator's republish of an empty value to a stream
delete. `TestTheEdgeHoldsNoDirectGetWhoseAnswerReachesTheJetStreamAPI` has the edge's direct gets
refused, a listener's direct gets aimed at the API as its control, and the edge's stream message
get, stream info and key write aimed the same way. `TestAPullStatusAndAnAckAnswerAimedAtAStreamDelete`
has a `no_wait` pull's `404 No Messages` status and a synchronous ack's empty reply aimed at the
stream-delete API, the edge's own direct delete refused and the same pull and ack answered on its
inbox as controls. On 2.15.1 each answer aimed at the API reaches it: the republish, the
listener's direct gets, the heartbeat, the pull status and the ack reply each delete or change a
scratch stream. On 2.15.3 each is refused: a publish whose reply is under `$JS.` at the publish, a
push consumer delivering under `$JS.API.` at its create, and a republish there by suppressing it,
each row with a control that the same route works to a plain subject. The deployment renders the
edge set on the clustered hub alone, which runs 2.15.3, so no deployed edge has these reaches, and
day one's acceptance of the edge's stream delete, until the hub that renders the set ran 2.15.3,
is met. Of the users these rows run, only the listener's is one the VM hub renders, on 2.15.1: its
direct get still reaches the API there. The rows keep their 2.15.1 half, and
`testnats.VMHubImage`, until the VM hub is removed.
`cmd/listener/edge_live_test.go` runs the listener under the set: it starts, relays a send, is
reached by a role message through a shared listener, takes a role another session holds and is
relayed a role message of a role another session holds, with no refusal, and its start ends,
naming the prefix, under the set without it. Its relay frames are answered by an observer whose
grant publishes the edge's inbox prefix, reach no rendered set holds.

`DaemonPermissions()` is the grant of a Legion daemon's dedicated NATS user. It publishes the
notification stream's info request, its stored-message get
`$JS.API.STREAM.MSG.GET.ENVOY_NOTIFICATIONS` (the read `legion state` makes of each durable
consumer's oldest waiting message, whose time is that consumer's lag; it reads one stored message
at a time and can create, change or delete nothing), the info, create and next-message requests of
any consumer of that stream, and their acknowledgements. It subscribes to the daemon's role-lane
delivery exceptions and to reply inboxes. The consumer subjects are not narrowed to the daemon's
own three,
so its seed can read, recreate and drain every consumer of the stream, each host's listener
consumer included, and create a push consumer that delivers the stream's messages to any subject,
one it may not publish to included. Its `_INBOX.>` subscription receives every reply any client
on the server gets, key-value reads and watch updates included, such as the listener's
`envoy_roles` and `envoy_sessions` watchers. A `gcp:NatsHub` or `gcp:ClusteredNatsHub` user with
`daemon: true` receives this set; its seed belongs to the daemon, not to a host or session. The
set holds no consumer delete, so it cannot hold the delete a Legion daemon sends at each start
for the consumer its earlier releases made,
`$JS.API.CONSUMER.DELETE.ENVOY_NOTIFICATIONS.legion-go-<project>-dispatch-server`.
The server refuses that publish at every start of a daemon on this set: it logs
`Publish Violation - Subject "$JS.API.CONSUMER.DELETE.ENVOY_NOTIFICATIONS.legion-go-<project>-dispatch-server"`,
which an `aws:NatsService`'s `auth-error` filter counts into `AuthErrors`, and the daemon logs
`NATS refused the daemon a permission` at error and
`intake: an earlier release's durable consumer's delete was not answered in time` at warn, and
starts. A daemon user that should delete that consumer takes `permissions` in place of
`daemon: true`: this set's entries and that delete, for its project.

The daemon is the one writer of the task bucket `legion_tasks` (`packages/envoy/legiontasks`),
whose key for each Legion claim, the claim's token, holds the number of the claim's current task,
the delivered copy of the daemon's record that the listeners relay to each claim's session. This
set holds no subject of the bucket: a hub grants the bucket's reads to its listener alone, and the
daemon code that writes the bucket brings the daemon's grant.

`DispatchPermissions(machineID)` is the grant of Dispatch's one NATS user, shared by
`envoy-dispatch` and the listener beside it. It adds to the base entries of
`ListenerPermissions(machineID)`, the session consumers' and the task bucket's left out, the info,
filtered create, delete and acknowledgements of Dispatch's `delivery-events`, `delivery-jobs` and
`legion-state-events` durables (`core.DispatchDurables()`; the last is the Legion state intake's,
on every Legion daemon's state lane); the key-value calls for `envoy_webhook_redelivery`;
publication of every session's agent-stream control subject; subscription to every session's
agent-stream frames; and publication and subscription on `dispatch.rooms.>` for document-room
messages and their replies under the same prefix. A `gcp:NatsHub` user with `dispatchMachineId`
holds it. No session shares the user, so it holds none of `SessionPermissions`: it is a direct
publish to a session's agent-stream frames, or a read of a session's relay subject, that is refused.
Its publish deny is the base entries' with Dispatch's lane, `notifications.dispatch.>`, taken
off, so it still publishes that lane: `envoy-dispatch` publishes every event there. It still
denies GitHub's lane: Dispatch publishes nothing there, and its redelivery sweep asks GitHub to
send a missed delivery to the webhook listener again. It also denies the listener's resume lane,
`notifications.envoy.resume.>`, which holds each session's resume record: the floor its consumer
starts again at. Only a listener that holds the session consumers' calls writes a record
(`bus.SessionConsumers`), and this set holds none of them, so no Dispatch path publishes there. A
user that could would write a whole record, a floor and the stream's id, which
`$JS.API.STREAM.INFO` reads. A session that comes back would then start past the messages stored
while it was away. The listener sets and `HostPermissions` keep the lane. This set keeps the kept
lane, `notifications.envoy.kept.>`, and the wake topic, `notifications.legion.wake`, since this
user publishes both: the outbox keeps a role route's copy on the kept lane, and the listener beside
`envoy-dispatch` keeps a role message with no holder there, moves the kept lane's drain cursors,
and reports role and agent wakes and its `listener_ready` on the wake topic.
Whatever holds its seed, `envoy-dispatch` or the listener beside it, can still read every session's
frames and send control to any session; its filtered create on `delivery-events` lets it create
that durable on any filter, so it can read any retained notification; and, since NATS checks no
push consumer's deliver subject against a grant, a consumer it creates can deliver any payload onto
a session's frames. Its `_INBOX.>` subscription, the base grant's, receives every reply any
client on the server gets, other listeners' durable push deliveries included. The real
`envoy-dispatch` runs under that grant against nats-server 2.10 and 2.15.1 in
`core/dispatch_permissions_live_test.go`, which also checks Dispatch's own user is refused a
publish to a session's frames.

Six grants have no static set, since no hub renders a user for them: the auth service alone
answers them, to the `BROKER_NATS_SERVICES` entries of kinds `operator`, `probe`, `jsread`,
`stepdown`, `ossv-find` and `ossv-find-consumers`. The first two are each listed once, as
`operator/-/*=<account>` and `probe/-/*=<account>`, `jsread` once for each account the
deployment's Legion pods run under, as `jsread/-/*=<account>`, `stepdown` once for each account
the operator's step-down command runs under, as `stepdown/-/*=<account>`, and `ossv-find` and
`ossv-find-consumers` each for the one account of the OSS Verify find-index runner and of the Job
that makes its consumer, as `ossv-find/-/*=<account>` and `ossv-find-consumers/-/*=<account>`.
A client asks for a `stepdown` entry with the CONNECT user
`stepdown` (`natscred.StepDownUser`, which `natscred.StepDown` presents) and for an entry of every
other kind with the user `service`, so one account may be named in a `stepdown` entry and in one
entry of another kind, the user `service` reaching the other (below).
`natsgrant.Operator(phase)` is the
deployment's one operator identity's grant, a function of the NATS writer hold's phase, which the
hold's row in the secrets broker's Postgres holds and the auth service reads at each decision. Each
phase holds the one before it, and every phase subscribes `_INBOX_envoy._operator.>` alone, so an
operator connects with that inbox prefix, which sits under the one reply root `_INBOX_envoy`
(`natsgrant.ReplyRoot`), the token a render that gives JetStream its own account exports:

- `released`, no hold, and the grant whenever the auth service cannot read the row, which names no
  subject that writes: `$JS.API.INFO`; the infos of `ENVOY_NOTIFICATIONS`,
  `KV_envoy_session_consumers` and each copied bucket (`envoy_interests`, `envoy_roles`,
  `envoy_sessions`, `envoy_known_sessions`, `envoy_ci_state`); the stored-message get of
  `KV_envoy_session_consumers`, the consumer names and infos of `ENVOY_NOTIFICATIONS`, and the info
  of `ENVOY_MEASURE`. Its one backup is a records-only copy of `KV_envoy_session_consumers`, its
  messages read one by one with that get (`internal/bus/kvrecords`, format `envoy-kv-records-v1`),
  each with its sequence, subject, headers, time and data, signed with the operator's hold key. A
  restore from it writes each message again, so it cannot reproduce the stream's `last_seq`. No
  snapshot and no stream create is in `released`: nats-server checks a snapshot's deliver subject
  for its syntax alone and sends every chunk there from the stream's own sender, and a create
  carries a republish or a source of the caller's choosing, so either writes any subject, a
  protected bucket's key among them. A stream create or update reads every stream of the account
  through a source, and writes any KV bucket of the account through a RePublish whose destination
  is a KV subject: the server checks only that the destination does not loop into the stream itself
  (measured on 2.15.1 and 2.10.29 with a user holding exactly the measurement job's old grant), so
  it writes chosen self-keyed records and a bucket's sentinel. The streams change (#4687) removes
  stream creates and updates from every callout answer but the held operator's and narrows every
  static user on a callout hub, so after the cutover the held operator is their only holder. Naming
  no write subject does not keep a grant from writing:
  the boundary is one bus, a grant per connection, and every client in `$G`, and any grant that
  holds a JetStream API request can have the server store a JetStream answer on any subject a
  stream in `$G` captures, by naming it as the request's reply. The writers of a bucket by design
  (today Listener, ListenerHost, Dispatch, and Host, which retires) can choose those bytes, by
  writing a key of a bucket they write and direct-getting it with that reply; Measure can copy a
  listener lease message, with its headers, onto any captured subject; Daemon can have a
  notification it may pull stored, under the notification's own subject, in any stream that
  captures the pull's reply subject, and OSSVFind can the same with a notification its durable
  admits; Edge, which writes buckets but holds no direct get of them, can publish a notification
  and have it stored elsewhere through its pull of any consumer, as Daemon can; OSSVFindConsumers,
  while its durable is absent, can create it as a push consumer whose deliver subject it chooses,
  and Edge can create such consumers on a bucket's stream or the notification stream, so that while
  some client subscribes that subject any stream capturing it stores each message the consumer's
  filters admit (`EdgePermissions`, above, says what such a delivery reaches); every
  other principal can store only a server JSON document,
  and the held operator writes keys by design. Session grants hold no `$JS.API.` publish. So no
  record the hold trusts for completion is in NATS (the broker's cutover record in Postgres
  decides), and every reader of a bucket value decodes strictly and fails closed on a value that is
  not an exact record of its key's kind;
- `prepare`, a hold being prepared while every client is still admitted: also
  `$JS.API.CONSUMER.CREATE.ENVOY_NOTIFICATIONS.*`, which raises the consumers' inactive thresholds
  (one subject serves a consumer's create and its update, so it admits a named create too), and the
  infos of `KV_legion_agents`, `KV_envoy_dpop_proofs` and `KV_envoy_webhook_redelivery`;
- `held`, a hold set, while only the operator should be connected: also the barrier
  stream `ENVOY_HOLD_BARRIER`'s create and delete; `STREAM.LIST`, `STREAM.NAMES` and
  `CONSUMER.LIST.*`; the consumer delete on `ENVOY_NOTIFICATIONS`; the create of `ENVOY_MEASURE`;
  the session consumers' records, their bucket's create, snapshot and restore; each copied bucket's
  create, update, delete, snapshot and restore with its chunks, and its barrier key
  `$KV.<bucket>.hold.barrier.*`; the create and update of `ENVOY_NOTIFICATIONS` and every other
  bucket; every stream's and consumer's delete; and the snapshot and restore of every other
  protected stream. Every snapshot, and so every backup of a copied bucket (`envoy-infra buckets
  backup`), is taken under a hold.

No phase names a `$SYS` subject or the retired hold bucket `KV_envoy_maintenance`.
`natsgrant.HoldProbe()` is the hold probe's grant: publish and subscribe `_ENVOY_HOLD_PROBE.none`,
a subject nothing else uses, so the probe only shows whether the hub admits a connection.

`natsgrant.JSRead()` is the JetStream reader's grant, a copy, entry for entry, of the lists of the
static user `legion-jsread` the deployment repository renders today. It publishes `$JS.API.INFO`,
`$JS.API.STREAM.NAMES`, `$JS.API.STREAM.LIST`, `$JS.API.STREAM.INFO.*`, `$JS.API.CONSUMER.NAMES.*`,
`$JS.API.CONSUMER.LIST.*` and `$JS.API.CONSUMER.INFO.*.*`, and subscribes its own inbox prefix
alone, `_INBOX_legion_jsread.>` (`natsgrant.JSReadInbox`), so the reader connects with that prefix,
never `_INBOX.>`; it has no deny list. It reads no message: it holds no direct get, no
stored-message get and no consumer create. It holds no create, update, delete or purge of a stream
or consumer and publishes nothing outside the JetStream API; as every grant that holds a JetStream
API request, it can have the server publish a JetStream answer on a reply subject of its choosing
(`released`, above). A stream's info still names the stream's subjects and, asked
with a subject filter, how many stored messages each subject holds, every project's among them, so
the grant cannot be held to projects: a `jsread` entry takes no machine id and `*` alone, and the
broker refuses one with a machine id or with `-` at its start, naming the entry. No project may be
private while `BROKER_NATS_SERVICES` lists a `jsread` entry. This repository's auth service holds
no privacy rule for any kind; the rule is the deployment repository's (dispatch://INFRA-6425, R7).

`natsgrant.StepDown()` is the leader step-down service's grant, a copy, entry for entry, of the
lists of the static user `envoy-stepdown` the deployment repository renders today. It publishes
`$JS.API.STREAM.LEADER.STEPDOWN.ENVOY_NOTIFICATIONS` and
`$JS.API.CONSUMER.LEADER.STEPDOWN.ENVOY_NOTIFICATIONS.>`, the leader step-down of the notification
stream and of any of its consumers, which moves a leadership off a server that nears its memory
kill by a brief leader election (dispatch://INFRA-5508), and subscribes its own inbox prefix alone,
`_INBOX_envoy_stepdown.>` (`natsgrant.StepDownInbox`), so the service connects with that prefix,
never `_INBOX.>`; it has no deny list. It refuses `$JS.API.STREAM.INFO.ENVOY_NOTIFICATIONS` on
purpose, so a client sends the step-down request alone, as the deployment's `hub-stepdown` command
does, and natscli's `nats stream cluster step-down`, which reads the stream's info first, is
refused. It reads no message and no other stream, and holds no create, update, delete or purge of
a stream or consumer; as every grant that holds a JetStream API request, it can have the server
publish a JetStream answer on a reply subject of its choosing (`released`, above). The
notification stream serves every project, so the grant cannot be held to projects: a `stepdown`
entry takes no machine id and `*` alone, and the broker refuses one with a machine id or with `-`
at its start, naming the entry. A client asks for a `stepdown` entry with the CONNECT user
`stepdown` (`natscred.StepDownUser`; the credential `natscred.StepDown` presents it at each
connect and each renewal probe) beside its platform token, and the user `service` never reaches
one. So one account may be named in a `stepdown` entry and in one entry of another kind, a
`jsread` entry among them, the user `service` reaching the other, and each connection holds one
entry's grant, never both; a token whose account has no entry for the user it sent is refused
`service_not_listed`. Two `stepdown` entries of one account, or two of its entries of other kinds,
are refused at the broker's start, naming both. The deployment's `hub-stepdown` must connect as
the user `stepdown`.

`natsgrant.OSSVFind()` is the grant of the OSS Verify find-index runner, which reads GitHub push
events from the one durable consumer `ossv-find-builder` of `ENVOY_NOTIFICATIONS`
(`natsgrant.OSSVFindDurable`). It publishes
`$JS.API.CONSUMER.INFO.ENVOY_NOTIFICATIONS.ossv-find-builder`,
`$JS.API.CONSUMER.MSG.NEXT.ENVOY_NOTIFICATIONS.ossv-find-builder` and
`$JS.ACK.ENVOY_NOTIFICATIONS.ossv-find-builder.>`, and it subscribes its own inbox prefix alone,
`_INBOX_ossv_find.>` (`natsgrant.OSSVFindInbox`), so the runner connects with the inbox prefix
`_INBOX_ossv_find`, never `_INBOX.>`; it has no deny list. It reads no other consumer, every
other kind that reads consumers of the stream reaching all of them (`Daemon()` and the listener
kinds' session consumer calls), and it holds no consumer create, so the runner cannot change the
filters it reads through, and no stored-message get and no direct get. nats-server checks the
reply subject of a pull against no permission, and 2.15.3, which the clustered hub runs, refuses
only one under `$JS.` (`EdgePermissions`, above), so, as `Daemon()` can, a holder can have each
notification its durable admits delivered to a subject of its choosing and stored by any stream
that captures that subject (`released`, above). So only the runner, which runs reviewed code,
holds this kind; the deployment's test Jobs hold no NATS credential, and no second durable is
named.
`natsgrant.OSSVFindConsumers()` is the grant of the Job that makes that consumer: it publishes
`$JS.API.CONSUMER.CREATE.ENVOY_NOTIFICATIONS.ossv-find-builder`, the create of the durable with its
filter subjects in the request's body, which also updates it when it exists, and
`$JS.API.CONSUMER.INFO.ENVOY_NOTIFICATIONS.ossv-find-builder`, and it subscribes
`_INBOX_ossv_find_consumers.>` (`natsgrant.OSSVFindConsumersInbox`) alone, so the Job connects with
the inbox prefix `_INBOX_ossv_find_consumers`; it holds no next message, no acknowledgement, no
consumer delete, no stored-message get and no direct get. Each prefix is one subject token, with
no trailing dot, so neither kind's subscribe reaches the other's inbox. NATS authorizes subjects
alone, so a create's body can name any filter subject and, for a push consumer, a deliver subject
of its choosing, which nats-server checks against no permission (`EdgePermissions`, above, says
what each version does check). So while the durable does not exist (at the first
apply, or after the hub loses it), a holder of `ossv-find-consumers` can create it as a push
consumer and have every message a filter it names admits delivered to a subject of its choosing:
to its own inbox, which it reads, or to another subject, where any subscriber reads it and, while
a client subscribes it, any stream that captures that subject stores it, as the edge listener's
consumer creates can (`EdgePermissions`, above). An existing pull durable cannot become a push
consumer, but an update can set its inactive threshold, after which the server deletes it once no
client has pulled from it for that long, so a holder can bring that absence about. So the
deployment runs that kind only in the Job of its apply. Both grants name a consumer of the
notification stream, which serves every project, so neither can be held to projects: each entry
takes no machine id and `*` alone, and the broker refuses one with a machine id, with `-` or with
a list of projects at its start, naming the entry. One account is named in one of the two entries:
both are asked for by the user `service`, and two entries of one account for that user are
refused at the broker's start, naming both. A broker older than this release refuses to start on
either entry, as an entry of an unknown kind.

**The operator's clocks.** Every `envoy-infra hold` command signs the row it writes with its own
machine's clock, and the broker refuses a row signed more than five minutes
(`signedrecord.SignedAtSkew`) before or after its own clock, or more than five minutes before the
latest signing time it has taken or the log's verified entries hold, which both replicas share:
409 `clock_skew`, naming both times and the gen compared with, with nothing stored. So the clocks
of every machine that runs these commands must agree with each other, and with the broker's,
within five minutes; two clocks each within five minutes of true time can be ten apart, so keep
them synchronized (NTP), not merely close. A signing time more than five minutes ahead of the
broker's clock (a row stored before this check, or read after the broker's clock jumped back) is
no genuine row's: the broker judges later rows against its own clock instead, so such a time holds
no correct clock back, and a refusal judged that way names that clock. A restart does not clear
such a time, since the log keeps it, and needs not. Each replica decides with its own clock, as
it reads, whether a time is that far ahead, so while one is in the log a row the writing replica
stores can read as unknown on the other, whose floor took the far time and whose clock does not
put it that far ahead, until the next move or until that replica starts again. Only clocks
outside this requirement reach that state (a broker clock that jumped back, or replicas or
operator machines more than five minutes apart), and it fails closed, on that replica alone.

**Ending a hold after a failed command.** The hold's journal (`internal/holdrecord`) admits every
command of a hold through the broker's records, one command at a time: while one command's intent
is pending every other is refused, but its own pending intent admits it again, its rerun after a
crash, so the operator runs one command of a hold at a time (assumption A2), and the journal cannot
tell a rerun from a second process. A command whose own check refuses after its intent
writes a `stop` entry naming what it left, and `hold abort` ends the hold once a command has
stopped and no other command's intent is pending; `hold release` follows only a complete record or
one whose stops all left nothing changed. In `hub-restore`, before a done `hold prove`, `hold abort`
passes its disk check only with each target's disk its step-1 one. After a done prove, `hold abort`
is admitted only once the pending command's latest entry is a `stop` (a census that cannot read a
stream, say), or once its own latest entry is a stop, and is refused otherwise; it then releases
the row, its entry carrying the stop's record of what was left, after `envoy-infra hold abort`
compares each disk with the done prove's record. After a failed re-prove on a disk that moved,
restore that target back onto the done prove's disk, then run `hold abort`. If the proven disk is
gone (a 404 by name, or that name now has another numeric id), `hold abort` writes a stop naming
it: restore that target onto another disk, run `hold prove` there, and run `hold abort` again,
which reruns the reconcile for the stores its stop named and releases over the new prove's disks.
A `hold abort` whose process was killed before its release is run again: its own pending intent
admits it, and the rerun repeats the whole abort from its start, the disk check against the newest
done prove and then the reconcile over every store, trusting nothing the killed run wrote.
The residual: on this path clients reach the restored and proven hub before its census, until a
`streams-census` hold runs clean.

**The hold row and records a broker replica has seen.** Each broker replica keeps a floor of the
hold row (`holdRowFloor`, a `signedrecord.Floor`, in `internal/cipher/api`): the highest verified
gen it has served or written, with the digest of that row's signed lines and the latest time the
operator signed a row it took. A row put back below that gen, or another row at it, reads as
unknown, and so does a row at a higher gen signed more than five minutes before that time
(`signedrecord.SignedAtSkew`, the clock-skew allowance between operator processes): a row of an
earlier history of the tables, put back after a database restore or a log emptied or cut back,
whose gens started again below the old ones. A move or restore is judged by the same time before
it is written, so the broker never stores a row it would read as unknown. No move is made
from such a row, no route's 409 carries it as the row it refused against (it answers `below_floor`
instead), and a row a write's statement answers changed (a trigger, say) raises no floor, so the
operator never signs a move from a row a hold has moved past (a prepare row put back mid-hold, say).
It keeps a floor of each hold record it has written or served too (`recordFloors`): an older signed
record put back, or a record gone that no route deleted, reads as unknown, and the command that
reads it stops. The one record the routes delete, the cohort that `hold abort` from `prepare`
deletes, goes with the operator's signed delete kept beside the records in the same statement
(`nats_hold_record_deletes`), so every replica reads it as deleted, refuses a write of its key
again, and the abort's rerun passes on whichever replica serves it. A cohort gone with no delete
that verifies, or with one signed over an earlier gen than a replica saw, reads as unknown on each
replica that saw it, and so does a hold's journal gone or older: the cohort delete on a released
row reads a missing journal as no journal only on a replica whose floor never saw that hold's done
record, and refuses a journal older than one its floor saw. The residual: every floor is per
replica and lasts as long as its process, so a replica that starts again, or one that has not
served the row or a record since its newer gen, serves an older signed one put back as it would
the genuine one; production runs two replicas. Records carry no signed history of their own, but
a journal is bound to the row's signed log: each of its entries names the hold row it was written
under, so the restore reads a journal as unknown when an entry names a row this log does not hold
as a verified entry, as another history's journal put back alone does once that history wrote an
entry under a row it moved to (its release's done entry, written under its `released` row). It
does not refuse a journal from a fork taken while the row was `held` when the writer also puts
back that history's later log entries: every row its entries name is then the `held` row both
histories share or a row of that history's the writer put back, so it binds (one of the cases
that still store, below). The other records (a
cohort, a conversion's saved set, the selection inputs) carry no such binding: after a database
restore, a replica that starts again reads them as the restore left them, an older signed version
or one gone included. A floor both replicas share, kept outside the database, is the fix if that
acceptance changes.

**Restoring a lost hold row.** The route stores a restored row only at one above the highest gen
its log holds, which no command can read: a restore at any other gen is refused naming that gen
(`restore_gen`), which `Bootstrap` answers as a `RestoreGenError` once the log holds entries. Each
log entry carries the row the operator signed, with its signing time and signature, and the route
judges a restore only by a latest entry that verifies and that its floor of the row takes, so it
refuses a restore at or below a row it served, read or wrote, and a log emptied under one: each is
409 `below_floor`, and nothing is stored. The client bounds the gen too: once it has verified a row
at gen N (read, moved or restored it), every restore it sends, `released` and `Bootstrap`'s gen 1
included, goes at N+1 alone, and any other gen is `ErrUnknown` with nothing sent. A client that has
seen no row, a process that has just started, has no seen gen, and then only the route bounds it.
A row lost mid-hold is restored `held` with its hold id (`RestoreRow`, which sends it at N+1, or
follows `restore_gen` once when it has seen no row); `RestoreRow` reads the hold's journal first and
refuses `held` for a hold whose `hold release` or `hold abort` is done, and the route stores `held`
only after a verified `prepare` or `held` entry of the same hold id, so a hold that `hold abort`
from `prepare` ended, which leaves no journal entry, is not held again. A row lost after a hold
ended, or before the first, is restored `released`: take the gen the `RestoreGenError` names and run
`RestoreRow` with it, `released` and no hold id (or the ended hold's), which reads no journal and
sends the row once at that gen. A row lost while the hold is `prepare`, before its journal starts
or after, is restored the same way, `released` with that hold's id, the row `hold abort` from
`prepare` would have written. When the journal was written, `hold abort` then runs on the released
row: Admit admits it while the journal shows prepare (no done `hold set`, no ended entry), the
cohort-delete route deletes the hold's cohort on that row, and abort's done entry ends the journal.
When the row was lost before the journal was written, there is nothing for Admit to read: run
`hold abort`, whose cohort delete the route admits on the released row of a hold with no done
record, and which writes no entry. The next hold starts with `hold set` and a new hold id. The route
stores `released` only after a verified `released` entry; after a `prepare` entry only with that
entry's hold id, since a `prepare` row refuses no client and a `released` row under another id, or
none, would leave the prepared hold's cohort and journal where no command reaches them (409
`hold_mismatch`, whose `hold_id` field names the prepared hold, `RouteError.HoldID` in the
operator's client: name it and restore again); or after a `held` one whose hold's signed journal
shows `hold release` or `hold abort` done. After any other `held` entry it refuses
`bad_transition`, so no restore frees every client while a command of a hold may run. Whatever the
latest entry, it first reads every hold's journal, an ended hold's included, against the broker's
record floor, its signature and the log: an older version than one the broker wrote or served,
one that does not verify, or one bound to rows this log does not hold is unknown (409
`below_floor`). A journal is bound to the log by its entries: each names the hold row it was
written under, its gen and signing time (`Operation.Row`: the row `Admit` read for an intent, the
row read when a done or stop entry is written), and a journal one of whose entries names a row
the verified log does not hold, or names none, is refused: another history's journal put back
without the log entries it names, or one whose hold's log entries were cut or deleted. An entry
whose row's log entry is there but does not verify is refused naming that entry's signature error,
and the key id when its key has left `BROKER_NATS_HOLD_SIGNING_KEYS`. A journal whose entries all
name rows the log holds binds, another history's included when the writer puts back its log
entries too (the cases that still store, below). It then refuses a `released` row, naming a hold
or none, while a hold's signed journal shows `hold set` done and no end, or shows `hold set` not
done while the verified log holds that hold's `held` entry: that hold is held by its own record. A
done `hold release` or `hold abort` shows a hold ended. A verified `released` entry naming a hold,
at any gen, shows it ended only while its journal shows the end that history admitted: `hold
release`'s or `hold abort`'s intent as that command's latest entry, cut before its done entry, and
no other command's intent pending. Nothing else shows a hold ended. After a point-in-time restore,
or saved rows put back into a log cut back, the log holds entries of two histories: gens and
signing times say nothing across holds, so a later hold's `prepare` says nothing of a hold, and the
live hold's own `released` entry from the other history says nothing of whether this history ended
it, so it ends a hold idle between commands, stopped, or running one no more than it ends one whose
journal admitted no end. Each refusal names the hold, and for a signature whose key has left
`BROKER_NATS_HOLD_SIGNING_KEYS` that key's id (`RouteError.Message` in the operator's client); it
advises restoring the row `held` with the hold's id only when the route admits that restore, after
a log whose latest entry is that hold's own `prepare` or `held` entry, and otherwise names the
log's latest entry by its phase, gen and hold id. The log and the floors are per database and per
process: a database writer who empties the log, or cuts it back to an earlier entry, lets
`Bootstrap` or a restore at the gen it names write a row again on a replica that has served no row
since it started, sent by a client that has seen no row; the journals stop a `released` row then
only while a hold's journal shows it held.

Three cases still store a `released` row while a hold is live, each a database writer's. First,
the live hold's own `released` entry from another history put back with `hold release`'s or `hold
abort`'s intent written and the row not yet moved: the end was begun, but in `hub-restore` its
check may not have run, `hold release`'s disk check or the check in which `hold abort` compares
each disk with the done prove's record, and may write a stop, before it moves the row. Refusing it
would refuse a genuine end cut after its intent. Second, the live hold's `held` entry deleted while
`hold set` runs, which makes the log look like an abort from `prepare`. Third, another history's
journal of the live hold put back together with the log entries it names, from a fork taken while
the row was `held`: every entry that history wrote while the row sat at `held` names the `held`
row both histories share, and each entry it wrote under a row it moved to, its release's done
entry, names that history's own `released` row, which the writer puts back too, so the journal
binds, with no restart; nothing in the database tells that state from that history's own lost
row. A history cut after its row's move and before its release's done entry wrote no entry under
a row it moved to: every entry of its journal names the shared `held` row, so the journal binds
even put back alone, and the restore is then refused 400 `bad_transition`, since the journal
shows `hold set` done and no end. Put back with that history's `released` entry, it stores, not
because of the binding but because that entry ends the hold by the rule for a `released` entry
above: its journal shows `hold release`'s intent as that command's latest entry, cut before its
done entry. Any copy of the hold tables taken while a hold was live is the third case's input, so
a saved copy of them from mid-hold is as sensitive as a writer's access. A floor both
replicas share, kept outside the database, is the remedy for this case (the floors above).

The residual: a database writer can leave the operator no restore on any route, and that lasts
after the writer stops. Each of these does it: one unsigned insert of a done record under a hold
id no hold uses; an older version of any hold's journal put back, an ended hold's included,
whether on a replica that saw the newer one or, for a version from while the hold was held, on
any replica; another history's journal of a hold put in this one's place without the log entries
it names; a live hold's done record deleted; an ended hold's `released` entry deleted; the log cut
back under any hold's entries while that hold's journal stays; or an entry from another history
put back above a live hold. Every `released` restore is then refused, and a `held` one too unless
the log's latest entry is that hold's own and its done record is there; with
`BROKER_NATS_HOLD_READ=true` every client but the operator is refused meanwhile. No route can tell
such a record from a live hold's journal a writer broke, and skipping it would free every client
mid-hold. The refusal names the rows: 409 `below_floor` naming the hold whose done record does not
verify, is older than one the broker saw, or holds an entry whose hold row the log does not hold
(naming the entry and that row's gen) or whose log entry does not verify (naming the entry, the
signature error, and the key id when its key has left the list, with step 4 of the rotation below
as the repair); 400 `bad_transition` naming the hold whose journal shows it held while the log's
latest entry, named by its phase, gen and hold id, is not that hold's, and when the log names that
hold released, the released entry's gen with the two causes the route cannot tell apart: that
entry put back from another history, or an older version of this hold's journal put back; or 400
`bad_transition` naming the hold of a latest `held` entry that has no done record. The hand repair,
by a database admin, starts by reading the named hold's rows (`select * from nats_hold_records
where hold_id = '<hold>'` and `select * from nats_hold_log where hold_id = '<hold>' order by gen`),
then by cause:

- A done record no hold of the operator's wrote: delete it by name (`delete from nats_hold_records
  where hold_id = '<hold>' and kind = 'done'`), then send the restore again.
- A journal put back, another history's or an older version, or a done record or log entries
  deleted: restore them from a backup, then send the restore again. A journal whose entry names a
  row the log lost to a cut-back, of a hold whose journal shows it ended, may instead be deleted by
  name; then restart each broker replica that served the row before the cut, since a replica that
  did not start again keeps refusing the cut log under the row it served (409 `below_floor`), and
  send the restore again.
- An entry from another history put back above a live hold, which the refusal names as the log's
  latest entry or as the `released` entry naming the hold: first compare the named hold's journal
  with a backup. When the backup holds a later version of it, one that shows `hold release` or
  `hold abort` admitted or done, the journal was put back older and that `released` entry is the
  hold's genuine end: restore the journal (the case above) and keep the entry, since deleting it
  would hold an ended hold again. Otherwise delete the entry by gen
  (`delete from nats_hold_log where gen = <gen>;`); restart each broker replica that answered a
  restore since it was put back, since judging that restore took the entry into the replica's
  floor of the row, which then refuses the log below it until the replica starts again; then
  restore the row `held` with the live hold's id.

**Rotating the hold signing key.** `BROKER_NATS_HOLD_SIGNING_KEYS` is the one list every hold row,
record, log entry, record delete and cutover row verifies against, and so is every records-only
copy (`internal/bus/kvrecords`), which is signed with the same key. Every signature names its key:
it is `<key id>.<signature>`, the key id the unpadded base64url of the first 8 bytes of the public
key's SHA-256 (`signedrecord.KeyID`), which holds no key material. A record whose key has left the
list reads as unknown, and a done record that does then refuses every `released` restore, naming
the hold and the key id; so does a journal the new key wrote last whose entries name log entries
the old key signed, naming the entry and the old key id. The log and the journals are kept: no
route deletes a log entry or a done record, so after any hold the old key signed, its rows stay
until step 4, the hand repair, deletes them, and until then the old key stays in the list,
verify-only. Verify-only is the operator's practice, not a rule the broker enforces: the broker
takes any write a listed key signs. So a rotation goes in this order:

1. Add the new public key to `BROKER_NATS_HOLD_SIGNING_KEYS` beside the old one, and roll it out to
   the broker and to every command that verifies the hold's rows.
2. Sign with the new key alone, and destroy the old private key: the operator's commands hold only
   the newest private key. Then, in a routine rotation, run one hold under the new key, which
   re-signs the hold row, and within it re-sign each family's cutover row with `PutCutover` at the
   state it holds, so the first read in step 3 lists neither and step 4 deletes neither.
3. Read which stored rows the old key signed, by its id (`<old>` below). A signature written before
   signatures named their key has no dot, so `split_part` gives the whole signature and the read
   lists it too:

   ```sql
   select 'nats_hold' as tbl, gen::text as row from nats_hold where split_part(sig, '.', 1) in ('<old>', sig)
   union all select 'nats_hold_log', gen::text from nats_hold_log where split_part(sig, '.', 1) in ('<old>', sig)
   union all select 'nats_hold_records', hold_id || ' ' || kind || ' ' || key from nats_hold_records where split_part(sig, '.', 1) in ('<old>', sig)
   union all select 'nats_hold_record_deletes', hold_id || ' ' || kind || ' ' || key from nats_hold_record_deletes where split_part(sig, '.', 1) in ('<old>', sig)
   union all select 'nats_cutover', family from nats_cutover where split_part(sig, '.', 1) in ('<old>', sig);
   ```

   Then read which records-only copies it signed, with `<copies>` the directory the copies are
   kept under: each copy is a directory whose `manifest.sig` opens with its key's id and a dot, or
   holds no dot when it was written before signatures named their key. The read first counts the
   copies, and when the directory holds none it says so on stderr, naming the directory. Its exit
   status is 0 when it lists a copy the old key signed, 1 when the directory holds copies and none
   is the old key's (the clean answer), and 2 when the directory holds no copy at all, so a wrong
   directory never reads as clean, to a person or to a script that reads stdout or the exit status.
   It runs in a subshell, so pasted into an interactive shell its exit does not close that shell:

   ```sh
   ( count=$(find <copies> -name manifest.sig | wc -l)
   if [ "$count" -eq 0 ]; then echo "no manifest.sig under <copies>: not the records-only copies' directory" >&2; exit 2; fi
   grep -rlE --include=manifest.sig '^(<old>\.|[^.]+$)' <copies> )
   ```

4. The hand repair, which removes the old key. With no hold live, a database admin deletes by name
   every row the first read lists, the hold row and the cutover rows included, and for each log
   entry it lists, first the journal of that entry's hold, since the journal names the entry (one
   the new key wrote last, of a hold that began under the old key, still names rows the old key
   signed, and the restore reads a journal naming rows its log does not hold as unknown):

   ```sql
   delete from nats_hold where gen = <gen>;
   delete from nats_hold_records where kind = 'done' and hold_id in (select hold_id from nats_hold_log where gen = <gen>);
   delete from nats_hold_log where gen = <gen>;
   delete from nats_hold_records where hold_id = '<hold>' and kind = '<kind>' and key = '<key>';
   delete from nats_hold_record_deletes where hold_id = '<hold>' and kind = '<kind>' and key = '<key>';
   delete from nats_cutover where family = '<family>';
   ```

   When the read listed the hold row, deleting it leaves the auth service's view unknown, so with
   `BROKER_NATS_HOLD_READ=true` every client but the operator is refused from that delete until the
   restore; the hold step 2 runs under the new key re-signs the row, and then the read lists no
   hold row to delete. The read lists a cutover row only when step 2's re-signing was skipped, or
   for a leaked key, whose cutover rows are deleted, not re-signed. A deleted family has no cutover
   row until a hold's conversion or rollback writes one again (`Cutovers()`, which reads every
   family's row, fails on one left signed by a key no longer listed), and the streams census, which
   runs only once every family it declares has a `done` cutover row (INFRA-4015's plan), exits
   naming that step until the family is converted again, so a `hub-restore` hold, which a census
   completes, cannot complete either. Each copy the second read lists stops reading once the old
   key leaves the list: take it again with the new key, and delete the old one. Then remove the old
   key from the list, restart each broker replica (a replica that served the old row refuses an
   emptied or cut-back log under it until it starts again), and restore the row, when the read
   listed the hold row: `Bootstrap` when the log is empty, otherwise the restore at the gen its
   `RestoreGenError` names.

A key removed because it leaked takes step 4 as soon as no hold is live, since what it signed can
no longer be trusted, and its cutover rows are deleted rather than re-signed, since it may have
signed one no conversion wrote. When a hold is live, do steps 1 and 2 first, end the live hold
with the new key (`hold release`, or `hold abort` once a command stopped), and only then run both
reads in step 3 with the leaked key's id and follow step 4 as written.

**Who can come to hold the operator's token.** `scripts/operator-token-minters.sh` is the
precondition for the `operator` entry, run again before go-live. It runs with the sign-ins of the
shell it runs in and requests no credential. It lists a guarded namespace's token Secrets asking the
API server for the Table form first, whose rows carry no Secret's data, only each Secret's name, type,
number of data keys and age beside its metadata, and keeps the names. Two cases still bring a token
into `kubectl`'s memory, though nothing prints or writes it: a token Secret made by `kubectl apply`
from a manifest that held its token carries the token in its
`kubectl.kubernetes.io/last-applied-configuration` annotation, which is metadata; and a server or
proxy that cannot make the Table answers with the Secrets whole, data included, which the check
reads as UNKNOWN, since `kubectl` then prints no `TYPE` and `DATA` columns. It lists each
principal that is not a person and can mint the token of a guarded ServiceAccount (the operator's,
the secrets broker's, and each
`--guarded` pair), run or enter a pod as one, create or change a custom resource in a guarded
namespace, write a binding or a webhook or admission policy, have the cluster sign it a client
certificate for any user, mint the operator's Google service account's token, make a guarded
namespace on another cluster of the project or of the workload pool's fleet, register a cluster to
that fleet or write the namespaces and RBAC its scopes put on the members, make or change a
Deployment Manager deployment on the project (Deployment Manager creates a deployment's resources as
the project's Google APIs service agent, which holds `roles/editor` there), set IAM policy over any
of these, or write the writer hold's tables beside the broker's routes, whether a role grants the
right outright or limits it to an object by name, and each principal that can become one of those:
through IAM impersonation, reported as the chain, by minting the token of a Google service
account an RBAC finding names, by impersonating a user who holds GKE's IAM permissions, or in
Kubernetes by running, entering or minting the token of a ServiceAccount that holds such a right. On
each cluster of the project, of the pool project and of the pool's fleet it reviews every
ServiceAccount outside the system namespaces, Kubernetes' own groups, each binding subject that is
not a person (a person is an email outside `gserviceaccount.com`), and anyone unauthenticated, and
reports every binding of `system:masters` but the bootstrap one. Any other Group is no finding while
GKE's Google Groups for RBAC is off, and reads UNKNOWN where it is on or on a fleet member that is no
GKE cluster, as an email-shaped User bound there does; a cluster with legacy ABAC or the identity
service for GKE on, a fleet scope and an empty fleet read UNKNOWN too. A deployment whose pool
project has no fleet passes `--fleet none`: an empty membership list then passes, and each
membership listed is a finding. A fleet member that is no GKE cluster reads UNKNOWN, since its own
cloud may grant beside its RBAC, unless `--rbac-only-member <membership>` says it does not. In the
IAM steps only GKE's, GKE Hub's and Compute Engine's service agents of the projects the check reads
(`--project`, the pool project and each fleet member's project) are allowed; another project's
agent is a finding naming its project number, and another Google service agent the deployment
needs is named with `--service-agent service-<number>@gcp-sa-<product>.iam.gserviceaccount.com`,
which takes no other address. On the broker's Google service account (`--broker-account`) the
broker's ServiceAccount (`--broker-workload`) is allowed by its Workload Identity member by name
or by its member by UID,
`principal://iam.googleapis.com/projects/<pool project number>/locations/global/workloadIdentityPools/<pool>.svc.id.goog/kubernetes.serviceaccount.uid/<uid>`,
either one the witness and either one acting as `--broker-account` a link of the design, the UID
being that ServiceAccount's `metadata.uid` on `--cluster`, which the run reads with its own
kubeconfig right after it lists the clusters; a member by UID of another UID, pool or number is a
finding, one that may be the broker's while the run cannot read the UID or the pool project's
number is UNKNOWN, and every other check judges a member by UID that holds a permission as it
judges any member. Where the minters of a Google service account the check follows include a
Workload Identity member of the pool, who can become the ServiceAccount it names is followed: a
member by name on every cluster read, and a member by UID only on the cluster whose listed
ServiceAccount holds that UID, while one whose UID no listed ServiceAccount holds, or whose pool
project number the run cannot read, is UNKNOWN, and nothing is followed from it. Admission power
outside the admission objects counts too: the backend of a webhook that can match a guarded
namespace, a policy engine's cluster-scoped resources, and an admission policy's parameter objects;
a webhook that calls a URL outside the cluster, or a Service of type ExternalName or with no
selector, reads UNKNOWN, and so does a cluster where Backup for GKE is installed. One admission
refusal is credited: the broker's pod fence, whose `broker-pod-connect` refuses exec, attach and
port forward to every `envoy-broker-*` pod and whose `broker-pod-update` refuses any change but
metadata to a broker pod, each bound `Deny` with `failurePolicy: Fail` in `dispatch` and with no
exception. When `dispatch/envoy-broker` is a guarded pair (`--broker-workload` or a `--guarded`),
and only when the renders and the operator's cluster each hold the five `broker-*` policies and
their bindings with the reviewed specs `scripts/operator-token-minters/broker-fence.json` holds
(each spec, or the sha256 of the two workload policies', less what the API server and GKE fill in);
at least one `envoy-broker-*` pod runs as `envoy-broker`; no pod of `dispatch` named otherwise runs
as `envoy-broker` or takes `--db-secret`, a token Secret there or a Secret a broker pod takes; and
no webhook, whatever its selectors and rules, calls a Service in `dispatch`, a grant of exec,
attach or port forward in `dispatch` prints a `CREDIT` line naming its use on the broker's pods
instead of a finding, and goes into `--report`'s `credited` with the policy and the declared and
live versions. Its use on the other pods of `dispatch` the fence does not refuse: Dispatch's own
database login there can write the writer hold's tables, the residual `broker-fence.json` states
and INFRA-4604 tracks, so each such grant also prints an `ALLOWANCE` line naming it and goes into
`--report`'s `residuals`, and so does each chain to its holder: who can become such a
ServiceAccount, or mint, sign as or act as such a Google service account (its minters' step), and
so on along the chain, Google and Kubernetes alike, read until a pass names no new account. A
chain that also reaches an account with a finding is a finding. Everything else stays a finding: a
pod patch or update in `dispatch` (`broker-pod-update` admits a change of any pod's metadata, and a
pod given the broker's label `app: envoy-broker` takes the broker's Services' traffic), an ephemeral container
there, `create pods` there, every workload write, the token, impersonation, Secrets, every Google
IAM right, the hold writers, and whoever can write or delete the fence. A fence missing or held
otherwise prints `NO CREDIT` naming why and credits nothing; one whose policies, pods or webhooks
cannot be read, or are answered as no list, is UNKNOWN. It reads code first (`--rbac-render`,
`--iam-preview`), then the live grants, and exits 0 with nothing found, 1 naming each principal
and right, or 2 naming each step it could not read, a run that stopped mid-way included. It asks
a cluster's SubjectAccessReviews in up to `REVIEW_WORKERS` kubectl calls at once (10 unless set),
never more than the seats that cluster's API server gives the priority level global-default, which
it reads from the server's `/metrics`, and in one call when it cannot read them. `--report <file>`
writes the same as JSON, with each credit under `credited`, each `ALLOWANCE` line under
`residuals`, and each allowance flag the run was given (`--service-agent`, `--rbac-only-member`,
`--fleet none`, `--credentials-arg`) under `allowances`,
and is deleted when a run starts, so a report is that run's or none. Each flag that names a thing
(a project, a cluster, a namespace, an account, a secret) is checked for that thing's form before
any step runs, and a value of another form is a usage error naming the flag, never the value, as is
a value shaped as a credential its issuer marks, which some forms admit: a GitHub token (`ghp_`,
`gho_`, `ghu_`, `ghs_`, `ghr_` or `github_pat_`), a Google OAuth access token (`ya29.`), a Slack
token (`xoxb-` and the like), or an OpenAI, Dispatch, Datadog, GitLab or npm token (`sk-`, `dsp_`,
`ddsat_`, `ddpat_`, `ddapp_`, `glpat-`, `npm_`), each with 20 or more characters after its prefix; a
Google API key, `AIza` and 35 or more; or an AWS access key ID, `AKIA` or `ASIA` and exactly 16. A
value of the flag's form that is not so shaped is used, and may be printed, as given: a short
`ghp_abc` is. A file flag's file is named by the flag and its place (`--rbac-render entry 2`), never
its path.
`scripts/operator-token-minters.test.sh` runs every plant and control against a fake `kubectl`,
`gcloud`, `curl` and `agent-secrets`. It runs whole, or one part (one of its row files) given the
part's name, and `--parts` lists the parts; CI runs each part as a pool entry of its own. It needs
bash 5.1 or later (it waits with `wait -n -p`), and its rows (cy) and (cz) pin review's calls to
one CPU with `taskset` and Linux's `/proc/self/status`, so without either those two rows fail.

A plugin release builds the sets from Envoy's names at its own commit, so a listener built from a
later commit that publishes or subscribes to a subject those names lacked needs a hub rendered by
a later release.

The listener's set covers a stream it creates, or one a listener of the same names created. A
stream an older listener created with the role lanes on it is migrated by the listener's start-up
(`packages/envoy/internal/bus/stream.go`, `migrateRoleLanesOffStream`), which lists the stream's
consumers, reads and updates every one, and purges the role lanes. The set grants none of those
calls, so on such a stream, as on a hub given a backup of one, the server refuses the migration.
Dispatch's start-up attempts the same migration (`bus.ConnectOwningStream`, which `envoy-dispatch`
calls too), and its grant adds none of those calls, so the server refuses it the same way.

## Changing the module

`AGENTS.md` in this directory gives the rules every change and every component follows. Run each
go command from `packages/envoy/infra`, whose own `go.work` binds this module and `packages/envoy`;
`./...` from `packages/envoy` does not reach this module.

```bash
gofmt -l .
go vet -tags pulumilive,natslive ./...
go test ./...                                   # unit tests
go test -count=1 -run '<name>' ./gcp/           # one test
go test -count=1 -timeout 30m -tags natslive ./core/ ./seed/ ./gcp/
go test -count=1 -tags pulumilive -v -timeout 15m ./host/
```

The unit tests need no Pulumi CLI and no Docker. The `gcp` ones run the rendered shell scripts
under `/bin/sh` (`ENVOY_TEST_SHELL=bash` runs them under bash) and need `curl`, `jq`, `openssl`,
`blkid`, `mkfs.ext4` and GNU `cmp` on the machine; without one they fail, they do not skip.

The `natslive` tests run a real nats-server: those of `core` and `seed` from the published NATS
images, on Docker, and those of `gcp` from helm and the NATS tools they `go install` first, which
takes minutes on a cold cache.

The `pulumilive` tests need the `pulumi` CLI, `ENVOY_SMOKE_HELD_PORT_IMAGE` and
`ENVOY_INFRA_DOCKER_PLUGIN`; without them a test fails and prints the commands that build both.
Keep `-count=1`: the test cache cannot see a rebuilt image behind a fixed tag.

CI runs the unit and `natslive` tests in `.github/workflows/ci-job-envoy-infra-go.yaml` at the
repository root, and the `pulumilive` tests in the `envoy-smoke` job (`ci-job-envoy-smoke.yaml`).

A plugin release is cut by a commit that changes a file in a package directory that
`go list -deps ./cmd/...` reaches, Envoy's own packages included, or another input of the build
that the "Determine next version" step of `.github/workflows/release-envoy-infra.yaml` lists. A
commit to this README or to `docs/` cuts none.
