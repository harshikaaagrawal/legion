// packages/envoy/internal/cipher/config/config.go
// Package config reads the broker's BROKER_* environment. A missing required variable, an
// unreadable or empty startup credential file, a value out of range or of the wrong form, or a
// removed variable refuses to start naming the variable.
//
// Each Config field's doc comment opens with the variables it reads and a colon; the broker's
// generated configuration reference (cmd/cipher-refgen) is built from those comments
// and refuses a variable Load reads that no field documents.
package config

import (
	"cmp"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/fileerr"
	"github.com/sjawhar/envoy/internal/cipher/api"
	"github.com/sjawhar/envoy/internal/cipher/approval"
	"github.com/sjawhar/envoy/internal/cipher/exchange"
	"github.com/sjawhar/envoy/internal/cipher/identity"
	"github.com/sjawhar/envoy/internal/cipher/identity/boot"
	"github.com/sjawhar/envoy/internal/cipher/leasetime"
	"github.com/sjawhar/envoy/internal/cipher/netaddr"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipher/policy"
	"github.com/sjawhar/envoy/internal/cipher/proxyrules"
	"github.com/sjawhar/envoy/internal/cipher/record"
	"github.com/sjawhar/envoy/internal/cipher/rulehost"
	"github.com/sjawhar/envoy/internal/cipher/secrets"
	"github.com/sjawhar/envoy/internal/cipher/secretstore"
	"github.com/sjawhar/envoy/internal/cipher/secretstore/backends"
	"github.com/sjawhar/envoy/internal/fold"
	"github.com/sjawhar/envoy/internal/oidc"
	"github.com/sjawhar/envoy/internal/redact"
)

type Config struct {
	// BROKER_LISTEN_ADDR: the host:port the broker listens on.
	ListenAddr string
	// BROKER_METRICS_LISTEN_ADDR: the address the broker's metrics port binds, default
	// 127.0.0.1:13382, which answers GET /metrics in the Prometheus text format and the NATS auth
	// service's liveness at GET /livez (natscallout.Livez), and nothing else.
	// It is a port of its own rather than a route of the API's, so that who may scrape a pod is
	// the deployment's to decide apart from who may call the broker: the API's address is the one
	// the load balancer sends every caller to. It is a third port of the same process, bound and
	// drained with the API's, and a pod that cannot bind it refuses to start.
	MetricsListenAddr string
	// BROKER_DATABASE_URL: the Postgres connection URL, the one variable that says which database
	// the broker uses and how it signs in. Required. The broker applies its own migrations at
	// startup. A URL that names a user and no password (neither in the URL nor from PGPASSWORD or a
	// passfile) and whose host is an Amazon RDS endpoint (one ending in .rds.amazonaws.com) signs in
	// by RDS IAM authentication: each new connection signs in with an auth token the broker mints
	// for that user and host from the AWS SDK's default credentials, in the region AWS_REGION,
	// AWS_DEFAULT_REGION or the shared AWS config names, which need rds-db:connect on the database
	// user. Such a URL must name that one host, with sslmode=verify-full and an sslrootcert file (the
	// broker image ships the RDS CA bundle at /etc/ssl/rds/global-bundle.pem), or the broker refuses
	// to start, since a token is a password to the database for 15 minutes; sslrootcert=system is
	// refused too, since the system trust store holds no RDS CA. Any other URL, one carrying its own
	// password or a passwordless one to a local Postgres that trusts its clients, connects as given.
	// Nothing is substituted into it: a URL naming the removed ${BROKER_DATABASE_PASSWORD}
	// placeholder is refused, as BROKER_DATABASE_PASSWORD itself is. A URL holding an "@" after its
	// user name and password is refused by the store, naming this variable alone (store.Open).
	DatabaseURL string
	// DatabaseIAM is whether the broker signs in to DatabaseURL with RDS IAM auth tokens: the URL
	// names a user and an RDS endpoint host, pgx finds no password for it, and it verifies that
	// host.
	DatabaseIAM bool
	// BROKER_PUBLIC_URL: the broker's own address as its callers reach it, an absolute http or
	// https URL with no path. Required. Every signed proof and request object names it, so a client's
	// AGENT_SECRETS_URL must be exactly this.
	PublicURL string
	// BROKER_MACHINE_LOGIN_URL: the absolute http(s) URL of the page where a person types a
	// machine login's code (Dispatch's /credentials/machine). Optional. The device grant's
	// verification_uri names it, so a machine shows its person where to go, and with no page to
	// show there is no device grant: the broker composes none of its handlers, POST
	// /v1/oauth/device_authorization is not mounted at all (404), and the authorization server
	// metadata leaves the device code out of grant_types_supported. Everything else the OAuth
	// provider serves — the token endpoint, the RFC 8693 exchange, introspection and revocation
	// — is served either way. Unset is the deployment where machines hold a cloud identity and
	// no person ever types a code.
	MachineLoginURL string
	// BROKER_DISPATCH_SIGNIN: on, or unset or blank for off; any other value refuses the start.
	// On, a device login may name the OAuth scope dispatch: a Dispatch sign-in, which its person
	// approves with the Dispatch scopes they tick and which enrolls no session and reads no
	// secret, and the metadata's scopes_supported names dispatch. Off, every step of a Dispatch
	// sign-in is refused DISPATCH_SIGNIN_OFF: its device authorization, its approval, its device
	// code grant, its refresh and its trade, so turning it off stops every sign-in until it is
	// turned on again; a denial is still decided, and a machine login and every other route are
	// unchanged. Needs BROKER_MACHINE_LOGIN_URL, since a Dispatch sign-in is a device login. Turn
	// it on only once every broker replica runs a build that reads this setting: an older replica
	// would decide and trade a Dispatch sign-in as a machine login. Its rollback is four steps:
	// unset it on every replica and let that roll finish; let the sign-ins still pending expire
	// (their PendingTTL); run `envoy-broker revoke-dispatch-signins`, with which the broker itself
	// revokes every credential whose dispatch_scopes is not null (enroll.Service.RevokeDispatchSignIns,
	// ending its tokens), reading no setting but BROKER_DATABASE_URL (LoadDatabase); then roll back.
	DispatchSignIn bool
	// BROKER_EDGE_LISTEN_ADDR: the host:port the broker's edge binds, a fourth port of the same
	// process, bound and drained with the API's. Its port is a decimal number, and it is refused
	// when that number is the port of BROKER_LISTEN_ADDR, BROKER_METRICS_LISTEN_ADDR or
	// BROKER_AIRLOCK_LISTEN_ADDR, each read as the bind reads it, so 013382 is 13382. The edge is
	// what a caller outside the deployment's private network reaches through a public load
	// balancer, and it serves three routes and no other: POST /v1/oauth/device_authorization,
	// POST /v1/oauth/token and GET /healthz; any other method on the two login paths is 405. On
	// the two login routes a caller's address is the second-to-last X-Forwarded-For entry, the
	// one the load balancer appends for the client it accepted (a login request with fewer than
	// two is 400 REQUEST_INVALID); the edge's buckets are its own, so a flood there spends
	// nothing a caller of BROKER_LISTEN_ADDR is held to; a machine login naming an address on
	// BROKER_SIGNIN_DOMAIN or a BROKER_SIGNIN_WORKSPACE_DOMAINS domain is 400
	// EDGE_WORKSPACE_LOGIN before any of them is spent; and the token route takes the device
	// code, the refresh token and the trade of the broker's own access token, and answers every
	// other grant 400 unsupported_grant_type. Set together with BROKER_EDGE_URL and
	// BROKER_EDGE_MACHINE_LOGIN_URL, or none of the three: unset, the broker has no edge and binds
	// nothing for one. Needs BROKER_MACHINE_LOGIN_URL, since the device grant is what the edge
	// serves, and BROKER_SIGNIN_DOMAIN, the Workspace it refuses.
	EdgeListenAddr string
	// BROKER_EDGE_URL: the broker's own address as a caller of its edge reaches it, an absolute
	// http or https URL with no path, whose origin is not BROKER_PUBLIC_URL's: the two are
	// compared as a DPoP proof's htu is, the scheme and the host without regard to case and the
	// scheme's default port the same as none, so https://secrets.example:443 is refused beside
	// https://secrets.example. A machine login's request object made at the edge names it as its
	// audience and every DPoP proof sent there names it and the route's path, as one made on
	// BROKER_PUBLIC_URL names that, so neither is spendable at the other. Set with
	// BROKER_EDGE_LISTEN_ADDR. cmd/cipherd refuses an http one unless the store is a development
	// store (BROKER_SECRETS_STORE=memory).
	EdgeURL string
	// BROKER_EDGE_MACHINE_LOGIN_URL: the absolute http(s) URL of the page a person decides a
	// machine login made at the edge on, which that login's verification_uri names in place of
	// BROKER_MACHINE_LOGIN_URL. Set with BROKER_EDGE_LISTEN_ADDR. cmd/cipherd refuses an http one
	// unless the store is a development store, as it does BROKER_EDGE_URL.
	EdgeMachineLoginURL string
	// BROKER_API_ACCOUNTS: the accounts that call the broker's named-caller routes — the approval
	// routes Dispatch's server calls on a person's behalf, the introspection route a resource server
	// reads one of the broker's access tokens back through, and the grant-log route a quarterly access
	// review reads the broker's audit trail through — whitespace-separated <caller>=<account> entries.
	// An account is a Kubernetes service account, written as the subject a projected token carries
	// (dispatch=system:serviceaccount:example-ns:example-dispatch), or a Google service account,
	// written as google: and the account's address
	// (listener=google:example-listener@example-project.iam.gserviceaccount.com). The two kinds are
	// told apart by the entry's own text and never by guessing at its shape: a Kubernetes subject
	// names its kind already, and the google: tag names the other, so a mistyped address is refused as
	// the kind it was written as rather than read as the other. A Kubernetes caller presents its own
	// projected token, of an audience BROKER_K8S_OIDC_AUDIENCE lists, verified against
	// BROKER_K8S_OIDC_ISSUER as every other ServiceAccount token the broker takes is, and is looked up
	// by the token's sub; so a Kubernetes entry needs that pair. A Google caller presents its
	// machine's own Google identity token, for BROKER_GOOGLE_OIDC_AUDIENCE — the audience every
	// machine of the deployment already holds one for — verified against BROKER_GOOGLE_OIDC_ISSUER,
	// and is looked up by the token's email; so a Google entry needs BROKER_GOOGLE_OIDC_AUDIENCE.
	// Either token is refused if it lives longer than an hour from its issue, as a service's login
	// token is. A project's default Google accounts and Google-managed service agents are refused here
	// as they are in BROKER_VM_SERVICES, since a token from one proves nothing about which machine is
	// asking. The caller's name decides what the account may do, and the broker knows three: dispatch
	// reaches every one of those routes, the ten Dispatch's server relays a person's decisions and
	// reads through as well as introspection; listener reaches introspection alone, since the Envoy
	// listener reads a token back and relays no decision; and access-review reaches GET /v1/grant-log
	// alone, which answers every audit row of a closed period, so whoever runs the quarterly review
	// reads the whole trail and can decide nothing, release no secret value and write no row.
	// Dispatch's server is deliberately not given that last one: it already holds approval authority
	// over every person's secrets, and the review is a reader, so the two stay separate names and
	// separate accounts. A name the broker does not know refuses the boot naming it and the names it
	// knows, so a typo never quietly produces a caller that reaches nothing, and a new caller is a
	// deliberate edit to the broker's own table (api.AccountFor). A listed caller reaching a route its
	// name does not carry is 403 ACCOUNT_LACKS_POWER, which is a different fact from an account that
	// is not listed at all (403 ACCOUNT_NOT_LISTED). A namespace's default account is refused, as is
	// an account given twice, since each account names one caller. APIAccounts is keyed by
	// ServiceAccount subject and GoogleAPIAccounts by Google account address, each answering its
	// caller and that caller's powers. Unset, no caller reaches those routes.
	APIAccounts map[identity.Account]api.Account
	// BROKER_SIGNIN_ISSUER, BROKER_SIGNIN_CLIENT_ID, BROKER_SIGNIN_CLIENT_SECRET_FILE,
	// BROKER_SIGNIN_DOMAIN, BROKER_SIGNIN_SESSION_SECONDS: the broker's own OpenID Connect client,
	// through which a person signs in to the broker's approval page to approve a secret request:
	// the provider's issuer (an absolute https URL, or http only to a loopback host, for a run on
	// one machine), the client's id, a file holding the client's secret (read at startup and
	// trimmed; no variable carries the secret itself, so BROKER_SIGNIN_CLIENT_SECRET is refused),
	// the Google Workspace domain a person's ID token must name in its hd claim (this domain is
	// the gate, whatever audience the one consent screen both Google clients share is set to), and
	// how many seconds a sign-in lasts (an absolute expiry nothing extends, at most 86400, 24
	// hours, the default). The first four are required unless BROKER_SIGNIN is off: a broker that
	// signs people in and is missing any of them refuses to start, naming the ones missing, since
	// nobody could approve a secret request on a page nobody can sign in to. With BROKER_SIGNIN
	// off every one of the five is refused, and SignIn is empty.
	SignIn approval.SignIn
	// BROKER_SIGNIN: unset, or exactly off, which turns the broker's person sign-in off. Unset,
	// the broker signs people in to its approval page through BROKER_SIGNIN_ISSUER,
	// BROKER_SIGNIN_CLIENT_ID, BROKER_SIGNIN_CLIENT_SECRET_FILE and BROKER_SIGNIN_DOMAIN, as it
	// always has. off is a broker that signs nobody in, for a deployment whose way of signing
	// people in is not settled yet: it needs none of those settings and serves no
	// approval page (every route under /approve and /signin/ is a 404), and a request naming a
	// secret whose answer would be a person's approval — a human-tier secret, another person's
	// agent-tier secret, one the session's operator withheld from it — is denied at once, its
	// detail naming this setting, rather than left pending for a person who cannot come. Of the
	// requests a broker with sign-in on left or leaves pending, the next sweep expires the
	// overdue ones first, then denies the rest whose signed record verifies for this broker. What
	// the policy grants at once (a person's own or a shared agent-tier secret for their sessions,
	// a service's own secret for its pods) is granted as with sign-in on, and a machine login,
	// which a person decides on Dispatch's page, is unchanged. off refuses to start beside any
	// BROKER_SIGNIN_* setting, naming the ones set, and beside the model judge, which decides
	// only a request that waits for a person; any other value refuses naming it.
	SignInOff bool
	// BROKER_GITHUB_APP_FIELD: off turns off the answer to the github_app field that an
	// agent-secrets of a release before --target sends with --github-owner, --github-repo,
	// --github-read-only and --github-token (requests.Machine.GitHubAppFieldOff): the field is
	// then refused 400 GITHUB_APP_FIELD_REMOVED, as it was before this setting. Unset (or empty),
	// the broker answers it: for the stored github-app secret the old body names, it serves the
	// profile of that secret the profiles file grants the caller at once, narrowed to the body's
	// account and repositories, minted in the released installations form and handed over outside
	// the airlock, as legion-envoy-v33.7.0 did. Set it to off once no released client sends the
	// field (the broker logs each answer, requests.GitHubAppFieldAnsweredMessage). Any other value
	// refuses the start, naming the setting and the value.
	GitHubAppFieldOff bool
	// BROKER_GITHUB_APP_FIELD_REQUESTERS: the services and people the broker answers the
	// github_app field for, separated by commas or spaces, each a registered service's name or a
	// person's lowercase email. Unset, the broker answers no service at all, so a deployment's
	// own value is what turns the answer on for its pods. A person asking for their own App, which
	// the secret's owner tag names, is answered beside this list. Every other requester is refused
	// 400 GITHUB_APP_FIELD_REMOVED, whatever the profiles file would grant it: a profile with no
	// requesters list is granted to every agent-tier caller, and the old body hands over a real
	// token outside the airlock, which such a caller's own --target request never gets.
	GitHubAppFieldRequesters string
	// BROKER_GITHUB_APP_FIELD_SECRETS: the stored github-app secrets whose release the github_app
	// field hands over outside the airlock, separated by commas or spaces, each an agent-secret
	// name, uppercase or dotted, such as EXAMPLE_APP. Unset, the broker names none, so it answers
	// the field for no secret: a deployment names the Apps the broker of its earlier release
	// handed over raw. The field's answer removes the profile's proxy block, so this setting, and
	// not the requester list, is what says which App may leave the airlock at all.
	GitHubAppFieldSecrets string
	// BROKER_UPPERCASE_NAMES: on (the default) or off; any other value refuses the start, a padded
	// or capitalized one included. On, the broker serves the uppercase names, such as
	// TYPESAFE_API_KEY, beside the dotted ones, such as typesafe.acme, as a deployment does while
	// its names move. Off, each policy load refuses, name-malformed, each stored secret of an
	// uppercase name and each profile of the profiles file of one, so the broker serves dotted
	// names alone; each one left counts in broker_unservable_secrets, so turn it off once the
	// store and the file hold no uppercase name. The settings that name a secret
	// (BROKER_AZURE_LOGIN_SECRET, BROKER_SERVICE_ACCOUNT_SECRETS, BROKER_GITHUB_APP_FIELD_SECRETS)
	// take a name of either form whatever this says: one that names a refused secret names a
	// secret the broker serves to nobody.
	UppercaseNamesOff bool
	// BROKER_SIGNIN_WORKSPACE_DOMAINS: the other domains the Google Workspace owns beside
	// BROKER_SIGNIN_DOMAIN, separated by commas, each a lowercase domain name; an
	// internationalized one is written in Unicode or as its A-labels, and is held as its A-labels.
	// The broker's edge (BROKER_EDGE_LISTEN_ADDR) refuses a machine login naming an address on any
	// of them or on a subdomain of one, as it refuses one on BROKER_SIGNIN_DOMAIN, and serves no
	// token of a machine login whose person is on one, so nobody on the internet can name or use a
	// person of the Workspace there; nothing else reads it. Unset, the Workspace is
	// BROKER_SIGNIN_DOMAIN alone. An empty entry, or one that is no lowercase domain name, refuses
	// the start naming its position, and BROKER_SIGNIN=off refuses it, since that broker names no
	// Workspace.
	SignInWorkspaceDomains []string
	// BROKER_SECRETS_STORE: which secret store the agent secrets live in, by its name in the store
	// registry (internal/cipher/secretstore/backends): aws-secrets-manager (the default when unset,
	// AWS Secrets Manager with the agent-secrets key in AWS KMS), gcp-secret-manager (Google Cloud
	// Secret Manager with the agent-secrets key in Cloud KMS, read under Application Default
	// Credentials: on GKE, Workload Identity for the broker's ServiceAccount, with no key file), or
	// memory (the development store, for local runs and tests alone: the JSON file
	// BROKER_MEMORY_SECRETS_FILE names). It decides BROKER_SECRETS_PREFIX's form and which of the
	// stores' own variables is required; a variable of another store is refused.
	Secrets secretstore.Config
	// BROKER_PROFILES_FILE: the path of the profiles file, profiles.json, whose kinds say which
	// hosts a credential of each kind may reach and in which headers, and which names each
	// profile a caller asks for: its source secret and its scope. The broker reads it once at
	// start, so a change to it rolls the pods; it refuses to start on a file it cannot read,
	// cannot parse, or whose kinds or profiles it refuses, naming the file, the kind or profile
	// and the field. A secret whose proxy tag names a kind of the file is never released as a
	// value: a session is given a placeholder, and the broker swaps the real value into the
	// headers the kind names. Empty (the default) is a deployment with no kinds, no profiles and
	// no proxy, where every granted secret is released as its value.
	ProfilesFile string
	// BROKER_AIRLOCK_LISTEN_ADDR: the address the airlock's proxy port binds, default
	// 127.0.0.1:13381. It is a second port of the same process, so it is bound and drained with
	// the API's. Bound only when BROKER_PROFILES_FILE declares a kind or holds a dpop block; a
	// deployment with neither, or with no profiles file, binds no proxy port.
	AirlockListenAddr string
	// BROKER_AIRLOCK_PROXY_URL: the URL a command reaches the airlock's proxy port at, which
	// every release of a name behind the airlock carries, so the command points its HTTPS_PROXY
	// at it. Required when BROKER_PROFILES_FILE declares a kind or holds a dpop block. With
	// BROKER_PROFILES_FILE set, a value given is refused at start unless it is an absolute http or
	// https URL with a host: a value with no scheme or no host would boot and then fail every
	// airlock run one command at a time. It is a setting of its own rather than BROKER_PUBLIC_URL
	// with another port, because the Service port a pod dials need not be the container port the
	// broker binds.
	AirlockProxyURL string
	// BROKER_AIRLOCK_CA_CERT_FILE: the PEM certificates of the proxy's certificate authority for
	// a deployment without Certificate Authority Service: an intermediate and then each authority
	// up to and including its root, or a self-signed root alone. Required when
	// BROKER_PROFILES_FILE declares a kind or holds a dpop block and BROKER_PROXY_CA_POOL is unset,
	// and then read once at start as half of that authority, with BROKER_AIRLOCK_CA_KEY_FILE; a
	// pair the authority refuses refuses the start, as does a chain that does not reach its root or
	// that would sign no trusted leaf for a bound host. With BROKER_PROXY_CA_POOL set it is not
	// read. A deployment with no kind and no dpop block reads neither file. What a release carries
	// is the root of the chain rather than this file's bytes, so a file that holds more than the
	// certificates hands a command nothing more. Both broker pods mount the same file from one
	// Kubernetes Secret, so a command's trust does not depend on which pod released its values.
	AirlockCACertFile string
	// BROKER_AIRLOCK_CA_KEY_FILE: the PEM private key of the first certificate of
	// BROKER_AIRLOCK_CA_CERT_FILE, which the proxy port signs each host's certificate with.
	// Required with that file, and mounted from the same Kubernetes Secret, which no container but
	// the broker's mounts: it is the key that lets its holder be any host a command trusts.
	AirlockCAKeyFile string
	// BROKER_PROXY_CA_POOL: the pool of Certificate Authority Service each broker pod asks for
	// its own intermediate, projects/<project>/locations/<location>/caPools/<pool>. With it set,
	// each pod makes the intermediate's key in its own memory, asks the pool for a certificate of
	// 7 days at most for it with the pod's own Workload Identity credential, signs every bound
	// host's leaf with it, asks for the next with 2 days left whatever its life, but no sooner
	// than 5 minutes after it took that one, and answers GET /healthz 503 NO_INTERMEDIATE while
	// it holds none; BROKER_AIRLOCK_CA_CERT_FILE and BROKER_AIRLOCK_CA_KEY_FILE are then not
	// read. Unset, that mounted pair is the proxy's authority. A value of any other shape refuses
	// the start.
	ProxyCAPool string
	// BROKER_PROXY_RELEASE_ROOTS_FILE: a PEM file of root certificates every release carries in
	// addition to the root of the broker's own chain, so a command trusts a pod that signs under
	// any of them: a rollout hands out the authority the pods sign with today and the one they
	// sign with next at once. Read once at start; a file that cannot be read, holds no
	// certificate, or holds one that is no certificate authority refuses the start. Unset, a
	// release carries the root of the broker's own chain alone.
	ProxyReleaseRootsFile string
	// BROKER_PROXY_TEST_CA_URL: the base URL the pool's certificate requests go to in place of
	// https://privateca.googleapis.com: a stand-in of Certificate Authority Service (the ca stand
	// of cmd/dev-proxy-stands), which is sent no credential. Needs BROKER_PROXY_CA_POOL, an
	// absolute http or https URL. For the broker's local stack alone: refused with
	// KUBERNETES_SERVICE_HOST set, and on a production start, one whose store (BROKER_SECRETS_STORE)
	// is no development store.
	ProxyTestCAURL string
	// BROKER_PROXY_TEST_CLOCK_OFFSET_FILE: a file holding a Go duration ("0s", "120h1m") the
	// proxy's certificate authority adds to the system's clock, read again at every reading of
	// that clock, so a local check moves a running broker's leaves and its intermediate's
	// renewal days on by writing the file. A file that cannot be read or holds no duration at
	// start refuses the start. For the broker's local stack alone: refused with
	// KUBERNETES_SERVICE_HOST set, and on a production start.
	ProxyTestClockOffsetFile string
	// BROKER_PROXY_TEST_RENEWAL_MARGIN: how long before its intermediate's end a broker asks
	// for the next one, a Go duration of 0 or more, in place of 2 days; check k27's negative
	// control sets 0, where the pod asks only once its intermediate has ended. Needs
	// BROKER_PROXY_CA_POOL. For the broker's local stack alone: refused with
	// KUBERNETES_SERVICE_HOST set, and on a production start. Nil is unset.
	ProxyTestRenewalMargin *time.Duration
	// BROKER_AIRLOCK_IDLE_SECONDS: how long one proxy connection may go with no byte in either
	// direction before the proxy closes it, default 300, between 10 and 3600. A connection
	// carries a grant's placeholders, so an abandoned one is state the broker holds for a
	// command that is gone; a short bound costs a long-polling client its connection, which it
	// opens again.
	AirlockIdleSeconds int
	// BROKER_AIRLOCK_CLUSTER_RANGES: the broker cluster's own Service range, and each of its
	// pod and node ranges that RFC 1918 does not already make private, as a comma-separated list
	// of CIDR prefixes, IPv4 or IPv6, such as 34.118.224.0/20. The airlock proxy refuses to dial
	// an address inside any of them, as it refuses a private one: a GKE Service range is global
	// unicast, so without this a command under an airlock grant could tunnel to a ClusterIP of the
	// cluster the broker runs in. Each prefix is read as its network (34.118.230.7/20 is
	// 34.118.224.0/20); an empty element, a prefix that does not parse and an IPv4-mapped IPv6
	// prefix refuse the start, naming the element's position. With a BROKER_PROFILES_FILE that
	// declares a kind or holds a dpop block and KUBERNETES_SERVICE_HOST set to a non-empty
	// value, which Kubernetes sets in every container to the address of the cluster's kubernetes
	// Service, it is required, and the start is refused unless KUBERNETES_SERVICE_HOST is an IP
	// address inside one of the ranges, so a list that misses the cluster's Service range cannot
	// pass silently. Outside a cluster (KUBERNETES_SERVICE_HOST empty or unset), and with no proxy
	// block, it is optional.
	AirlockClusterRanges []netip.Prefix
	// BROKER_PROXY_PRIVATE_UPSTREAM: whitespace-separated <host>=<url> entries, such as
	// dispatch.example-tailnet.ts.net=http://dispatch.dispatch.svc.cluster.local:8766, one per bound
	// host: each host a proxy block of kind dpop binds, whose allowed requests the proxy sends to its
	// own url, an address inside the broker's own cluster, in place of the host's own address. It is
	// the one exception to the proxy's refusal of private addresses and of
	// BROKER_AIRLOCK_CLUSTER_RANGES: the proxy dials a url's host only when every address it
	// resolves to is in a range a destination may be in - private, 100.64.0.0/10 or inside
	// BROKER_AIRLOCK_CLUSTER_RANGES - and none is loopback, link-local, unspecified, multicast, the
	// IPv4 broadcast address, in 0.0.0.0/8, a cloud metadata server's IPv6 address, or an IPv6
	// address that carries an IPv4 address (NAT64, 6to4, Teredo, IPv4-compatible,
	// IPv4-translated, ISATAP, 64:ff9b:1::/48) (netaddr.DestinationRefusal), and a tunnel or a
	// plain-HTTP request to those addresses stays refused. The request keeps the host as its Host
	// header, and the DPoP proof of a dpop block still names https:// and the host. Unset, the
	// proxy sends every bound host's request to that host's own address. The start is refused,
	// naming the setting and the fault and quoting no part of a url a credential can sit in, for a
	// host named twice, for the setting without BROKER_PROFILES_FILE, for a host that is not one
	// lower-case host name, for a url that is not http or https, names no host or a port outside 1
	// to 65535, or carries a user, a path other than /, a query or a fragment, and for a url whose
	// host every dial refuses - an address netaddr.DestinationRefusal refuses on a broker of these
	// BROKER_AIRLOCK_CLUSTER_RANGES, localhost or a name under .localhost, with or without a
	// trailing dot - unless BROKER_AIRLOCK_TEST_DIAL_ALLOW names that host and port; and, where the
	// broker reads the profiles file (ProxyMintedRules), unless every destination's host is bound
	// by a dpop block, every dpop block binds one destination's host alone, with a non-empty allow
	// list, carried in Authorization alone, and no block of another kind binds it.
	ProxyPrivateUpstreams []PrivateUpstream
	// kubernetesServiceHost is KUBERNETES_SERVICE_HOST as Load read it, which Kubernetes sets in
	// every container to the address of the cluster's kubernetes Service. It is no setting of the
	// broker's, so the configuration reference leaves it out. RequireAirlock reads it once the boot
	// knows whether the profiles file declares a kind or holds a dpop block (requireClusterRanges).
	kubernetesServiceHost string
	// BROKER_AIRLOCK_TEST_GITHUB_API_BASE: the base URL a github-app secret is minted against,
	// in place of https://api.github.com, so a release of one mints at a stand-in GitHub
	// (internal/cipher/proxyrules/proxyrulestest, cmd/dev-proxy-stands). For the broker's local
	// stack alone: a production start, one whose store (BROKER_SECRETS_STORE) is no development
	// store, is refused naming it.
	AirlockTestGitHubAPIBase string
	// BROKER_AIRLOCK_TEST_GITHUB_API_HOST: the host for conditional GET caching and calls
	// that carry the App's JSON Web Token, in place of api.github.com. It is a lower-case
	// host name with no wildcard or port. For the broker's local stack alone: a production
	// start refuses this setting.
	AirlockTestGitHubAPIHost string
	// BROKER_AIRLOCK_TEST_GOOGLE_TOKEN_URL: the token endpoint a google-login secret is
	// refreshed at, in place of https://oauth2.googleapis.com/token, so a release of one mints
	// at a stand-in Google. For the broker's local stack alone: a production start, one whose
	// store (BROKER_SECRETS_STORE) is no development store, is refused naming it.
	AirlockTestGoogleTokenURL string
	// BROKER_AIRLOCK_TEST_ANTHROPIC_TOKEN_URL: the token exchange an anthropic-federation secret
	// is minted at, in place of https://api.anthropic.com/v1/oauth/token, so a release of one
	// mints at a stand-in Anthropic (cmd/dev-proxy-stands). For the broker's local stack alone: a
	// production start, one whose store (BROKER_SECRETS_STORE) is no development store, is
	// refused naming it.
	AirlockTestAnthropicTokenURL string
	// BROKER_AIRLOCK_TEST_IAM_CREDENTIALS_URL: the origin the anthropic-federation minter reads
	// a bound account's Google identity token at (IAM Service Account Credentials'
	// generateIdToken), in place of https://iamcredentials.googleapis.com, so a release of one
	// presents an identity token a stand-in IAM minted. For the broker's local stack alone: a
	// production start, one whose store (BROKER_SECRETS_STORE) is no development store, is
	// refused naming it.
	AirlockTestIAMCredentialsURL string
	// BROKER_AIRLOCK_TEST_DIAL_ALLOW: whitespace-separated <host>:<port> addresses the airlock
	// proxy may dial although the address they resolve to is one it never dials - a loopback,
	// cluster, link-local or private address. It is a list rather than a switch for loopback
	// because a local stack needs both at once: its stand-in services on loopback reachable,
	// and the broker's own loopback port still refused. For the broker's local stack alone: a
	// production start, one whose store (BROKER_SECRETS_STORE) is no development store, is
	// refused naming it.
	AirlockTestDialAllow []string
	// BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE: a PEM file of extra roots the airlock proxy
	// verifies a service's certificate against on its own calls upstream, beside the host's
	// own roots, so it trusts a stand-in service's certificate. Read once at start, and a file
	// it cannot read or that holds no certificate refuses the start. For the broker's local
	// stack alone: a production start, one whose store (BROKER_SECRETS_STORE) is no development
	// store, is refused naming it.
	AirlockTestUpstreamCAFile string
	// BROKER_AIRLOCK_TEST_RESOLVE: whitespace-separated <host>=<address> entries, each an IP
	// address the airlock proxy reads that host as having and dials it at, in place of what
	// the resolver answers. It is how a client that resolves a real name of its own - az, the
	// AWS client - reaches a stand-in service through the proxy. An entry may name a port
	// beside the address, <host>=<address>:<port> ([<address>]:<port> for IPv6), which the
	// proxy dials in place of the port the CONNECT named (ProxyTestDialPorts), so a stand-in
	// on loopback needs no privileged port 443. A host named twice is refused, and so is an
	// address given two ports. For the broker's local stack alone: a production start, one whose
	// store (BROKER_SECRETS_STORE) is no development store, is refused naming it.
	AirlockTestResolve map[string]netip.Addr
	// ProxyTestDialPorts is the port each address of BROKER_AIRLOCK_TEST_RESOLVE whose entry
	// named one is dialled at, whatever port the CONNECT named; an address whose entry named no
	// port is not in it.
	ProxyTestDialPorts map[netip.Addr]uint16
	// BROKER_AIRLOCK_TEST_KEEP_VALUES: with it true, the airlock proxy keeps a grant's values
	// across the reread of one of its names and past the five-minute margin before a minted
	// token's expiry, rather than reading and minting again. It is the negative control of the
	// check that both halves belong to. For the broker's local stack alone: a production
	// start, one whose store (BROKER_SECRETS_STORE) is no development store, is refused naming
	// it.
	AirlockTestKeepValues bool
	// BROKER_AIRLOCK_TEST_NO_KIND: with it true, the airlock proxy reads every rules entry as
	// having no kind, so an azure entry's exchange and an aws entry's signing are off and each
	// takes the plain header swap. It is the negative control of the check those two kinds
	// belong to. For the broker's local stack alone: a production start, one whose store
	// (BROKER_SECRETS_STORE) is no development store, is refused naming it.
	AirlockTestNoKind bool
	// BROKER_AIRLOCK_TEST_AZURE_AUTHORITY: the host of the token authority the airlock proxy
	// makes every exchange of an azure entry's federated token at, in place of
	// login.microsoftonline.com, so the exchange is made at a stand-in Microsoft. A host name an
	// airlock rules entry can bind, in lower case and with no "*."; anything else refuses the
	// start. For the broker's local stack alone: a production start, one whose store
	// (BROKER_SECRETS_STORE) is no development store, is refused naming it.
	AirlockTestAzureAuthority string
	// BROKER_JUDGE_MODEL_URL: the base URL the broker's model judge calls its model at, an
	// absolute http(s) URL. Required with the rest of JudgeSettings, which are all-or-none:
	// with none of the five set there is no judge, and every human-tier request waits for the
	// person who decides it today.
	JudgeModelURL string
	// BROKER_JUDGE_MODEL: the id of the model the judge asks, as the endpoint at
	// BROKER_JUDGE_MODEL_URL names it. Required with the rest of JudgeSettings.
	JudgeModel string
	// BROKER_JUDGE_MODEL_PROTOCOL: the wire protocol that endpoint speaks, one of
	// anthropic-messages (the default), openai-responses, openai-chat and azure-anthropic,
	// which are agentloop's four Run kinds; any other value refuses the start naming the
	// setting, the value and the four it takes. It is the one judge setting with a default, so
	// it is never among the ones a half-configured judge is refused for; and because it says
	// nothing on its own, setting it with the other five unset is refused as the same mistake,
	// naming the five a judge needs, rather than read as a deployment that meant no judge.
	JudgeModelProtocol string
	// BROKER_JUDGE_MODEL_AUDIENCE: the audience of the Google identity token the broker
	// presents to the endpoint at BROKER_JUDGE_MODEL_URL, minted for the broker's own machine
	// identity, or for the service account BROKER_JUDGE_MODEL_ACCOUNT names when that is set.
	// Required with the rest of JudgeSettings.
	JudgeModelAudience string
	// BROKER_JUDGE_MODEL_ACCOUNT: optional, the Google service account, by its email, whose
	// identity token the judge presents to the endpoint at BROKER_JUDGE_MODEL_URL. With it set,
	// the broker mints that account's token for BROKER_JUDGE_MODEL_AUDIENCE at IAM Service
	// Account Credentials' generateIdToken, with includeEmail, spending the pod's own credential,
	// the access token its metadata server answers; it never reads the metadata server's identity
	// token and never falls back to it, and a mint that fails hands the request to its person with
	// an error naming the account and the audience. Unset, the judge reads the metadata server's
	// identity token as before. It is for a pod that runs as a bare Workload Identity principal,
	// whose metadata server mints no identity token. The broker's principal needs
	// roles/iam.serviceAccountOpenIdTokenCreator on that account, and the account's project needs
	// the IAM Service Account Credentials API (iamcredentials.googleapis.com) turned on.
	//
	// It is not one of JudgeSettings, so the five set without it start the judge as before. Set
	// while none of the five is, it names a judge that was never configured, and the start is
	// refused as a half-configured judge's is. Its value is one user-managed Google service
	// account, <account id>@<project id>.iam.gserviceaccount.com in lowercase, held to
	// secrets.ValidServiceAccountEmail, and a Google-managed service agent is refused, as it is in
	// BROKER_SERVICE_ACCOUNT_SECRETS: Google's own services run as those accounts and the broker
	// must not be able to mint their tokens. Each refusal names the setting and the value.
	JudgeModelAccount string
	// BROKER_JUDGE_DISPATCH_URL: the base URL of the Dispatch the judge reads an issue from, an
	// absolute http(s) URL. It makes GETs there — one for the issue a request's reason names,
	// which answers that issue's key, title and status, one for the whole markdown of the issue's
	// spec document, and one for the ask the reason cites — and writes nothing: no ask, no
	// comment, no status. The broker also reads one issue there for a request a Legion pod makes
	// for a shared human-tier secret: the issue its claim names, whose assignee alone is asked to
	// decide it in their Dispatch Inbox. Required with the rest of JudgeSettings.
	JudgeDispatchURL string
	// BROKER_JUDGE_DISPATCH_TOKEN_FILE: the file holding the broker's own projected
	// ServiceAccount token for the Dispatch at BROKER_JUDGE_DISPATCH_URL. Read when the judge
	// calls Dispatch and not at boot, through the reader every other projected token in this
	// binary goes through (ciphertoken.AccountToken), which reads the file again once what it
	// last read is 30 seconds old, so a rotation reaches the judge without a restart.
	// Required with the rest of JudgeSettings.
	JudgeDispatchTokenFile string
	// BROKER_JUDGE_TEST_SKIP_CHECKS: with it true, the judge's checks before the model are off,
	// so a request one of them would hold back is asked about anyway. It is the negative
	// control of the check the judge belongs to. For the broker's local stack alone: a
	// production start, one whose store (BROKER_SECRETS_STORE) is no development store, is
	// refused naming it.
	JudgeTestSkipChecks bool
	// BROKER_PROJECT_ACCESS_URL: the base URL of the Dispatch the broker asks whether a project
	// is private, whether a person may see it, what kind of member a person is, and which Slack
	// channels a private project's owner named (internal/cipher/projectaccess), and which
	// repositories a project's issues resolve to, the answer GET /v1/project-repositories relays
	// to an edge listener (internal/cipher/projectrepos), an absolute http(s) URL, read without
	// the slashes it ends in. The token exchange asks it about the projects a token names; a
	// session's enrollment, about the projects its list names; each release and airlock
	// connection of a secret carrying a dispatch-project tag, about that project and the
	// credential's person; a project-channels secret asked for by a credential naming a private
	// project, about that project's channels; the approval page, the pending lists and each
	// decision, about the projects a request touches; the model judge, about whether a request is
	// a private project's; and an edge listener, about its project's repositories. Set, it also
	// holds a restricted member's agents to no secret: an enrollment under a machine login or a
	// pod login whose person Dispatch calls a restricted member is refused
	// (enroll.Service.Projects), a session such a person already had is denied every secret
	// (requests.Machine.Projects), and while Dispatch cannot say what kind of member a person is,
	// every enrollment under that person's login and every secret request and release of their
	// sessions is refused 503 MEMBER_KIND_UNCHECKABLE, and an approval of one decides nothing
	// (the approval page says it could not decide the request). The broker keeps the kind
	// Dispatch last answered for each person in person_member_kind (projectaccess.Client.Keep), so
	// while Dispatch does not answer a person it last answered a full member is served as one,
	// and only a person it last answered a restricted member, or of whom it keeps no kind, is
	// refused so. Set with
	// BROKER_PROJECT_ACCESS_TOKEN_FILE or not at all: with neither, the broker asks Dispatch
	// nothing. It then refuses every secret carrying a dispatch-project tag (project-unchecked)
	// and serves every other secret as before; a token that names no project, and an operator
	// entry's token, whose project that operator's own setting chose, are minted as before; a
	// person's trade that names a project, and a session enrollment that names projects, are
	// refused, since nothing could say that person may see them; every edge listener's read of a
	// project's repositories is 503 REPOSITORIES_UNKNOWN; and every other enrollment and secret
	// request is decided as before.
	ProjectAccessURL string
	// BROKER_PROJECT_ACCESS_TOKEN_FILE: the file holding the broker's own projected
	// ServiceAccount token for that Dispatch, minted for Dispatch's audience, which both of the
	// broker's clients of that Dispatch present. Read when the broker asks and not at boot,
	// through ciphertoken.AccountToken, which reads the file again once what it last read is 30
	// seconds old. Set with BROKER_PROJECT_ACCESS_URL or not at all.
	ProjectAccessTokenFile string
	// BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL: a test's projectaccess.Client.FailureTTL, from 1ms to
	// 2s: how long a person's read of Dispatch that failed is the answer to that person's next
	// reads, how long an unknown member kind is kept, and how long a call may be in flight before
	// a later read stops joining it. Unset, it is 0 and the client keeps its 2 s. It needs
	// BROKER_PROJECT_ACCESS_URL, and a start that sets it without one is refused. For tests alone:
	// every ordinary build of the broker refuses it (cmd/cipherd), and so does a broker in a
	// cluster (KUBERNETES_SERVICE_HOST set) or on a store that is no development store.
	ProjectAccessTestFailureTTL time.Duration
	// BROKER_HOLD_REQUIRES_DEADLINE: true on the broker of a deployment whose Dispatch runs behind
	// Identity-Aware Proxy (DISPATCH_IDENTITY=iap), and unset or false everywhere else. With it
	// true, the hold of refused people (internal/cipher/hold) serves Dispatch's answer that a
	// person is not held only with the deadline such a Dispatch puts on it (not_held_until), so an
	// answer naming none is refused 503 HOLD_UNCHECKABLE, and refuses a person of whom the broker
	// keeps no answer while Dispatch cannot be asked instead of serving them unchecked; and the
	// hold's refusals say that the Workspace Directory, not a sign-in, ends a hold. It needs
	// BROKER_PROJECT_ACCESS_URL, which builds the hold: true without it, the start is refused, since
	// that broker would hold nobody. Anything strconv.ParseBool does not read is refused.
	HoldRequiresDeadline bool
	// BROKER_AZURE_TOKEN_FILE: the path of the broker pod's projected ServiceAccount token for
	// azure-login releases, default /var/run/secrets/azure/tokens/azure-identity-token. Read only
	// on release, not at boot, and read anew each time so the rotated token is used. The token's
	// exp claim supplies the released expires_at; an unreadable, malformed or expired token
	// refuses that release. Mount the projection read-only in the broker container alone, with
	// audience api://AzureADTokenExchange and a one-hour lifetime. Only one Entra identity may
	// trust this ServiceAccount subject: a released token can sign in to any identity that does.
	AzureTokenFile string
	// BROKER_AZURE_LOGIN_SECRET: the one agent-secret name allowed to release the broker's Azure
	// projected token, for example AZURE_LOGIN. Empty (the default) disables azure-login
	// releases. Must be an agent-secret name, uppercase or dotted, not its store id or slug. It
	// names the stored secret, never a profile: a profile of that secret releases the token under
	// its own name too. That secret or profile must be human tier in the policy snapshot checked
	// for each release, with a person's approval recorded for that name in its grant. Another
	// secret with type=azure-login, a profile of one, the named secret retagged to agent tier, or
	// an automatic grant releases no token.
	AzureLoginSecret string
	// BROKER_SERVICE_ACCOUNT_SECRETS: the one Google service account each google-service-account
	// agent secret mints an access token for, and each anthropic-federation agent secret mints
	// the identity token of for Anthropic's token exchange, whitespace-separated
	// <SECRET NAME>=<account email> entries, such as
	// GCP_ADMIN=gcp-admin@example-project.iam.gserviceaccount.com. The name is the stored secret's
	// agent-secret name, uppercase or dotted (DEV_PERSON, GCP_ADMIN), never a profile's: a profile
	// of a bound secret mints under its source's binding, whatever its own name. It is not that
	// secret's store id or its slug, and each secret is named at most once; the account is a
	// user-managed Google service account, <account id>@<project id>.iam.gserviceaccount.com in
	// lowercase, held to secrets.ValidServiceAccountEmail, the minter's own rule, so no binding
	// can ever name an address the minter would refuse. A Google-managed service agent is
	// refused here as it is in BROKER_VM_SERVICES: Google's own services run as those accounts
	// and the broker must not be able to impersonate one. One account may be bound to two
	// secrets, since only the secret's name is the key.
	//
	// This setting, and not a secret's stored value, is what chooses the account a
	// google-service-account or anthropic-federation secret mints for
	// (secrets.GoogleServiceAccount.Accounts and secrets.AnthropicFederation.Accounts, which the
	// broker fills from it): the broker holds roles/iam.serviceAccountTokenCreator on every
	// account bound here, so a stored value alone choosing the account would let whoever may
	// create an agent secret store another person's service account in a secret of their own,
	// list themselves among its requesters and mint that person's token. A mint happens only
	// where this binding and the stored value name the same account; either missing or the two
	// disagreeing is refused before any call reaches Google.
	//
	// Unset, no secret is bound and every google-service-account and anthropic-federation mint is
	// refused with secrets.ErrMintNotBound, logged class=binding. That is the window a deployment is in
	// between this build and the apply that writes its bindings, and it is deliberately the
	// safe side of the change: a broker that went on minting on the stored value alone until
	// the setting arrived is the very thing the setting exists to stop. Nothing else needs it:
	// a broker with no binding still boots and still serves every other type. The policy loader
	// reads it as well (policy.Loader.ServiceAccounts), for one rule — a secret bound to a
	// dev-<name> account is one person's own, so it may list no registered service among its
	// requesters.
	ServiceAccountSecrets map[string]string
	// BROKER_DIRECTORY_URL: the base URL of the Directory API the broker reads each group's
	// members at (internal/cipher/groups), an absolute https URL, or http to a loopback host for a
	// run on one machine, since the reader account's token goes to it; read without the slashes it
	// ends in. Unset, it is Google's own, https://admin.googleapis.com; a test sets it to its
	// stand-in. The broker calls it only when a served secret names a group, as its owner or in
	// its requesters, and only its members.list, with the token of the reader account
	// BROKER_DIRECTORY_ACCOUNT names.
	DirectoryURL string
	// BROKER_DIRECTORY_ACCOUNT: the reader account, the one Google service account whose token the
	// broker reads group members with (internal/cipher/groups): a user-managed account, by its
	// email, that holds Workspace's Groups Reader role and no other, and on which the broker's own
	// credential holds roles/iam.serviceAccountTokenCreator. The broker mints its access token at
	// IAM Service Account Credentials' generateAccessToken with the one scope
	// admin.directory.group.member.readonly, spending its own credential, and sends that token to
	// the Directory API alone: the Admin SDK refuses a pod's own metadata-server token. Unset, the
	// broker reads no group, and every group a secret names admits nobody. Load refuses an address
	// that is no user-managed service account's, a Google-managed service agent, and an account
	// BROKER_SERVICE_ACCOUNT_SECRETS binds to a secret, since a grant of that secret would release
	// the token the group read uses.
	DirectoryAccount string
	// BROKER_SERVICES: the registered services, whitespace-separated name=<service account>
	// entries, such as legion-daemon=system:serviceaccount:legion:legion-worker. A name (lowercase
	// letters, digits and hyphens, at most 64, not shared) is what a secret's owner tag may name; the
	// service account (system:serviceaccount:<namespace>:<name>) is one the service's pods run as. A
	// service may be named for several accounts, one entry each, but each account is given once and
	// proves exactly one service. A session is the service's when a launcher logged in as the
	// service, or as a service whose BROKER_SERVICE_ENROLLERS entry lists it, enrolled it and it is
	// a pod whose projected token proved it runs as one of that service's accounts. A machine
	// login's service name is the machine's own claim, approved by whoever its login names, so the
	// pod's verified service account is what proves the service, and an account bound to two names
	// would prove neither. A namespace's default account
	// (system:serviceaccount:<namespace>:default) is refused: every pod in the namespace whose spec
	// names no account runs as it and can mount a token of an audience BROKER_K8S_OIDC_AUDIENCE
	// lists, so it proves nothing about which pods are the service's. Keyed by account, each
	// answering its service. A secret owned by a listed service goes at once to those pods and is
	// refused to every other session. Unset, no service is registered, and a secret whose owner tag
	// names one is refused as owner-tag-malformed.
	ServicesByAccount map[string]string
	// BROKER_SERVICE_LOGINS: the ServiceAccounts that log in as a service with their own projected
	// token (POST /v1/launcher-credentials/token), and that authenticate the routes a service
	// calls as itself (serviceAuth: POST /v1/oauth/exchange/pod-sessions, where a deployment's
	// daemon registers a pod it starts under a session name, and POST
	// /v1/oauth/exchange/pod-sessions/release, where it releases the names it registered). A
	// login authenticates the caller of those routes and is not what lets it register a pod:
	// BROKER_POD_REGISTRARS carries the registration's authority, since a session pod logs in
	// here too. Whitespace-separated <service>=<service account> entries, such as
	// legion-daemon=system:serviceaccount:legion-system:legion-daemon-legion. Each account
	// (system:serviceaccount:<namespace>:<name>, named exactly: there is no wildcard) logs in
	// as the one service its entry names and is given once; one service may have several accounts,
	// one per machine. A namespace's default account is refused, since every pod there that names
	// no account runs as it. An account BROKER_SERVICES binds for a service's pods may be listed
	// here as well, which is a pod of that account enrolling itself: every such pod holds a token
	// for the account, so each of them logs the service in, and what keeps one of them from
	// enrolling another is enroll.Service.podUnderTokenLogin, which gives such a login the one pod
	// whose token made it and answers ErrPodSelfEnrollOnly for any other pod UID. Keyed by account,
	// each answering its service. A token whose subject is not listed is refused, and a credential
	// an account's login issued stops authenticating once its entry is gone. Needs
	// BROKER_K8S_OIDC_ISSUER, whose tokens it trusts. Unset, no service logs in with a token.
	//
	// A login of an account that BROKER_POD_OPERATORS maps to a person acts for that person, when
	// the login token is bound to a pod of the account. No other login of this setting acts for a
	// person: the credential of each other login has no operator. A mapped account is held to
	// rules that no other account of this setting is held to, and PodOperators lists them. Among
	// them are these two. BROKER_SERVICES must not bind a mapped account, though the paragraph
	// above lets BROKER_SERVICES bind any other account listed here. A mapped account
	// authenticates none of the routes a service calls as itself: serviceAuth refuses it
	// 403 PERSON_ACCOUNT.
	ServiceLogins map[string]string
	// BROKER_SERVICE_ENROLLERS: the services whose logins may enrol the pods of another service,
	// whitespace-separated <enroller service>=<pod service> entries, such as
	// legion-daemon=legion-worker. A token login of service E (BROKER_SERVICE_LOGINS) enrols a pod
	// whose account BROKER_SERVICES binds to service S where S is E, as with the setting unset, or
	// where an entry lists E=S (enroll.Service.launches). The login that made the enrollment of
	// such a pod that does not run as the login's own account ends it while its credential
	// authenticates, whatever BROKER_SERVICES and this setting say. A credential authenticates
	// only while BROKER_SERVICE_LOGINS names its account (enroll.Service.tokenLoginListed). On
	// this release one ServiceAccount holds one live login credential (migration 0015's
	// launcher_credentials_live_subject, which migration 0029 keeps for one release), so each
	// later login of the launcher's account, from a restarted or a replaced pod, is that login,
	// and its end reads neither BROKER_SERVICES nor this setting. From the release that drops that
	// index, each pod's login has a credential of its own, and another token login of the same
	// ServiceAccount and service ends the enrollment only while BROKER_SERVICES binds the pod's
	// account to that service or to one this setting lists for it (enroll.Service.sameLauncher),
	// so this setting decides that end as it decides an enrollment. A login of another account or
	// service is refused NOT_ENROLLING_CREDENTIAL, and a person's login OPERATOR_MISMATCH. Such a
	// pod asks for secrets as S, never as E (enroll.PodService, read by
	// requests.Machine.requester). Keyed by the enroller service, each answering the pod services
	// its entries list, in the order given. Refused at start, naming the entry: one not of that
	// form, an E that no BROKER_SERVICE_LOGINS entry logs in as, and an S that no BROKER_SERVICES
	// entry binds an account to. E is read from the logins and not from BROKER_SERVICES, since a
	// launcher's service need own no pod account: a deployment may bind its workers' accounts to
	// legion-worker and no account to legion-daemon, the service its daemon logs in as. An entry
	// given twice is one pair. A person's pod login (BROKER_POD_OPERATORS) enrols its own pod
	// alone, whatever this lists. Unset or empty, each login enrols, beside its own pod, only the
	// pods of its own service; the login that made an enrollment under the setting still ends it
	// after the setting is removed, while its credential authenticates.
	ServiceEnrollers map[string][]string
	// BROKER_POD_REGISTRARS: who may register which pods at POST /v1/oauth/exchange/pod-sessions,
	// whitespace-separated <registrar account>=<pod account> entries, such as
	// system:serviceaccount:legion-system:legion-daemon-legion=system:serviceaccount:legion:legion-worker,
	// one entry per pair. Each account is a ServiceAccount subject
	// (system:serviceaccount:<namespace>:<name>, named exactly), the rule BROKER_SERVICE_LOGINS
	// holds its accounts to: the registrar is the account the caller logs in as on that route,
	// and the pod account the subject of the pod token the registration's body carries. The
	// route admits a registration only where an entry pairs the two, and refuses every other one
	// 403 POD_REGISTRAR_NOT_LISTED, naming both accounts. This list, and not BROKER_SERVICE_LOGINS,
	// is the registration's authority: a session pod logs in as a service too, and must not
	// register a pod whose token it holds for a session name of its choosing. A registrar may be
	// paired with several pod accounts and a pod account with several registrars; an account
	// paired with itself is a daemon registering the sibling pods of its own account, and the
	// route still refuses it the pod it runs in (403 POD_CALLER_IS_THE_POD). Refused at start,
	// naming the setting and the entry: an entry without exactly one "=", an account of any other
	// form (a google: one included), a namespace's default account, which every pod there whose
	// spec names no account runs as, and a pair given twice; the list set without
	// BROKER_K8S_OIDC_ISSUER, whose tokens both accounts present; and a registrar that
	// BROKER_POD_OPERATORS maps to a person (mappedAccountRefusal). A registrar
	// BROKER_SERVICE_LOGINS does not list is not refused, since the list may be derived from another source than the
	// logins and a refusal would turn that into an outage: it registers nothing, and the boot
	// logs a WARN line naming it. Unset, the broker starts and the route admits no registration,
	// so a deployment sets this list before its first daemon sets exchange_audience. The token
	// exchange does not read it: a registration written while its entry stood is honoured until
	// it lapses, so taking an entry out stops that registrar's new registrations at once and its
	// old ones within 24 hours.
	PodRegistrars api.PodRegistrars
	// BROKER_POD_OPERATORS: the Kubernetes accounts whose pods act for a person,
	// whitespace-separated <email>=system:serviceaccount:<namespace>:<name> entries, such as
	// ada@example.com=system:serviceaccount:example-ns:ada. The email is the person, in lower
	// case, as the person signs in (record.CanonicalLogin). A mapped account is an account that
	// this setting names. A person may have several mapped accounts. Keyed by account, each
	// answering its person.
	//
	// A pod of a mapped account logs in with its own projected token, bound to that pod, and
	// enrols itself (agent-secrets enroll --pod --service <its login service>) under no session
	// name. That pod acts as the person at the broker, on the terms of the person's dev box. The
	// broker serves the person's own agent-tier secrets to the pod with no approval. A request for
	// one of the person's human-tier secrets waits for the person to approve each grant. A request
	// for another person's secret waits for its owner to approve it. Each mapped account logs in
	// under a login service of its own, which BROKER_SERVICE_LOGINS names for that account. A token
	// of a mapped account that is bound to no pod, such as one kubectl create token mints, logs in
	// for no person. An account that this setting does not name acts for no person at the broker,
	// also when BROKER_EXCHANGE_ACCOUNTS maps it to a person for Dispatch.
	//
	// The operator routes that list and revoke the person's machine logins and grants refuse such a
	// pod's login 403 PERSON_POD_LOGIN. The routes a service calls as itself refuse the mapped
	// account 403 PERSON_ACCOUNT. The broker reads this setting at each decision of what
	// the pod may do. So after the deployment removes an entry, or moves it to another person, the
	// enrollment that a pod of that account already holds acts for no person from its next call.
	//
	// The broker refuses to start in each case below, and the refusal names the entry or the
	// account. It refuses an entry that is not of the form above. It refuses a person that is not a
	// lower-case email. It refuses an account that is not system:serviceaccount:<namespace>:<name>.
	// It refuses a namespace's default account, because every pod of the namespace that names no
	// account runs as it. It refuses an account given twice, because one account acts for one
	// person. It refuses a mapped account that BROKER_SERVICE_LOGINS does not name. It refuses a
	// mapped account whose login service a BROKER_SERVICES entry names, because a secret could then
	// name that service as its owner. It refuses a mapped account that a BROKER_SERVICES entry
	// binds, because a launcher logged in as that service could then enrol the person's pods as its
	// own workers, with that service's secrets. It refuses a mapped account whose login service a
	// BROKER_VM_SERVICES entry names, because the broker registers the services of BROKER_SERVICES
	// and BROKER_VM_SERVICES alike as owners a secret may name. It refuses a mapped account that a
	// BROKER_EXCHANGE_ACCOUNTS entry maps to another person or lists with no person. It refuses a
	// mapped account that a BROKER_POD_REGISTRARS entry names as its registrar, because the
	// person's pod would then choose the session names other pods exchange under. It refuses a
	// mapped account that a BROKER_EXCHANGE_READ_ACCOUNTS entry names, because the exchange would
	// mint the person's pod a token that names a service and no person. It refuses a mapped
	// account that a BROKER_EXCHANGE_JOB_ACCOUNTS entry names, because the exchange would mint the
	// person's pod a token that names the account as its service and no person. It refuses a
	// mapped account that a BROKER_API_ACCOUNTS entry names, because that caller's routes relay
	// decisions in the name the caller gives. It refuses a mapped account that a
	// BROKER_NATS_SERVICES entry names, because the NATS auth service would then answer a
	// connection of the person's pod with a service's NATS grant. It refuses a mapped account that
	// either side of a BROKER_SESSION_ACCOUNT_PAIRS pair names, because a pair lets the session
	// names the token exchange binds for the account and for the other account cross. Unset, the
	// setting maps no account.
	PodOperators map[string]string
	// BROKER_SESSION_ACCOUNT_PAIRS: pairs of Kubernetes service accounts that take each other's
	// session names, whitespace-separated <account>=<account> entries, each account
	// system:serviceaccount:<namespace>:<name> as BROKER_SERVICES writes one, such as
	// system:serviceaccount:example-ns:example-worker=system:serviceaccount:example-ns:example-project-worker.
	// A session name belongs to the principal that claimed it, and a pod's principal is the
	// account its projected token proves, so a pod moved to another account is refused the name
	// its role holds (oauthstore.Store.BindSession). Either account of a pair takes a session name
	// the other holds, by an enrollment or by a token exchange, and an enrollment under that name
	// takes what the name carries: the grants, the pending requests and the withheld secrets the
	// other account's enrollments of it hold that a login of the same account enrolled, since a
	// pod's grants follow its account and its launcher's (enroll.Service.carryPrincipal), so move the pods'
	// account and keep the launcher's. A pair works both ways, so moving the pods back needs no
	// change here. A pair does not chain: with A=B and B=C, C does not take a name A holds. A
	// name the configuration fixes for a principal, the session an entry of
	// BROKER_EXCHANGE_ACCOUNTS, BROKER_EXCHANGE_READ_ACCOUNTS, BROKER_EXCHANGE_JOB_ACCOUNTS,
	// BROKER_EXCHANGE_WORKFLOWS, BROKER_EXCHANGE_JOB_WORKFLOWS, BROKER_VM_EXCHANGE_ACCOUNTS or
	// BROKER_VM_EXCHANGE_JOB_ACCOUNTS names, is never taken. An account may be in several pairs. An
	// entry not of that form, a namespace's default account, an account paired with itself and a
	// pair given twice, in either order, are refused, and so is an account BROKER_POD_OPERATORS
	// maps to a person, on either side, since a person's account shares no session name with
	// another account. Each pair is held as its two accounts, in the order the setting gives them.
	//
	// It is for an operator moving a deployment's pods from one account to another, and it must
	// be live on the broker before the deployment moves its pods to the new account: until then
	// each live role's new pod is refused its own session name (403 SESSION_HELD), and the role's
	// grants, pending requests and withheld secrets stay behind. While a pair stands, a pod of
	// either account can claim any name the other holds, not only its own role's, so remove the
	// pair once no live pod runs as the old account. Unset, no account is paired.
	SessionAccountPairs [][2]string
	// BROKER_RESULT_GRANT_TEST_SECONDS: how long a result grant lasts, 1 to 900 seconds, in place
	// of the production lifetime (fifteen minutes, or BROKER_ACCESS_TOKEN_SECONDS when that is
	// shorter), so a local stack can watch a grant end. Unset, it is 0 and the production lifetime
	// holds. For the broker's local stack alone: a production start, one whose store
	// (BROKER_SECRETS_STORE) is no development store, is refused naming it.
	ResultGrantTestSeconds int
	// Identity is each identity provider's own settings, loaded by its package
	// (internal/cipher/identity/boot's Load): BROKER_K8S_OIDC_ISSUER, BROKER_K8S_OIDC_AUDIENCE,
	// BROKER_EXCHANGE_K8S_AUDIENCE, BROKER_EXCHANGE_ACCOUNTS, BROKER_EXCHANGE_READ_ACCOUNTS,
	// BROKER_EXCHANGE_JOB_ACCOUNTS and BROKER_POD_REGISTRATION_AUDIENCE (the kubernetes provider);
	// BROKER_GOOGLE_OIDC_ISSUER, BROKER_GOOGLE_OIDC_AUDIENCE, BROKER_VM_SERVICES,
	// BROKER_VM_PROJECTS, BROKER_VM_INSTANCES, BROKER_VM_EXCHANGE_ACCOUNTS,
	// BROKER_VM_EXCHANGE_JOB_ACCOUNTS and BROKER_SIGNIN_DEVICE_AUDIENCE (the google provider);
	// BROKER_EXCHANGE_GITHUB_ISSUER, BROKER_EXCHANGE_GITHUB_AUDIENCE, BROKER_EXCHANGE_WORKFLOWS,
	// BROKER_EXCHANGE_JOB_WORKFLOWS and BROKER_EXCHANGE_RESULT_WORKFLOWS (the github provider);
	// and the two NATS audiences, BROKER_NATS_K8S_AUDIENCE and BROKER_NATS_GOOGLE_AUDIENCE, each
	// its own provider's. Each variable is documented on the Config field of the package that
	// reads it, which cipher-refgen reads as it reads this struct's. Load keeps only the checks
	// that span kinds and asks the registry the rest.
	Identity boot.Settings
	// BROKER_PRIVATE_PROJECTS: the Dispatch projects the operator declares private,
	// whitespace-separated project keys, such as PRIV ACME, each an uppercase letter, then 1 to 9
	// uppercase letters or digits. A key that is not one, and a key named twice, refuse the
	// start, naming the key. This build reads and checks the list and acts on none of it: every
	// token exchange, enrollment and exchange entry is decided as with the setting unset. Unset
	// or blank, no project is private.
	PrivateProjects exchange.PrivateProjects
	// BROKER_ENVOY_URL: an Envoy listener the broker notifies, best effort, when a session's
	// pending request expires undecided. Unset, the broker sends nothing. Needs
	// BROKER_ENVOY_ACCOUNT_TOKEN_FILE, the credential it calls the listener with.
	EnvoyURL string
	// BROKER_ENVOY_ACCOUNT_TOKEN_FILE: the broker's own projected Kubernetes ServiceAccount
	// token, read afresh at each call (ciphertoken.AccountToken), which the broker presents to
	// BROKER_ENVOY_URL as its bearer: the listener admits it as the account it names, as it
	// admits every caller's platform token, so no bearer is shared. Required with
	// BROKER_ENVOY_URL, and read only then.
	EnvoyAccountTokenFile string
	// BROKER_NATS_URLS, BROKER_NATS_SEED_FILE, BROKER_NATS_ISSUER_SEED_FILE,
	// BROKER_NATS_XKEY_SEED_FILE, BROKER_NATS_SERVICES, BROKER_NATS_K8S_AUDIENCE,
	// BROKER_NATS_GOOGLE_AUDIENCE, BROKER_NATS_ACCOUNT, BROKER_NATS_HOLD_READ,
	// BROKER_NATS_HOLD_SIGNING_KEYS, BROKER_NATS_HOLD_POOL_SIZE: the NATS auth service the broker
	// runs (internal/cipher/natscallout), which the Envoy hub sends the authorization of every
	// connection its configuration lists no static user for, and which answers each with a NATS
	// user of that connection's own, and the NATS writer hold it decides by. BROKER_NATS_URLS is
	// the hub's servers, comma separated, each refused at start, by its place in the list and
	// never its text, when it carries user info, an "@" after its host, a query or a fragment, or
	// is no URL: the service connects as its seed's user, and the URLs are written to its log;
	// BROKER_NATS_SEED_FILE the service's own NATS user seed, a user the hub lists as an auth
	// user; BROKER_NATS_ISSUER_SEED_FILE the account seed the hub names as its auth_callout
	// issuer, which signs every user the service admits; BROKER_NATS_XKEY_SEED_FILE the curve
	// seed the hub seals each request to. Each file is read at start and refused unless it holds
	// a seed of its kind (a user, an account, a curve key), naming the variable and never the
	// value. BROKER_NATS_SERVICES lists the services admitted by platform identity, as
	// whitespace-separated <kind>/<machine id or ->/<* or ->=<account> entries (dispatch,
	// listener, webhook-listener, edge-listener, daemon, measure, jsread, stepdown, ossv-find or
	// ossv-find-consumers; webhook-listener is the listener that receives GitHub's webhook, the
	// one listener whose grant publishes GitHub's lane; jsread is the JetStream reader, whose grant
	// reads every stream's and consumer's names and infos and no message (natsgrant.JSRead): its
	// entry takes no machine id and refuses -, and a deployment lists one for each account its
	// Legion pods run under; stepdown is the leader step-down service, whose grant only publishes
	// the leader step-downs of ENVOY_NOTIFICATIONS and its consumers and subscribes its own inbox
	// (natsgrant.StepDown): its entry takes no machine id and refuses -, a deployment may list
	// more than one, each its own account, and a client asks for one with the CONNECT user
	// stepdown (natscred.StepDownUser) where every other kind's is asked for with the user service,
	// so its account may also hold one entry of another kind; ossv-find is the OSS Verify
	// find-index runner, whose grant reads the info of its one durable of ENVOY_NOTIFICATIONS,
	// ossv-find-builder, pulls its messages and acknowledges them, creates no consumer and
	// subscribes its own inbox (natsgrant.OSSVFind); ossv-find-consumers is the Job that makes
	// that durable, whose grant creates or updates it and reads its info, and no other consumer,
	// and subscribes its own inbox (natsgrant.OSSVFindConsumers): a create can read every message
	// a filter subject it names admits, and deliver each to a subject of its choosing,
	// so the deployment runs that account only in the Job of its apply; each of the two takes no
	// machine id and refuses -;
	// operator, the deployment's one operator identity, whose grant is the writer hold's phase's
	// and whose token alone writes the hold through /v1/nats-hold; or probe, the hold's one probe;
	// * for the kind's whole grant, - for the projects the account's exchange entry lists, which
	// operator and probe refuse, as they refuse a machine id and a second entry of their kind),
	// each account written as BROKER_API_ACCOUNTS writes one, every entry read once at load
	// (ParseNATSServices). An edge listener's entry,
	// edge-listener/<machine id>/<KEY>[,<KEY>…]=<account>, lists in place of * or
	// - the projects its grant is built for and GET /v1/project-repositories answers that account
	// about, whether or not the broker runs the auth service: BROKER_NATS_SERVICES set alone, every
	// entry an edge listener's, starts no auth service and needs no NATS audience, and any other
	// kind of entry needs the URLs and seeds. An edge listener's account needs the issuer its
	// identity token comes from, as a BROKER_API_ACCOUNTS entry of its kind does:
	// BROKER_K8S_OIDC_ISSUER for a Kubernetes account, BROKER_GOOGLE_OIDC_AUDIENCE for a google:
	// one, which counts as that audience's Google caller; an entry without its issuer refuses the
	// start, naming the entry. The auth service answers an edge listener's connection with
	// natsgrant.Edge for the projects its entry lists. BROKER_NATS_K8S_AUDIENCE is the audience a
	// service's projected Kubernetes token must carry, verified against BROKER_K8S_OIDC_ISSUER,
	// which it needs; it is refused at start, naming it and BROKER_K8S_OIDC_ISSUER, when it equals
	// that issuer, a trailing / on either aside, since the Kubernetes API server takes a token
	// whose audience is its issuer. BROKER_NATS_GOOGLE_AUDIENCE is the audience a service's
	// Google identity token must carry, verified against BROKER_GOOGLE_OIDC_ISSUER; while the auth
	// service runs, a service entry, an edge listener's included, whose kind of token has no
	// audience is refused at start naming it. A session presents its broker access token and
	// needs neither.
	// BROKER_NATS_ACCOUNT is the hub account every client the service admits is placed in, the
	// operator and the hold's probe included, the audience of each user it answers: $G, the global
	// account, when unset, where a hub whose configuration names no account keeps every user; a hub
	// that keeps JetStream in an account of its own names the account its clients sit in, never the
	// account JetStream sits in (JETSTREAM, which is refused), and must declare it before the
	// broker names it, since a hub refuses every client placed in an account it does not have. Any
	// value but $G or one subject token of at most 64 letters, digits, '_' and '-' that holds no
	// nkey seed in any spelling refuses the start, naming the setting and never the value
	// (ParseNATSAccount). All unset, or
	// BROKER_NATS_SERVICES alone holding only edge listeners' entries, the broker runs no auth
	// service; any other set needs the URLs and the three seed files. BROKER_NATS_HOLD_READ, true or
	// false, default false, is whether the auth service reads the writer hold's row from the
	// broker's Postgres at every decision: false, it never reads it and decides as if the row held
	// released; true, the broker refuses to start without an operator entry in
	// BROKER_NATS_SERVICES and without BROKER_NATS_HOLD_SIGNING_KEYS, and starts with no row,
	// refusing every client but the operator until a row that verifies is written.
	// BROKER_NATS_HOLD_SIGNING_KEYS is the operator's Ed25519 public keys, a list for rotation,
	// parted by whitespace or commas, each the unpadded base64url of its 32 bytes and refused by its
	// place in the list, never its text: every write of the /v1/nats-hold routes must be signed by
	// one of them, and so must every row the auth service reads. It is the one list a hold record
	// and a records-only copy (internal/bus/kvrecords) verify against: the operator signs only with
	// the newest key and destroys the old private key at a rotation, since the broker takes any
	// write a listed key signs. A record whose key leaves the list reads as unknown, and a journal
	// that does then refuses every released restore; the log and the journals are kept, and no route
	// deletes them, so a retired key stays in the list, verify-only, until the hand repair deletes
	// every stored hold row, record, log entry, record delete and cutover row it signed. Each
	// signature names its key's id (signedrecord.KeyID), which such a refusal names;
	// infra/README.md gives the rotation's steps, the read of what a key signed, and the hand repair
	// (its step 4). BROKER_NATS_HOLD_POOL_SIZE is the connections of the hold read's own Postgres
	// pool, which it uses rather than the broker's, so a slow hold read takes no connection a secret
	// request waits on.
	NATS NATSCallout
	// BROKER_LEASE_SECONDS: an enrollment's lease. A session renews it while it runs; one whose
	// lease runs out is no longer enrolled and its calls are refused. Time while no broker was
	// serving is not counted against it: a lease that ran out then stays live until a broker serves
	// again, which gives it that time back. A gap of up to three BROKER_SWEEP_SECONDS still counts
	// as a broker serving and is not given back, so a lease must outlive such a gap and the retries
	// its renewer then takes to renew, counting each renewal the outage refuses as failing at
	// whatever instant costs the renewer most, up to the 30-second client timeout: 91 s at a
	// sweep of 1 or 5 seconds, 105 s at 10, 225 s at 30 and 360 s at 60. The broker refuses a
	// shorter pair at boot and names the shortest lease that survives that sweep.
	LeaseSeconds int
	// BROKER_TEST_SECOND: how long one second of the broker's lease and sweep lasts in a test, from
	// 1ms to 1s (Config.TimeUnit). Unset, it is 0 and a second is a second. It scales
	// BROKER_LEASE_SECONDS, BROKER_SWEEP_SECONDS (the sweeper's interval, and the serving clock's
	// beat and its not-serving threshold) and the bound of the boot's read of the OAuth provider
	// secret, ten units. A lease in the test unit is not held to the floor BROKER_LEASE_SECONDS is
	// held to, which walks production's renewers and their 30-second client timeout, only to
	// BROKER_LEASE_SECONDS > leasetime.NotServingSweeps * BROKER_SWEEP_SECONDS. For tests alone:
	// every ordinary build of the broker refuses it (cmd/cipherd), and so does a broker in a
	// cluster (KUBERNETES_SERVICE_HOST set) or on a store that is no development store.
	TestSecond time.Duration
	// BROKER_SESSION_CARRY_SECONDS: how long what a session holds — its grants and its pending
	// requests — waits on the enrollment of a box the session has left, for the next enrollment of
	// that session name under the same principal, or under an account BROKER_SESSION_ACCOUNT_PAIRS
	// pairs with it whose pod a login of the same account enrols, to take it. An enrollment that
	// ends while it holds either is left dormant instead of having them revoked
	// (enroll.endEnrollment), and the sweep ends it for good once this long has passed since it
	// went dormant (enroll.Service.EndCarried).
	//
	// 12 hours is requests.DefaultGrantLifetime, the life the broker already gives a grant whose
	// request named none, so the default carry never outlives the grant it carries; and it is what
	// an overnight approval takes, a request filed in the morning, the box replaced an hour later
	// and the approval granted later that day. 0 turns the carry off: the next sweep ends every
	// dormant enrollment it finds, which is what every end did before the carry. The maximum is
	// one day, because a dormant enrollment holds a grant no session is proving and the approval
	// behind it was given for one day's work: past a day the person who approved yesterday has not
	// approved today, and the session asking again is the right outcome.
	SessionCarrySeconds int
	// BROKER_PROOF_SKEW_SECONDS: how far the issue time of a signed proof or request object may
	// differ from the broker's clock.
	ProofSkewSeconds int
	// BROKER_ACCESS_TOKEN_SECONDS: how long an access token the broker's OAuth provider issues
	// lasts, a machine login's and an exchanged one's alike. A caller renews within it rather
	// than holding one token for a whole run, so it trades how often every caller renews against
	// how long a revoked credential's last token stays spendable.
	AccessTokenSeconds int
	// BROKER_LAUNCHER_CREDENTIAL_SECONDS: how long a machine login lasts without a refresh. An
	// approval mints its credential for this long, and each refresh moves its expiry to this long
	// from then; past it the machine logs in again, with a new key, a new code and a new approval.
	LauncherCredentialSeconds int
	// BROKER_SWEEP_SECONDS: how often the broker ends the enrollments whose lease lapsed and expires
	// the pending requests and machine logins nobody decided in time. It is also how often a serving
	// broker records that it serves: a gap of more than three sweeps between two such records is
	// time no broker was serving, which the broker gives back to every lease still running when the
	// gap began. A shorter gap is given back to nobody, so a long sweep demands a long
	// BROKER_LEASE_SECONDS.
	SweepSeconds int
	// BROKER_DRAIN_SECONDS: how long the broker goes on serving after SIGTERM while answering
	// GET /healthz with 503, so Kubernetes has stopped sending it new requests before it stops
	// accepting them. It is configuration rather than a compiled constant because the right value
	// is the cluster's EndpointSlice propagation time — how long a pod the control plane has
	// marked for deletion keeps receiving traffic — which lives in the deployment's own
	// repository, not this one, and must be tunable there without a new image. Removal from a
	// Service's EndpointSlice starts when the pod's deletion timestamp appears, concurrently with
	// the kubelet beginning termination, so what the drain must outlast is that propagation and
	// not a readiness probe's periodSeconds × failureThreshold, which no longer stands between
	// the pod and the endpoint controller by then; 5 seconds is what this repository's own
	// Dispatch deployment sizes its preStop wait at, for the same reason. 0 is for a local run or
	// a dev stack, where nothing propagates and the wait is pure delay.
	DrainSeconds int
	// BROKER_TRUSTED_PROXY_HEADER: the request header (e.g. X-Forwarded-For) whose last entry, on
	// its last line, the machine-login and secret-reread rate limiters take as the caller's
	// address. Unset, they use the connection's own address, which is right only when nothing
	// proxies the broker. Set it only when every request passes through your own reverse proxy,
	// which appends that entry; otherwise a caller can forge the header and pick its own rate-limit
	// bucket. The last line is read because a proxy that folds the lines into one, appends to the
	// last line, or adds a line of its own leaves its entry at the end of the last line, after any
	// line the client sent. A proxy that appends to the first line and passes a later line the
	// client sent would leave the client's text last, so the setting assumes the proxy is not of
	// that kind; one that sends a single line never is. The broker's edge (BROKER_EDGE_LISTEN_ADDR)
	// does not read it: its
	// buckets key on the second-to-last entry of its one X-Forwarded-For line, the one its load
	// balancer appends for the client.
	TrustedProxyHeader string
}

// The four settings the broker's sign-in needs, each read by its own name: the provider's issuer,
// the client's id, the file holding the client's secret, and the Workspace domain.
const (
	signInIssuerSetting       = "BROKER_SIGNIN_ISSUER"
	signInClientIDSetting     = "BROKER_SIGNIN_CLIENT_ID"
	signInClientSecretSetting = "BROKER_SIGNIN_CLIENT_SECRET_FILE"
	signInDomainSetting       = "BROKER_SIGNIN_DOMAIN"
)

// SignInSettings are those four settings, every one of them required unless BROKER_SIGNIN is
// off. Every message that names them names them in this order.
var SignInSettings = []string{signInIssuerSetting, signInClientIDSetting, signInClientSecretSetting, signInDomainSetting}

// signInSwitchSetting is the one setting that turns the broker's person sign-in off, and
// signInOffValue the one value it takes; unset, the broker signs people in.
const (
	signInSwitchSetting = "BROKER_SIGNIN"
	signInOffValue      = "off"
)

// dispatchSignInSetting turns the broker's Dispatch sign-in on, and dispatchSignInOnValue is the
// one value that does; unset, the broker opens no Dispatch sign-in.
const (
	dispatchSignInSetting = "BROKER_DISPATCH_SIGNIN"
	dispatchSignInOnValue = "on"
)

// signInOffRefuses are the settings BROKER_SIGNIN=off refuses beside it, in the order every
// message naming them uses: the four of the sign-in client, how long a sign-in lasts, the
// audience a person's own device sign-in is traded at, which holds the person to the sign-in's
// domain, and the Workspace's other domains, which are listed beside that domain.
var signInOffRefuses = append(slices.Clone(SignInSettings), "BROKER_SIGNIN_SESSION_SECONDS", "BROKER_SIGNIN_DEVICE_AUDIENCE", workspaceDomainsSetting)

// caPoolName is the shape of BROKER_PROXY_CA_POOL: a pool's resource name and nothing else, each
// part one path segment with no space.
var caPoolName = regexp.MustCompile(`^projects/[^/\s]+/locations/[^/\s]+/caPools/[^/\s]+$`)

// The five settings the broker's model judge needs, each read by its own name: the endpoint it
// calls its model at, the model's id, the audience of the identity token it presents there, the
// Dispatch it reads an issue from, and the file holding its token for that Dispatch. The
// protocol that endpoint speaks has a default, and the service account whose identity token the
// judge presents is optional, so neither is one of them.
const (
	judgeModelURLSetting          = "BROKER_JUDGE_MODEL_URL"
	judgeModelSetting             = "BROKER_JUDGE_MODEL"
	judgeModelAudienceSetting     = "BROKER_JUDGE_MODEL_AUDIENCE"
	judgeDispatchURLSetting       = "BROKER_JUDGE_DISPATCH_URL"
	judgeDispatchTokenFileSetting = "BROKER_JUDGE_DISPATCH_TOKEN_FILE"
	judgeModelProtocolSetting     = "BROKER_JUDGE_MODEL_PROTOCOL"
	judgeModelAccountSetting      = "BROKER_JUDGE_MODEL_ACCOUNT"
)

// JudgeSettings are those five settings, all-or-none: none of them set is a broker with no
// judge, and some of them set refuses the start naming the ones missing. Every message that
// names them names them in this order.
var JudgeSettings = []string{judgeModelURLSetting, judgeModelSetting, judgeModelAudienceSetting, judgeDispatchURLSetting, judgeDispatchTokenFileSetting}

// judgeModelProtocols are the wire protocols BROKER_JUDGE_MODEL_PROTOCOL takes, in the order
// every refusal naming them uses. They are agentloop's four Run kinds — AnthropicMessages,
// OpenAIResponses, OpenAIChat and AzureAnthropic, the Kind constants of
// packages/envoy/agentloop/agentloop.go, where SystemOne is Decide's kind and no Run's — written
// out here rather than imported: agentloop carries the Anthropic, OpenAI, Google and gRPC client
// libraries with it, and config, which every broker command loads before anything else, imports
// none of them. A value added there is added here.
var judgeModelProtocols = []string{"anthropic-messages", "openai-responses", "openai-chat", "azure-anthropic"}

// noUIToken is why BROKER_UI_TOKEN and its file are gone: the routes it authenticated take the
// caller's own Kubernetes ServiceAccount token now.
const noUIToken = "the broker's approval routes take the calling service's own Kubernetes ServiceAccount token, verified against BROKER_K8S_OIDC_ISSUER, so list that account in BROKER_API_ACCOUNTS instead of sharing a bearer with Dispatch's server"

// noDispatchCredential is why the broker's five Dispatch variables are gone: they named a
// Dispatch the broker asked and issued in, which it still does not do. What it reads there now it
// reads under settings of its own: the model judge's read of whether an issue is open and whom a
// Legion pod's issue is assigned to, and the project reads of whether a person may see a project
// and which repositories a project's issues resolve to. So a deployment that still sets one of the
// five is configured for a Dispatch the broker never writes to and a credential it never holds.
const noDispatchCredential = "the broker opens no Dispatch ask and issues nothing in Dispatch; it reads there with two projected ServiceAccount tokens of its own, and writes nothing: its model judge, whether an issue is open and whom a Legion pod's issue is assigned to, at BROKER_JUDGE_DISPATCH_URL (BROKER_JUDGE_DISPATCH_TOKEN_FILE), and its project reads, whether a person may see a project and which repositories a project's issues resolve to, at BROKER_PROJECT_ACCESS_URL (BROKER_PROJECT_ACCESS_TOKEN_FILE)"

// noDatabasePassword is why BROKER_DATABASE_PASSWORD and its placeholder are gone: BROKER_DATABASE_URL
// alone says how the broker signs in.
const noDatabasePassword = "the broker substitutes no password into BROKER_DATABASE_URL: on Amazon RDS it signs in by IAM token (https://cybermonklabs.github.io/legion/broker/operate/#signing-in-to-rds-by-iam-token), and any other database's password goes in the URL itself"

// noRulesFile is why these three variables are gone. They named a file that said who owned each
// secret and at what tier, which the secret's own tags say now. The broker does read a file of
// its own again, BROKER_PROFILES_FILE, but it answers other questions — which profiles a caller
// may ask for and where each one's value may go — so the reason names it rather than letting a
// deployment point the old variables at it.
const noRulesFile = "the broker reads each secret's owner and tier from the secret's own tags under BROKER_SECRETS_PREFIX; the profiles a caller asks for, and where each one's value may go, are BROKER_PROFILES_FILE, and no variable names any other rules file"

// noGrantCap is why BROKER_MAX_GRANT_SECONDS is gone: a request chooses its lifetime with --ttl;
// with none its grant lasts 12 hours, or until the requesting session ends when every requested
// secret carries default-grant=session.
const noGrantCap = "a request's --ttl chooses a shorter grant lifetime, otherwise its grant lasts 12 hours, or until the requesting session ends for a secret tagged default-grant=session"

// noMintTargets is why BROKER_MINT_TARGETS is gone: each secret's type tag names its minter.
const noMintTargets = "the broker no longer reads one list of mint targets; each secret's type tag names the minter it is served by"

// removedVars are environment variables the broker no longer reads. A stale deployment still
// setting one must fail loudly rather than silently running on configuration that means nothing
// any more.
var removedVars = []struct{ name, reason string }{
	{"BROKER_DISPATCH_URL", noDispatchCredential},
	{"BROKER_DISPATCH_TOKEN", noDispatchCredential},
	{"BROKER_DISPATCH_TOKEN_FILE", noDispatchCredential},
	{"BROKER_DISPATCH_PROJECT", noDispatchCredential},
	{"BROKER_ASK_POLL_SECONDS", noDispatchCredential},
	{"BROKER_UI_ORIGIN", "a person approves on the broker's own page, signed in to the broker (BROKER_SIGNIN_*), so the broker checks no WebAuthn origin"},
	{"BROKER_UI_TOKEN", noUIToken},
	{"BROKER_UI_TOKEN_FILE", noUIToken},
	{"BROKER_DATABASE_PASSWORD", noDatabasePassword},
	{"BROKER_RULES_FILE", noRulesFile},
	{"BROKER_RULES_S3_URI", noRulesFile},
	{"BROKER_RULES_RELOAD_SECONDS", noRulesFile},
	{"BROKER_MAX_GRANT_SECONDS", noGrantCap},
	{"BROKER_MINT_TARGETS", noMintTargets},
	{"BROKER_SIGNIN_CLIENT_SECRET", "the broker reads its sign-in client's secret only from the file BROKER_SIGNIN_CLIENT_SECRET_FILE names, so the secret is never in its environment"},
	{"BROKER_ENVOY_TOKEN", noSharedEnvoyBearer},
	{"BROKER_ENVOY_TOKEN_FILE", noSharedEnvoyBearer},
	{"BROKER_AIRLOCK_RULES_FILE", "replaced by BROKER_PROFILES_FILE"},
	{"BROKER_FAKE_SECRETS_FILE", "the memory store replaced the fake secrets file: set BROKER_SECRETS_STORE=memory and BROKER_MEMORY_SECRETS_FILE to the file, whose secrets drop kms_key_id"},
	{"BROKER_LEASE_TEST_SECONDS", "its place is BROKER_TEST_SECOND, which only a broker built with -tags cipher_test_time_unit (the tests' build) takes; a local stack's broker is an ordinary build, so it runs on BROKER_LEASE_SECONDS and the floor that setting is held to"},
}

// NATSCallout is the NATS auth service's settings: Config.NATS documents each.
type NATSCallout struct {
	URLs                                   []string
	SeedFile, IssuerSeedFile, XKeySeedFile string
	// Services is BROKER_NATS_SERVICES, each entry read once at load (ParseNATSServices): the
	// one reading the auth service, the API's edge listeners and every check of Load take.
	Services                    []NATSService
	K8sAudience, GoogleAudience string
	// HoldRead is BROKER_NATS_HOLD_READ: whether the auth service reads the writer hold's row at
	// every decision.
	HoldRead bool
	// HoldSigningKeys is BROKER_NATS_HOLD_SIGNING_KEYS, in the list's order: the operator's public
	// keys, retired ones kept verify-only among them, one of which must have signed every hold row,
	// record and cutover row a route stores and the auth service reads.
	HoldSigningKeys []ed25519.PublicKey
	// HoldPoolSize is BROKER_NATS_HOLD_POOL_SIZE, the connections of the hold read's own pool.
	HoldPoolSize int
	// Account is BROKER_NATS_ACCOUNT as ParseNATSAccount reads it, GlobalNATSAccount when unset.
	Account string
}

// Enabled reports whether the broker runs the auth service.
func (n NATSCallout) Enabled() bool { return len(n.URLs) > 0 }

// noSharedEnvoyBearer is why BROKER_ENVOY_TOKEN and BROKER_ENVOY_TOKEN_FILE are gone.
const noSharedEnvoyBearer = "set BROKER_ENVOY_ACCOUNT_TOKEN_FILE to the broker's own projected ServiceAccount token instead: the listener admits the account it names, and a bearer the broker shared with every other caller of the listener is no longer read"

// serviceAccountEntry is one <service>=<ServiceAccount subject> entry of BROKER_SERVICES or
// BROKER_SERVICE_LOGINS.
type serviceAccountEntry struct{ service, subject string }

// parseServiceAccounts reads setting's whitespace-separated <service>=<ServiceAccount subject>
// entries, the form BROKER_SERVICES and BROKER_SERVICE_LOGINS share, in order. It refuses, naming
// the entry: one not of that form or naming the service policy.OwnerShared; an account the pod
// provider refuses (boot.ParsePodAccount: an address of another form, and a namespace's default
// account, which every pod in that namespace whose spec names no account runs as); and an account
// given twice, since each account proves one service: named for two services, the refusal names
// both; named twice for the same service, it names the account and that service. A service named
// for several accounts is allowed.
func parseServiceAccounts(setting, value string) ([]serviceAccountEntry, error) {
	var entries []serviceAccountEntry
	seen := map[string]string{}
	// entryForm is the setting's own refusal of an entry of another shape, which an account of
	// another provider's form gets too: the setting names pods, so its words are the entry's.
	entryForm := func(text string) error {
		return fmt.Errorf("%s must be <service>=%s entries, each service lowercase letters, digits and hyphens, at most 64, not %s, got %q", setting, boot.PodAccountForm(), policy.OwnerShared, text)
	}
	for _, text := range strings.Fields(value) {
		service, subject, ok := strings.Cut(text, "=")
		if !ok || !record.ValidService(service) || service == policy.OwnerShared {
			return nil, entryForm(text)
		}
		if _, err := boot.ParseServiceAccount(setting, text, subject); err != nil {
			if errors.Is(err, boot.ErrAccountForm) {
				return nil, entryForm(text)
			}
			return nil, err
		}
		if err := bindOnce(seen, setting, subject, service); err != nil {
			return nil, err
		}
		entries = append(entries, serviceAccountEntry{service: service, subject: subject})
	}
	return entries, nil
}

// servicesByAccount keys parseServiceAccounts' entries by account, each answering its service,
// the shape Config.ServicesByAccount and Config.ServiceLogins both hold. No entry, no map: a
// setting left unset reads nil rather than an empty map.
func servicesByAccount(entries []serviceAccountEntry) map[string]string {
	if len(entries) == 0 {
		return nil
	}
	byAccount := make(map[string]string, len(entries))
	for _, entry := range entries {
		byAccount[entry.subject] = entry.service
	}
	return byAccount
}

// parseServiceEnrollers reads setting's whitespace-separated <enroller service>=<pod service>
// entries, the form BROKER_SERVICE_ENROLLERS takes, keyed by the enroller service, each answering
// the pod services its entries list in the order given (Config.ServiceEnrollers). logins and
// services are BROKER_SERVICE_LOGINS' and BROKER_SERVICES' accounts, each answering its service
// (servicesByAccount). It refuses, naming the entry: one not of that form, such as one with no
// "=" or with a second one; an enroller that no login logs in as; and a pod service that no
// BROKER_SERVICES entry binds an account to. The enroller is read from the logins and not from
// BROKER_SERVICES, since a launcher's service need own no pod account. A pair given twice is kept
// once. No entry, no map: a setting left unset, empty or white space alone reads nil.
func parseServiceEnrollers(setting, value string, logins, services map[string]string) (map[string][]string, error) {
	entries := strings.Fields(value)
	if len(entries) == 0 {
		return nil, nil
	}
	loginServices := make(map[string]bool, len(logins))
	for _, service := range logins {
		loginServices[service] = true
	}
	podServices := make(map[string]bool, len(services))
	for _, service := range services {
		podServices[service] = true
	}
	enrollers := make(map[string][]string)
	for _, text := range entries {
		enroller, pod, ok := strings.Cut(text, "=")
		if !ok || !record.ValidService(enroller) || !record.ValidService(pod) {
			return nil, fmt.Errorf("%s must be <enroller service>=<pod service> entries, each service lowercase letters, digits and hyphens, at most 64, got %q", setting, text)
		}
		if !loginServices[enroller] {
			return nil, fmt.Errorf("%s names the enroller service %q, got %q, but no BROKER_SERVICE_LOGINS entry logs in as it; an enroller is a service a launcher logs in as with its own token", setting, enroller, text)
		}
		if !podServices[pod] {
			return nil, fmt.Errorf("%s names the pod service %q, got %q, but no BROKER_SERVICES entry binds an account to it; an enroller enrols the pods of an account BROKER_SERVICES binds", setting, pod, text)
		}
		if !slices.Contains(enrollers[enroller], pod) {
			enrollers[enroller] = append(enrollers[enroller], pod)
		}
	}
	return enrollers, nil
}

// bindOnce records in seen that account proves service, refusing an account seen already, since
// each account proves one service: named for two services, the refusal names both; named twice for
// the same service, it names the account and that service.
func bindOnce(seen map[string]string, setting, account, service string) error {
	if other, twice := seen[account]; twice {
		if other == service {
			return fmt.Errorf("%s names the service account %s twice for %q; each account proves one service, so name it once", setting, account, service)
		}
		return fmt.Errorf("%s names the service account %s for both %q and %q; each account proves one service, so name it once", setting, account, other, service)
	}
	seen[account] = service
	return nil
}

// parsePodRegistrars reads setting's whitespace-separated <registrar account>=<pod account>
// entries, BROKER_POD_REGISTRARS, as the set of pairs the registration route admits. Both
// accounts are ServiceAccount subjects held to the rule BROKER_SERVICE_LOGINS holds its accounts
// to (boot.ParsePodAccount): the registrar is a login account and the
// pod account the subject of a pod's projected token. It refuses, naming setting and the entry:
// one without exactly one "=", an account of any other form (a google: one included), a
// namespace's default account, and a pair given twice. A registrar with several pod accounts, a
// pod account with several registrars and an account paired with itself are each allowed. No
// entries answer nil, as an unset setting does.
func parsePodRegistrars(setting, value string) (api.PodRegistrars, error) {
	var registrars api.PodRegistrars
	for _, text := range strings.Fields(value) {
		registrar, pod, _ := strings.Cut(text, "=")
		if strings.Count(text, "=") != 1 {
			return nil, fmt.Errorf("%s must be <registrar account>=<pod account> entries, each account %s, got %q", setting, boot.PodAccountForm(), text)
		}
		for _, side := range []string{registrar, pod} {
			if _, err := boot.ParseServiceAccount(setting, text, side); err != nil {
				// An account of no form is this setting's own grammar to refuse, which names both
				// sides of the pair; every other refusal is the provider's own words.
				if errors.Is(err, boot.ErrAccountForm) {
					return nil, fmt.Errorf("%s must be <registrar account>=<pod account> entries, each account %s, got %q", setting, boot.PodAccountForm(), text)
				}
				return nil, err
			}
		}
		if registrars.Lists(registrar, pod) {
			return nil, fmt.Errorf("%s names the pair %q twice; name each pair once", setting, text)
		}
		if registrars == nil {
			registrars = api.PodRegistrars{}
		}
		registrars[api.PodRegistrar{Registrar: registrar, Pod: pod}] = struct{}{}
	}
	return registrars, nil
}

// parseSessionAccountPairs reads setting's whitespace-separated <account>=<account> entries, the
// pairs BROKER_SESSION_ACCOUNT_PAIRS lists, in order, each as its two ServiceAccount subjects in
// the order the entry gives them. It refuses, naming the setting and the entry: one that is not
// two accounts joined by one "=" (no "=", a second one, or an empty side); an account that is not
// system:serviceaccount:<namespace>:<name>, or is a namespace's default account
// (podAccountRefusal), since every pod of that namespace whose spec names no account runs as it
// and so would take the names the other account holds; an account paired with itself, which
// pairs nothing and so is a mistake in the setting, most likely the other account mistyped; and
// a pair given twice, in either order, since a pair works both ways and the second entry says
// nothing the first did not. An account may be in several pairs, each its own.
func parseSessionAccountPairs(setting, value string) ([][2]string, error) {
	var pairs [][2]string
	// seen answers each pair given so far, keyed by its two accounts in sorted order so that
	// A=B and B=A are one key, with the entry that gave it.
	seen := map[[2]string]string{}
	for _, text := range strings.Fields(value) {
		a, b, ok := strings.Cut(text, "=")
		if !ok || a == "" || b == "" || strings.Contains(b, "=") {
			return nil, fmt.Errorf("%s must be <account>=<account> entries, two system:serviceaccount:<namespace>:<name> accounts joined by one =, got %q", setting, text)
		}
		for _, account := range []string{a, b} {
			if err := podAccountRefusal(setting, text, account); err != nil {
				return nil, err
			}
		}
		if a == b {
			return nil, fmt.Errorf("%s pairs an account with itself, got %q: a pair is two accounts, each taking the session names the other holds, so name two", setting, text)
		}
		key := [2]string{min(a, b), max(a, b)}
		if first, twice := seen[key]; twice {
			return nil, fmt.Errorf("%s gives the pair %q again as %q: a pair works both ways, so give it once", setting, first, text)
		}
		seen[key] = text
		pairs = append(pairs, [2]string{a, b})
	}
	return pairs, nil
}

// parseServiceAccountSecrets reads setting's whitespace-separated <SECRET NAME>=<account email>
// entries, the deployment's binding of each google-service-account agent secret to the one Google
// service account the broker may mint a token for it, and answers them keyed by secret name, the
// map secrets.GoogleServiceAccount.Accounts and policy.Loader.ServiceAccounts are both filled
// from. Its grammar is its own and not parseServiceAccounts' <service>=<ServiceAccount subject>:
// the name is an agent secret's, held to policy.NameToSlug exactly as BROKER_AZURE_LOGIN_SECRET
// is in Load, and the value is a Google account address, held to
// secrets.ValidServiceAccountEmail, the rule the minter itself applies, so a binding can never
// name an address the minter would refuse and so turn every mint of that secret into
// ErrMintNotBound at release time, where only the deployment could fix it.
//
// It refuses, naming setting and the whole entry text as the other parsers' refusals do: an
// entry not of that form; a name that is no agent-secret name, quoting policy.NameToSlug's own
// refusal; an account that is not a user-managed service account's address; a Google-managed
// service agent (secrets.IsServiceAgent), refused as it is for BROKER_VM_SERVICES, since
// Google's own services run as those accounts and the broker must not be able to impersonate
// one; and one secret named twice, since each secret is bound to one account. One account bound
// to two secrets is allowed, and stays allowed: two secrets may name one account, and only the
// secret name is the key. No entries answer nil, as an unset setting does.
func parseServiceAccountSecrets(setting, value string) (map[string]string, error) {
	var bindings map[string]string
	for _, text := range strings.Fields(value) {
		name, account, ok := strings.Cut(text, "=")
		if !ok {
			return nil, fmt.Errorf("%s must be <SECRET NAME>=<account email> entries, such as GCP_ADMIN=gcp-admin@example-project.iam.gserviceaccount.com, got %q", setting, text)
		}
		if _, err := policy.NameToSlug(name); err != nil {
			return nil, fmt.Errorf("%s names the secret %q, which is %w, got %q: write the name a session asks for, such as GCP_ADMIN, not the secret's store id or its slug", setting, name, err, text)
		}
		if !secrets.ValidServiceAccountEmail(account) {
			return nil, fmt.Errorf("%s must bind each secret to a user-managed Google service account, <account id>@<project id>.iam.gserviceaccount.com in lowercase, which is the only address the minter impersonates, got %q", setting, text)
		}
		if secrets.IsServiceAgent(account) {
			return nil, fmt.Errorf("%s names a Google-managed service agent, got %q: Google's own services run as it and the broker must not be able to impersonate one; bind the secret to a user-managed account of your own", setting, text)
		}
		if bound, twice := bindings[name]; twice {
			return nil, fmt.Errorf("%s names the secret %s twice, bound already to %s, got %q; each secret is bound to one account, so name it once", setting, name, bound, text)
		}
		if bindings == nil {
			bindings = map[string]string{}
		}
		bindings[name] = account
	}
	return bindings, nil
}

// apiAccountEntry is one <caller>=<account> entry of BROKER_API_ACCOUNTS: the caller's name, the
// account as the broker looks it up (a ServiceAccount subject, or a Google account address with
// its tag removed) with its kind, and the entry's text as the setting gave it.
type apiAccountEntry struct {
	caller  string
	account identity.Account
	text    string
}

// parseAPIAccounts reads setting's whitespace-separated <caller>=<account> entries, in order. An
// account written google:<address> is a Google service account, looked up by the email its
// identity token carries; any other is a Kubernetes service account, looked up by the subject
// its projected token carries. It refuses, naming the entry: one of neither form; a namespace's
// default account, as parseServiceAccounts does; a Google account the google provider refuses,
// which is the rule BROKER_VM_SERVICES already holds every Google account to; and an account
// given twice, since each account calls as one caller. Whether the caller's name is one this
// broker knows is its own table's to answer (api.AccountFor).
func parseAPIAccounts(setting, value string) ([]apiAccountEntry, error) {
	var entries []apiAccountEntry
	seen := map[string]string{}
	for _, text := range strings.Fields(value) {
		caller, account, ok := strings.Cut(text, "=")
		if !ok || !record.ValidService(caller) {
			return nil, apiAccountForm(setting, text)
		}
		parsed, err := ParseAccount(setting, text, account)
		if errors.Is(err, boot.ErrAccountForm) {
			return nil, apiAccountForm(setting, text)
		}
		if err != nil {
			return nil, err
		}
		entry := apiAccountEntry{caller: caller, account: parsed, text: text}
		if other, twice := seen[parsed.Address]; twice {
			if other == caller {
				return nil, fmt.Errorf("%s names the account %s twice for %q; each account calls as one caller, so name it once", setting, parsed.Address, caller)
			}
			return nil, fmt.Errorf("%s names the account %s for both %q and %q; each account calls as one caller, so name it once", setting, parsed.Address, other, caller)
		}
		seen[parsed.Address] = caller
		entries = append(entries, entry)
	}
	return entries, nil
}

// ParseAccount reads account, written as a BROKER_API_ACCOUNTS entry writes one, by asking each
// identity provider in rank order (boot.ParseAccount): the first that claims the text answers
// it, with its own refusal for an account of its form that it does not take. An account no
// provider claims is boot.AccountFormError. Every setting that names a caller's account reads it
// here (BROKER_API_ACCOUNTS, and BROKER_NATS_SERVICES through ParseNATSServices), so no setting
// admits an account another refuses.
func ParseAccount(setting, text, account string) (identity.Account, error) {
	return boot.ParseAccount(setting, text, account)
}

// apiAccountForm is the refusal of a BROKER_API_ACCOUNTS entry of no provider's form, which names
// every form this build reads (boot.AccountForms).
func apiAccountForm(setting, text string) error {
	var forms []string
	for _, form := range boot.AccountForms() {
		forms = append(forms, "<caller>="+form)
	}
	return fmt.Errorf("%s must be %s entries, each caller lowercase letters, digits and hyphens, at most 64, got %q", setting, strings.Join(forms, " or "), text)
}

// podAccountRefusal refuses, naming setting and the entry text, an account no BROKER_POD_OPERATORS
// entry, no side of a session account pair and no pod registrar may name: the pod provider's own
// reading (boot.ParsePodAccount), in its words.
func podAccountRefusal(setting, text, account string) error {
	_, err := boot.ParsePodAccount(setting, text, account)
	return err
}

// parsePodOperators reads setting's whitespace-separated <person>=<ServiceAccount subject>
// entries, the accounts BROKER_POD_OPERATORS maps to a person. It answers them keyed by account,
// each answering its person, which is the map Config.PodOperators holds. It cuts each entry at
// its first "=", because the person comes first and no account holds an "=". Each refusal names
// setting and the entry text. It refuses an entry with no "=". It refuses a person that is not a
// lower-case email in record.CanonicalLogin's form, because every login comparison of the broker
// reads that form. It refuses an account podAccountRefusal refuses. It refuses an account given
// twice, because one account acts for one person. A person may have several accounts. No entry
// gives a nil map, as an unset setting does. Load checks the mapped accounts against the other
// settings (mappedAccountRefusal).
func parsePodOperators(setting, value string) (map[string]string, error) {
	var people map[string]string
	for _, text := range strings.Fields(value) {
		person, account, ok := strings.Cut(text, "=")
		if !ok {
			return nil, fmt.Errorf("%s must be <email>=system:serviceaccount:<namespace>:<name> entries, such as ada@example.com=system:serviceaccount:example-ns:ada, got %q", setting, text)
		}
		if record.CanonicalLogin(person) != person || !policy.ValidPersonOwner(person) {
			return nil, fmt.Errorf("%s must name each person by their email in lower case, as they sign in, such as ada@example.com, got %q", setting, text)
		}
		if err := podAccountRefusal(setting, text, account); err != nil {
			return nil, err
		}
		if _, twice := people[account]; twice {
			return nil, fmt.Errorf("%s names the service account %s twice, got %q again; one account acts for one person, so name it once", setting, account, text)
		}
		if people == nil {
			people = map[string]string{}
		}
		people[account] = person
	}
	return people, nil
}

// mappedAccountRefusal refuses an account that BROKER_POD_OPERATORS maps (cfg.PodOperators) when
// another setting gives that account, or its login service, a role that a person's account must
// not have. Load calls it after it reads each setting it checks. Each refusal names the account
// and both settings, and says what to change. It examines the mapped accounts in sorted order, so
// one configuration always gets the same refusal first.
//
// The class is every setting that gives a Kubernetes account a role of its own, a service, a
// caller, a token of its own, a registrar's choice of session names or another account's session
// names, since a mapped account acts for its person and for nothing else. The settings it checks
// are BROKER_SERVICE_LOGINS, BROKER_SERVICES, BROKER_VM_SERVICES, BROKER_EXCHANGE_ACCOUNTS,
// BROKER_POD_REGISTRARS, BROKER_EXCHANGE_READ_ACCOUNTS, BROKER_EXCHANGE_JOB_ACCOUNTS,
// BROKER_API_ACCOUNTS, BROKER_NATS_SERVICES and BROKER_SESSION_ACCOUNT_PAIRS, in the order it
// checks them. A setting that Load reads through getenv on the two configurations of
// TestEveryBrokerSettingLoadReadsIsMarked (the person sign-in on and off, each with every condition
// in front of a read set) fails that test until its author marks it, as giving a Kubernetes
// account a role, beside its refusal here and its row in
// TestPodOperatorsRefusesAMappedAccountAnotherSettingGivesARole, or as giving none. A setting read
// under a condition those configurations do not set, or read other than through getenv, is outside
// the test: the PG* variables pgconn.ParseConfig reads in databaseIAM are the one today. For such a
// setting the class is a convention rather than a rule.
//
// It refuses a mapped account that BROKER_SERVICE_LOGINS does not name, because a mapped account
// logs in with its own token. It refuses a mapped account whose login service a BROKER_SERVICES
// entry names, because a secret could then name that service as its owner. It refuses a mapped
// account that a BROKER_SERVICES entry binds, because a launcher logged in as that service could
// then enrol the person's pods as its own workers (enroll.Service.launches). It refuses a mapped
// account whose login service a BROKER_VM_SERVICES entry names, because cmd/cipherd's serviceNames
// gives the policy loader the services of BROKER_SERVICES and BROKER_VM_SERVICES alike. It refuses
// a mapped account that a BROKER_EXCHANGE_ACCOUNTS entry maps to another person, after it writes
// both people in record.CanonicalLogin's form, or lists with no person, whose tokens act as the
// account itself. It refuses a mapped account that a BROKER_POD_REGISTRARS entry names as its
// registrar (cfg.PodRegistrars), because a registrar chooses the session names that the pods it
// registers exchange under, and each name stays bound to the registrar's account for good
// (oauthstore.Store.RegisterPodSession), so the person's pod would choose the session names other
// pods exchange under. The registration routes refuse a mapped account already (api's
// serviceCaller, 403 PERSON_ACCOUNT), so such an entry could register nothing. A mapped account on
// the pod side of an entry is not refused: a registration of its pod is admitted only under an
// exchange entry that fixes no session (the pod-session policy's 409 SESSION_FIXED), every
// BROKER_EXCHANGE_ACCOUNTS entry for the account names the same person (the refusal above), and
// no BROKER_EXCHANGE_JOB_ACCOUNTS entry names it (the refusal below), so the pod acts for that
// person alone. It refuses a mapped account that a BROKER_EXCHANGE_READ_ACCOUNTS entry names
// (the pod provider's Mentions, ReadOnly), because the exchange would then mint the person's pod a
// read-only token that names that entry's service and no person. It refuses a mapped account that
// a BROKER_EXCHANGE_JOB_ACCOUNTS entry names (the pod provider's Mentions, Job), because the
// exchange would then mint the person's pod a job's token that names the account as its service
// and no person and reaches the entry's projects. It refuses a mapped account that a
// BROKER_API_ACCOUNTS entry names (cfg.APIAccounts), because the named-caller routes it reaches
// act on the caller's word:
// the approval relays take the deciding person's name from the caller, so the person's pod could
// decide any request in any person's name. It refuses a mapped account that a
// BROKER_NATS_SERVICES entry names, because the person's pod would then be answered as that
// entry's service: by the NATS auth service
// (internal/cipher/natscallout) with that entry's service grant and, for an edge-listener entry, also by
// GET /v1/project-repositories with the repositories of the projects the entry lists. It reads
// each entry's account from cfg.NATS.Services, the one parse of that setting (ParseNATSServices),
// which holds the account to ParseAccount's form. It refuses a mapped account that either side of
// a BROKER_SESSION_ACCOUNT_PAIRS pair names (cfg.SessionAccountPairs), because a pair lets one
// account take the session names the other holds. A person's pod login enrols under no session
// name (enroll.Service.podUnderTokenLogin), so a pair moves no enrollment of it, but the session
// names the token exchange binds for the account would cross: the other account could take the
// person's, and the person's pod the other account's.
func mappedAccountRefusal(cfg *Config) error {
	const setting = "BROKER_POD_OPERATORS"
	if len(cfg.PodOperators) == 0 {
		return nil
	}
	// The services the broker's own BROKER_SERVICES names, and the ones every identity provider's
	// settings name (BROKER_VM_SERVICES and BROKER_EXCHANGE_READ_ACCOUNTS today): a person's
	// login service must be none of them, since the broker registers each as an owner a secret
	// may name.
	services := make(map[string]bool, len(cfg.ServicesByAccount))
	for _, service := range cfg.ServicesByAccount {
		services[service] = true
	}
	providerServices := make(map[string]bool)
	for _, service := range cfg.Identity.Services() {
		providerServices[service] = true
	}
	// Each account's BROKER_NATS_SERVICES entries, quoted, in the setting's order: one account may
	// hold an entry for each CONNECT user (NATSService.User), and the refusal names every one, so
	// one change of the setting clears it.
	natsEntries := make(map[identity.Account][]string)
	for _, entry := range cfg.NATS.Services {
		natsEntries[entry.Account] = append(natsEntries[entry.Account], strconv.Quote(entry.Text))
	}
	pairs := make(map[string]string)
	for _, pair := range cfg.SessionAccountPairs {
		for _, side := range pair {
			if _, named := pairs[side]; !named {
				pairs[side] = pair[0] + "=" + pair[1]
			}
		}
	}
	// Each registrar's entry with the first pod account in sort order, so one configuration always
	// names the same entry.
	registrarPods := make(map[string]string, len(cfg.PodRegistrars))
	for pair := range cfg.PodRegistrars {
		if pod, named := registrarPods[pair.Registrar]; !named || pair.Pod < pod {
			registrarPods[pair.Registrar] = pair.Pod
		}
	}
	// Each mapped account as its own provider reads it (boot.ParsePodAccount), so the kind is the
	// one that verifies its token and this function names none.
	for _, account := range slices.Sorted(maps.Keys(cfg.PodOperators)) {
		person := cfg.PodOperators[account]
		// The account as its own provider reads it, so its kind is the kind of the provider that
		// verifies its token and this function names none (boot.ParseAccount).
		podAccount, err := boot.ParseAccount(setting, account+"="+person, account)
		if err != nil {
			return err
		}
		login, listed := cfg.ServiceLogins[account]
		if !listed {
			return fmt.Errorf("%s maps the service account %s to %s, and BROKER_SERVICE_LOGINS does not name it; a mapped account logs in with its own token under a login service of the person's own, so add <service>=%s to BROKER_SERVICE_LOGINS", setting, account, person, account)
		}
		if services[login] {
			return fmt.Errorf("%s maps the service account %s to %s, and BROKER_SERVICES names its login service %q (BROKER_SERVICE_LOGINS); a secret could then name that service as its owner, and a person's login service must grant nothing by itself, so log the account in under a service BROKER_SERVICES does not name", setting, account, person, login)
		}
		if bound, binds := cfg.ServicesByAccount[account]; binds {
			return fmt.Errorf("%s maps the service account %s to %s, and BROKER_SERVICES binds it to the service %q; a launcher logged in as that service would enrol the person's pods as its own workers, with that service's secrets, so take the account out of BROKER_SERVICES or out of %s", setting, account, person, bound, setting)
		}
		if providerServices[login] {
			return fmt.Errorf("%s maps the service account %s to %s, and BROKER_VM_SERVICES names its login service %q (BROKER_SERVICE_LOGINS); the broker registers that setting's services as owners a secret may name, as it does BROKER_SERVICES', and a person's login service must grant nothing by itself, so log the account in under a service BROKER_VM_SERVICES does not name", setting, account, person, login)
		}
		// Everywhere an identity provider's own settings name the account: the service a read
		// entry lists it for, the job list a job entry gives it, and the person an exchange entry
		// maps it to, or none. Each provider answers for its own variables
		// (boot.Settings.Mentions), so a setting added to one is refused here with no change to
		// this function.
		for _, mention := range cfg.Identity.Mentions(podAccount) {
			switch {
			case mention.ReadOnly:
				return fmt.Errorf("%s maps the service account %s to %s, and %s names it as a reader of the service %q; the exchange would mint the person's pod a read-only token that names that service and no person, so take the account out of %s or out of %s", setting, account, person, mention.Variable, mention.Service, mention.Variable, setting)
			case mention.Job.Listed():
				return fmt.Errorf("%s maps the service account %s to %s, and %s names it as a job's account for the projects %s; the exchange would mint the person's pod a job's token that names the account as its service and no person, so take the account out of %s or out of %s", setting, account, person, mention.Variable, mention.Job, mention.Variable, setting)
			case mention.Person == "":
				return fmt.Errorf("%s maps the service account %s to %s, and %s lists it with no person, so its tokens act as the account itself; one account acts for one person or for none, so name the person in %s or take the account out of one of them", setting, account, person, mention.Variable, mention.Variable)
			case record.CanonicalLogin(mention.Person) != record.CanonicalLogin(person):
				return fmt.Errorf("%s maps the service account %s to %s, and %s maps it to %s; one account acts for one person, so map it to the same person in both settings or take it out of one of them", setting, account, person, mention.Variable, mention.Person)
			}
		}
		if pod, registers := registrarPods[account]; registers {
			return fmt.Errorf("%s maps the service account %s to %s, and the BROKER_POD_REGISTRARS entry %q names it as a registrar; a registrar chooses the session names that the pods it registers exchange under, and each name stays bound to the registrar's account for good, so take the account out of BROKER_POD_REGISTRARS as a registrar or out of %s", setting, account, person, account+"="+pod, setting)
		}
		if caller, calls := cfg.APIAccounts[podAccount]; calls {
			return fmt.Errorf("%s maps the service account %s to %s, and BROKER_API_ACCOUNTS names it as the caller %q; that caller's routes act on the caller's word, and the approval relays take the deciding person's name from it, so take the account out of BROKER_API_ACCOUNTS or out of %s", setting, account, person, caller.Name, setting)
		}
		if entries, names := natsEntries[podAccount]; names {
			named := "the BROKER_NATS_SERVICES entry " + entries[0] + " names it; the person's pod would be answered as that service"
			if last := len(entries) - 1; last > 0 {
				named = "the BROKER_NATS_SERVICES entries " + strings.Join(entries[:last], ", ") + " and " + entries[last] + " name it; the person's pod would be answered as each of those services"
			}
			return fmt.Errorf("%s maps the service account %s to %s, and %s, by the NATS auth service with its NATS grant and, for an edge-listener entry, also by GET /v1/project-repositories, so take the account out of BROKER_NATS_SERVICES or out of %s", setting, account, person, named, setting)
		}
		if pair, paired := pairs[account]; paired {
			return fmt.Errorf("%s maps the service account %s to %s, and the BROKER_SESSION_ACCOUNT_PAIRS pair %q names it; a pair lets either account take the session names the other holds, so the session names the token exchange binds for the person's account and for the other account would cross, and a person's account shares no session name with another account, so take the account out of the pair or out of %s", setting, account, person, pair, setting)
		}
	}
	return nil
}

// parseAirlockTestDialAllow reads BROKER_AIRLOCK_TEST_DIAL_ALLOW's whitespace-separated
// <host>:<port> addresses, in order. It refuses, naming the entry: one that is no host and
// port, and one whose port is not a number, since an address the proxy compares a CONNECT
// target against has to be the exact string that target becomes.
func parseAirlockTestDialAllow(value string) ([]string, error) {
	const setting = "BROKER_AIRLOCK_TEST_DIAL_ALLOW"
	var allowed []string
	for _, text := range strings.Fields(value) {
		host, port, err := net.SplitHostPort(text)
		if err != nil || host == "" {
			return nil, fmt.Errorf("%s must be <host>:<port> addresses, got %q", setting, text)
		}
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return nil, fmt.Errorf("%s: %q names no port number", setting, text)
		}
		allowed = append(allowed, text)
	}
	return allowed, nil
}

// parseAirlockTestResolve reads BROKER_AIRLOCK_TEST_RESOLVE's whitespace-separated
// <host>=<address> and <host>=<address>:<port> entries, and answers each host's address and each
// address's port where its entry named one. It refuses, naming the entry: one not of that form,
// one whose address is no IP address, one whose port is 0, and a host named twice, since a host
// has one address here and the second would silently replace the first; and, naming the address,
// an address given two ports, since the dial to it could not tell which one it means.
func parseAirlockTestResolve(value string) (map[string]netip.Addr, map[netip.Addr]uint16, error) {
	const setting = "BROKER_AIRLOCK_TEST_RESOLVE"
	var hosts map[string]netip.Addr
	var ports map[netip.Addr]uint16
	for _, text := range strings.Fields(value) {
		host, address, ok := strings.Cut(text, "=")
		if !ok || host == "" {
			return nil, nil, fmt.Errorf("%s must be <host>=<address> entries, got %q", setting, text)
		}
		var port uint16
		addr, err := netip.ParseAddr(address)
		if err != nil {
			withPort, portErr := netip.ParseAddrPort(address)
			if portErr != nil {
				return nil, nil, fmt.Errorf("%s: %q names no IP address", setting, text)
			}
			if withPort.Port() == 0 {
				return nil, nil, fmt.Errorf("%s: %q names the port 0, which nothing listens on", setting, text)
			}
			addr, port = withPort.Addr(), withPort.Port()
		}
		if _, twice := hosts[host]; twice {
			return nil, nil, fmt.Errorf("%s names the host %s twice; a host resolves to one address here, so name it once", setting, host)
		}
		if hosts == nil {
			hosts = map[string]netip.Addr{}
		}
		addr = netaddr.Canonical(addr)
		hosts[host] = addr
		if port == 0 {
			continue
		}
		if other, named := ports[addr]; named && other != port {
			return nil, nil, fmt.Errorf("%s gives the address %s the ports %d and %d; a dial to it could not tell which one it means", setting, addr, other, port)
		}
		if ports == nil {
			ports = map[netip.Addr]uint16{}
		}
		ports[addr] = port
	}
	return hosts, ports, nil
}

// ParseAirlockClusterRanges reads BROKER_AIRLOCK_CLUSTER_RANGES' comma-separated CIDR prefixes, in
// order, each as its network; spaces around a comma are allowed, and a blank value is none. It
// refuses, naming the element's position and never the element, which could be anything an
// operator pasted: an empty element, one netip.ParsePrefix does not read, and an IPv4-mapped IPv6
// prefix, which no address the proxy checks is ever inside, since the proxy reads every address as
// the IPv4 address it holds. Load reads the setting with it, and `profiles check` its
// --cluster-ranges argument, so both read one form.
func ParseAirlockClusterRanges(value string) ([]netip.Prefix, error) {
	const setting = "BROKER_AIRLOCK_CLUSTER_RANGES"
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	elements := strings.Split(value, ",")
	ranges := make([]netip.Prefix, 0, len(elements))
	for i, element := range elements {
		text := strings.TrimSpace(element)
		if text == "" {
			return nil, fmt.Errorf("%s: element %d is empty; the setting is a comma-separated list of CIDR prefixes such as 34.118.224.0/20", setting, i+1)
		}
		prefix, err := netip.ParsePrefix(text)
		if err != nil {
			return nil, fmt.Errorf("%s: element %d is not a CIDR prefix such as 34.118.224.0/20", setting, i+1)
		}
		if prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("%s: element %d is an IPv4-mapped IPv6 prefix, which no address the proxy checks is ever inside; write it as an IPv4 prefix", setting, i+1)
		}
		ranges = append(ranges, prefix.Masked())
	}
	return ranges, nil
}

// RequireAirlock is the check of the airlock's settings against the profiles file the boot read,
// proxied naming what of it puts a credential behind the proxy: each kind it declares and each
// dpop block, in the file's order (AirlockSubjects). A broker whose file names either but that
// cannot proxy would hold back the value of every secret behind it and release nothing in its
// place, so with any of them the proxy's URL and either the pool each pod gets its intermediate
// from or the mounted pair are required, the refusal naming the ones missing and what needs them,
// and, in a cluster, so are the cluster's own ranges, which no fixed rule of the proxy covers
// (requireClusterRanges). With none, there is no proxy and nothing is required: a deployment that
// serves GitHub Apps through profiles and declares no kind runs no airlock.
func (c Config) RequireAirlock(proxied []string) error {
	if len(proxied) == 0 {
		return nil
	}
	// Each name stays beside the value it names, so the missing list names the settings whose
	// values are empty. With the pool named, the mounted pair is not read, so only the URL is
	// required.
	type setting struct{ name, value string }
	settings := []setting{{"BROKER_AIRLOCK_PROXY_URL", c.AirlockProxyURL}}
	if c.ProxyCAPool == "" {
		settings = append(settings,
			setting{"BROKER_AIRLOCK_CA_CERT_FILE", c.AirlockCACertFile},
			setting{"BROKER_AIRLOCK_CA_KEY_FILE", c.AirlockCAKeyFile},
		)
	}
	var missing []string
	for _, setting := range settings {
		if setting.value == "" {
			missing = append(missing, setting.name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("BROKER_PROFILES_FILE declares %s, so the broker runs the airlock's proxy for them and needs %s, and BROKER_PROXY_CA_POOL or both of %s; missing %s",
			strings.Join(proxied, ", "), "BROKER_AIRLOCK_PROXY_URL", "BROKER_AIRLOCK_CA_CERT_FILE and BROKER_AIRLOCK_CA_KEY_FILE", strings.Join(missing, ", "))
	}
	return requireClusterRanges(c.AirlockClusterRanges, c.kubernetesServiceHost)
}

// TimeUnit is the duration of one "second" for the broker's lease, sweep and boot OAuth secret
// read: TestSecond when set in a test build, otherwise time.Second.
func (c Config) TimeUnit() time.Duration {
	return cmp.Or(c.TestSecond, time.Second)
}

// loadProxyChain holds the proxy chain's settings to their forms: the pool to its resource name,
// the stand-in's URL to an absolute http or https URL, and the renewal margin (margin, which it
// parses into cfg) to a duration of 0 or more. The stand-in and the margin need the pool, since
// without one nothing asks a stand-in or renews. A broker in a cluster refuses each of the
// local stack's three settings: KUBERNETES_SERVICE_HOST set to a non-empty value says it runs in
// one (requireClusterRanges reads it the same way), and a cluster's broker that dialled a
// stand-in, moved its own clock or kept an intermediate to its end would be a deployment no
// operator configured.
func loadProxyChain(cfg *Config, margin string) error {
	margin = strings.TrimSpace(margin)
	if cfg.ProxyCAPool != "" && !caPoolName.MatchString(cfg.ProxyCAPool) {
		return fmt.Errorf("BROKER_PROXY_CA_POOL must be a pool's resource name, projects/<project>/locations/<location>/caPools/<pool>, got %q", cfg.ProxyCAPool)
	}
	for _, setting := range []struct {
		name, value string
	}{
		{"BROKER_PROXY_TEST_CA_URL", cfg.ProxyTestCAURL},
		{"BROKER_PROXY_TEST_CLOCK_OFFSET_FILE", cfg.ProxyTestClockOffsetFile},
		{"BROKER_PROXY_TEST_RENEWAL_MARGIN", margin},
	} {
		if setting.value != "" && cfg.kubernetesServiceHost != "" {
			return fmt.Errorf("%s is for the broker's local stack alone and KUBERNETES_SERVICE_HOST is set, so this broker runs in a cluster; take it out", setting.name)
		}
	}
	if cfg.ProxyTestCAURL != "" {
		if cfg.ProxyCAPool == "" {
			return errors.New("BROKER_PROXY_TEST_CA_URL names where the pool's certificate requests go, and no BROKER_PROXY_CA_POOL names a pool")
		}
		if err := httpURLSetting("BROKER_PROXY_TEST_CA_URL", cfg.ProxyTestCAURL); err != nil {
			return err
		}
	}
	if margin != "" {
		if cfg.ProxyCAPool == "" {
			return errors.New("BROKER_PROXY_TEST_RENEWAL_MARGIN says when a pod asks for its next intermediate, and no BROKER_PROXY_CA_POOL names a pool it asks")
		}
		parsed, err := time.ParseDuration(margin)
		if err != nil || parsed < 0 {
			return fmt.Errorf("BROKER_PROXY_TEST_RENEWAL_MARGIN must be a Go duration of 0 or more, such as 0s or 48h, got %q", margin)
		}
		cfg.ProxyTestRenewalMargin = &parsed
	}
	return nil
}

// AirlockSubjects names what of the profiles file's rules (policy.Profiles.FileRules) puts a
// credential behind the proxy, for RequireAirlock and the boot's choice to bind a proxy port:
// "kind <name>" for each kind, then "dpop block <profile>" for each dpop block, in the file's
// order. A file of neither answers nil.
func AirlockSubjects(rules proxyrules.Rules) []string {
	var subjects []string
	for _, k := range rules.Kinds {
		subjects = append(subjects, "kind "+k.Name)
	}
	for _, b := range rules.Names {
		if b.Inline != nil {
			subjects = append(subjects, "dpop block "+b.Name)
		}
	}
	return subjects
}

// requireClusterRanges is the check of BROKER_AIRLOCK_CLUSTER_RANGES against the cluster a broker
// with the airlock on runs in. KUBERNETES_SERVICE_HOST, which Kubernetes sets in every container
// to the ClusterIP of the cluster's kubernetes Service, says the broker runs in a cluster; empty
// or unset, the broker runs outside one and the ranges are optional. Set to a non-empty value,
// they are required and must hold that address: it is drawn from the cluster's Service range, so
// a list that does not hold it has missed the one range the proxy's fixed rules cannot refuse.
// Each refusal names both variables, and a KUBERNETES_SERVICE_HOST that is no address is not
// quoted.
func requireClusterRanges(ranges []netip.Prefix, serviceHost string) error {
	// Empty or unset is outside a cluster, and nothing else is: any non-empty value is a cluster,
	// a value of spaces among them, which is refused below as a missing setting or as no address.
	if serviceHost == "" {
		return nil
	}
	serviceHost = strings.TrimSpace(serviceHost)
	if len(ranges) == 0 {
		return errors.New("BROKER_AIRLOCK_CLUSTER_RANGES is required: a kind or a dpop block of BROKER_PROFILES_FILE turns the airlock on and KUBERNETES_SERVICE_HOST is set, so the broker runs in a cluster, and its proxy must refuse that cluster's own Service, pod and node ranges, which only this setting names")
	}
	host, err := netip.ParseAddr(serviceHost)
	if err != nil {
		return errors.New("KUBERNETES_SERVICE_HOST is not an IP address, so the broker cannot check that BROKER_AIRLOCK_CLUSTER_RANGES holds the cluster's Service range")
	}
	// The address the proxy reads (netaddr.Canonical): a zone is no part of whether it is inside
	// a range, and the refusal below repeats a parsed address and nothing after a zone's %.
	host = netaddr.Canonical(host)
	named := make([]string, len(ranges))
	for i, own := range ranges {
		if own.Contains(host) {
			return nil
		}
		named[i] = own.String()
	}
	return fmt.Errorf("KUBERNETES_SERVICE_HOST %s is inside no range BROKER_AIRLOCK_CLUSTER_RANGES names (%s): the setting misses the cluster's Service range, and the airlock proxy would dial the cluster's ClusterIPs",
		host, strings.Join(named, ", "))
}

// PrivateUpstream is one entry of BROKER_PROXY_PRIVATE_UPSTREAM: Host, the bound host whose
// allowed requests go to the destination, and URL, the scheme and host (with its port) they go to.
type PrivateUpstream struct {
	Host string
	URL  *url.URL
}

// privateUpstreamSetting is BROKER_PROXY_PRIVATE_UPSTREAM, which its checks name.
const privateUpstreamSetting = "BROKER_PROXY_PRIVATE_UPSTREAM"

// ParsePrivateUpstreams reads BROKER_PROXY_PRIVATE_UPSTREAM's whitespace-separated <host>=<url>
// entries, in the order written, one private destination per bound host; a blank value is none.
// Load reads the setting with it, and `profiles check --private-upstream` reads its flag with it,
// so the two read one form. It refuses, naming the setting and the fault: a host named twice,
// since each bound host has one destination; an entry with no host before its first = or no URL
// after it; text before the first = that holds "/" (a scheme's "://" or a path) or "@" (a user),
// which is a URL written with no <host>= before it rather than a host; a host rulehost.Refusal
// refuses, a "*." pattern or a capital letter, since the proxy compares the host as written with
// one lower-cased CONNECT host; and a URL that does not parse, carries a user, is not http or
// https, names no host, names a port outside 1 to 65535, or has a path other than /, a query or a
// fragment, since the proxy sends each request's own path and query to the URL's scheme, host and
// port alone. No refusal quotes a part of the URL a credential can sit in - its user, its path,
// its query or its fragment - or the URL whole, nor text before the first = that holds a URL's
// user or path: a refusal names the URL's scheme at most, and the start writes it to the broker's
// log.
func ParsePrivateUpstreams(value string) ([]PrivateUpstream, error) {
	var upstreams []PrivateUpstream
	for _, entry := range strings.Fields(value) {
		upstream, err := parsePrivateUpstream(entry)
		if err != nil {
			return nil, err
		}
		for _, earlier := range upstreams {
			if earlier.Host == upstream.Host {
				return nil, fmt.Errorf("%s names the host %s twice; each bound host has one private destination", privateUpstreamSetting, upstream.Host)
			}
		}
		upstreams = append(upstreams, upstream)
	}
	return upstreams, nil
}

// parsePrivateUpstream reads one entry of BROKER_PROXY_PRIVATE_UPSTREAM (ParsePrivateUpstreams).
func parsePrivateUpstream(entry string) (PrivateUpstream, error) {
	const setting = privateUpstreamSetting
	host, raw, _ := strings.Cut(entry, "=")
	if host == "" || raw == "" {
		return PrivateUpstream{}, fmt.Errorf("%s must be <host>=<url> entries, each with a host before its first = and a URL after it", setting)
	}
	// A URL with no <host>= before it, such as http://u:password@10.0.0.5:8766/?a=b, reads as the
	// host "http://u:password@10.0.0.5:8766/?a": its user and password sit in the text, so it is
	// refused here without being quoted, before the host refusals below quote what they refuse.
	if strings.ContainsAny(host, "/@") {
		return PrivateUpstream{}, fmt.Errorf("%s must be <host>=<url> entries: the text before an entry's first = holds a URL's scheme, user or path (a / or an @), so it names no host; the refusal does not repeat it, since a URL's user can be a credential", setting)
	}
	if why := rulehost.Refusal(host); why != "" {
		return PrivateUpstream{}, fmt.Errorf("%s must name a host an airlock proxy block can bind before its =, got %q, which %s", setting, host, why)
	}
	if strings.HasPrefix(host, "*.") || strings.ToLower(host) != host {
		return PrivateUpstream{}, fmt.Errorf("%s must name its host in lower case, with no \"*.\", since the proxy compares it as written with one lower-cased host, got %q", setting, host)
	}
	destination, err := url.Parse(raw)
	switch {
	case err != nil:
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = does not parse", setting)
	case destination.User != nil:
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = carries a user, which the proxy would never send; write the URL as a scheme and a host alone", setting)
	case destination.Scheme != "http" && destination.Scheme != "https":
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = has the scheme %q, and it must be http or https", setting, destination.Scheme)
	case destination.Hostname() == "":
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = names no host", setting)
	case destination.Port() != "" && !portInRange(destination.Port()):
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = names a port outside 1 to 65535, which no dial reaches", setting)
	case destination.Path != "" && destination.Path != "/":
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = has a path; the proxy sends each request's own path, so the URL names none but /", setting)
	case destination.RawQuery != "" || destination.ForceQuery:
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = has a query; the proxy sends each request's own query, so the URL names none", setting)
	case destination.Fragment != "" || strings.Contains(raw, "#"):
		return PrivateUpstream{}, fmt.Errorf("%s: the URL after its = has a fragment, which no request carries; write the URL as a scheme and a host alone", setting)
	}
	return PrivateUpstream{Host: host, URL: destination}, nil
}

// portInRange reports whether port, a URL's port as url.URL.Port answers it (decimal digits),
// names a port from 1 to 65535.
func portInRange(port string) bool {
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number != 0
}

// PrivateUpstreamDialable refuses, naming the setting, a private destination every dial of the
// proxy refuses (proxy.Server.upstreamAddresses), so the broker does not start with a destination
// no request can reach: a URL whose host is an address netaddr.DestinationRefusal refuses on a
// broker of these cluster ranges (BROKER_AIRLOCK_CLUSTER_RANGES) - one in no range a destination
// may be in (private, 100.64.0.0/10 or the ranges), or a loopback, link-local, unspecified,
// multicast, broadcast, 0.0.0.0/8 or cloud metadata server's address, or an IPv6 address that
// carries an IPv4 address - which is the dial's own rule, read here rather than written twice; or
// localhost or a name under .localhost, with or without the root's trailing dot, which resolve to
// loopback alone (RFC 6761, section 6.3). The one exception is the proxy's own:
// BROKER_AIRLOCK_TEST_DIAL_ALLOW naming the URL's host and port, the local stack's way to reach a
// stand-in on loopback, which a production start refuses. A name that resolves elsewhere is the
// dial's to check, since it can resolve differently at each dial. Load runs it for each entry with
// the broker's dial allow and cluster ranges, and `profiles check --private-upstream` through
// it directly with the ranges it is given, or PrivateUpstreamRefusedOnEveryBroker without them.
func PrivateUpstreamDialable(upstream PrivateUpstream, dialAllow []string, clusterRanges []netip.Prefix) error {
	if upstream.URL == nil {
		return nil
	}
	host, port := upstream.URL.Hostname(), upstream.URL.Port()
	if port == "" {
		port = "80"
		if upstream.URL.Scheme == "https" {
			port = "443"
		}
	}
	if slices.Contains(dialAllow, net.JoinHostPort(host, port)) {
		return nil
	}
	addr, err := privateUpstreamAddress(upstream)
	if err != nil || !addr.IsValid() {
		return err
	}
	if why := netaddr.DestinationRefusal(addr, clusterRanges); why != "" {
		return fmt.Errorf("%s: the URL after its = names %s, %s", privateUpstreamSetting, addr, why)
	}
	return nil
}

// PrivateUpstreamRefusedOnEveryBroker is the part of the start's check of a private destination's
// address (PrivateUpstreamDialable) that every broker holds whatever its cluster ranges, which
// `profiles check --private-upstream` makes when it is given no ranges; given them, it makes the
// start's whole check, PrivateUpstreamDialable, with those ranges and no dial exception. It
// refuses, in the start's words and naming the setting, a URL whose host is localhost or a name
// under .localhost, and one whose host is an address netaddr.DestinationNever names. An address
// outside the ranges every broker takes (netaddr.DestinationPrivate) is a destination's only on a
// broker whose BROKER_AIRLOCK_CLUSTER_RANGES hold it, so it answers that address as unjudged, and
// no error, for the caller to say it did not judge the ranges. A host that is a name is the dial's
// to check at each dial, as at the start, and answers nothing.
func PrivateUpstreamRefusedOnEveryBroker(upstream PrivateUpstream) (unjudged netip.Addr, err error) {
	addr, err := privateUpstreamAddress(upstream)
	if err != nil || !addr.IsValid() {
		return netip.Addr{}, err
	}
	if why := netaddr.DestinationNever(addr); why != "" {
		return netip.Addr{}, fmt.Errorf("%s: the URL after its = names %s, %s", privateUpstreamSetting, addr, why)
	}
	if !netaddr.DestinationPrivate(addr) {
		return addr, nil
	}
	return netip.Addr{}, nil
}

// privateUpstreamAddress is the part of the start's check of a destination's host that reads no
// setting: the refusal of localhost and of a name under .localhost, with or without the root's
// trailing dot, which resolve to loopback alone (RFC 6761, section 6.3); and the address of a URL
// whose host is an address, as netaddr.Canonical reads it, or the zero address for no destination
// and for a host that is a name, which is the dial's to check.
func privateUpstreamAddress(upstream PrivateUpstream) (netip.Addr, error) {
	if upstream.URL == nil {
		return netip.Addr{}, nil
	}
	host := upstream.URL.Hostname()
	if name := strings.ToLower(strings.TrimSuffix(host, ".")); name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return netip.Addr{}, fmt.Errorf("%s: the URL after its = names the host %s, which resolves to loopback, an address the airlock never dials", privateUpstreamSetting, host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return netaddr.Canonical(addr), nil
	}
	return netip.Addr{}, nil
}

// profilesFileSetting is BROKER_PROFILES_FILE, which the dpop block checks name as the file the
// dpop blocks come from.
const profilesFileSetting = "BROKER_PROFILES_FILE"

// MintedEntryRules is every rule of the dpop blocks that the profiles file alone decides, over its
// rules (policy.Profiles.FileRules), where each dpop block is a binding with an inline rule of way
// dpop. Each such block is a capability the broker mints and holds (requests.MintedKind), whose
// token goes to every host the block binds, with a DPoP proof of the broker's own key. So each
// binds one exact host and no "*." name, has a non-empty allow list, the one list that holds every
// request of its grant, none of whose entries names the path prefix "" or "/", which is every
// path; is carried in the Authorization header alone (a block naming no headers carries the
// default, Authorization); and no kind binds its host (proxyrules.HostBound, so a "*." host over it
// counts), so that every request that reaches that host through the proxy is a minted grant's,
// held to its allow list. Two dpop blocks may share one host, each its own capability. The boot
// runs it through ProxyMintedRules, and `profiles check` runs it whatever its arguments.
func MintedEntryRules(rules proxyrules.Rules) error {
	for _, entry := range rules.Names {
		block := entry.Inline
		if block == nil || entry.Way != proxyrules.WayDPoP {
			continue
		}
		switch {
		case len(block.Hosts) != 1 || strings.HasPrefix(block.Hosts[0], "*."):
			return fmt.Errorf("the profile %s of %s is of kind %s and must bind one exact host and no `*.` name, since the token the broker mints for its grant goes to every host it binds; it binds %q", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP, block.Hosts)
		case len(block.Allow) == 0:
			return fmt.Errorf("the profile %s of %s is of kind %s and must have a non-empty allow list, the one list that holds every request of its grant, and it has none", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP)
		}
		for _, allow := range block.Allow {
			if allow.PathPrefix == "" || allow.PathPrefix == "/" {
				return fmt.Errorf("the profile %s of %s is of kind %s and allows %s on the path prefix %q, which is every path of its host: each allow entry names the routes its grant needs", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP, allow.Method, allow.PathPrefix)
			}
		}
		if headers := block.HeaderNames(); len(headers) != 1 || fold.ASCII(headers[0]) != "authorization" {
			return fmt.Errorf("the profile %s of %s is of kind %s and must be carried in the Authorization header alone, and it names the headers %q", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP, headers)
		}
		host := fold.ASCII(block.Hosts[0])
		for _, kind := range rules.Kinds {
			if proxyrules.HostBound(kind.Hosts, host) {
				return fmt.Errorf("the kind %s of %s binds %s, the host of the profile %s of kind %s: no kind may bind a host a minted capability's token goes to, so that the minted grant's allow list holds every request there", kind.Name, profilesFileSetting, host, entry.Name, policy.ProxyBlockKindDPoP)
			}
		}
	}
	return nil
}

// ProxyMintedRules is the start check of the dpop blocks: MintedEntryRules, then the private
// destinations' part (BROKER_PROXY_PRIVATE_UPSTREAM). cmd/cipherd runs it on every broker with a
// profiles file, whatever capabilities it grants itself: every broker with an airlock port serves
// every minted grant of the database it shares and mints that grant's token, so a pod that grants
// none still sends a token, and a DPoP proof of its own key, to every host a dpop block binds.
//
// A dpop block is held to the one place its service is named. No broker setting names a service's
// public URL; a private destination names the service's address inside the cluster, and the proxy
// sends every allowed request of that destination's host there and nowhere a name resolves to. So
// every dpop block binds one destination's host, dpop blocks need a destination, and each
// destination needs a dpop block that binds its host, since it takes such blocks' allowed requests
// alone. With no destination and no dpop block, any rules pass. The refusal names the setting or
// the profile and what is wrong. The caller reads the profiles file; Load reads none.
func ProxyMintedRules(rules proxyrules.Rules, upstreams []PrivateUpstream) error {
	if err := MintedEntryRules(rules); err != nil {
		return err
	}
	bound := map[string]bool{}
	for _, upstream := range upstreams {
		bound[upstream.Host] = false
	}
	for _, entry := range rules.Names {
		if entry.Inline == nil || entry.Way != proxyrules.WayDPoP {
			continue
		}
		host := fold.ASCII(entry.Inline.Hosts[0])
		if _, named := bound[host]; !named {
			if len(upstreams) == 0 {
				return fmt.Errorf("the profile %s of %s is of kind %s and binds %s, and %s is unset: a dpop block's host must be a private destination's, the one setting that names where its service is, so the token the broker mints goes to that service's own address and nowhere a name resolves to", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP, host, privateUpstreamSetting)
			}
			return fmt.Errorf("the profile %s of %s is of kind %s and binds %s, which no entry of %s names: a dpop block's host must be a private destination's, so the token the broker mints goes to that service's own address and nowhere a name resolves to", entry.Name, profilesFileSetting, policy.ProxyBlockKindDPoP, host, privateUpstreamSetting)
		}
		bound[host] = true
	}
	for _, upstream := range upstreams {
		if !bound[upstream.Host] {
			return fmt.Errorf("%s names the host %s, and no profile of %s of kind %s binds it: a private destination takes the allowed requests of dpop blocks alone", privateUpstreamSetting, upstream.Host, profilesFileSetting, policy.ProxyBlockKindDPoP)
		}
	}
	return nil
}

// ResultsEntryRules is the results capability's own part of the start check, beside
// ProxyMintedRules, which holds its block as it holds every dpop block (one exact host, a private
// destination's, an allow list, Authorization alone, no kind on its host): result entries
// (BROKER_EXCHANGE_RESULT_WORKFLOWS, resultWorkflows) need the profile oauthwire.AirlockResultsName,
// since each result entry's run is granted a placeholder its block carries. The refusal names
// BROKER_PROFILES_FILE, the profile and BROKER_EXCHANGE_RESULT_WORKFLOWS. The profile's shape, a
// name and a proxy block of kind dpop, is the profiles parser's one rule (policy.ParseProfiles),
// which refuses any other shape before a rule is built, so no check here repeats it. cmd/cipherd
// runs it before ProxyMintedRules.
func ResultsEntryRules(rules proxyrules.Rules, resultWorkflows bool) error {
	name := oauthwire.AirlockResultsName
	if resultWorkflows && rules.Lookup(name) == nil {
		return fmt.Errorf("BROKER_EXCHANGE_RESULT_WORKFLOWS needs the profile %s, and %s holds no profile of that name", name, profilesFileSetting)
	}
	return nil
}

// MintedEntryDigest is the digest a minted grant records of the entry it was made under and that a
// broker compares with its own before it mints the grant's token (requests.MintedKind.EntryDigest):
// the SHA-256, in hex, of the dpop block's own digest (policy.Profiles.Digest), a newline, and the
// scheme and host of the private destination of the block's host as one URL prefix. It is in it because the
// token goes to the destination's address, not the bound host's, so a broker on the same database
// with the same block and another destination serves none of the grant. The URL holds no
// credential (ParsePrivateUpstreams refuses a user, a path, a query and a fragment), and only the
// hash is stored. It is "" for a block the profiles hold no digest of, or with no destination: a
// broker whose kind has no digest serves no grant of it.
func MintedEntryDigest(profileDigest string, upstream PrivateUpstream) string {
	if profileDigest == "" || upstream.URL == nil {
		return ""
	}
	sum := sha256.Sum256([]byte(profileDigest + "\n" + upstream.URL.Scheme + "://" + upstream.URL.Host))
	return hex.EncodeToString(sum[:])
}

// parseAirlockTestHost reads a test-only host the proxy compares exactly against a request's
// lower-case connection host. It refuses names an airlock rule cannot bind, wildcard names
// that are not one host, and names with capital letters that would never compare equal.
func parseAirlockTestHost(setting, value string) (string, error) {
	host := strings.TrimSpace(value)
	if host == "" {
		return "", nil
	}
	if why := rulehost.Refusal(host); why != "" {
		return "", fmt.Errorf("%s must be a host name that an airlock rules entry can bind, got %q, which %s", setting, host, why)
	}
	if strings.HasPrefix(host, "*.") || strings.ToLower(host) != host {
		return "", fmt.Errorf("%s must be a host name in lower case, with no \"*.\", since the proxy compares it as written with one lower-cased host, got %q", setting, host)
	}
	return host, nil
}

// onOffSetting reads an on/off setting: the local stack's test-only switches, the airlock's two
// and the judge's one, and BROKER_HOLD_REQUIRES_DEADLINE. Unset is off, and anything
// strconv.ParseBool does not read is refused rather than taken as off, since a misspelled value
// would otherwise turn a negative control into the ordinary run it is meant to be compared
// against, or serve an IAP deployment's people on answers that name no deadline.
func onOffSetting(setting, value string) (bool, error) {
	text := strings.TrimSpace(value)
	if text == "" {
		return false, nil
	}
	on, err := strconv.ParseBool(text)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false, got %q", setting, text)
	}
	return on, nil
}

// parseTestDuration reads a test-only duration setting, name, whose value raw is set: a Go
// duration, white space around it ignored, from 1ms to most, and anything else refused naming
// the setting, both bounds and raw as given.
func parseTestDuration(name, raw string, most time.Duration) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d < time.Millisecond || d > most {
		return 0, fmt.Errorf("%s must be a Go duration between 1ms and %s, got %q", name, most, raw)
	}
	return d, nil
}

// databasePasswordPlaceholder is the removed BROKER_DATABASE_PASSWORD's placeholder. Load refuses a
// BROKER_DATABASE_URL that names it, as it refuses the variable, rather than sign in with it as a
// literal password.
const databasePasswordPlaceholder = "${BROKER_DATABASE_PASSWORD}"

// rdsHostSuffix ends every Amazon RDS endpoint's host name, the hosts RDS IAM auth tokens sign in
// to.
const rdsHostSuffix = ".rds.amazonaws.com"

// databaseIAM reports whether databaseURL signs in by RDS IAM auth tokens: a postgres:// URL that
// names a user (in its user info or its query) and whose host is an RDS endpoint, for which pgx
// finds no password, whether in the URL or beneath it, from PGPASSWORD or a passfile. Such a URL
// is refused, naming the host and never the URL, unless pgx reads it as that one host alone,
// verified: sslmode=verify-full, which checks the server's certificate and that it names the
// host, against the roots an sslrootcert file holds. sslmode=require encrypts and verifies
// nothing (pgx sets InsecureSkipVerify), and verify-ca checks no name, so either would hand a
// 15-minute password to whoever answers on the path; sslrootcert=system verifies against the
// system trust store, which holds no RDS CA, so every sign-in would fail. Every other URL
// connects as given.
func databaseIAM(databaseURL string) (bool, error) {
	parsed, err := url.Parse(databaseURL)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		return false, nil
	}
	query := parsed.Query()
	if parsed.User.Username() == "" && query.Get("user") == "" {
		return false, nil
	}
	if _, hasPassword := parsed.User.Password(); hasPassword || query.Has("password") {
		return false, nil
	}
	var host string
	for _, named := range append(strings.Split(parsed.Host, ","), strings.Split(query.Get("host"), ",")...) {
		hostname := named
		if h, _, err := net.SplitHostPort(named); err == nil {
			hostname = h
		}
		if strings.HasSuffix(strings.ToLower(hostname), rdsHostSuffix) {
			host = hostname
			break
		}
	}
	if host == "" {
		return false, nil
	}
	refuse := func(why string) (bool, error) {
		return false, fmt.Errorf("BROKER_DATABASE_URL signs in to %s by RDS IAM token, a password to the database for 15 minutes, so it must verify that host: name it alone, with sslmode=verify-full and an sslrootcert file (the broker image ships the RDS CA bundle at /etc/ssl/rds/global-bundle.pem); %s", host, why)
	}
	conn, err := pgconn.ParseConfig(databaseURL)
	if err != nil {
		// A ParseConfigError's own text quotes the URL; what it wraps says what was wrong.
		var parseErr *pgconn.ParseConfigError
		if errors.As(err, &parseErr) && errors.Unwrap(parseErr) != nil {
			err = errors.Unwrap(parseErr)
		} else {
			err = errors.New("its connection settings do not parse")
		}
		return refuse("pgx cannot read it: " + err.Error())
	}
	// pgx signs in with the password it reads, which net/url can miss: a query pair holding a ';'
	// (net/url drops it), PGPASSWORD, or a passfile entry. A connection that has one signs in with
	// it, as given.
	if conn.Password != "" {
		return false, nil
	}
	// pgx tries the primary and then each fallback in turn: another host is a fallback, and so is
	// the plaintext retry sslmode=prefer (pgx's default) makes. Every attempt must be to the host,
	// verified.
	attempts := []*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}
	attempts = append(attempts, conn.Fallbacks...)
	for _, attempt := range attempts {
		if !strings.EqualFold(attempt.Host, host) {
			return refuse("it names another host too")
		}
	}
	for _, attempt := range attempts {
		if attempt.TLSConfig == nil || attempt.TLSConfig.InsecureSkipVerify || attempt.TLSConfig.ServerName != attempt.Host {
			return refuse("its sslmode is not verify-full")
		}
		if attempt.TLSConfig.RootCAs == nil {
			return refuse("it names no sslrootcert")
		}
	}
	// sslrootcert=system, from the URL or PGSSLROOTCERT, gives pgx Go's system root pool, which
	// holds no RDS CA, so the broker would boot and then fail every sign-in's TLS handshake. A
	// file holding exactly the system roots reads the same and fails the same way.
	if system, err := x509.SystemCertPool(); err == nil && conn.TLSConfig.RootCAs.Equal(system) {
		return refuse("its sslrootcert is the system trust store (sslrootcert=system), which holds no RDS CA, so every sign-in would fail")
	}
	return true, nil
}

// secondPrefixRefusal refuses BROKER_SECRETS_SECOND_PREFIX, second, beside BROKER_SECRETS_PREFIX,
// prefix, naming the setting and the rule it breaks, and answers nil for an empty one, the
// default. The store's registry entry has already held both to the store's own rules
// (Backend.ParseConfig): whether it reads a second prefix at all, and of what form. What is left
// is what any store's two prefixes must keep: the second is not prefix itself, since a move goes
// between two prefixes; and neither of the two starts with the other, since a secret under the
// longer one is under both, so its source would count under either.
func secondPrefixRefusal(prefix, second string) error {
	if second == "" {
		return nil
	}
	switch {
	case second == prefix:
		return fmt.Errorf("BROKER_SECRETS_SECOND_PREFIX is BROKER_SECRETS_PREFIX itself, %q: it is the other prefix of a store move, the one the move leaves or reaches, so name that one, or unset it", second)
	case strings.HasPrefix(second, prefix) || strings.HasPrefix(prefix, second):
		return fmt.Errorf("BROKER_SECRETS_SECOND_PREFIX %q and BROKER_SECRETS_PREFIX %q nest, as one starts with the other: a secret under the longer one is under both, so its source would count under either; choose two prefixes neither of which starts with the other", second, prefix)
	}
	return nil
}

// httpURLSetting refuses a setting whose value is no absolute http or https URL, naming the
// setting and quoting the value with its own credentials and query taken out (redact.URL). The
// settings held to this form are a page a machine opens in a browser, a proxy a command dials,
// and the two the judge calls — its model's endpoint and its Dispatch — and none of them works
// at all as a bare host and port.
func httpURLSetting(name, value string) error {
	if parsed, err := url.Parse(value); err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%s must be an absolute http(s) URL: %q", name, redact.URL(value))
	}
	return nil
}

// databasePlaceholderNamed refuses a BROKER_DATABASE_URL that names the removed
// BROKER_DATABASE_PASSWORD's placeholder rather than signing in with it as a literal password.
// Load and LoadDatabase share the refusal by name, so the broker and a subcommand refuse one
// URL in one set of words.
func databasePlaceholderNamed(databaseURL string) error {
	if strings.Contains(databaseURL, databasePasswordPlaceholder) {
		return fmt.Errorf("BROKER_DATABASE_URL names the removed %s placeholder; %s", databasePasswordPlaceholder, noDatabasePassword)
	}
	return nil
}

// requiredSetting refuses a setting left empty or blank, in the words every required setting is
// refused in.
func requiredSetting(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s is required", name)
	}
	return nil
}

// LoadDatabase reads the one thing that says which database the broker uses and how it signs in
// to it, BROKER_DATABASE_URL, and answers a Config carrying it and the DatabaseIAM it implies,
// with every other field its zero value. It is what a subcommand that only reads and writes the
// database runs on (cmd/cipherd's revoke-dispatch-signins, a rollback step an operator takes with
// no sign-in, secret store or public URL setting to hand, signing in as the server does), and it
// refuses that URL exactly as Load does: the removed password placeholder, an empty value, and an
// RDS IAM URL that does not verify its one host (databaseIAM).
func LoadDatabase(getenv func(string) string) (Config, error) {
	cfg := Config{DatabaseURL: getenv("BROKER_DATABASE_URL")}
	if err := databasePlaceholderNamed(cfg.DatabaseURL); err != nil {
		return Config{}, err
	}
	if err := requiredSetting("BROKER_DATABASE_URL", cfg.DatabaseURL); err != nil {
		return Config{}, err
	}
	var err error
	if cfg.DatabaseIAM, err = databaseIAM(cfg.DatabaseURL); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// lookupStore is the store registry Load reads the store BROKER_SECRETS_STORE names from
// (secretstore/backends). A test swaps it for a build without the default store.
var lookupStore = backends.Lookup

func Load(getenv func(string) string) (Config, error) {
	for _, removed := range removedVars {
		if getenv(removed.name) != "" {
			return Config{}, fmt.Errorf("%s is removed; %s", removed.name, removed.reason)
		}
	}
	if err := databasePlaceholderNamed(getenv("BROKER_DATABASE_URL")); err != nil {
		return Config{}, err
	}
	// The switch is read first, so off beside a sign-in setting is refused as that, before any
	// refusal of the setting on its own (BROKER_SIGNIN_DEVICE_AUDIENCE's, below) could name a
	// gap the operator never meant to fill.
	signInOff, err := parseSignInSwitch(getenv)
	if err != nil {
		return Config{}, err
	}
	gitHubAppFieldOff, err := parseGitHubAppField(getenv(gitHubAppFieldSetting))
	if err != nil {
		return Config{}, err
	}
	gitHubAppFieldRequesters, err := parseGitHubAppFieldRequesters(getenv(gitHubAppFieldRequestersSetting))
	if err != nil {
		return Config{}, err
	}
	gitHubAppFieldSecrets, err := parseGitHubAppFieldSecrets(getenv(gitHubAppFieldSecretsSetting))
	if err != nil {
		return Config{}, err
	}
	dispatchSignIn, err := parseDispatchSignIn(getenv(dispatchSignInSetting))
	if err != nil {
		return Config{}, err
	}
	uppercaseNamesOff, err := parseUppercaseNames(getenv(uppercaseNamesSetting))
	if err != nil {
		return Config{}, err
	}
	cfg := Config{
		ListenAddr:                orDefault(getenv("BROKER_LISTEN_ADDR"), "127.0.0.1:13380"),
		MetricsListenAddr:         orDefault(getenv("BROKER_METRICS_LISTEN_ADDR"), "127.0.0.1:13382"),
		DatabaseURL:               getenv("BROKER_DATABASE_URL"),
		PublicURL:                 getenv("BROKER_PUBLIC_URL"),
		MachineLoginURL:           strings.TrimSpace(getenv("BROKER_MACHINE_LOGIN_URL")),
		DispatchSignIn:            dispatchSignIn,
		EdgeListenAddr:            strings.TrimSpace(getenv("BROKER_EDGE_LISTEN_ADDR")),
		EdgeURL:                   strings.TrimSpace(getenv("BROKER_EDGE_URL")),
		EdgeMachineLoginURL:       strings.TrimSpace(getenv("BROKER_EDGE_MACHINE_LOGIN_URL")),
		ProfilesFile:              getenv("BROKER_PROFILES_FILE"),
		AirlockListenAddr:         orDefault(getenv("BROKER_AIRLOCK_LISTEN_ADDR"), "127.0.0.1:13381"),
		AirlockProxyURL:           strings.TrimSpace(getenv("BROKER_AIRLOCK_PROXY_URL")),
		AirlockCACertFile:         strings.TrimSpace(getenv("BROKER_AIRLOCK_CA_CERT_FILE")),
		AirlockCAKeyFile:          strings.TrimSpace(getenv("BROKER_AIRLOCK_CA_KEY_FILE")),
		ProxyCAPool:               strings.TrimSpace(getenv("BROKER_PROXY_CA_POOL")),
		ProxyReleaseRootsFile:     strings.TrimSpace(getenv("BROKER_PROXY_RELEASE_ROOTS_FILE")),
		ProxyTestCAURL:            strings.TrimSpace(getenv("BROKER_PROXY_TEST_CA_URL")),
		ProxyTestClockOffsetFile:  strings.TrimSpace(getenv("BROKER_PROXY_TEST_CLOCK_OFFSET_FILE")),
		AirlockTestGitHubAPIBase:  strings.TrimSpace(getenv("BROKER_AIRLOCK_TEST_GITHUB_API_BASE")),
		AirlockTestGoogleTokenURL: strings.TrimSpace(getenv("BROKER_AIRLOCK_TEST_GOOGLE_TOKEN_URL")),
		AirlockTestUpstreamCAFile: strings.TrimSpace(getenv("BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE")),
		JudgeModelURL:             strings.TrimSpace(getenv("BROKER_JUDGE_MODEL_URL")),
		JudgeModel:                strings.TrimSpace(getenv("BROKER_JUDGE_MODEL")),
		JudgeModelProtocol:        orDefault(getenv("BROKER_JUDGE_MODEL_PROTOCOL"), "anthropic-messages"),
		JudgeModelAudience:        strings.TrimSpace(getenv("BROKER_JUDGE_MODEL_AUDIENCE")),
		JudgeModelAccount:         strings.TrimSpace(getenv(judgeModelAccountSetting)),
		JudgeDispatchURL:          strings.TrimSpace(getenv("BROKER_JUDGE_DISPATCH_URL")),
		JudgeDispatchTokenFile:    strings.TrimSpace(getenv("BROKER_JUDGE_DISPATCH_TOKEN_FILE")),
		ProjectAccessURL:          strings.TrimRight(strings.TrimSpace(getenv("BROKER_PROJECT_ACCESS_URL")), "/"),
		ProjectAccessTokenFile:    strings.TrimSpace(getenv("BROKER_PROJECT_ACCESS_TOKEN_FILE")),
		AzureTokenFile:            orDefault(getenv("BROKER_AZURE_TOKEN_FILE"), secrets.DefaultAzureTokenFile),
		AzureLoginSecret:          getenv("BROKER_AZURE_LOGIN_SECRET"),
		EnvoyURL:                  getenv("BROKER_ENVOY_URL"),
		TrustedProxyHeader:        getenv("BROKER_TRUSTED_PROXY_HEADER"),
		SignInOff:                 signInOff,
		GitHubAppFieldOff:         gitHubAppFieldOff,
		GitHubAppFieldRequesters:  gitHubAppFieldRequesters,
		GitHubAppFieldSecrets:     gitHubAppFieldSecrets,
		UppercaseNamesOff:         uppercaseNamesOff,
	}
	// The local stack's test-only settings, the airlock's and the judge's: each is read
	// whatever the rules file says, since the two minter bases are read with no airlock at all.
	// cmd/cipherd refuses every one of them on a production start; what is refused here is a
	// value the broker could not act on.
	// The anthropic-federation minter's two stand-ins are read as given, as the GitHub and Google
	// minter bases above are: a URL no exchange can be made at fails that release, at the minter.
	cfg.AirlockTestAnthropicTokenURL = strings.TrimSpace(getenv("BROKER_AIRLOCK_TEST_ANTHROPIC_TOKEN_URL"))
	cfg.AirlockTestIAMCredentialsURL = strings.TrimSpace(getenv("BROKER_AIRLOCK_TEST_IAM_CREDENTIALS_URL"))
	var testSwitchErr error
	if cfg.AirlockTestDialAllow, testSwitchErr = parseAirlockTestDialAllow(getenv("BROKER_AIRLOCK_TEST_DIAL_ALLOW")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AirlockTestResolve, cfg.ProxyTestDialPorts, testSwitchErr = parseAirlockTestResolve(getenv("BROKER_AIRLOCK_TEST_RESOLVE")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AirlockTestKeepValues, testSwitchErr = onOffSetting("BROKER_AIRLOCK_TEST_KEEP_VALUES", getenv("BROKER_AIRLOCK_TEST_KEEP_VALUES")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AirlockTestNoKind, testSwitchErr = onOffSetting("BROKER_AIRLOCK_TEST_NO_KIND", getenv("BROKER_AIRLOCK_TEST_NO_KIND")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AirlockTestAzureAuthority, testSwitchErr = parseAirlockTestHost("BROKER_AIRLOCK_TEST_AZURE_AUTHORITY", getenv("BROKER_AIRLOCK_TEST_AZURE_AUTHORITY")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AirlockTestGitHubAPIHost, testSwitchErr = parseAirlockTestHost("BROKER_AIRLOCK_TEST_GITHUB_API_HOST", getenv("BROKER_AIRLOCK_TEST_GITHUB_API_HOST")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.JudgeTestSkipChecks, testSwitchErr = onOffSetting("BROKER_JUDGE_TEST_SKIP_CHECKS", getenv("BROKER_JUDGE_TEST_SKIP_CHECKS")); testSwitchErr != nil {
		return Config{}, testSwitchErr
	}
	if cfg.AzureLoginSecret != "" {
		if _, err := policy.NameToSlug(cfg.AzureLoginSecret); err != nil {
			return Config{}, fmt.Errorf("BROKER_AZURE_LOGIN_SECRET: %w", err)
		}
	}
	// The store comes from the registry; each store parses its own variables (ParseConfig, below)
	// and every other store's are refused, so a deployment moved between stores cannot keep the
	// old store's settings and silently mean nothing by them.
	storeName := getenv("BROKER_SECRETS_STORE")
	backend, err := lookupStore(orDefault(getenv("BROKER_SECRETS_STORE"), secretstore.DefaultName))
	if err != nil {
		if storeName == "" {
			return Config{}, fmt.Errorf("BROKER_SECRETS_STORE is unset, and this build holds no %s store, the default", secretstore.DefaultName)
		}
		return Config{}, err
	}
	for _, other := range backends.All() {
		if other.Name() == backend.Name() {
			continue
		}
		for _, variable := range other.Variables() {
			if getenv(variable) != "" {
				return Config{}, fmt.Errorf("%s is not read with BROKER_SECRETS_STORE=%s; it is a variable of BROKER_SECRETS_STORE=%s", variable, backend.Name(), other.Name())
			}
		}
	}
	secretsPrefix := getenv("BROKER_SECRETS_PREFIX")
	for _, req := range []struct{ name, value string }{
		{"BROKER_DATABASE_URL", cfg.DatabaseURL}, {"BROKER_PUBLIC_URL", cfg.PublicURL},
		{"BROKER_SECRETS_PREFIX", secretsPrefix},
	} {
		if err := requiredSetting(req.name, req.value); err != nil {
			return Config{}, err
		}
	}
	if cfg.DatabaseIAM, err = databaseIAM(cfg.DatabaseURL); err != nil {
		return Config{}, err
	}
	// publicURL is BROKER_PUBLIC_URL parsed, held to an absolute URL with no path here and to an
	// http or https scheme by Load's last check.
	publicURL, parseErr := url.Parse(cfg.PublicURL)
	if parseErr != nil || publicURL.Scheme == "" || publicURL.Host == "" || publicURL.Path != "" {
		return Config{}, fmt.Errorf("BROKER_PUBLIC_URL must be an absolute URL with no path: %q", redact.URL(cfg.PublicURL))
	}
	// Optional, and still held to its form when it is given: a page the broker cannot build an
	// absolute URL for is a verification_uri no machine could follow, which is worse than the
	// device grant the broker simply does not serve when the setting is unset.
	if cfg.MachineLoginURL != "" {
		if err := httpURLSetting("BROKER_MACHINE_LOGIN_URL", cfg.MachineLoginURL); err != nil {
			return Config{}, err
		}
	}
	if cfg.DispatchSignIn && cfg.MachineLoginURL == "" {
		return Config{}, fmt.Errorf("%s=on needs BROKER_MACHINE_LOGIN_URL: a Dispatch sign-in is a device login, which the broker serves only with a machine-login page", dispatchSignInSetting)
	}
	// The edge's settings, held here beside BROKER_MACHINE_LOGIN_URL, whose device grant the edge
	// serves (loadEdge), and the Workspace's other domains, which only the edge reads.
	if err := loadEdge(&cfg); err != nil {
		return Config{}, err
	}
	if cfg.SignInWorkspaceDomains, err = parseWorkspaceDomains(getenv(workspaceDomainsSetting)); err != nil {
		return Config{}, err
	}
	// The broker cluster's own ranges, read whatever the profiles file says: a list the broker
	// could not act on is a mistake in the deployment whether or not its airlock is on today.
	if cfg.AirlockClusterRanges, err = ParseAirlockClusterRanges(getenv("BROKER_AIRLOCK_CLUSTER_RANGES")); err != nil {
		return Config{}, err
	}
	// The private destinations, read and held to their form here, each against the start's
	// address rule with the cluster ranges read above (PrivateUpstreamDialable); the dpop blocks
	// that bind their hosts are checked where the profiles file is read (ProxyMintedRules), since
	// Load reads no file. Without a profiles file no dpop block binds a host, so the setting would
	// send nothing anywhere.
	if cfg.ProxyPrivateUpstreams, err = ParsePrivateUpstreams(getenv(privateUpstreamSetting)); err != nil {
		return Config{}, err
	}
	for _, upstream := range cfg.ProxyPrivateUpstreams {
		if err = PrivateUpstreamDialable(upstream, cfg.AirlockTestDialAllow, cfg.AirlockClusterRanges); err != nil {
			return Config{}, err
		}
	}
	if len(cfg.ProxyPrivateUpstreams) > 0 && cfg.ProfilesFile == "" {
		return Config{}, fmt.Errorf("%s needs BROKER_PROFILES_FILE: a private destination takes the allowed requests of the dpop blocks that bind its host, and with no profiles file no proxy block binds it", privateUpstreamSetting)
	}
	// Whether the proxy's settings are required is up to the profiles file's contents, which Load
	// does not read: RequireAirlock is that check, which the boot makes once it has read the file.
	// The address that says whether the broker runs in a cluster is read here with the rest.
	cfg.kubernetesServiceHost = getenv("KUBERNETES_SERVICE_HOST")
	// The proxy chain's settings, held to their forms and the local stack's three refused in a
	// cluster (loadProxyChain), once the address that says whether this is one has been read.
	if err := loadProxyChain(&cfg, getenv("BROKER_PROXY_TEST_RENEWAL_MARGIN")); err != nil {
		return Config{}, err
	}
	// The proxy's URL, when a deployment with a profiles file gives one, held to its form, as
	// BROKER_MACHINE_LOGIN_URL above is: every release of a name behind the airlock carries
	// this string, and a command's own client reads it as the proxy to dial. A value with no
	// scheme or no host ("proxy:13381") boots and then fails every airlock run one command at a
	// time, with a refusal in the CLI rather than in the pod that was configured wrong. With no
	// profiles file there is no proxy and the value is ignored.
	if cfg.ProfilesFile != "" && cfg.AirlockProxyURL != "" {
		if err := httpURLSetting("BROKER_AIRLOCK_PROXY_URL", cfg.AirlockProxyURL); err != nil {
			return Config{}, err
		}
	}
	// The judge's five settings are all-or-none, as the sign-in client's four are: with none of
	// them set the broker has no judge and every human-tier request waits for a person, and
	// with some of them set the start is refused naming the ones missing, since a judge given
	// four of the five would decide nothing and say so one request at a time.
	//
	// BROKER_JUDGE_MODEL_PROTOCOL has a default, so it is never one of the missing ones; it is
	// still counted as naming a judge, so a deployment that sets it alone is refused rather
	// than read as one that meant no judge. On its own it configures nothing — it says which
	// shape an endpoint that was never named speaks — and that is the same mistake as the four
	// of five above, which the broker refuses rather than runs past. BROKER_JUDGE_MODEL_ACCOUNT
	// is optional, so it is never one of the missing ones either, and it counts as naming a judge
	// for the same reason: on its own it names whose token a judge that was never configured
	// would present. Its refusal names it and its value in front of the five, since it is the
	// one setting that named the judge.
	//
	// One value per JudgeSettings entry, read in that order, so the missing ones are named in
	// the order every message naming them uses and one list is walked rather than two that
	// could part.
	judgeValues := []string{cfg.JudgeModelURL, cfg.JudgeModel, cfg.JudgeModelAudience, cfg.JudgeDispatchURL, cfg.JudgeDispatchTokenFile}
	var judgeMissing []string
	for i, setting := range JudgeSettings {
		if judgeValues[i] == "" {
			judgeMissing = append(judgeMissing, setting)
		}
	}
	switch {
	case len(judgeMissing) == len(JudgeSettings) && getenv(judgeModelProtocolSetting) == "" && cfg.JudgeModelAccount == "":
		// No judge, which is every deployment until one is configured.
	case len(judgeMissing) == len(JudgeSettings) && cfg.JudgeModelAccount != "":
		return Config{}, fmt.Errorf("%s is set to %q, the service account whose identity token a model judge presents, and no judge is configured: the broker's model judge needs %s; missing %s",
			judgeModelAccountSetting, cfg.JudgeModelAccount, strings.Join(JudgeSettings, ", "), strings.Join(judgeMissing, ", "))
	case len(judgeMissing) > 0:
		return Config{}, fmt.Errorf("the broker's model judge needs %s; missing %s",
			strings.Join(JudgeSettings, ", "), strings.Join(judgeMissing, ", "))
	default:
		// The two URLs held to their form, as BROKER_MACHINE_LOGIN_URL and the proxy's are: a
		// value with no scheme or no host is one no call could be made to, and a judge that
		// boots and then fails every call decides nothing while looking configured.
		for _, u := range []struct{ setting, value string }{
			{judgeModelURLSetting, cfg.JudgeModelURL},
			{judgeDispatchURLSetting, cfg.JudgeDispatchURL},
		} {
			if err := httpURLSetting(u.setting, u.value); err != nil {
				return Config{}, err
			}
		}
		if !slices.Contains(judgeModelProtocols, cfg.JudgeModelProtocol) {
			return Config{}, fmt.Errorf("%s must be one of %s, got %q",
				judgeModelProtocolSetting, strings.Join(judgeModelProtocols, ", "), cfg.JudgeModelProtocol)
		}
		// The account is held to the rule BROKER_SERVICE_ACCOUNT_SECRETS' accounts are held to
		// (parseServiceAccountSecrets), for the same reasons: a value that is no one service
		// account's address would boot and then hand every request the judge holds to its person
		// on a refused mint, and a service agent is an account of Google's own that the broker
		// must not mint for.
		if cfg.JudgeModelAccount != "" {
			if !secrets.ValidServiceAccountEmail(cfg.JudgeModelAccount) {
				return Config{}, fmt.Errorf("%s must name one user-managed Google service account, <account id>@<project id>.iam.gserviceaccount.com in lowercase, got %q", judgeModelAccountSetting, cfg.JudgeModelAccount)
			}
			if secrets.IsServiceAgent(cfg.JudgeModelAccount) {
				return Config{}, fmt.Errorf("%s names a Google-managed service agent, got %q: Google's own services run as it and the broker must not be able to mint its token; name a user-managed account of your own", judgeModelAccountSetting, cfg.JudgeModelAccount)
			}
		}
	}
	// A judge decides a request that waits for a person, and with sign-in off no request waits:
	// every one is refused at once (requests.Machine.SignInOff). So a judge beside off is a
	// setting that configures nothing, refused as the broker refuses every other such setting.
	// A judge named in part, or by its protocol alone, was refused above.
	if cfg.SignInOff && len(judgeMissing) == 0 {
		return Config{}, fmt.Errorf("%s=%s refuses at once every request that would wait for a person, so the broker's model judge, which decides such a request, would never run: unset the judge's settings (%s) or %s",
			signInSwitchSetting, signInOffValue, strings.Join(JudgeSettings, ", "), signInSwitchSetting)
	}
	// The project-access settings are both or neither, as the judge's are: a URL with no token to
	// present would be refused at every call, and a token with nowhere to present it asks nothing,
	// so either alone is a deployment that meant to turn the check on and did not.
	switch {
	case cfg.ProjectAccessURL == "" && cfg.ProjectAccessTokenFile == "":
		// No project-access check, which is every deployment with no private project.
	case cfg.ProjectAccessTokenFile == "":
		return Config{}, errors.New("BROKER_PROJECT_ACCESS_URL is set and BROKER_PROJECT_ACCESS_TOKEN_FILE is not: the broker presents its own projected ServiceAccount token from that file on every call to Dispatch, so set both or neither")
	case cfg.ProjectAccessURL == "":
		return Config{}, errors.New("BROKER_PROJECT_ACCESS_TOKEN_FILE is set and BROKER_PROJECT_ACCESS_URL is not: that URL names the Dispatch the broker asks about projects, so set both or neither")
	default:
		if err := httpURLSetting("BROKER_PROJECT_ACCESS_URL", cfg.ProjectAccessURL); err != nil {
			return Config{}, err
		}
	}
	if raw := getenv("BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL"); raw != "" {
		if cfg.kubernetesServiceHost != "" {
			return Config{}, errors.New("BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL is for tests alone and KUBERNETES_SERVICE_HOST is set, so this broker runs in a cluster; take it out")
		}
		if cfg.ProjectAccessURL == "" {
			return Config{}, errors.New("BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL is set and BROKER_PROJECT_ACCESS_URL is not: with no Dispatch URL there is no project-access client; set BROKER_PROJECT_ACCESS_URL and BROKER_PROJECT_ACCESS_TOKEN_FILE, or unset BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL")
		}
		if cfg.ProjectAccessTestFailureTTL, err = parseTestDuration("BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL", raw, 2*time.Second); err != nil {
			return Config{}, err
		}
	}
	if cfg.HoldRequiresDeadline, err = onOffSetting("BROKER_HOLD_REQUIRES_DEADLINE", getenv("BROKER_HOLD_REQUIRES_DEADLINE")); err != nil {
		return Config{}, err
	}
	// The deadline rule rules the hold, which BROKER_PROJECT_ACCESS_URL builds: a broker that asks
	// no Dispatch holds nobody, so the rule beside no URL is an IAP deployment that meant to hold
	// its people and holds none, refused as every setting that configures nothing is.
	if cfg.HoldRequiresDeadline && cfg.ProjectAccessURL == "" {
		return Config{}, errors.New("BROKER_HOLD_REQUIRES_DEADLINE is true and BROKER_PROJECT_ACCESS_URL is not set: the deadline rules the hold of refused people, which a broker builds only when it has a Dispatch to ask, so with no URL it holds nobody; set BROKER_PROJECT_ACCESS_URL and BROKER_PROJECT_ACCESS_TOKEN_FILE, or unset BROKER_HOLD_REQUIRES_DEADLINE")
	}
	if cfg.Secrets, err = backend.ParseConfig(secretsPrefix, getenv); err != nil {
		return Config{}, err
	}
	// The store reads BROKER_SECRETS_SECOND_PREFIX or refuses it (Backend.ParseConfig), so its
	// answer is the one reading of the setting.
	if err := secondPrefixRefusal(cfg.Secrets.Prefix(), cfg.Secrets.SecondPrefix()); err != nil {
		return Config{}, err
	}
	services, err := parseServiceAccounts("BROKER_SERVICES", getenv("BROKER_SERVICES"))
	if err != nil {
		return Config{}, err
	}
	cfg.ServicesByAccount = servicesByAccount(services)
	logins, err := parseServiceAccounts("BROKER_SERVICE_LOGINS", getenv("BROKER_SERVICE_LOGINS"))
	if err != nil {
		return Config{}, err
	}
	// An account BROKER_SERVICES already binds may be listed here too, which is a pod of that
	// service's own account logging the service in with its own projected token and enrolling
	// itself (agent-secrets enroll --pod). What narrows such a login to one pod is
	// enroll.Service.podUnderTokenLogin rather than this loader, as the ServiceLogins field
	// doc says. An account BROKER_POD_OPERATORS maps is the exception: mappedAccountRefusal,
	// below, refuses it.
	cfg.ServiceLogins = servicesByAccount(logins)
	if cfg.ServiceEnrollers, err = parseServiceEnrollers("BROKER_SERVICE_ENROLLERS", getenv("BROKER_SERVICE_ENROLLERS"), cfg.ServiceLogins, cfg.ServicesByAccount); err != nil {
		return Config{}, err
	}
	if cfg.SessionAccountPairs, err = parseSessionAccountPairs("BROKER_SESSION_ACCOUNT_PAIRS", getenv("BROKER_SESSION_ACCOUNT_PAIRS")); err != nil {
		return Config{}, err
	}
	if cfg.ServiceAccountSecrets, err = parseServiceAccountSecrets("BROKER_SERVICE_ACCOUNT_SECRETS", getenv("BROKER_SERVICE_ACCOUNT_SECRETS")); err != nil {
		return Config{}, err
	}
	// Optional, and held to its form when given: a value no call could be made to would boot and
	// then leave every group unread, and a group read sends the reader account's token to it, so it
	// is held to the sign-in issuer's rule (signInIssuerOK): https, or http to a loopback host for
	// a run on one machine. The value is not printed.
	if cfg.DirectoryURL = strings.TrimRight(strings.TrimSpace(getenv("BROKER_DIRECTORY_URL")), "/"); cfg.DirectoryURL != "" {
		if !signInIssuerOK(cfg.DirectoryURL) {
			return Config{}, errors.New("BROKER_DIRECTORY_URL must be an absolute https URL, or http to a loopback host")
		}
	}
	// The reader account is held to the rule BROKER_SERVICE_ACCOUNT_SECRETS' accounts are held to
	// (parseServiceAccountSecrets), for the same reasons, and kept apart from them: a grant of a
	// secret bound to it would release the token every group's members are read with.
	if cfg.DirectoryAccount = strings.TrimSpace(getenv("BROKER_DIRECTORY_ACCOUNT")); cfg.DirectoryAccount != "" {
		if !secrets.ValidServiceAccountEmail(cfg.DirectoryAccount) {
			return Config{}, fmt.Errorf("BROKER_DIRECTORY_ACCOUNT must name one user-managed Google service account, <account id>@<project id>.iam.gserviceaccount.com in lowercase, got %q", cfg.DirectoryAccount)
		}
		if secrets.IsServiceAgent(cfg.DirectoryAccount) {
			return Config{}, fmt.Errorf("BROKER_DIRECTORY_ACCOUNT names a Google-managed service agent, got %q: Google's own services run as it and the broker must not be able to mint its token; name a user-managed reader account of your own", cfg.DirectoryAccount)
		}
		for _, name := range slices.Sorted(maps.Keys(cfg.ServiceAccountSecrets)) {
			if cfg.ServiceAccountSecrets[name] == cfg.DirectoryAccount {
				return Config{}, fmt.Errorf("BROKER_DIRECTORY_ACCOUNT names %s, which BROKER_SERVICE_ACCOUNT_SECRETS binds to the secret %s: the directory account is bound to a secret, and a grant of that secret would release the token the group read uses; name a reader account no secret binds", cfg.DirectoryAccount, name)
			}
		}
	}
	// Every identity provider's own settings, each read by its own package: the issuers, the
	// audiences, the exchange's entries and the VM services (internal/cipher/identity/boot's
	// Load). What is left here is the checks that span a provider's settings and the broker's
	// own, each asked of the provider that owns the variable.
	if cfg.Identity, err = boot.Load(getenv); err != nil {
		return Config{}, err
	}
	if len(cfg.ServiceLogins) > 0 {
		if err := cfg.Identity.PodsServed("BROKER_SERVICE_LOGINS"); err != nil {
			return Config{}, err
		}
	}
	callers, err := parseAPIAccounts("BROKER_API_ACCOUNTS", getenv("BROKER_API_ACCOUNTS"))
	if err != nil {
		return Config{}, err
	}
	// callerKinds is each kind of account BROKER_API_ACCOUNTS and the edge-listener entries of
	// BROKER_NATS_SERVICES name.
	callerKinds := map[identity.Kind]bool{}
	for _, entry := range callers {
		// A caller's name is an authority and not a label — it decides which of the broker's
		// named-caller routes that account reaches — so a name the broker's own table does not
		// know is refused here, rather than listed as a caller that reaches nothing.
		account, known := api.AccountFor(entry.caller)
		if !known {
			return Config{}, fmt.Errorf("BROKER_API_ACCOUNTS names the caller %q, which this broker does not know, got %q: its callers are %s", entry.caller, entry.text, strings.Join(api.KnownCallers(), ", "))
		}
		if cfg.APIAccounts == nil {
			cfg.APIAccounts = map[identity.Account]api.Account{}
		}
		cfg.APIAccounts[entry.account] = account
		callerKinds[entry.account.Kind] = true
	}
	// Each kind of entry needs the issuer whose tokens its callers present, and only that one: a
	// deployment whose callers are all Google accounts is told about no cluster, and one whose
	// callers are all Kubernetes accounts needs no Google audience. Each provider answers for
	// its own kind, in its own words.
	for _, kind := range slices.Sorted(maps.Keys(callerKinds)) {
		if err := cfg.Identity.Serves(kind, identity.UseAPI, identity.Site{Setting: "BROKER_API_ACCOUNTS"}); err != nil {
			return Config{}, err
		}
	}
	if cfg.PrivateProjects, err = exchange.ParsePrivateProjects(getenv("BROKER_PRIVATE_PROJECTS")); err != nil {
		return Config{}, fmt.Errorf("BROKER_PRIVATE_PROJECTS: %w", err)
	}
	if cfg.EnvoyURL != "" {
		if cfg.EnvoyAccountTokenFile = strings.TrimSpace(getenv("BROKER_ENVOY_ACCOUNT_TOKEN_FILE")); cfg.EnvoyAccountTokenFile == "" {
			return Config{}, errors.New("BROKER_ENVOY_URL needs BROKER_ENVOY_ACCOUNT_TOKEN_FILE, the broker's own projected ServiceAccount token, which it presents to the listener")
		}
	}
	if cfg.NATS, err = loadNATSCallout(getenv, cfg.Identity.NATSAudience()); err != nil {
		return Config{}, err
	}
	if err := loadNATSHold(getenv, &cfg.NATS); err != nil {
		return Config{}, err
	}
	// An edge listener is a caller of the API too (GET /v1/project-repositories), whether or not
	// the auth service runs, so its entry needs the issuer whose identity token its account
	// presents, as a BROKER_API_ACCOUNTS entry of the same kind does. Its provider says what it
	// needs, in that provider's own words. Every NATS entry is a caller of the auth service too,
	// which its provider holds to its own NATS audience where that service runs.
	for _, edge := range cfg.NATS.edgeEntries() {
		callerKinds[edge.Account.Kind] = true
		if err := cfg.Identity.Serves(edge.Account.Kind, identity.UseAPI, identity.Site{Setting: NATSServicesVariable, Entry: edge.Text, Edge: true}); err != nil {
			return Config{}, err
		}
	}
	// Every listed service is a caller of the auth service too, whose own kind of NATS audience
	// it needs. That is Open's to refuse, where the verifiers are built (boot.Open), so this
	// function hands it the entries and holds nothing to an audience itself. A service that is
	// no edge listener is no caller of the API, so its kind joins callerKinds only above.
	var natsServices []identity.NATSService
	if cfg.NATS.Enabled() {
		for _, entry := range cfg.NATS.Services {
			natsServices = append(natsServices, identity.NATSService{Kind: entry.Account.Kind, Name: entry.Name()})
		}
	}
	// What the broker's own settings know, for the providers. The checks that span a provider's
	// settings and the broker's own run here, before the settings read below, so that a
	// configuration with one of their faults and a fault below is refused for this one: the
	// google provider's, that its audience needs a Google caller, and the github provider's, that
	// its result entries need the profiles file whose profile makes their placeholder a write.
	// Neither reads the sign-in domain, which is read below (identity.CheckingConfig).
	shared := identity.Shared{Callers: callerKinds, NATSServices: natsServices, ProfilesFile: cfg.ProfilesFile}
	if err := cfg.Identity.WithShared(shared).Check(); err != nil {
		return Config{}, err
	}
	// BROKER_POD_REGISTRARS needs a pod provider that trusts a cluster: its registrars log in
	// with those tokens and its pods' tokens are verified against the same issuer.
	// BROKER_POD_REGISTRATION_AUDIENCE is the pod provider's own variable, which its LoadConfig
	// has already held to every other audience of that issuer's tokens.
	if cfg.PodRegistrars, err = parsePodRegistrars("BROKER_POD_REGISTRARS", getenv("BROKER_POD_REGISTRARS")); err != nil {
		return Config{}, err
	}
	if len(cfg.PodRegistrars) > 0 {
		if err := cfg.Identity.PodsServed("BROKER_POD_REGISTRARS"); err != nil {
			return Config{}, err
		}
	}
	// BROKER_POD_OPERATORS is read after every setting mappedAccountRefusal checks it against, so
	// a refusal added there reads a setting this function has already read.
	if cfg.PodOperators, err = parsePodOperators("BROKER_POD_OPERATORS", getenv("BROKER_POD_OPERATORS")); err != nil {
		return Config{}, err
	}
	if err := mappedAccountRefusal(&cfg); err != nil {
		return Config{}, err
	}
	var sessionSeconds int
	ints := []struct {
		name     string
		dst      *int
		def      int
		min, max int
	}{
		{"BROKER_LEASE_SECONDS", &cfg.LeaseSeconds, 900, 1, 3600},
		{"BROKER_SESSION_CARRY_SECONDS", &cfg.SessionCarrySeconds, 43200, 0, 86400},
		{"BROKER_PROOF_SKEW_SECONDS", &cfg.ProofSkewSeconds, 60, 1, 300},
		{"BROKER_ACCESS_TOKEN_SECONDS", &cfg.AccessTokenSeconds, 900, 1, 3600},
		{"BROKER_LAUNCHER_CREDENTIAL_SECONDS", &cfg.LauncherCredentialSeconds, 2592000, 1, 2592000},
		{"BROKER_SWEEP_SECONDS", &cfg.SweepSeconds, 5, 1, 60},
		{"BROKER_DRAIN_SECONDS", &cfg.DrainSeconds, 5, 0, 120},
		{"BROKER_AIRLOCK_IDLE_SECONDS", &cfg.AirlockIdleSeconds, 300, 10, 3600},
		{"BROKER_SIGNIN_SESSION_SECONDS", &sessionSeconds, 86400, 1, 86400},
		{"BROKER_RESULT_GRANT_TEST_SECONDS", &cfg.ResultGrantTestSeconds, 0, 1, 900},
		{"BROKER_NATS_HOLD_POOL_SIZE", &cfg.NATS.HoldPoolSize, 2, 1, 10},
	}
	for _, i := range ints {
		raw := getenv(i.name)
		if raw == "" {
			*i.dst = i.def
			continue
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < i.min || n > i.max {
			return Config{}, fmt.Errorf("%s must be a whole number between %d and %d, got %q", i.name, i.min, i.max, raw)
		}
		*i.dst = n
	}
	if raw := getenv("BROKER_TEST_SECOND"); raw != "" {
		if cfg.kubernetesServiceHost != "" {
			return Config{}, errors.New("BROKER_TEST_SECOND is for tests alone and KUBERNETES_SERVICE_HOST is set, so this broker runs in a cluster; take it out")
		}
		if cfg.TestSecond, err = parseTestDuration("BROKER_TEST_SECOND", raw, time.Second); err != nil {
			return Config{}, err
		}
	}
	if !cfg.SignInOff {
		if cfg.SignIn, err = parseSignIn(getenv, time.Duration(sessionSeconds)*time.Second); err != nil {
			return Config{}, err
		}
	}
	// What the broker's own settings know reaches a provider one way, stored once, here, where the
	// sign-in domain is known too.
	shared.SignInDomain = cfg.SignIn.Domain
	cfg.Identity = cfg.Identity.WithShared(shared)
	// A gap of up to leasetime.NotServingSweeps sweeps still reads as a broker serving, so none
	// of it is given back and a lease that ran out inside it is simply over. Surviving one is
	// not one wait but the whole retry schedule of whichever renewer holds the lease, each
	// renewal the outage refuses failing at whatever instant from at once to the client timeout
	// costs the renewer most, which leasetime walks for both of them.
	//
	// This refuses pairs an older broker booted: the rule it replaced counted only two thirds
	// of the lease, so a deployment whose BROKER_LEASE_SECONDS is below the floor this prints
	// has to raise it before the broker rolls, which operate.md says too.
	if cfg.TestSecond == 0 {
		lease, sweep := time.Duration(cfg.LeaseSeconds)*time.Second, time.Duration(cfg.SweepSeconds)*time.Second
		if model := leasetime.Production(); !model.Survives(lease, sweep) {
			return Config{}, fmt.Errorf("BROKER_LEASE_SECONDS (%d) is too short for BROKER_SWEEP_SECONDS (%d): a session must outlive a gap of %d s that still counts as a broker serving and the time its renewer then takes to renew. The shortest lease that survives both renewers at this sweep is %d s.",
				cfg.LeaseSeconds, cfg.SweepSeconds, leasetime.NotServingSweeps*cfg.SweepSeconds, int(model.Shortest(sweep)/time.Second))
		}
	} else if cfg.LeaseSeconds <= leasetime.NotServingSweeps*cfg.SweepSeconds {
		return Config{}, fmt.Errorf("BROKER_LEASE_SECONDS (%d) must be greater than %d * BROKER_SWEEP_SECONDS (%d) when BROKER_TEST_SECOND is set",
			cfg.LeaseSeconds, leasetime.NotServingSweeps, cfg.SweepSeconds)
	}
	// BROKER_PUBLIC_URL's scheme, http or https and nothing else: every proof, request object and
	// metadata endpoint the broker names is under this URL, which its clients reach over HTTP.
	// approval.New refuses any other scheme too, but a broker with BROKER_SIGNIN=off builds no
	// page, so the rule is held here. It is Load's last check, so every other refusal comes first,
	// in the order it always did, and only a configuration the page would have refused is refused
	// here. The scheme alone is printed: it holds no credential.
	if publicURL.Scheme != "https" && publicURL.Scheme != "http" {
		return Config{}, fmt.Errorf("BROKER_PUBLIC_URL must be an http or https URL, got the scheme %q", publicURL.Scheme)
	}
	return cfg, nil
}

// parseSignInSwitch reads BROKER_SIGNIN: unset (or empty) is a broker that signs people in,
// exactly off one that signs nobody in, and any other value, a word a person would read as off
// included, refuses naming the setting and the value, so a misspelled off never starts a broker
// whose sign-in its operator thought was off, nor one whose sign-in they thought they had kept.
// off refuses beside every setting signInOffRefuses lists that is set, naming each one: a
// deployment that names a sign-in and turns sign-in off has said two things, and the broker
// does not pick one for it. A setting holding only spaces counts as unset, as parseSignIn reads
// it.
func parseSignInSwitch(getenv func(string) string) (bool, error) {
	switch value := getenv(signInSwitchSetting); value {
	case "":
		return false, nil
	case signInOffValue:
	default:
		return false, fmt.Errorf("%s must be %s or unset, got %q", signInSwitchSetting, signInOffValue, value)
	}
	var set []string
	for _, setting := range signInOffRefuses {
		if strings.TrimSpace(getenv(setting)) != "" {
			set = append(set, setting)
		}
	}
	if len(set) > 0 {
		verb := "is"
		if len(set) > 1 {
			verb = "are"
		}
		return false, fmt.Errorf("%s=%s turns the broker's person sign-in off, and %s %s set: set %s=%s or the sign-in settings, not both",
			signInSwitchSetting, signInOffValue, strings.Join(set, ", "), verb, signInSwitchSetting, signInOffValue)
	}
	return true, nil
}

// parseDispatchSignIn reads BROKER_DISPATCH_SIGNIN: unset or blank is off, exactly on is on, and
// any other value, a word a person would read as on or off included, refuses naming the setting
// and the value, so a misspelled switch never starts a broker that does the other thing.
func parseDispatchSignIn(value string) (bool, error) {
	switch strings.TrimSpace(value) {
	case "":
		return false, nil
	case dispatchSignInOnValue:
		return true, nil
	}
	return false, fmt.Errorf("%s must be %s or unset, got %q", dispatchSignInSetting, dispatchSignInOnValue, value)
}

// gitHubAppFieldSetting turns off the answer to the github_app field of an earlier agent-secrets
// (Config.GitHubAppFieldOff).
const gitHubAppFieldSetting = "BROKER_GITHUB_APP_FIELD"

// gitHubAppFieldRequestersSetting and gitHubAppFieldSecretsSetting name whom the github_app
// field is answered for and which stored secrets it hands over outside the airlock.
const (
	gitHubAppFieldRequestersSetting = "BROKER_GITHUB_APP_FIELD_REQUESTERS"
	gitHubAppFieldSecretsSetting    = "BROKER_GITHUB_APP_FIELD_SECRETS"
)

// parseGitHubAppFieldRequesters reads BROKER_GITHUB_APP_FIELD_REQUESTERS, its entries separated
// by commas or spaces: each a registered service's name (record.ValidService) or a person's
// lowercase email (policy.ValidPersonOwner, the rule a secret's owner tag is held to). It
// answers them joined by one
// space, and refuses the start naming the setting and the entry for anything else, since an
// entry nobody matches would answer that caller nothing with no message, in the middle of the
// incident this field exists for. Unset or empty names nobody.
func parseGitHubAppFieldRequesters(value string) (string, error) {
	var entries []string
	for entry := range strings.FieldsSeq(strings.ReplaceAll(value, ",", " ")) {
		person := strings.Contains(entry, "@")
		if person && !policy.ValidPersonOwner(entry) || !person && !record.ValidService(entry) {
			return "", fmt.Errorf("%s names %q, which is neither a registered service's name nor a person's lowercase email", gitHubAppFieldRequestersSetting, entry)
		}
		entries = append(entries, entry)
	}
	return strings.Join(entries, " "), nil
}

// parseGitHubAppFieldSecrets reads BROKER_GITHUB_APP_FIELD_SECRETS, its entries separated by
// commas or spaces: each an agent-secret name, as a session asks for one. It answers them joined
// by one space, and refuses the start naming the setting and the entry for anything else. Unset
// or empty names no secret, so the field is answered for none.
func parseGitHubAppFieldSecrets(value string) (string, error) {
	var entries []string
	for entry := range strings.FieldsSeq(strings.ReplaceAll(value, ",", " ")) {
		if _, err := policy.NameToSlug(entry); err != nil {
			return "", fmt.Errorf("%s names %q, which is no agent-secret name: %v", gitHubAppFieldSecretsSetting, entry, err)
		}
		entries = append(entries, entry)
	}
	return strings.Join(entries, " "), nil
}

// parseGitHubAppField reads BROKER_GITHUB_APP_FIELD: unset (or empty) answers the field, exactly
// off refuses it, and any other value refuses the start naming the setting and the value, so a
// misspelled off never leaves the answer on.
func parseGitHubAppField(value string) (bool, error) {
	switch value {
	case "":
		return false, nil
	case "off":
		return true, nil
	}
	return false, fmt.Errorf("%s must be off or unset, got %q", gitHubAppFieldSetting, value)
}

// uppercaseNamesSetting says whether the broker serves the uppercase names beside the dotted ones
// (Config.UppercaseNamesOff), and uppercaseNamesOnValue and uppercaseNamesOffValue are the two
// values it takes; unset, it is on.
const (
	uppercaseNamesSetting  = "BROKER_UPPERCASE_NAMES"
	uppercaseNamesOnValue  = "on"
	uppercaseNamesOffValue = "off"
)

// parseUppercaseNames reads BROKER_UPPERCASE_NAMES and answers whether the uppercase names are
// off: unset or exactly on leaves them served, exactly off turns them off, and any other value
// refuses the start naming the setting and the value. It trims no space, so a padded off is
// refused rather than read: a misspelled off never leaves the uppercase names served, and a
// misspelled on never refuses them.
func parseUppercaseNames(value string) (bool, error) {
	switch value {
	case "", uppercaseNamesOnValue:
		return false, nil
	case uppercaseNamesOffValue:
		return true, nil
	}
	return false, fmt.Errorf("%s must be %s, %s or unset, got %q", uppercaseNamesSetting, uppercaseNamesOnValue, uppercaseNamesOffValue, value)
}

// parseSignIn reads the broker's sign-in client, its session lasting sessionLifetime, the
// BROKER_SIGNIN_SESSION_SECONDS Load read. Load calls it unless BROKER_SIGNIN is off, and then
// all four of the client's settings are required, since a broker that signs people in and that
// nobody can sign in to is a broker on which no secret request is ever approved. It refuses: any
// of them missing, naming each one; an issuer that is not an absolute https URL, or http to a
// loopback host; and an unreadable or blank secret file. No refusal carries the secret.
func parseSignIn(getenv func(string) string, sessionLifetime time.Duration) (approval.SignIn, error) {
	signIn := approval.SignIn{SessionLifetime: sessionLifetime}
	// One destination per SignInSettings entry, read in that order, so the missing ones are named
	// in the order every message naming them uses. The secret's path is held aside rather than
	// kept in the SignIn, whose field carries the secret itself.
	var secretPath string
	into := []*string{&signIn.Issuer, &signIn.ClientID, &secretPath, &signIn.Domain}
	var missing []string
	for i, setting := range SignInSettings {
		*into[i] = strings.TrimSpace(getenv(setting))
		if *into[i] == "" {
			missing = append(missing, setting)
		}
	}
	if len(missing) > 0 {
		return approval.SignIn{}, fmt.Errorf("the broker's approval page needs %s; missing %s", strings.Join(SignInSettings, ", "), strings.Join(missing, ", "))
	}
	if err := oidc.IssuerRefusal(signInIssuerSetting, signIn.Issuer); err != nil {
		return approval.SignIn{}, err
	}
	// The value is not quoted: a token or a URL with a password pasted here would print.
	if !signInIssuerOK(signIn.Issuer) {
		return approval.SignIn{}, fmt.Errorf("%s must be an absolute https URL, or http to a loopback host", signInIssuerSetting)
	}
	var err error
	if signIn.ClientSecret, err = secretFile(signInClientSecretSetting, secretPath); err != nil {
		return approval.SignIn{}, err
	}
	return signIn, nil
}

// signInIssuerOK reports whether issuer is an absolute https URL, or an http one whose host is
// localhost or a loopback address: a sign-in's code exchange sends the client secret to it, which
// only a local run may send in plain text, to its own machine.
func signInIssuerOK(issuer string) bool {
	parsed, err := url.Parse(issuer)
	if err != nil || parsed.Host == "" {
		return false
	}
	switch parsed.Scheme {
	case "https":
		return true
	case "http":
		host := parsed.Hostname()
		addr, err := netip.ParseAddr(host)
		return host == "localhost" || err == nil && netaddr.Canonical(addr).IsLoopback()
	}
	return false
}

// secretValue reads NAME_FILE (trimmed contents) ahead of NAME; a set-but-unreadable or blank
// file is an error naming both, never a fallback.
func secretValue(getenv func(string) string, name string) (string, error) {
	if path := getenv(name + "_FILE"); path != "" {
		return secretFile(name+"_FILE", path)
	}
	return getenv(name), nil
}

// secretFile reads the trimmed contents of path, the file the variable setting names; an
// unreadable or blank file is an error naming setting and why (fileerr.Class), never the path,
// which can be a credential pasted where it goes, nor what the file holds.
func secretFile(setting, path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%s names a file that cannot be read: %s", setting, fileerr.Class(err))
	}
	value := strings.TrimSpace(string(data))
	if value == "" {
		return "", fmt.Errorf("%s names a file that is empty", setting)
	}
	return value, nil
}

func orDefault(v, d string) string {
	if v == "" {
		return d
	}
	return v
}
