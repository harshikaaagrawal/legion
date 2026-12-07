package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	dispatchcipher "github.com/sjawhar/envoy/internal/dispatch/cipher"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/oidc"
	"github.com/sjawhar/envoy/internal/redact"
)

// sessionSigningKey is the key set session cookies are signed with. Under dev sign-in it holds one
// key: the key derived from DISPATCH_DEV_SIGNIN_SHARED_KEY when it is set
// (devSignInSharedSigningKey), otherwise one generated for this process. Outside it, it is
// DISPATCH_SIGNING_KEY's keys when that is set (a deployment's, from its secrets manager),
// otherwise the data dir's signing-key file, created on first start (a local run's). Outside dev
// sign-in the keys must stay the same across deploys, or every dsession cookie is invalidated
// whenever a container rolls; a rotation adds the new key second first. An empty signing-key file
// is refused by name: the empty set signs nothing, and the people store would refuse it only by
// panicking.
func sessionSigningKey(boot bootConfig, dataDir string) (auth.SigningKeys, error) {
	if boot.DevSignIn {
		if boot.DevSignInSharedKey != "" {
			return auth.SingleSigningKey(devSignInSharedSigningKey(boot.DevSignInSharedKey)), nil
		}
		key, err := auth.NewSigningKey()
		if err != nil {
			return auth.SigningKeys{}, err
		}
		return auth.SingleSigningKey(key), nil
	}
	if !boot.SigningKey.Empty() {
		return boot.SigningKey, nil
	}
	path := filepath.Join(dataDir, "signing-key")
	keys, err := auth.LoadOrCreateSigningKey(path)
	if err != nil {
		return auth.SigningKeys{}, err
	}
	if keys.Empty() {
		return auth.SigningKeys{}, fmt.Errorf("the session signing key file %s is empty: put its key back, delete it to have a new key written (which signs out everyone signed in under the old one), or set DISPATCH_SIGNING_KEY", path)
	}
	return keys, nil
}

// devSignInSharedSigningKeyLabel separates the cookie key dev sign-in derives from every key a
// production server signs with.
const devSignInSharedSigningKeyLabel = "dispatch dev sign-in"

// devSignInSharedSigningKey is the cookie key every dev-sign-in process given shared derives, the
// base64url of HMAC-SHA256 keyed by shared over a fixed dev-only label. It is never shared itself,
// so a production DISPATCH_SIGNING_KEY pasted into DISPATCH_DEV_SIGNIN_SHARED_KEY signs no cookie,
// and seals no refresh token, that the production server it came from accepts.
func devSignInSharedSigningKey(shared string) string {
	mac := hmac.New(sha256.New, []byte(shared))
	mac.Write([]byte(devSignInSharedSigningKeyLabel))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// logServiceTokens logs the issuer and audience boot verifies service-account tokens under, the
// issuer through redact.URL: oidc.IssuerRefusal has refused a credential in its userinfo, past its
// host, or in its query or fragment, and redact.URL prints none of a value that is no plain URL.
func logServiceTokens(boot bootConfig) {
	slog.Info("dispatch: verifying service-account tokens", "issuer", redact.URL(boot.OIDCIssuer), "audience", boot.OIDCAudience)
}

// serviceTokenVerifier is the verifier of the projected service-account tokens boot's
// DISPATCH_OIDC_ISSUER issues to DISPATCH_OIDC_AUDIENCE, nil when boot configures none. It reads
// nothing: the issuer is discovered in the background (oidc.LazyVerifier.Run, which main starts at
// boot) or by the first token, and until then a JWT-shaped bearer is answered 503.
func serviceTokenVerifier(boot bootConfig) *oidc.LazyVerifier {
	if boot.OIDCIssuer == "" {
		return nil
	}
	// A zero OIDCDiscoveryRetry, every deployment's, leaves discovery's waits as they are.
	return oidc.NewLazyVerifier(boot.OIDCIssuer, boot.OIDCAudience, oidcDiscoveryRetry(boot)...)
}

// oidcDiscoveryRetry is the discovery options both of boot's issuers take: the one wait
// DISPATCH_TEST_OIDC_DISCOVERY_RETRY sets, as the spacing between failed attempts and as the
// background loop's first wait, where it is set, and none of their own otherwise.
func oidcDiscoveryRetry(boot bootConfig) []oidc.LazyOption {
	return []oidc.LazyOption{
		oidc.WithDiscoveryRetrySpacing(boot.OIDCDiscoveryRetry),
		oidc.WithDiscoveryRetryFirst(boot.OIDCDiscoveryRetry),
	}
}

// brokerTokenVerifier decides callers presenting an access token the secrets broker issued, under
// the RFC 9449 DPoP scheme. It is built from the broker DISPATCH_AGENT_SECRETS_URL names, which
// the approval relays already call, Dispatch's own projected ServiceAccount token from
// DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE, which it already presents there, and the origins a
// proof's 'htu' may name (proofOrigins): DISPATCH_SERVER_URL's, each one DISPATCH_PROOF_ORIGINS
// adds, which is the one setting of its own, since a pod or a daemon calls Dispatch at an
// in-cluster address and signs the URL it calls, and each served address
// (DISPATCH_SERVED_ORIGINS), so an agent whose Dispatch URL is a served address signs for it,
// whatever Host its request arrives under. A former address (DISPATCH_FORMER_ORIGINS) is never
// one, so a proof naming it is refused everywhere. Spent proofs are recorded in Dispatch's own
// database (store.DPoPProofs), which the maintenance pass sweeps.
//
// It serves a read-only token (ciphertoken.Options.ServesReadOnly): one that holds read, which
// the broker mints from a read entry or narrows when a trade asks for read. Dispatch is the one
// service that asks for it, because its route table classes the GET rows such a token may call
// (the read class its declaration states, internal/dispatch/api), and every other route answers it
// 403 READ_ONLY_TOKEN before anything of the route runs. It serves a results token
// (ciphertoken.Options.ServesResults) for the same reason: the scope results alone, which the
// broker mints from a result entry for one CI run, reaches the routes whose declaration states
// ResultsScope and every other route answers it 403 RESULTS_ONLY_TOKEN.
// It serves an approve-only token too
// (ciphertoken.Options.ServesApproveOnly): the scope approve alone, which the broker mints for a
// person's approve grant and spends through its proxy, never released. The routes whose
// declaration states ApproveOnly are the routes such a token may call, and every other route
// answers it 403 APPROVE_ONLY_TOKEN before anything of the route runs.
//
// A deployment with no broker gets nil: Dispatch then has no such credential kind, and a DPoP
// presentation is refused as any non-bearer Authorization header has always been
// (401 UNAUTHORIZED).
func brokerTokenVerifier(boot bootConfig, database *store.Store, serverURL string) (*ciphertoken.Verifier, error) {
	if boot.AgentSecretsURL == "" {
		return nil, nil
	}
	return ciphertoken.New(ciphertoken.Options{
		BrokerURL: boot.AgentSecretsURL,
		Account:   ciphertoken.NewAccountToken(dispatchcipher.TokenFileSetting, boot.AgentSecretsTokenFile),
		Origins:   proofOrigins(serverURL, boot.ProofOrigins, boot.ServedOrigins),
		Replay:    store.NewDPoPProofs(database.Pool),
		// Dispatch's own rule for which address a request came from, the one its access log and
		// its other buckets read; the check itself has none, so this says whose proxy header is
		// trusted here: the address the router resolved under DISPATCH_TRUSTED_PROXY_RANGES
		// (auth.ForwardedAddress).
		Address: auth.ForwardedAddress,
		// The read class, the results list, the approve list and their gate are Dispatch's own
		// (internal/dispatch/api), so a read-only token reaches the reads of that class, a results
		// token the routes its list names and an approve-only token the routes the approve list
		// names, and no other route.
		ServesReadOnly:    true,
		ServesResults:     true,
		ServesApproveOnly: true,
	})
}

// proofOrigins is every origin a broker token's proof may name in its 'htu': DISPATCH_SERVER_URL's
// first, the one a proof naming none of them is checked against, then each origin of each list
// added names, in order. An origin equal to one before it, compared without case as an origin's
// scheme and host are, is taken once rather than refused: a deployment lists the public origin
// again beside the in-cluster one, or a served address in DISPATCH_PROOF_ORIGINS too.
func proofOrigins(serverURL string, added ...[]string) []string {
	origins := []string{strings.TrimSuffix(serverURL, "/")}
	for _, origin := range slices.Concat(added...) {
		if !slices.ContainsFunc(origins, func(taken string) bool { return strings.EqualFold(taken, origin) }) {
			origins = append(origins, origin)
		}
	}
	return origins
}
