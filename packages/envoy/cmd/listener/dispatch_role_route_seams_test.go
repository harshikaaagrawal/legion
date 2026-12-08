package main

import (
	"net/http"
	"testing"

	dispatchapi "github.com/sjawhar/envoy/internal/dispatch/api"
)

// useDispatchPrincipal names principal as Dispatch's on d, as main.go sets it from
// ENVOY_DISPATCH_PRINCIPAL: the one verified principal whose sends may carry a role mark or the
// source dispatch.
func useDispatchPrincipal(d *listenerDeps, principal string) {
	d.dispatchPrincipal = principal
}

// presentAccountToken has Dispatch present its own identity to the listener, the projected token
// tokenFile holds when each call is made, as cmd/dispatch sets it from ENVOY_ACCOUNT_TOKEN_FILE.
func presentAccountToken(input *dispatchapi.DepsInput, tokenFile string) {
	input.EnvoyAccountTokenFile = tokenFile
}

// dispatchsListener is the listener Dispatch sends through: it names Dispatch's principal on d
// (useDispatchPrincipal) and answers routes, d's, behind the API auth of a projected-token issuer
// that proves it. It returns that listener and the file of a token the issuer minted for the
// principal, Dispatch's identity as cmd/dispatch reads it from ENVOY_ACCOUNT_TOKEN_FILE. Every
// Dispatch send carries source dispatch, which a listener takes from that principal alone.
func dispatchsListener(t *testing.T, d *listenerDeps, routes http.Handler) (http.Handler, string) {
	t.Helper()
	useDispatchPrincipal(d, rigDispatchPrincipal)
	issuer := newClusterIssuer(t)
	listener := apiAuth(listenerAPIAuth{verifier: issuer.verifier, logger: listenerRigLogger(t, "listener auth")}, routes)
	return listener, accountTokenFile(t, issuer.token(t, rigDispatchPrincipal))
}
