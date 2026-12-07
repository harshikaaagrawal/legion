// packages/envoy/internal/cipherclient/dpop_test.go

package cipherclient

import (
	"io"
	"net/http"
	"net/url"
	"sync"
	"testing"
)

// TestAProofNamesItsTargetURIWithNoUserInfo: a request whose URL carries a user name and a
// password is signed for its target URI, which carries no userinfo (RFC 9110 Section 4.2.4), with
// no query and no fragment (RFC 9449 Section 4.2), so the password never goes out in a proof.
func TestAProofNamesItsTargetURIWithNoUserInfo(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var proofs []string
	server := newRawServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		proofs = append(proofs, r.Header.Get("DPoP"))
		mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	})
	const password = "hunter2"
	target, err := url.Parse(server + "/api/v1/whoami?limit=5")
	if err != nil {
		t.Fatal(err)
	}
	target.User = url.UserPassword("reader", password)
	caller := &http.Client{Transport: NewDPoPTransport(testKey(t), ownTransport(t))}
	response, err := caller.Get(target.String())
	if err != nil {
		t.Fatalf("GET %s: %v", target.Redacted(), err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(proofs) != 1 {
		t.Fatalf("the server received %d requests, want 1", len(proofs))
	}
	_, claims, err := decodeProof(proofs[0])
	if err != nil {
		t.Fatalf("the request carried the DPoP header %q, want a proof: %v", proofs[0], err)
	}
	htu, _ := claims["htu"].(string)
	if want := server + "/api/v1/whoami"; htu != want {
		t.Errorf("the proof names the URL %q, want the target URI %s with no user info", htu, want)
	}
}
