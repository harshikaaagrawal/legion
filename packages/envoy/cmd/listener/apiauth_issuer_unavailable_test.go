package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	dispatchenvoy "github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// An identity token the listener reaches no verdict on, because its issuer's key set cannot be
// read, is answered 503 with Retry-After: 1, and not 401: a 401 is the listener's refusal of
// Dispatch's identity, which Dispatch's client meets by a second try and then, for a call that is
// no send (a read, an unsubscribe), by the shared token, and a send it refused twice fails rather
// than go out on another credential. The real Dispatch client, holding its account token and the
// shared token, sends a marked message to the role's old holder A after B took the role. With the
// keys unavailable the send fails as unavailable, to be retried, after one call, and the stream
// holds no copy for A, for B or on the role's kept lane, the one place a later copy for B comes
// from. The control is the same send with the keys served: kept for the role, marked, and B
// receives it once. Each row has its own issuer, listener, sessions and role, so the two run in
// parallel.
func TestAnIdentityTokenTheListenerCouldNotCheckIsNoRefusal(t *testing.T) {
	t.Parallel()
	warm, cold, sessionClock := stillRouteListeners(t)
	startListenerDelivery(t, warm)
	useDispatchPrincipal(cold, rigDispatchPrincipal)
	rig := &roleRouteRig{dispatchRig: &dispatchRig{warm: warm, cold: cold, sessionClock: sessionClock}, nats: testnats.URL(t)}

	for _, keysServed := range []bool{true, false} {
		name := "the issuer's key set cannot be read: the send is answered 503 and makes no unmarked copy"
		if keysServed {
			name = "control: the keys are served: the send is kept for the role, marked, and the next holder receives it"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tag := fmt.Sprintf("served-%t", keysServed)
			role := "issuer-unavailable-" + tag
			issuer := newClusterIssuer(t)
			if !keysServed {
				issuer.issuer.FailKeys(http.StatusServiceUnavailable)
			}
			var statuses []int
			listener := apiAuth(listenerAPIAuth{
				token: rigSharedToken, verifier: issuer.verifier,
				accounts: []string{rigDispatchPrincipal},
				logger:   listenerRigLogger(t, "listener auth "+tag),
			}, v1Routes(t, cold))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recorder := httptest.NewRecorder()
				listener.ServeHTTP(recorder, r)
				if r.URL.Path == "/v1/messages/send" {
					statuses = append(statuses, recorder.Code)
				}
				for key, values := range recorder.Header() {
					w.Header()[key] = values
				}
				w.WriteHeader(recorder.Code)
				_, _ = w.Write(recorder.Body.Bytes())
			}))
			t.Cleanup(server.Close)
			client := dispatchenvoy.New(server.URL,
				dispatchenvoy.WithAccountTokenFile(accountTokenFile(t, issuer.token(t, rigDispatchPrincipal))),
				dispatchenvoy.WithToken(rigSharedToken))

			a := rig.register(t, "ses_issuer_a_"+tag, "A")
			rig.claim(t, a.id, role)
			b := rig.register(t, "ses_issuer_b_"+tag, "B")
			rig.claim(t, b.id, role)
			text := "issuer message " + tag
			result, err := client.Send(testwait.Context(t), dispatchenvoy.SendInput{
				TargetSession: a.id, Message: text, Payload: json.RawMessage(`{}`),
				IdempotencyKey: "issuer-" + tag, Role: role,
			})

			if keysServed {
				if err != nil || result.EnvelopeID == "" || result.State != "" {
					t.Fatalf("control: the send = %+v, %v; want kept for role %s", result, err, role)
				}
				frames := rig.heard(t, b, []string{text})[text]
				if len(frames) != 1 || frames[0].item.Role != role {
					t.Fatalf("control: B received %d copies, the first marked %q; want one marked %s", len(frames), roleOf(frames), role)
				}
				return
			}
			if !errors.Is(err, dispatchenvoy.ErrUnavailable) {
				t.Fatalf("the send while the key set cannot be read = %+v, %v; want unavailable, to be retried", result, err)
			}
			if len(statuses) != 1 || statuses[0] != http.StatusServiceUnavailable {
				t.Fatalf("the listener answered the sends %v; want one 503 and no retry on the shared token", statuses)
			}
			// A copy reaches a session's stand-in only from the stream's agent subject of that
			// session, the one subject register has its consumer follow, and a copy for the role's
			// next holder only from the role's kept lane. The listener refused the one request at
			// apiAuth, before any route ran, and the send has returned: none of the three holds a copy.
			for _, subject := range []string{contracts.LegacyAgentSubject(a.id), contracts.LegacyAgentSubject(b.id), bus.KeptRoleSubject(role)} {
				if stored := rig.storedWith(t, subject, text); stored != 0 {
					t.Fatalf("the stream holds %d copies of a send the listener could not check on %s, want none", stored, subject)
				}
			}
		})
	}
}
