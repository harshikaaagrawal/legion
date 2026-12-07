//go:build unix

package natscallout

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/hold"
	"github.com/sjawhar/envoy/internal/cipher/oauth"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipher/projectaccess"
	"github.com/sjawhar/envoy/internal/cipher/projectaccess/projectaccesstest"
	"github.com/sjawhar/envoy/internal/cipher/store"
	"github.com/sjawhar/envoy/internal/cipher/store/storetest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// When Dispatch hangs, the hold gate must leave enough of the replica's one-second decision
// budget to read the broker's stored answer. The session kept as not held must be admitted and
// the one kept as held refused. Both decisions must ask Dispatch before reading the stored
// answer, or they could pass without exercising the read reserve.
func TestAHangingDispatchAdmitsAKeptNotHeldSessionWithinTheDecisionsBudget(t *testing.T) {
	t.Parallel()
	st := storetest.Open(t)
	served, held := newSession(t, "ses_kept_served", 15*time.Minute), newSession(t, "ses_kept_held", 15*time.Minute)
	served.answer.Person, held.answer.Person = "ada@example.com", "bob@example.com"

	// The broker keeps an answer for each person from a Dispatch that answered them: ada not held,
	// bob held, each read back from person_standing as hold's own budget test reads it.
	asOf := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	ctx := testwait.Context(t)
	for person, isHeld := range map[string]bool{served.answer.Person: false, held.answer.Person: true} {
		answering := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"person":%q,"member_kind":"full","held":%t,"as_of":%q}`, person, isHeld, asOf.Format(time.RFC3339Nano))
		}))
		keeper := hold.New(hold.Config{Access: keptBy(st, answering.URL)})
		v := keeper.Decide(ctx, person)
		answering.Close()
		want := hold.Served
		if isHeld {
			want = hold.Held
		}
		require.Equal(t, want, v.Kind, "Decide(%s) with Dispatch answering held %t: %v", person, isHeld, v.Err)
		kept, found, err := st.PersonStanding(ctx, person)
		require.NoError(t, err, "read person_standing for %s", person)
		require.True(t, found && kept.Held == isHeld && kept.AsOf.Equal(asOf),
			"person_standing for %s = %+v (found %t), want held %t as of %v kept", person, kept, found, isHeld, asOf)
	}

	release := make(chan struct{})
	var asks atomic.Int64
	hanging := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		asks.Add(1)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(hanging.Close)
	t.Cleanup(func() { close(release) })
	gate := hold.New(hold.Config{Access: keptBy(st, hanging.URL)})
	base := introspector(served, held)
	// introspect is base with the gate's verdict mapped onto it by oauth.HoldAnswer, the mapping
	// oauth.Provider's withHold makes: withHold itself is reached only through Provider.Introspect
	// for a token the broker's own exchange stored, and the sessions here are this package's test
	// sessions (introspector), which no broker store holds.
	introspect := func(ctx context.Context, token string) (oauthwire.Introspection, error) {
		answer, err := base(ctx, token)
		if err != nil {
			return answer, err
		}
		return oauth.HoldAnswer(answer, gate.Decide(ctx, answer.Person))
	}

	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	startTuned(t, url, keys, Deps{Introspect: introspect}, Decide, replicaBudget(time.Second))

	servedResult := connectSessionInBackground(t, url, served)
	heldResult := connectSessionInBackground(t, url, held)
	servedErr := testwait.Receive(t, "the connect result for the session kept as not held", servedResult)
	heldErr := testwait.Receive(t, "the connect result for the session kept as held", heldResult)
	require.NoError(t, servedErr, "the hub refused a session whose person the broker keeps as not held, while Dispatch hangs")
	require.ErrorIs(t, heldErr, nats.ErrAuthorization, "the hub admitted a session whose person the broker keeps as held, while Dispatch hangs")
	require.EqualValues(t, 2, asks.Load(), "Dispatch did not receive one request per decision")
}

// keptBy is a client of the Dispatch at url that keeps its answers in st, as cmd/cipherd's does,
// for the hold gate to answer from while that Dispatch cannot be asked.
func keptBy(st *store.Store, url string) *projectaccess.Client {
	client := projectaccess.New(url, projectaccesstest.StaticAccount("token"), nil)
	client.Keep(st, nil, nil)
	return client
}
