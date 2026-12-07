//go:build unix

package natscallout

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/identity"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// raisedBudget is the control replica's budget: past the two seconds a Go client's
// connect allows, so the same blocking stub makes that client fail rather than be refused.
const raisedBudget = 2500 * time.Millisecond

// The deployed decision budget must admit a fast verifier and refuse a slow one inside the
// Go client's and the hub's two-second authorization deadlines. The hub's refusal log
// distinguishes a reply it read from a timeout. With a 2.5-second budget, the same slow
// verifier must outlast both deadlines; the control waits for the hub's give-up line before
// releasing the verifier so an early answer cannot hide the missing reply.
func TestTheServiceAnswersInsideTheGoClientsConnectDeadline(t *testing.T) {
	// Not parallel: the deployed decision budget (decideBudget) must refuse a slow verifier inside the Go client's and the hub's two-second authorization deadlines (testnats.CalloutAuthTimeout).
	account := "system:serviceaccount:example-ns:example-daemon"

	// blockingFor simulates a verifier waiting on a key set. It answers a live token after
	// wait unless the decision ends first. The control can also release the verifier early.
	blockingFor := func(wait time.Duration, released context.Context) Deps {
		return Deps{ServiceToken: func(ctx context.Context, _ string) (identity.Caller, error) {
			verifying, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(released, cancel)
			defer stop()
			testwait.Within(verifying.Done(), wait)
			if err := ctx.Err(); err != nil {
				return identity.Caller{}, err
			}
			now := time.Now()
			return identity.Caller{Account: inCluster(account), IssuedAt: now, Expiry: now.Add(time.Hour)}, nil
		}}
	}
	// connectService connects as that daemon, as a service with a platform token does, and
	// answers how long the connect took.
	connectService := func(t *testing.T, url string) (error, time.Duration) {
		t.Helper()
		token := unsignedServiceToken(account, time.Hour)
		began := time.Now()
		nc, err := nats.Connect(url, nats.UserInfo("service", token), nats.NoReconnect())
		took := time.Since(began)
		if err == nil {
			t.Cleanup(nc.Close)
		}
		return err, took
	}

	t.Run("a verifier that answers in 100ms", func(t *testing.T) {
		t.Parallel()
		keys := testnats.NewCalloutKeys(t)
		_, url := startDebugCalloutServer(t, keys)
		startService(t, url, keys, blockingFor(100*time.Millisecond, context.Background()), Decide)
		err, took := connectService(t, url)
		require.NoError(t, err, "a connection decided in 100 ms was not admitted (%s)", took)
	})

	t.Run("a verifier that blocks for 3s is refused inside the client's deadline", func(t *testing.T) {
		t.Parallel()
		keys := testnats.NewCalloutKeys(t)
		server, url := startDebugCalloutServer(t, keys)
		startService(t, url, keys, blockingFor(3*time.Second, context.Background()), Decide)
		before := len(server.Log())
		err, took := connectService(t, url)
		require.ErrorIs(t, err, nats.ErrAuthorization,
			"the client failed its connect after %s rather than being refused", took)
		require.Less(t, took, 2*time.Second, "the refusal reached the client after %s, past its connect's own deadline", took)
		reason := budgetRefusal("the service token's verification").Reason
		testwait.Until(t, "the hub to log the decision budget refusal", func() (int, bool) {
			read := hubReadRefusalsIn(server.Log()[before:], reason)
			return read, read == 1
		})
		require.Zero(t, hubGaveUpsIn(server.Log()[before:]),
			"the server gave up on the service rather than reading its refusal")
	})

	t.Run("control: the same stub with the budget raised to 2.5s", func(t *testing.T) {
		t.Parallel()
		keys := testnats.NewCalloutKeys(t)
		server, url := startDebugCalloutServer(t, keys)
		released, release := context.WithCancel(t.Context())
		startTuned(t, url, keys, blockingFor(3*time.Second, released), Decide, replicaBudget(raisedBudget))
		t.Cleanup(release)
		before := len(server.Log())
		err, took := connectService(t, url)
		// The client is gone before the raised budget would have answered. Which of the two
		// two-second timers fires first — nats.go's own handshake deadline or the server giving
		// up and refusing — is a race, and the point is that neither waits for the answer: it
		// would have come at the raised budget, when the stub returns on its cancelled context.
		require.Error(t, err, "a client admitted with the budget at %s: the budget would be arbitrary", raisedBudget)
		require.Less(t, took, raisedBudget,
			"the client waited %s, so the answer at %s could still have reached it and the control proves nothing", took, raisedBudget)
		testwait.Until(t, "the hub to log that it gave up on the request", func() (int, bool) {
			gaveUp := hubGaveUpsIn(server.Log()[before:])
			return gaveUp, gaveUp == 1
		})
		release()
	})
}

// unsignedServiceToken is a platform identity token naming account and lapsing after life, which
// the stubs above read without verifying.
func unsignedServiceToken(account string, life time.Duration) string {
	return unsignedServiceTokenUntil(account, time.Now().Add(life))
}

// unsignedServiceTokenUntil is a platform identity token naming account, issued now and lapsing at
// exp, which its exp claim names in whole seconds (exp.Unix()).
func unsignedServiceTokenUntil(account string, exp time.Time) string {
	encode := func(value any) string {
		raw, _ := json.Marshal(value)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	return strings.Join([]string{
		encode(map[string]string{"alg": "none"}),
		encode(map[string]any{"sub": account, "iat": time.Now().Unix(), "exp": exp.Unix()}),
		"unsigned",
	}, ".")
}
