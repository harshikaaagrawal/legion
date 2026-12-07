package githubapp_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
)

const deliveriesClientID = "Iv1.deliveries"

func newDeliveriesClient(t *testing.T) (*githubapp.Client, *githubapptest.Webhook) {
	t.Helper()
	key, pemText := githubapptest.Key(t)
	webhook := githubapptest.NewWebhook(t, &key.PublicKey, deliveriesClientID, nil)
	client, err := githubapp.New(&auth.AppConfig{ClientID: deliveriesClientID, PEM: pemText}, webhook.URL())
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client, webhook
}

// The listing returns every attempt whatever its status, follows GitHub's Link cursor across
// pages, and stops at the first attempt older than since; it returns them newest first.
func TestDeliveriesPagesNewestFirstAndStopsAtSince(t *testing.T) {
	client, webhook := newDeliveriesClient(t)
	base := time.Date(2026, 9, 26, 4, 0, 0, 0, time.UTC)
	for i := range 500 {
		code := http.StatusOK
		if i%2 == 1 {
			code = http.StatusServiceUnavailable
		}
		webhook.Record(githubapptest.Attempt{GUID: fmt.Sprintf("guid-%04d", i), Event: "check_run"}, "created", 42, code, base.Add(time.Duration(i)*time.Second))
	}
	since := base.Add(100 * time.Second)

	got, err := client.Deliveries(context.Background(), since, nil)
	if err != nil {
		t.Fatalf("deliveries: %v", err)
	}

	var want []int64
	log := webhook.Log()
	for i := len(log) - 1; i >= 0; i-- {
		if !log[i].DeliveredAt.Before(since) {
			want = append(want, log[i].ID)
		}
	}
	ids := make([]int64, len(got))
	for i, delivery := range got {
		ids[i] = delivery.ID
		wantStatus := "OK"
		if delivery.StatusCode != http.StatusOK {
			wantStatus = "Invalid HTTP Response: 503"
		}
		if delivery.Status != wantStatus || delivery.Event != "check_run" || delivery.Action != "created" || delivery.RepositoryID != 42 {
			t.Fatalf("delivery %d decoded as %+v", i, delivery)
		}
	}
	if len(want) != 400 || !slices.Equal(ids, want) {
		t.Fatalf("listed %d attempts, want the %d at or after since, newest first", len(ids), len(want))
	}
	if webhook.Listings() < 2 {
		t.Fatalf("listing served %d page(s), want the Link cursor followed past the first", webhook.Listings())
	}
}

// A redelivery request answered 202 succeeds; any other status is an error naming it.
func TestRedeliverRequestsTheAttemptAndReportsARefusal(t *testing.T) {
	client, webhook := newDeliveriesClient(t)
	now := time.Now()
	accepted := webhook.Record(githubapptest.Attempt{GUID: "guid-accepted", Event: "pull_request_review"}, "submitted", 7, http.StatusServiceUnavailable, now)
	refused := webhook.Record(githubapptest.Attempt{GUID: "guid-refused", Event: "pull_request_review"}, "submitted", 7, http.StatusServiceUnavailable, now)
	webhook.Refuse(refused.ID, http.StatusUnprocessableEntity)

	if err := client.Redeliver(context.Background(), accepted.ID); err != nil {
		t.Fatalf("redeliver an accepted attempt: %v", err)
	}
	err := client.Redeliver(context.Background(), refused.ID)
	if err == nil || !strings.Contains(err.Error(), "422") {
		t.Fatalf("redeliver a refused attempt: got %v, want an error naming 422", err)
	}
	if got, want := webhook.Requests(), []int64{accepted.ID, refused.ID}; !slices.Equal(got, want) {
		t.Fatalf("redelivery requests %v, want %v", got, want)
	}
}

// A client with no App key cannot sign the JWT these endpoints require.
func TestDeliveriesWithoutAnAppKeyAreErrNoAppKey(t *testing.T) {
	var client *githubapp.Client
	if _, err := client.Deliveries(context.Background(), time.Now(), nil); !errors.Is(err, githubapp.ErrNoAppKey) {
		t.Fatalf("list without a key: got %v, want ErrNoAppKey", err)
	}
	if err := client.Redeliver(context.Background(), 1); !errors.Is(err, githubapp.ErrNoAppKey) {
		t.Fatalf("redeliver without a key: got %v, want ErrNoAppKey", err)
	}
}

// A GraphQL answer is a rate limit by GitHub's own envelope and headers, and by nothing a
// repository's own data can carry. GitHub's data is the names people give their check runs and
// their pull requests: a 200 whose data holds "secondary rate limit" is a page of a repository
// that has a check of that name, and a pass that read it as a limit would stop at that page
// every pass, never move its cursor past it, and leave every head behind it unreconciled. The
// same wording in an `errors` entry is GitHub speaking, and is the limit.
//
// Which of GitHub's two limits an answer is decides the scope it is recorded under
// (Client.GraphQL), so each case says that too: a spent GraphQL budget is primary, and the
// limits GitHub shares between REST and GraphQL are secondary.
func TestGraphQLRateLimitReadsTheEnvelopeAndNeverTheData(t *testing.T) {
	dataNamed := func(name string) string {
		return `{"data":{"repository":{"pullRequests":{"nodes":[{"number":7,"commits":{"nodes":[{"commit":` +
			`{"oid":"abc","checkSuites":{"pageInfo":{"hasNextPage":false},"nodes":[{"databaseId":1,"checkRuns":` +
			`{"pageInfo":{"hasNextPage":false},"nodes":[{"databaseId":2,"name":` + name + `}]}}]}}}]}}]}}}}`
	}
	// The reset is whole seconds, and the reading judges it against the moment it is read at, which
	// the row fixes a quarter of a second past a whole second (GraphQLRateLimitAt): a reset case's
	// wait is the reset less that moment, to the nanosecond.
	now := time.Date(2026, 11, 14, 12, 0, 0, 250_000_000, time.UTC)
	resetAt := time.Unix(now.Add(90*time.Second).Unix(), 0)
	reset := strconv.FormatInt(resetAt.Unix(), 10)
	fromReset := resetAt.Sub(now)
	cases := []struct {
		name      string
		status    int
		header    http.Header
		body      string
		limited   bool
		secondary bool
		// wait is the limit's wait: GitHub's own, or for a case read from the reset (fromReset)
		// the reset less the moment the row reads it at.
		wait time.Duration
	}{{
		name:   "a check run named for the limit is a repository's data",
		status: http.StatusOK,
		body:   dataNamed(`"You have exceeded a secondary rate limit"`),
	}, {
		name:   "a check run named for the error type is a repository's data",
		status: http.StatusOK,
		body:   dataNamed(`"RATE_LIMITED"`),
	}, {
		name:   "a good answer",
		status: http.StatusOK,
		body:   dataNamed(`"ci-ok"`),
	}, {
		name:      "the secondary wording in an errors entry",
		status:    http.StatusOK,
		body:      `{"data":null,"errors":[{"message":"You have exceeded a secondary rate limit. Please wait a few minutes before you try again."}]}`,
		limited:   true,
		secondary: true,
		wait:      time.Minute,
	}, {
		name:    "an errors entry of type RATE_LIMITED",
		status:  http.StatusOK,
		header:  http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {reset}},
		body:    `{"data":null,"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded for installation"}]}`,
		limited: true,
		wait:    fromReset,
	}, {
		name:    "the request that spent the last point",
		status:  http.StatusOK,
		header:  http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {reset}},
		body:    dataNamed(`"ci-ok"`),
		limited: true,
		wait:    fromReset,
	}, {
		name:      "a retry-after at 200",
		status:    http.StatusOK,
		header:    http.Header{"Retry-After": {"60"}},
		body:      dataNamed(`"ci-ok"`),
		limited:   true,
		secondary: true,
		wait:      time.Minute,
	}, {
		name:    "a 403 with no requests remaining",
		status:  http.StatusForbidden,
		header:  http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {reset}},
		body:    `{"data":null,"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded for installation"}]}`,
		limited: true,
		wait:    fromReset,
	}, {
		name:      "a 403 with the secondary wording alone",
		status:    http.StatusForbidden,
		body:      `{"data":null,"errors":[{"message":"You have exceeded a secondary rate limit"}]}`,
		limited:   true,
		secondary: true,
		wait:      time.Minute,
	}, {
		// GitHub answers a secondary limit at 403 with its REST-shaped body, whose top-level
		// message carries the wording and whose `errors` carry nothing, and its documentation
		// says the retry-after may be absent. Read as the installation's spent GraphQL budget,
		// which holds only that installation's queries, such an answer would leave the
		// installation's REST reads going inside a limit GitHub shares with them, which is what
		// it warns may get an integration banned.
		name:      "a 403 whose body's own message carries the wording, with no retry-after",
		status:    http.StatusForbidden,
		body:      `{"message":"You have exceeded a secondary rate limit. Please wait a few minutes before you try again.","documentation_url":"https://docs.github.com/rest/overview/rate-limits-for-the-rest-api"}`,
		limited:   true,
		secondary: true,
		wait:      time.Minute,
	}, {
		name:      "a 403 with a retry-after",
		status:    http.StatusForbidden,
		header:    http.Header{"Retry-After": {"30"}},
		body:      `{"message":"You have exceeded a secondary rate limit"}`,
		limited:   true,
		secondary: true,
		wait:      30 * time.Second,
	}, {
		name:   "a 403 refusing the query",
		status: http.StatusForbidden,
		body:   `{"data":null,"errors":[{"type":"FORBIDDEN","message":"Resource not accessible by integration"}]}`,
	}, {
		name:      "a 429",
		status:    http.StatusTooManyRequests,
		header:    http.Header{"Retry-After": {"60"}},
		body:      `{"message":"You have exceeded a secondary rate limit"}`,
		limited:   true,
		secondary: true,
		wait:      time.Minute,
	}}
	for _, want := range cases {
		t.Run(want.name, func(t *testing.T) {
			header := want.header
			if header == nil {
				header = http.Header{}
			}
			limited, secondary := githubapp.GraphQLRateLimitAt(want.status, header, []byte(want.body), now)
			if (limited != nil) != want.limited {
				t.Fatalf("the answer read as limited = %v (%v), want %v", limited != nil, limited, want.limited)
			}
			// GraphQLRateLimit is the same reading at time.Now, so it reads the answer as the
			// reading at the row's moment does, whatever wait it asks for.
			if wrapped, wrappedSecondary := githubapp.GraphQLRateLimit(want.status, header, []byte(want.body)); (wrapped != nil) != (limited != nil) || wrappedSecondary != secondary {
				t.Errorf("GraphQLRateLimit read the answer as limited = %v and secondary = %v, want %v and %v, as the reading at the row's moment does", wrapped != nil, wrappedSecondary, limited != nil, secondary)
			}
			if limited == nil {
				return
			}
			if secondary != want.secondary {
				t.Errorf("the limit read as secondary = %v, want %v: the scope it is recorded under is which of the two it is", secondary, want.secondary)
			}
			if limited.Wait != want.wait {
				t.Errorf("the limit asks for %s, want %s: GitHub's own, or the reset %s less the moment %s it is read at", limited.Wait, want.wait, resetAt, now)
			}
		})
	}
}

// The text of an answer its reader takes as a failure carries GitHub's body at every status but a
// 2xx, where it ends at the status: a 2xx body is the data the request asked for -- a token the
// mint answers 200 rather than 201 with, a private repository's pull requests -- and a loop notes
// the text as the cause GET /healthz serves with no credential. StatusError's text is StatusText's.
// A refusal keeps its body, and an answer with no body ends at the status at any status.
func TestTheTextOfA2xxAnswerLeavesItsBodyOut(t *testing.T) {
	const marker = "ghs_an-installation-token-4324"
	data := `{"token":"` + marker + `","expires_at":"2026-11-18T06:00:00Z"}`
	rows := []struct {
		name string
		text string
		want string
	}{
		{name: "StatusText of a 200 with data", text: githubapp.StatusText(http.StatusOK, data), want: "status 200"},
		{name: "StatusText of a 201 with data, as bytes", text: githubapp.StatusText(http.StatusCreated, []byte(data)), want: "status 201"},
		{name: "StatusText of a 204 with a body", text: githubapp.StatusText(http.StatusNoContent, data), want: "status 204"},
		{name: "StatusError of a 200 with data", text: (&githubapp.StatusError{Status: http.StatusOK, Body: data}).Error(), want: "status 200"},
		{name: "StatusError of a 202 with data", text: (&githubapp.StatusError{Status: http.StatusAccepted, Body: data}).Error(), want: "status 202"},
		{name: "StatusText of a refusal", text: githubapp.StatusText(http.StatusNotFound, `{"message":"Not Found"}`), want: `status 404: {"message":"Not Found"}`},
		{name: "StatusError of a failure", text: (&githubapp.StatusError{Status: http.StatusInternalServerError, Body: `{"message":"Server Error"}`}).Error(), want: `status 500: {"message":"Server Error"}`},
		{name: "StatusText of a refusal with no body", text: githubapp.StatusText(http.StatusConflict, ""), want: "status 409"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if row.text != row.want || strings.Contains(row.text, marker) {
				t.Fatalf("the text reads %q, want %q, which carries no 2xx answer's data", row.text, row.want)
			}
		})
	}
}

// TestRateLimitBoundsTheWaitGitHubNames: RateLimit's wait, which rateLimitWait reads (read here at
// a moment the row fixes, RateLimitAt), keeps the one rule every reader of a server's wait in this
// module keeps (internal/serverwait). A Retry-After of 9999999999 seconds and an X-RateLimit-Reset
// of math.MaxInt64 with no requests left are past what a Duration holds, and a Retry-After of two
// hours is past GitHub's own longest wait; each reads as one hour. Converted as they came, the
// first two read as zero or a negative wait, which every caller takes for no wait at all, and an
// unbounded third would hold every App-JWT call for two hours. A negative Retry-After and a reset
// already past read as no wait, and an ordinary value of each header reads as itself. The test
// counts the rows it drove and fails under the number the table must hold.
func TestRateLimitBoundsTheWaitGitHubNames(t *testing.T) {
	const rowsToDrive = 7
	// The reset is whole seconds, and rateLimitWait reads it against the moment it is read at, which
	// the row fixes a quarter of a second past a whole second (RateLimitAt): the row with a reset
	// ahead (resetAt) waits the reset less that moment, to the nanosecond.
	now := time.Date(2026, 11, 14, 12, 0, 0, 250_000_000, time.UTC)
	exhausted := func(reset string) http.Header {
		return http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {reset}}
	}
	resetAt := time.Unix(now.Add(90*time.Second).Unix(), 0)
	rows := []struct {
		name   string
		header http.Header
		want   time.Duration
	}{
		{"a Retry-After of 9999999999 seconds", http.Header{"Retry-After": {"9999999999"}}, time.Hour},
		{"an X-RateLimit-Reset of math.MaxInt64 with no requests left", exhausted(strconv.FormatInt(math.MaxInt64, 10)), time.Hour},
		{"a Retry-After of two hours", http.Header{"Retry-After": {"7200"}}, time.Hour},
		{"a negative Retry-After", http.Header{"Retry-After": {"-30"}}, 0},
		{"an X-RateLimit-Reset an hour past with no requests left", exhausted(strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)), 0},
		{"a Retry-After of 30 seconds", http.Header{"Retry-After": {"30"}}, 30 * time.Second},
		{"an X-RateLimit-Reset 90 seconds out with no requests left", exhausted(strconv.FormatInt(resetAt.Unix(), 10)), resetAt.Sub(now)},
	}
	driven := 0
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			driven++
			limited := githubapp.RateLimitAt(http.StatusTooManyRequests, row.header, nil, now)
			if limited == nil {
				t.Fatal("a 429 read as no rate limit")
			}
			// RateLimit is the same reading at time.Now, so it finds the limit the reading at the
			// row's moment finds, whatever wait it asks for.
			if githubapp.RateLimit(http.StatusTooManyRequests, row.header, nil) == nil {
				t.Error("RateLimit read the 429 as no rate limit, where the reading at the row's moment found one")
			}
			if limited.Wait != row.want {
				t.Errorf("the limit asks for %s, want %s", limited.Wait, row.want)
			}
		})
	}
	if driven < rowsToDrive {
		t.Fatalf("the table drove %d rows, want %d", driven, rowsToDrive)
	}
}
