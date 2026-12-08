package mergewindow_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func groupLoad(count int) func(context.Context, string, time.Time) (mergewindow.Snapshot, error) {
	return func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		s := mergewindow.Snapshot{Repo: repo}
		for n := 1; n <= count; n++ {
			s.MergeGroups = append(s.MergeGroups, fmt.Sprintf("%040x", n))
		}
		return s, nil
	}
}

func TestPostAttemptsShareInstallationBudgetRollingHour(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	h.Evaluator.Load = groupLoad(501)
	start := h.Clock.Now()
	other := replica(h.Evaluator)
	other.GitHub = h.GitHubClient()
	other.Repos = []string{"o/other"}
	for n := range 7 {
		e := h.Evaluator
		if n%2 == 1 {
			e = other
		}
		e.Pass(t.Context())
		if n < 6 {
			h.Clock.Advance(time.Minute)
		}
	}
	if n := h.GitHub.Attempts(); n != 400 {
		t.Fatalf("rolling hour attempted %d, want 400", n)
	}
	var retryAt time.Time
	if err := h.Store.Pool.QueryRow(t.Context(), `select retry_at from merge_window_passes where repo='o/r'`).Scan(&retryAt); err != nil {
		t.Fatal(err)
	}
	if want := start.Add(time.Hour); !retryAt.Equal(want) {
		t.Fatalf("the 400-attempt hour retries at %v, want %v", retryAt, want)
	}
	h.Clock.Advance(start.Add(time.Hour - time.Nanosecond).Sub(h.Clock.Now()))
	if next := other.Pass(t.Context()); !next.Equal(retryAt) {
		t.Fatalf("before the hour boundary the replica retries at %v, want %v", next, retryAt)
	}
	if n := h.GitHub.Attempts(); n != 400 {
		t.Fatalf("before hour boundary attempted %d, want 400", n)
	}
	h.Clock.Advance(time.Nanosecond)
	if next, want := other.Pass(t.Context()), start.Add(time.Hour+time.Minute); !next.Equal(want) {
		t.Fatalf("at the hour boundary the next minute retries at %v, want %v", next, want)
	}
	if n := h.GitHub.Attempts(); n != 460 {
		t.Fatalf("at hour boundary attempted %d, want 460", n)
	}

	for _, row := range []struct {
		name         string
		hour, minute time.Duration
	}{
		{name: "minute_limit_expires_last", hour: 30 * time.Second, minute: 50 * time.Second},
		{name: "hour_limit_expires_last", hour: 50 * time.Second, minute: 30 * time.Second},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
			h.Evaluator.Clock = h.Clock
			h.Evaluator.Load = groupLoad(1)
			other := replica(h.Evaluator)
			other.GitHub = h.GitHubClient()
			other.Repos = []string{"o/other"}
			start := h.Clock.Now()
			h.Exec(`insert into merge_window_post_attempts (installation, attempted_at)
				select 'installation:1', $1 from generate_series(1, $2)`,
				start.Add(-time.Hour+row.hour), mergewindow.PostsPerHour-mergewindow.PostsPerMinute)
			h.Exec(`insert into merge_window_post_attempts (installation, attempted_at)
				select 'installation:1', $1 from generate_series(1, $2)`,
				start.Add(-time.Minute+row.minute), mergewindow.PostsPerMinute)
			want := start.Add(max(row.hour, row.minute))
			for n, evaluator := range []*mergewindow.Evaluator{h.Evaluator, other} {
				if due := evaluator.Pass(t.Context()); !due.Equal(want) {
					t.Fatalf("replica %d returned retry %v, want the later limiting expiry %v", n, due, want)
				}
			}
			if n := h.GitHub.Attempts(); n != 0 {
				t.Fatalf("exhausted shared bounds sent %d attempts, want none", n)
			}
			h.Clock.Set(start.Add(min(row.hour, row.minute)))
			if due := other.Pass(t.Context()); !due.Equal(want) {
				t.Fatalf("after the earlier limit expires retry = %v, want %v", due, want)
			}
			h.Clock.Set(want.Add(-time.Nanosecond))
			other.Pass(t.Context())
			if n := h.GitHub.Attempts(); n != 0 {
				t.Fatalf("before the later limiting expiry sent %d attempts, want none", n)
			}
			h.Clock.Set(want)
			other.Pass(t.Context())
			if n := h.GitHub.Attempts(); n != 1 {
				t.Fatalf("at the later limiting expiry sent %d attempts, want one", n)
			}
			h.Pass()
			if n := h.GitHub.Attempts(); n != 2 {
				t.Fatalf("the other replica could not use the freed shared budget: %d attempts, want two", n)
			}
		})
	}
}

func TestPostAttemptsShareInstallationBudgetLocallyHeld(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	limits := ratelimit.New(h.Store.Pool)
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithLimits(limits))
	// Cache the scoped writer without posting, so the hold stops the write, not the mint.
	h.Evaluator.Load = groupLoad(0)
	h.Pass()
	other := replica(h.Evaluator)
	other.GitHub = h.GitHubClient(githubapp.WithLimits(limits))
	other.Repos = []string{"o/other"}
	other.Pass(t.Context())
	h.Evaluator.Load = groupLoad(1)
	other.Load = h.Evaluator.Load
	if err := limits.Record(t.Context(), githubapp.InstallationScope(1), time.Hour); err != nil {
		t.Fatal(err)
	}
	h.Pass()
	other.Pass(t.Context())
	if n := h.GitHub.Attempts(); n != 0 {
		t.Fatalf("a local hold sent %d writes", n)
	}
	var reserved int
	if err := h.Store.Pool.QueryRow(t.Context(), `select count(*) from merge_window_post_attempts`).Scan(&reserved); err != nil {
		t.Fatal(err)
	}
	if reserved != 0 {
		t.Fatalf("a request never sent consumed %d attempts", reserved)
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `delete from github_rate_limits`); err != nil {
		t.Fatal(err)
	}
	h.Clock.Advance(time.Hour)
	h.Pass()
	other.Pass(t.Context())
	if n := h.GitHub.Attempts(); n != 2 {
		t.Fatalf("after the local hold ended the replicas sent %d writes, want 2", n)
	}
	if err := h.Store.Pool.QueryRow(t.Context(), `select count(*) from merge_window_post_attempts`).Scan(&reserved); err != nil {
		t.Fatal(err)
	}
	if reserved != 2 {
		t.Fatalf("the two sent writes consumed %d shared attempts, want 2", reserved)
	}
}

func TestRejectedWriterStopsTheBatchAndTheRetryUsesANewWriter(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Evaluator.Load = groupLoad(3)
	h.GitHub.RefuseWrites(http.MethodPost, http.StatusUnauthorized, 1)
	retry := h.Pass()
	if n := h.GitHub.Attempts(); n != 1 {
		t.Fatalf("after the writer is rejected, sent %d writes, want only the rejected one", n)
	}
	var reserved int
	if err := h.Store.Pool.QueryRow(t.Context(), `select count(*) from merge_window_post_attempts`).Scan(&reserved); err != nil || reserved != 1 {
		t.Fatalf("the rejected attempt must stay charged: count=%d, err=%v", reserved, err)
	}
	if !retry.After(h.Clock.Now()) {
		t.Fatalf("writer retry was not deferred: %s", retry)
	}
	h.Pass()
	if n := h.GitHub.Attempts(); n != 1 {
		t.Fatalf("before the retry, sent %d writes, want 1", n)
	}
	h.Clock.Advance(retry.Sub(h.Clock.Now()))
	h.Pass()
	if attempted, posted := h.GitHub.Attempts(), len(h.Posted()); attempted != 4 || posted != 3 {
		t.Fatalf("a fresh writer did not recover the batch: %d attempts and %d accepted, want 4 and 3", attempted, posted)
	}
}
