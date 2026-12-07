package githubapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// HasCommit reads `GET /repos/{owner}/{repo}/commits/{sha}` for the smallest answer GitHub
// sends and proves the repository holds no such commit from one answer alone: the 422 whose
// message begins "No commit found for SHA". GitHub answers the same status for a validation
// failure and for an endpoint it has throttled, so every other 422 is the error that says
// Dispatch cannot tell, as a refusal, a rate limit, a repository the App cannot see and a
// failure of GitHub's own are.
func TestHasCommitProvesAbsenceFromGitHubsNoCommitMessageAlone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header map[string]string
		body   string
		// held is the answer HasCommit must give; errorText, unreadable and limited say which
		// error must come with it, and an empty errorText with neither flag wants no error.
		// errorEnd, when set, is the text that failed read's error must end with.
		held       bool
		unreadable bool
		limited    bool
		errorText  string
		errorEnd   string
	}{
		{
			name:   "the repository holds the commit",
			status: http.StatusOK,
			body:   mainCommit + "\n",
			held:   true,
		},
		{
			name:   "GitHub found no commit for the SHA",
			status: http.StatusUnprocessableEntity,
			body:   fmt.Sprintf(`{"message":"No commit found for SHA: %s","documentation_url":"https://docs.github.com/rest/commits/commits#get-a-commit"}`, mainCommit),
		},
		{
			name:      "another 422",
			status:    http.StatusUnprocessableEntity,
			body:      `{"message":"Validation failed, or the endpoint has been spammed."}`,
			errorText: "status 422",
		},
		{
			name:      "a 422 whose body is not JSON",
			status:    http.StatusUnprocessableEntity,
			body:      "No commit found for SHA: " + mainCommit,
			errorText: "status 422",
		},
		{
			name:       "the token is refused the resource",
			status:     http.StatusForbidden,
			body:       `{"message":"Resource not accessible by integration"}`,
			unreadable: true,
		},
		{
			name:    "the installation's rate limit is exhausted",
			status:  http.StatusForbidden,
			header:  map[string]string{"X-RateLimit-Remaining": "0", "Retry-After": "60"},
			body:    `{"message":"API rate limit exceeded for installation ID 77."}`,
			limited: true,
		},
		{
			name:       "the App cannot see the repository",
			status:     http.StatusNotFound,
			body:       `{"message":"Not Found"}`,
			unreadable: true,
		},
		{
			name:      "GitHub failed",
			status:    http.StatusInternalServerError,
			body:      `{"message":"Server Error"}`,
			errorText: "status 500",
		},
		{
			// StatusError's text ends at the status when GitHub answers no body (StatusText).
			name:      "GitHub failed with no body",
			status:    http.StatusInternalServerError,
			errorText: "status 500",
			errorEnd:  "/repos/legion/arch/commits/" + mainCommit + ": status 500",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked []string
			client := branchServer(t, func(w http.ResponseWriter, r *http.Request) {
				asked = append(asked, r.Method+" "+r.URL.EscapedPath()+" "+r.Header.Get("Authorization")+" "+r.Header.Get("Accept"))
				for name, value := range tc.header {
					w.Header().Set(name, value)
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})

			held, err := client.HasCommit(context.Background(), "ghs_installation", "legion", "arch", mainCommit)
			if held != tc.held {
				t.Fatalf("HasCommit on a %d = %v, %v; want %v", tc.status, held, err, tc.held)
			}
			limited, isLimit := AsRateLimit(err)
			switch {
			case tc.limited:
				if !isLimit || limited.Wait <= 0 {
					t.Fatalf("HasCommit on a rate-limited %d: err=%v, want the rate limit with a wait", tc.status, err)
				}
			case tc.unreadable:
				if !errors.Is(err, ErrRepositoryUnreadable) || !strings.Contains(err.Error(), "legion/arch") {
					t.Fatalf("HasCommit on a %d: err=%v, want ErrRepositoryUnreadable naming legion/arch", tc.status, err)
				}
			case tc.errorText != "":
				if err == nil || errors.Is(err, ErrRepositoryUnreadable) || isLimit {
					t.Fatalf("HasCommit on a %d: err=%v, want a failed read, neither unreadable nor a rate limit", tc.status, err)
				}
				if !strings.Contains(err.Error(), tc.errorText) || !strings.Contains(err.Error(), "/repos/legion/arch/commits/"+mainCommit) {
					t.Fatalf("HasCommit on a %d: err=%v, want %q and the target named", tc.status, err, tc.errorText)
				}
				if !strings.HasSuffix(err.Error(), tc.errorEnd) {
					t.Fatalf("HasCommit on a %d: err=%v, want it to end with %q", tc.status, err, tc.errorEnd)
				}
			default:
				if err != nil {
					t.Fatalf("HasCommit on a %d: err=%v, want none", tc.status, err)
				}
			}
			want := []string{"GET /repos/legion/arch/commits/" + mainCommit + " Bearer ghs_installation application/vnd.github.sha"}
			if !reflect.DeepEqual(asked, want) {
				t.Fatalf("GitHub saw %q, want %q", asked, want)
			}
		})
	}

	// A deployment holding no App key has no client, and the read says so rather than that the
	// repository does not hold the commit.
	var none *Client
	if held, err := none.HasCommit(context.Background(), "ghs_installation", "legion", "arch", mainCommit); held || !errors.Is(err, ErrNoAppKey) {
		t.Fatalf("HasCommit without a client = %v, %v; want false and ErrNoAppKey", held, err)
	}
}

// TestCommitOnBranchReadsAComparisonWhoseFirstPagePassesTheLimit: GitHub sends a comparison's
// changed files on its first page alone, so the read asks for the second page, which holds the
// status and no files. Against a read of the first page alone, each case fails with the client's
// 1 MiB limit.
func TestCommitOnBranchReadsAComparisonWhoseFirstPagePassesTheLimit(t *testing.T) {
	const baseCommit = "1111111111111111111111111111111111111111"
	// Three hundred files whose patches are 4 KiB each put page 1 over the client's 1 MiB limit.
	file := `{"patch":"` + strings.Repeat("x", 4096) + `"},`
	files := strings.TrimSuffix(strings.Repeat(file, 300), ",")
	if len(files) <= responseLimit {
		t.Fatalf("the first page's files are %d bytes, want more than the client's limit of %d", len(files), responseLimit)
	}

	for _, base := range []struct {
		name string
		ref  string
	}{
		{"CommitBase", baseCommit},
		{"BranchBaseMain", "main"},
	} {
		for _, tc := range []struct {
			name   string
			status string
			held   bool
		}{
			{"AheadIsNotHeld", "ahead", false},
			{"IdenticalIsHeld", "identical", true},
			{"BehindIsHeld", "behind", true},
		} {
			t.Run(base.name+"/"+tc.name, func(t *testing.T) {
				var mu sync.Mutex
				var asked []string
				client := branchServer(t, func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					asked = append(asked, r.Method+" "+r.URL.RequestURI())
					mu.Unlock()

					if r.URL.Query().Get("page") == "2" {
						fmt.Fprintf(w, `{"status":%q}`, tc.status)
					} else {
						fmt.Fprintf(w, `{"status":%q,"files":[%s]}`, tc.status, files)
					}
				})

				held, err := client.CommitOnBranch(t.Context(), "ghs_installation", "legion", "arch", base.ref, mainCommit)
				if err != nil || held != tc.held {
					t.Errorf("CommitOnBranch = %v, %v; want %v, nil", held, err, tc.held)
				}
				want := []string{"GET /repos/legion/arch/compare/" + base.ref + "..." + mainCommit + "?per_page=1&page=2"}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(asked, want) {
					t.Errorf("GitHub saw %q; want %q", asked, want)
				}
			})
		}
	}
}

// TestCommitOnBranchTellsTheComparesNotFoundFromARefusal: GitHub's 404 on the compare, which it
// answers for a pair it cannot compare as for a repository the installation cannot see, is
// ErrCompareNotFound and ErrRepositoryUnreadable both; GitHub's 422 whose message begins `No commit
// found` is ErrCompareNotFound and GitHub's 422 both; GitHub's 422 whose errors name the Comparison
// `not_available` (testdata/compare-not-available.json) is no failure but the answer that the branch
// does not hold the commit, false with no error; any other 422 (a validation failure, an endpoint
// GitHub has throttled) is GitHub's 422 alone; a 403 that is no rate limit is
// ErrRepositoryUnreadable alone; and a rate limit is none of them.
func TestCommitOnBranchTellsTheComparesNotFoundFromARefusal(t *testing.T) {
	// The fixture holds GitHub's body alone, as it sent it for google/material-design-icons's
	// compare 3.0.2...4.0.0 (page 2 of one commit), as every compare-*.json holds its body alone;
	// the 422 GitHub sent it with is no part of the file, so the row sends it.
	notAvailable, err := os.ReadFile(filepath.Join("testdata", "compare-not-available.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                 string
		status               int
		header               http.Header
		body                 string
		notFound, unreadable bool
		// answered is a row CommitOnBranch answers "does not hold": false with no error.
		answered bool
	}{
		{name: "NotFound", status: http.StatusNotFound, body: `{"message":"Not Found"}`, notFound: true, unreadable: true},
		{name: "Forbidden", status: http.StatusForbidden, body: `{"message":"Resource not accessible by integration"}`, unreadable: true},
		{name: "RateLimited", status: http.StatusForbidden, header: http.Header{"X-Ratelimit-Remaining": {"0"}}, body: `{"message":"API rate limit exceeded"}`},
		{name: "NoCommitFound", status: http.StatusUnprocessableEntity, body: `{"message":"No commit found for SHA: ` + mainCommit + `"}`, notFound: true},
		{name: "NotAvailable", status: http.StatusUnprocessableEntity, body: string(notAvailable), answered: true},
		{name: "Unprocessable", status: http.StatusUnprocessableEntity, body: `{"message":"Validation Failed"}`},
		{name: "Spammed", status: http.StatusUnprocessableEntity, body: `{"message":"Validation failed, or the endpoint has been spammed."}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := branchServer(t, func(w http.ResponseWriter, r *http.Request) {
				for name, values := range tc.header {
					w.Header()[name] = values
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			})
			held, err := client.CommitOnBranch(t.Context(), "ghs_installation", "legion", "arch", "main", mainCommit)
			if tc.answered {
				if held || err != nil {
					t.Fatalf("CommitOnBranch answered %d = %v, %v; want false and no error: GitHub cannot build the diff only where the branch does not hold the commit", tc.status, held, err)
				}
				return
			}
			if held || err == nil {
				t.Fatalf("CommitOnBranch answered %d = %v, %v; want false and an error", tc.status, held, err)
			}
			if got := errors.Is(err, ErrCompareNotFound); got != tc.notFound {
				t.Errorf("CommitOnBranch answered %d: errors.Is(%v, ErrCompareNotFound) = %v, want %v", tc.status, err, got, tc.notFound)
			}
			if got := errors.Is(err, ErrRepositoryUnreadable); got != tc.unreadable {
				t.Errorf("CommitOnBranch answered %d: errors.Is(%v, ErrRepositoryUnreadable) = %v, want %v", tc.status, err, got, tc.unreadable)
			}
			var limited *RateLimitError
			if got := errors.As(err, &limited); got != (tc.name == "RateLimited") {
				t.Errorf("CommitOnBranch answered %d: a rate limit = %v (%v)", tc.status, got, err)
			}
			var status *StatusError
			if got := errors.As(err, &status) && status.Status == http.StatusUnprocessableEntity; got != (tc.status == http.StatusUnprocessableEntity) {
				t.Errorf("CommitOnBranch answered %d: a StatusError 422 = %v (%v)", tc.status, got, err)
			}
		})
	}
}

// TestTheCompareReadNeverAsksForPageOne: a deploy is attributed by whether its commit holds a
// pull request's merge commit, read from GitHub's compare of the two.
// Over the four answers GitHub gave for cybermonklabs/legion (testdata/compare-behind.json,
// -identical, -ahead and -diverged, each captured as page 2 of one commit), behind and identical
// hold the merge, ahead and diverged do not, and every request asks for page 2 with one commit, so
// no answer carries page 1's files.
func TestTheCompareReadNeverAsksForPageOne(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		held    bool
	}{
		{"compare-behind.json", true},
		{"compare-identical.json", true},
		{"compare-ahead.json", false},
		{"compare-diverged.json", false},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			answer, err := os.ReadFile(filepath.Join("testdata", tc.fixture))
			if err != nil {
				t.Fatal(err)
			}
			var captured struct {
				URL        string `json:"url"`
				Status     string `json:"status"`
				BaseCommit struct {
					SHA string `json:"sha"`
				} `json:"base_commit"`
			}
			if err := json.Unmarshal(answer, &captured); err != nil {
				t.Fatal(err)
			}
			base, head, found := strings.Cut(captured.URL[strings.LastIndex(captured.URL, "/")+1:], "...")
			if !found || base != captured.BaseCommit.SHA {
				t.Fatalf("the fixture compares %q, want base...head", captured.URL)
			}
			var mu sync.Mutex
			var asked []url.Values
			client := branchServer(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				asked = append(asked, r.URL.Query())
				mu.Unlock()
				_, _ = w.Write(answer)
			})
			held, err := client.CommitOnBranch(t.Context(), "ghs_installation", "cybermonklabs", "legion", base, head)
			if err != nil || held != tc.held {
				t.Fatalf("CommitOnBranch over %s (status %s) = %v, %v; want %v", tc.fixture, captured.Status, held, err, tc.held)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(asked) != 1 || asked[0].Get("page") != "2" || asked[0].Get("per_page") != "1" {
				t.Fatalf("GitHub was asked %v, want one request for page 2 of one commit", asked)
			}
		})
	}
}
