package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/githubtest"
)

func TestTesterReviewFailureClassesKeepSubjectsUnread(t *testing.T) {
	for _, mode := range []string{"invalid cursor", "rate limit", "canceled continuation"} {
		t.Run(mode, func(t *testing.T) {
			r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
			pull := windowTestPull(7, "main")
			cursor := "page-0"
			if mode == "invalid cursor" {
				cursor = ""
			}
			pull["latestOpinionatedReviews"].(map[string]any)["pageInfo"] = map[string]any{"hasNextPage": true, "endCursor": cursor}
			fake.pulls = []map[string]any{pull}
			passCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			continued := 0
			r.github = newAppClient(t, githubtest.Spec{Handle: func(w http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodPost && req.URL.Path == "/graphql" {
					raw, err := io.ReadAll(req.Body)
					if err != nil {
						t.Errorf("read request: %v", err)
						return
					}
					req.Body = io.NopCloser(bytes.NewReader(raw))
					var body struct{ Query string }
					if err := json.Unmarshal(raw, &body); err != nil {
						t.Errorf("decode request: %v", err)
						return
					}
					if strings.Contains(body.Query, "pullRequest(number:$number)") {
						continued++
						switch mode {
						case "rate limit":
							w.Header().Set("X-RateLimit-Remaining", "0")
							w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
							mustEncode(t, w, map[string]any{"data": nil, "errors": []any{map[string]any{"type": "RATE_LIMITED", "message": "API rate limit exceeded for installation"}}})
						case "canceled continuation":
							cancel()
							<-req.Context().Done()
						default:
							t.Errorf("unexpected continuation for %s", mode)
						}
						return
					}
				}
				fake.app.mux.ServeHTTP(w, req)
			}})
			err := r.Pass(passCtx)
			wantContinuations := 1
			if mode == "invalid cursor" {
				wantContinuations = 0
			}
			if err == nil || continued != wantContinuations {
				t.Fatalf("mode=%s continuations=%d want=%d pass error=%v", mode, continued, wantContinuations, err)
			}
			t.Logf("the pass reports %s: %v", mode, err)
			read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 7 })
			if i < 0 || read.PullRequests[i].Facts == nil || !slices.Contains(read.PullRequests[i].Facts.Unread, mergewindow.UnreadReviews) {
				t.Fatalf("approved #7 vanished after %s: ReadWindow=%+v facts=%q", mode, read.PullRequests, factsRow(t, r, 7))
			}
			t.Logf("%s retains #7 with unread reviews", mode)
		})
	}
}
