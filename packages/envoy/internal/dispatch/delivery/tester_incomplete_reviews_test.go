package delivery

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// A continuation can be null or refused after the first page already identified
// an approved pull request. Either answer must retain that subject as unread.
func TestTesterIncompleteReviewAnswersKeepNewSubjects(t *testing.T) {
	for _, refused := range []bool{false, true} {
		name := "null continuation"
		if refused {
			name = "refused continuation"
		}
		t.Run(name, func(t *testing.T) {
			r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
			pull := windowTestPull(7, "main")
			pull["latestOpinionatedReviews"].(map[string]any)["pageInfo"] = map[string]any{"hasNextPage": true, "endCursor": "page-0"}
			fake.pulls = []map[string]any{pull}
			continued := 0
			r.github = newAppClient(t, githubtest.Spec{Handle: func(w http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodPost && req.URL.Path == "/graphql" {
					raw, err := io.ReadAll(req.Body)
					if err != nil {
						t.Errorf("read the GraphQL request: %v", err)
						return
					}
					req.Body = io.NopCloser(bytes.NewReader(raw))
					var body struct{ Query string }
					if err := json.Unmarshal(raw, &body); err != nil {
						t.Errorf("decode the GraphQL request: %v", err)
						return
					}
					if strings.Contains(body.Query, "pullRequest(number:$number)") {
						continued++
						if refused {
							mustEncode(t, w, map[string]any{"data": nil, "errors": []any{map[string]any{"type": "FORBIDDEN", "message": "review continuation deliberately refused"}}})
						} else {
							mustEncode(t, w, map[string]any{"data": map[string]any{"repository": map[string]any{"pullRequest": nil}, "rateLimit": map[string]any{"cost": 1}}})
						}
						return
					}
				}
				fake.app.mux.ServeHTTP(w, req)
			}})
			err := r.Pass(t.Context())
			if continued != 1 || (err != nil) != refused {
				t.Fatalf("continuations=%d, pass error=%v, refused=%t", continued, err, refused)
			}
			read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 7 })
			if i < 0 || read.PullRequests[i].Facts == nil || !slices.Contains(read.PullRequests[i].Facts.Unread, mergewindow.UnreadReviews) {
				t.Fatalf("a newly discovered approved pull request vanished after %s: ReadWindow=%+v facts=%q", name, read.PullRequests, factsRow(t, r, 7))
			}
			t.Logf("%s: the approval's subject remains with unread reviews", name)
		})
	}
}
