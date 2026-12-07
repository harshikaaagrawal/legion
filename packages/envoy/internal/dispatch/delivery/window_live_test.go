package delivery

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestWindowReconcileLive runs the production Pass, with its waits, against GitHub through gh
// and gh's configured credential, and writes each read's first answer, every call and the pass's
// log lines to DISPATCH_WINDOW_LIVE_DIR: the answers delivery/testdata/window_*.json hold, and the
// measurement cmd/dispatch/README.md's "Merge window" gives. The reconcile's client holds the
// local fixture's installation token, which reaches only the local proxy: each read the proxy
// passes on, and each read of the closed-pull control and the stack schema, is a gh subprocess,
// which sends GitHub whatever credential gh is configured with, never the fixture's token. No App
// private key is read by the test. Set DISPATCH_WINDOW_LIVE=1 to run it, and
// DISPATCH_WINDOW_LIVE_REPOS to read other repositories than cybermonklabs/legion.
func TestWindowReconcileLive(t *testing.T) {
	if os.Getenv("DISPATCH_WINDOW_LIVE") != "1" {
		t.Skip("set DISPATCH_WINDOW_LIVE=1 to measure complete reads against GitHub")
	}
	out := os.Getenv("DISPATCH_WINDOW_LIVE_DIR")
	if out == "" {
		t.Fatal("DISPATCH_WINDOW_LIVE_DIR must name a private capture directory")
	}
	repos := []string{"cybermonklabs/legion"}
	if value := os.Getenv("DISPATCH_WINDOW_LIVE_REPOS"); value != "" {
		repos = strings.Split(value, ",")
	}
	pool, ctx := deliveryTestPool(t)
	fake := newFakeGitHub(t)
	var mu sync.Mutex
	var calls []map[string]any
	captures := map[string]any{}
	var metrics bytes.Buffer
	t.Cleanup(func() {
		for kind, capture := range captures {
			data, err := json.MarshalIndent(capture, "", "  ")
			if err != nil {
				t.Error(err)
				continue
			}
			if err := os.WriteFile(filepath.Join(out, "window_"+kind+".json"), append(data, '\n'), 0600); err != nil {
				t.Error(err)
			}
		}
		if err := os.WriteFile(filepath.Join(out, "window_metrics.jsonl"), metrics.Bytes(), 0600); err != nil {
			t.Error(err)
		}
		data, err := json.MarshalIndent(calls, "", "  ")
		if err != nil {
			t.Error(err)
			return
		}
		if err := os.WriteFile(filepath.Join(out, "window_calls.json"), append(data, '\n'), 0600); err != nil {
			t.Error(err)
		}
	})
	proxy := func(w http.ResponseWriter, r *http.Request) {
		args := []string{"api", strings.TrimPrefix(r.URL.RequestURI(), "/"), "--include"}
		var input []byte
		kind := "rules"
		if r.Method == http.MethodPost {
			args = []string{"api", "graphql", "--include", "--input", "-"}
			var err error
			input, err = io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				http.Error(w, "cannot read query", 500)
				return
			}
			var request struct {
				Query     string
				Variables map[string]any
			}
			if err := json.Unmarshal(input, &request); err != nil {
				t.Error(err)
				http.Error(w, "invalid query", 500)
				return
			}
			switch {
			case strings.Contains(request.Query, "mergeQueue"):
				kind = "queue"
			case strings.Contains(request.Query, "pullRequests(states:OPEN"):
				kind = "open"
			case strings.Contains(request.Query, "$cursor:String!"):
				kind = "reviews"
			default:
				kind = "direct"
			}
		}
		command := exec.CommandContext(r.Context(), "gh", args...)
		command.Stdin = bytes.NewReader(input)
		var stderr bytes.Buffer
		command.Stderr = &stderr
		started := time.Now()
		output, callErr := command.Output()
		elapsed := time.Since(started)
		response, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(output)), r)
		if err != nil {
			t.Errorf("gh %v: %v (%v); %s", args, err, callErr, stderr.String())
			http.Error(w, "live GitHub read failed", 502)
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Error(err)
			http.Error(w, "cannot read GitHub response", 502)
			return
		}
		var data any
		if err := json.Unmarshal(body, &data); err != nil {
			t.Error(err)
			http.Error(w, "invalid GitHub JSON", 502)
			return
		}
		mu.Lock()
		gh := append([]string{"gh"}, args...)
		calls = append(calls, map[string]any{"kind": kind, "command": gh, "request": json.RawMessage(input), "elapsed_seconds": elapsed.Seconds(), "status": response.StatusCode})
		if _, exists := captures[kind]; !exists {
			about := fmt.Sprintf("GitHub's answer to the merge window reconcile's %s read, captured on %s by TestWindowReconcileLive (DISPATCH_WINDOW_LIVE=1) through gh's configured credential, not the fixture's installation token: `%s`", kind, time.Now().UTC().Format(time.DateOnly), strings.Join(gh, " "))
			if len(input) > 0 {
				about += ", with request on its standard input"
			}
			captures[kind] = map[string]any{"about": about + ".", "command": gh, "request": json.RawMessage(input), "response": data}
		}
		mu.Unlock()
		for key, values := range response.Header {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}
		w.WriteHeader(response.StatusCode)
		_, _ = w.Write(body)
	}
	fake.handle("POST /graphql", proxy)
	fake.handle("GET /repos/{owner}/{repo}/rules/branches/{branch}", proxy)
	logger := slog.New(slog.NewJSONHandler(&metrics, nil))
	run := func(repo string) {
		t.Helper()
		passCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
		defer cancel()
		r := NewWindowReconcile(pool, fake.newTestClient(), &windowTestCI{present: false}, []string{repo}, logger)
		start := time.Now()
		if err := r.Pass(passCtx); err != nil {
			t.Fatalf("%s complete Pass: %v", repo, err)
		}
		elapsed := time.Since(start)
		if elapsed > 4*time.Minute {
			t.Fatalf("%s complete Pass took %s", repo, elapsed)
		}
		t.Logf("%s complete Pass: %s", repo, elapsed)
	}
	for _, repo := range repos {
		run(repo)
	}
	// A real closed pull request's retained approval, absent from the open list, exercises a
	// direct read without changing any production GitHub state; the read finds it closed, so it
	// leaves the retained set, and the next pass reads it no more.
	for _, repo := range repos {
		body, err := exec.CommandContext(ctx, "gh", "api", "repos/"+repo+"/pulls?state=closed&per_page=1").Output()
		if err != nil {
			t.Fatal(err)
		}
		var closed []struct {
			Number int `json:"number"`
		}
		if err := json.Unmarshal(body, &closed); err != nil || len(closed) != 1 {
			t.Fatalf("closed-pull direct-read control: %s, %v", body, err)
		}
		if _, err := pool.Exec(ctx, `
			insert into pull_request_reviews (repo, number, reviewer, review_id, state, commit_sha, submitted_at)
			values ($1, $2, 'live-direct-control', 1, 'APPROVED', 'unknown', now()) on conflict do nothing`, repo, closed[0].Number); err != nil {
			t.Fatal(err)
		}
		run(repo)
		var left int
		if err := pool.QueryRow(ctx, `select count(*) from pull_request_reviews where repo = $1 and number = $2`, repo, closed[0].Number).Scan(&left); err != nil || left != 0 {
			t.Fatalf("the closed #%d keeps %d reviews after its direct read (%v), want none", closed[0].Number, left, err)
		}
	}
	if _, ok := captures["direct"]; !ok {
		t.Fatal("direct-read control did not issue a query")
	}
	captures["stack_schema"] = liveStackSchema(t, ctx, repos)
	t.Logf("captured %d real GitHub calls in %s", len(calls), out)
}

// liveStackSchema captures GitHub's GraphQL schema of a pull request's stack, which the list and
// the direct read ask for (windowPullSelection) in place of a REST read of each pull request, and
// every stacked pull request among the newest 1,000 of each repository, the most a search pages to.
// Introspection allows two uses of __Type.fields in one query, so the schema is two queries.
func liveStackSchema(t *testing.T, ctx context.Context, repos []string) map[string]any {
	t.Helper()
	gh := func(command ...string) []byte {
		t.Helper()
		body, err := exec.CommandContext(ctx, "gh", command...).Output()
		if err != nil {
			t.Fatalf("gh %v: %v", command, err)
		}
		return body
	}
	var commands [][]string
	var responses []any
	for _, query := range []string{
		`{stack:__type(name:"PullRequestStack"){fields{name type{kind name ofType{kind name}}}} entry:__type(name:"PullRequestStackEntry"){fields{name type{kind name ofType{kind name}}}}}`,
		`{pull:__type(name:"PullRequest"){fields{name type{kind name ofType{kind name}}}}}`,
	} {
		command := []string{"api", "graphql", "-f", "query=" + query}
		var response struct {
			Data map[string]struct {
				Fields []map[string]any `json:"fields"`
			} `json:"data"`
		}
		if err := json.Unmarshal(gh(command...), &response); err != nil {
			t.Fatalf("gh %v: %v", command, err)
		}
		// PullRequest has over a hundred fields: keep the two the window reads.
		if pull, ok := response.Data["pull"]; ok {
			pull.Fields = slices.DeleteFunc(pull.Fields, func(f map[string]any) bool { return f["name"] != "stack" && f["name"] != "stackEntry" })
			response.Data["pull"] = pull
		}
		commands, responses = append(commands, append([]string{"gh"}, command...)), append(responses, response)
	}
	stacked := map[string][]any{}
	for _, repo := range repos {
		command := []string{"api", "graphql", "--paginate", "-f", `query=query($endCursor:String){search(type:ISSUE,query:"repo:` + repo + ` is:pr",first:100,after:$endCursor){pageInfo{hasNextPage endCursor} nodes{... on PullRequest{number stack{number baseRefName size} stackEntry{position}}}}}`,
			"--jq", `.data.search.nodes[] | select(.stack != null)`}
		commands = append(commands, append([]string{"gh"}, command...))
		stacked[repo] = []any{}
		for line := range strings.Lines(string(gh(command...))) {
			var pull any
			if err := json.Unmarshal([]byte(line), &pull); err != nil {
				t.Fatalf("a stacked pull request of %s: %v", repo, err)
			}
			stacked[repo] = append(stacked[repo], pull)
		}
	}
	return map[string]any{
		"about": fmt.Sprintf("GitHub's GraphQL schema of pull request stacks and the stacked pull requests among the newest 1,000 of each repository read, captured on %s by TestWindowReconcileLive through gh's configured credential with the commands below; "+
			"the PullRequest type is cut to its stack and stackEntry fields. The window reads stack{number baseRefName} in its list and direct reads. "+
			"Where stacked lists no pull request for a repository, no stack object was there to capture, and its shape is this schema's.", time.Now().UTC().Format(time.DateOnly)),
		"commands":  commands,
		"responses": responses,
		"stacked":   stacked,
	}
}
