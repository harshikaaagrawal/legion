//go:build e2e

package main

// The live proof of a deploy's generation surface: the real envoy-dispatch process, on
// a Postgres database of its own and with a local NATS server, records the deploys of one program
// by generation through POST /api/v2/deploys, proving each commit through a GitHub stand-in
// (DISPATCH_GITHUB_API_BASE), and the dispatch command (packages/envoy-client/bin/dispatch.ts,
// run with bun) reads the program's current deploy after each post.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/githubtest"
	"github.com/sjawhar/envoy/internal/testnats"
)

// The two builds the posts deploy: generationBuild first, then generationRollback, an older build
// the program rolls back to.
const (
	generationBuild    = "1111111111111111111111111111111111111111"
	generationRollback = "2222222222222222222222222222222222222222"
)

// generationSession is the agent session the dispatch command runs as (DISPATCH_SESSION_ID).
const generationSession = "0195d1a0-7389-7000-8000-00000000e2e0"

// listedDeploy is one row of `dispatch deploys --json`.
type listedDeploy struct {
	ID                int64   `json:"id"`
	Program           string  `json:"program"`
	Commit            string  `json:"commit"`
	Generation        *int64  `json:"generation"`
	ConfigFingerprint *string `json:"config_fingerprint"`
}

func (d listedDeploy) String() string {
	generation, fingerprint := "none", "none"
	if d.Generation != nil {
		generation = fmt.Sprint(*d.Generation)
	}
	if d.ConfigFingerprint != nil {
		fingerprint = *d.ConfigFingerprint
	}
	return fmt.Sprintf("deploy %d of %s at %s, generation %s, fingerprint %s", d.ID, d.Program, d.Commit, generation, fingerprint)
}

// startGenerationGitHub stands in for GitHub: the App's installation on acme/widgets, its token,
// and the two builds' commits, which the repository holds. Any other request answers 404. proofs
// counts the reads of a build's commit, each of which a deploy's post makes to prove its commit.
func startGenerationGitHub(t *testing.T) (url string, proofs *atomic.Int64) {
	t.Helper()
	proofs = new(atomic.Int64)
	return githubtest.Server(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/installation":
			_, _ = io.WriteString(w, `{"id":1,"app_slug":"deploys-e2e","permissions":{"contents":"read"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/1/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"token":"ghs_deploys","expires_at":%q}`, time.Now().Add(time.Hour).Format(time.RFC3339))
		case r.Method == http.MethodGet && (r.URL.Path == "/repos/acme/widgets/commits/"+generationBuild || r.URL.Path == "/repos/acme/widgets/commits/"+generationRollback):
			proofs.Add(1)
			_, _ = fmt.Fprintf(w, `{"sha":%q}`, strings.TrimPrefix(r.URL.Path, "/repos/acme/widgets/commits/"))
		default:
			t.Logf("the GitHub stand-in answered 404 to %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found"}`)
		}
	}}), proofs
}

// TestDeploysByGeneration posts six deploys of program widgets to POST /api/v2/deploys and, after
// each, reads the program's current deploy with `dispatch deploys --repo acme/widgets`: a first
// deploy at generation 1 (201), a config-only roll of the same build at generation 2 (201, a new
// deploy), generation 2 again (200, the same deploy), a rollback to an older build at generation 4
// (201), generation 3, below the newest (409 DEPLOY_NOT_NEWEST, the current deploy unchanged), and
// generation 4 again (200, the same deploy).
func TestDeploysByGeneration(t *testing.T) {
	database := storetest.Open(t)
	_, natsURL := testnats.Start(t)
	_, pemText := githubapptest.Key(t)
	github, proofs := startGenerationGitHub(t)
	process := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{NATSURL: natsURL, Env: map[string]string{
		"DISPATCH_APP_CLIENT_ID":   "Iv1.deployse2e",
		"DISPATCH_APP_PEM_B64":     pemText,
		"DISPATCH_GITHUB_API_BASE": github,
	}})
	process.waitHealthy(t)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("Dispatch's output:\n%s", process.Output.String())
		}
	})

	cli, err := filepath.Abs("../../../envoy-client/bin/dispatch.ts")
	if err != nil {
		t.Fatal(err)
	}
	bun, err := exec.LookPath("bun")
	if err != nil {
		t.Fatalf("bun runs the dispatch command: %v", err)
	}
	current := func(t *testing.T) listedDeploy {
		t.Helper()
		home := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bun, cli, "deploys", "--repo", "acme/widgets", "--json")
		cmd.Dir = home
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + home, "XDG_CONFIG_HOME=" + home, "TMPDIR=" + home,
			"DISPATCH_HOST=omp", "DISPATCH_SESSION_ID=" + generationSession,
			"DISPATCH_URL=" + process.url(""), "DISPATCH_TOKEN=" + dispatchTestAgentToken,
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("dispatch deploys --repo acme/widgets --json: %v\n%s%s", err, stdout.String(), stderr.String())
		}
		var listed struct {
			Repo    string         `json:"repo"`
			Deploys []listedDeploy `json:"deploys"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &listed); err != nil {
			t.Fatalf("decode dispatch deploys: %v\n%s", err, stdout.String())
		}
		if len(listed.Deploys) != 1 {
			t.Fatalf("dispatch deploys lists %d deploys of acme/widgets, want the one program's: %s", len(listed.Deploys), stdout.String())
		}
		t.Logf("dispatch deploys --repo acme/widgets: %s", listed.Deploys[0])
		return listed.Deploys[0]
	}
	post := func(t *testing.T, commit string, generation int64, fingerprint string) (int, listedDeploy, string) {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"repo": "acme/widgets", "program": "widgets", "commit": commit,
			"generation": generation, "config_fingerprint": fingerprint,
		})
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequest(http.MethodPost, process.url("/api/v2/deploys"), bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Dispatch-User", dispatchTestLogin)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("POST /api/v2/deploys: %v", err)
		}
		defer response.Body.Close()
		answer, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		var deploy listedDeploy
		if response.StatusCode == http.StatusOK || response.StatusCode == http.StatusCreated {
			if err := json.Unmarshal(answer, &deploy); err != nil {
				t.Fatalf("decode the deploy: %v\n%s", err, answer)
			}
		}
		t.Logf("POST /api/v2/deploys %s: HTTP %d %s", body, response.StatusCode, bytes.TrimSpace(answer))
		return response.StatusCode, deploy, string(answer)
	}

	type step struct {
		name        string
		commit      string
		generation  int64
		fingerprint string
		status      int
		refusal     string
		// same is the step whose current deploy this step's must be; "" is a deploy of its own.
		same string
	}
	steps := []step{
		{name: "a first deploy at generation 1", commit: generationBuild, generation: 1, fingerprint: "config-1", status: http.StatusCreated},
		{name: "a config-only roll at generation 2", commit: generationBuild, generation: 2, fingerprint: "config-2", status: http.StatusCreated},
		{name: "generation 2 again", commit: generationBuild, generation: 2, fingerprint: "config-2", status: http.StatusOK, same: "a config-only roll at generation 2"},
		{name: "a rollback to an older build at generation 4", commit: generationRollback, generation: 4, fingerprint: "config-4", status: http.StatusCreated},
		{name: "generation 3, below the newest", commit: generationBuild, generation: 3, fingerprint: "config-3", status: http.StatusConflict, refusal: "DEPLOY_NOT_NEWEST", same: "a rollback to an older build at generation 4"},
		{name: "generation 4 again", commit: generationRollback, generation: 4, fingerprint: "config-4", status: http.StatusOK, same: "a rollback to an older build at generation 4"},
	}
	read := map[string]listedDeploy{}
	ids := map[int64]string{}
	for _, s := range steps {
		t.Run(s.name, func(t *testing.T) {
			proved := proofs.Load()
			status, answered, body := post(t, s.commit, s.generation, s.fingerprint)
			if status != s.status || !strings.Contains(body, s.refusal) {
				t.Fatalf("POST answered HTTP %d %s, want %d %s", status, body, s.status, s.refusal)
			}
			if proofs.Load() == proved {
				t.Fatalf("the post asked the GitHub stand-in for no commit, so the deploy's commit went unproved")
			}
			got := current(t)
			want := listedDeploy{ID: got.ID, Program: "widgets", Commit: s.commit, Generation: &s.generation, ConfigFingerprint: &s.fingerprint}
			if s.same != "" {
				want = read[s.same]
			}
			if got.String() != want.String() {
				t.Fatalf("the current deploy is %s, want %s", got, want)
			}
			if s.refusal == "" && answered.ID != got.ID {
				t.Fatalf("the post answered deploy %d, and the current deploy is %d", answered.ID, got.ID)
			}
			if first, seen := ids[got.ID]; s.same == "" && seen {
				t.Fatalf("%s's current deploy is %d, the deploy of %q: want a deploy of its own", s.name, got.ID, first)
			}
			ids[got.ID] = s.name
			read[s.name] = got
		})
	}
}
