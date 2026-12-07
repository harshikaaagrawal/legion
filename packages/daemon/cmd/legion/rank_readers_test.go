package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/testnats"
)

func TestRankReaders(t *testing.T) {
	// Not parallel: workflowConfig sets process-wide executable paths.
	const since = "2026-12-01T14:00:00Z"
	const token = "dispatch-token" // workflowConfig writes this bearer beside legion.yaml.
	const old = `{"project":"A","admission":{"cap":4},"observed_at":"2026-12-01T14:01:00Z"}`
	const current = `{"project":"B","admission":{"rank":{"order":[],"readAt":null,"unread":null}},"observed_at":"` + since + `"}`
	const omitted = `{"project":"C","admission":null,"observed_at":null}`
	const stale = `{"project":"B2","admission":{"rank":{"order":[]}},"observed_at":"2026-12-01T13:59:59Z"}`
	list := func(projects ...string) string { return `{"projects":[` + strings.Join(projects, ",") + `]}` }
	counts := func(projects, blocks int) string {
		return fmt.Sprintf("listed %d projects with a Legion setting; read %d admission blocks; deploy time %s\n", projects, blocks, since)
	}
	for _, tc := range []struct {
		name, body, want string
		status, code     int
	}{
		{"mixed", list(old, current), counts(2, 2) + "A: its admission block holds no rank object\nNAMED 1\n", 200, 1},
		{"omitted", list(old, current, omitted), counts(3, 2) + "A: its admission block holds no rank object\nC: no admission block\nNAMED 2\n", 200, 1},
		{"stale", list(current, stale), counts(2, 2) + "B2: its admission block was stored at 2026-12-01T13:59:59Z, before " + since + "\nNAMED 1\n", 200, 1},
		{"clear", list(current), counts(1, 1) + "CLEAR\n", 200, 0},
		{"no_list", list(), counts(0, 0) + "UNKNOWN: Dispatch listed no projects with a Legion setting\n", 200, 3},
		{"refused", `{"code":"PROJECT_SCOPE","error":"private ` + token + ` at https://dispatch.example"}`, "UNKNOWN: Dispatch returned HTTP 403 PROJECT_SCOPE\n", 403, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodGet || r.URL.RequestURI() != "/api/v2/legion/admission-blocks" {
					t.Errorf("request = %s %s, want GET /api/v2/legion/admission-blocks", r.Method, r.URL.RequestURI())
				}
				if r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("request did not send the fixture bearer")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			ln, err := testnats.ListenLoopback()
			if err != nil {
				t.Fatal(err)
			}
			_ = server.Listener.Close()
			server.Listener = ln
			server.Start()
			t.Cleanup(server.Close)
			args := []string{"legion", "rank-readers", "--since", since}
			if tc.name == "clear" {
				cfg, marker := workflowConfig(t, 13370, "")
				replaceLine(t, cfg, "dispatch_url: ", "dispatch_url: "+server.URL)
				t.Cleanup(func() {
					if _, err := os.Stat(marker); !os.IsNotExist(err) {
						t.Errorf("validation ran the GitHub App key command: stat = %v", err)
					}
				})
				args = append(args, "--config", cfg)
			} else {
				file := writeFile(t, "dispatch-token", token+"\n")
				args = append(args, "--dispatch-url", server.URL, "--dispatch-token-file", file)
			}
			var stdout, stderr bytes.Buffer
			code := run(t.Context(), args, &stdout, &stderr)
			if code != tc.code || stdout.String() != tc.want || stderr.Len() != 0 {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit %d, stdout %q and no stderr", code, stdout.String(), stderr.String(), tc.code, tc.want)
			}
			if got := requests.Load(); got != 1 {
				t.Errorf("sent %d requests, want exactly one", got)
			}
		})
	}
}

func TestRankReadersRequiresDeployTime(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"", "2026-12-01"} {
		var stdout, stderr bytes.Buffer
		code := run(t.Context(), []string{"legion", "rank-readers", "--since", value}, &stdout, &stderr)
		if code != 2 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "--since must give the deploy time in RFC3339") {
			t.Errorf("--since %q: exit %d, stdout %q, stderr %q; want usage error", value, code, stdout.String(), stderr.String())
		}
	}
}
