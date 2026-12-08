package cancel_test

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/logtest"
)

var startedRows = []traceCase{
	{"asking-ref-and-head", func(t *testing.T, r *rig) {
		a := groupRun(101, 7, 1, 101, ago(10))
		d := groupRun(102, 7, 2, 102, ago(7)) // the asking group's branch at another head
		b := groupRun(103, 7, 2, 103, ago(5))
		r.gh.add(a, d, b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		lookups := r.lookups()
		if len(lookups) != 1 || lookups[0].Query.Get("branch") != b.HeadBranch || lookups[0].Query.Get("head_sha") != b.HeadSHA {
			t.Fatalf("the asking run was read by %v, want one read of branch %s (refs/heads/ stripped, nothing else) at head %s", lookups, b.HeadBranch, b.HeadSHA)
		}
		r.requirePosts(101, 102)
		r.requireVerdicts("guid-b", map[int64]string{101: "cancel", 102: "cancel", 103: "keep"})
		if why := r.why("guid-b", 103); why != "this is the asking run" {
			t.Fatalf("the asking run is kept because %q, want as the asking run", why)
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		if line := r.outcome("guid-b"); line["asking_run_id"] != float64(103) || line["received_at"] == nil || line["head_ref"] != "refs/heads/"+b.HeadBranch {
			t.Fatalf("the outcome line %v names no asking run 103, receipt or head ref", line)
		}
		scopes := r.lines(scopeLine, "guid-b")
		if len(scopes) != 2 || scopes[0]["permissions"] != "actions: read, contents: read" || scopes[1]["permissions"] != "actions: write" ||
			scopes[0]["token_repository"] != testRepo {
			t.Fatalf("token scope lines %v, want the read token's then the write token's, each of %s", scopes, testRepo)
		}
		post, ok := logtest.LineWhere(r.lines(requestLine, "guid-b"), func(line map[string]any) bool { return line["call"] == "force_cancel" })
		if !ok || post["method"] != "POST" || post["template"] != "/repos/{owner}/{repo}/actions/runs/{id}/force-cancel" ||
			post["auth"] != "installation_token" || post["installation"] != float64(testInstallation) || post["answer"] != float64(http.StatusAccepted) ||
			post["rate_resource"] != "core" || post["rate_limit"] != float64(15000) || post["rate_remaining"] == "unknown" || post["rate_reset"] != float64(1796530932) {
			t.Fatalf("the force-cancel's request line is %v, want its template, installation token, answer and GitHub's rate headers", post)
		}
		mint, ok := logtest.LineWhere(r.lines(requestLine, "guid-b"), func(line map[string]any) bool {
			return line["template"] == "/app/installations/{installation}/access_tokens"
		})
		if !ok || mint["auth"] != "app_jwt" || mint["method"] != "POST" {
			t.Fatalf("the token mint's request line is %v, want the App's JWT", mint)
		}
	}},
	{"older-groups-only", func(t *testing.T, r *rig) {
		a := groupRun(201, 7, 1, 201, ago(10))
		done := groupRun(202, 7, 2, 202, ago(9))
		done.Status = "completed"
		queued := groupRun(203, 7, 3, 203, ago(8))
		queued.Status = "queued"
		other := groupRun(204, 8, 1, 204, ago(10))
		b := groupRun(205, 7, 4, 205, ago(5))
		sameSecond := groupRun(206, 7, 5, 206, ago(5).Add(400*time.Millisecond))
		later := groupRun(207, 7, 6, 207, ago(1))
		later.Status = "waiting"
		r.gh.add(a, done, queued, other, b, sameSecond, later)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(201, 203)
		r.requireVerdicts("guid-b", map[int64]string{201: "cancel", 203: "cancel", 204: "keep", 205: "keep", 206: "keep", 207: "keep"})
		listed := map[string]bool{}
		for _, req := range r.gh.of("list") {
			if req.Query.Has("status") {
				listed[req.Query.Get("event")+" "+req.Query.Get("status")] = true
			}
		}
		for _, event := range []string{"merge_group", "workflow_dispatch"} {
			for _, status := range []string{"requested", "pending", "waiting", "queued", "in_progress"} {
				if !listed[event+" "+status] {
					t.Fatalf("no listing of %s runs %s: %v", event, status, listed)
				}
			}
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"older-group-and-replacement", func(t *testing.T, r *rig) {
		a := groupRun(301, 7, 1, 301, ago(10))
		b := groupRun(303, 7, 2, 303, ago(5))
		r.gh.add(a, replacement(302, a, ago(8)), b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(301, 302)
		r.requireVerdicts("guid-b", map[int64]string{301: "cancel", 302: "cancel", 303: "keep"})
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"unrelated-dispatch-kept", func(t *testing.T, r *rig) {
		a := groupRun(401, 7, 1, 401, ago(10))
		unrelated := &fakeRun{
			ID: 402, Event: "workflow_dispatch", HeadBranch: a.HeadBranch, HeadSHA: a.HeadSHA, Status: "in_progress", CreatedAt: ago(8),
			DisplayTitle: "CI replacement: run 1, work changes, attempt 1, head " + a.HeadSHA, Actor: "github-actions[bot]",
		}
		elsewhere := &fakeRun{ID: 403, Event: "workflow_dispatch", HeadBranch: "feature/widgets", HeadSHA: sha(403), Status: "in_progress", CreatedAt: ago(6)}
		b := groupRun(404, 7, 2, 404, ago(5))
		r.gh.add(a, unrelated, elsewhere, b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(401)
		r.requireVerdicts("guid-b", map[int64]string{401: "cancel", 402: "keep", 404: "keep"})
		if reads := r.gh.of("run"); len(reads) != 1 || reads[0].Run != 1 || reads[0].Status != http.StatusNotFound {
			t.Fatalf("run reads %v, want the one read of run 1 the dispatch's title names, answered 404", reads)
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"completed-group-live-replacement", func(t *testing.T, r *rig) {
		a := groupRun(501, 7, 1, 501, ago(10))
		a.Status = "completed"
		live := replacement(502, a, ago(8))
		live.Status = "in_progress"
		b := groupRun(503, 7, 2, 503, ago(5))
		r.gh.add(a, live, b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		if reads := r.gh.of("run"); len(reads) != 1 || reads[0].Run != 501 {
			t.Fatalf("run reads %v, want the one read of the completed group run 501 the replacement names", reads)
		}
		r.requirePosts(502)
		r.requireVerdicts("guid-b", map[int64]string{501: "keep", 502: "cancel", 503: "keep"})
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"late-replacement-kept-until-removal", func(t *testing.T, r *rig) {
		a := groupRun(601, 7, 1, 601, ago(10))
		b := groupRun(602, 7, 2, 602, ago(5))
		late := replacement(603, a, ago(4))
		r.gh.add(a, b, late)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = gone })
		w := r.worker("a", r.db.Pool)
		started := r.record(startedOf("guid-b", b))
		r.drain(w)
		r.requirePosts(601)
		r.requireVerdicts("guid-b", map[int64]string{601: "cancel", 602: "keep", 603: "keep"})
		r.requireOutcome(started, "guid-b", cancel.OutcomeCancelled)
		r.clock.Set(t0.Add(time.Minute))
		destroyed := r.record(destroyedOf("guid-a-destroyed", a, "dequeued"))
		r.drain(w)
		r.requirePosts(601, 603)
		r.requireVerdicts("guid-a-destroyed", map[int64]string{601: "cancel", 603: "cancel"})
		r.requireOutcome(destroyed, "guid-a-destroyed", cancel.OutcomeCancelled)
	}},
	{"asking-on-third-read", func(t *testing.T, r *rig) {
		a := groupRun(701, 7, 1, 701, ago(10))
		b := groupRun(702, 7, 2, 702, ago(5))
		b.ListedFrom = t0.Add(30 * time.Second)
		r.gh.add(a, b)
		id := r.record(startedOf("guid-b", b))
		passes := r.drain(r.worker("a", r.db.Pool))
		want := every(0, 30*time.Second, 15*time.Second)
		if got := moments(r.lookups()); !slices.Equal(got, want) {
			t.Fatalf("the asking run was read at %v, want at %v", got, want)
		}
		if got := moments(r.gh.of("cancel")); !slices.Equal(got, []time.Duration{30 * time.Second}) || len(passes) != 3 {
			t.Fatalf("force-cancels at %v by passes at %v, want one at 30s by the third pass", got, passes)
		}
		r.requirePosts(701)
		if waits := r.lines(waitsLine, "guid-b"); len(waits) != 2 {
			t.Fatalf("waits lines %v, want two, each naming the next read 15 s on", waits)
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"asking-on-last-read", func(t *testing.T, r *rig) {
		a := groupRun(801, 7, 1, 801, ago(10))
		b := groupRun(802, 7, 2, 802, ago(5))
		b.ListedFrom = t0.Add(3 * time.Minute)
		r.gh.add(a, b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		if got, want := moments(r.lookups()), every(0, 3*time.Minute, 15*time.Second); !slices.Equal(got, want) || len(want) != 13 {
			t.Fatalf("the asking run was read at %v, want the 13 reads %v", got, want)
		}
		r.requirePosts(801)
		if got := moments(r.gh.of("cancel")); !slices.Equal(got, []time.Duration{3 * time.Minute}) {
			t.Fatalf("force-cancels at %v, want one at the last read, 3m0s", got)
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"asking-missing-at-bound", func(t *testing.T, r *rig) {
		a := groupRun(901, 7, 1, 901, ago(10))
		b := groupRun(902, 7, 2, 902, ago(5)) // never listed
		r.gh.add(a)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		if got, want := moments(r.lookups()), every(0, 3*time.Minute, 15*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the asking run was read at %v, want at %v", got, want)
		}
		if lists := r.gh.of("list"); len(lists) != 13 {
			t.Fatalf("%d listings, want the 13 reads of the asking run and nothing else", len(lists))
		}
		r.requirePosts()
		r.requireOutcome(id, "guid-b", cancel.OutcomeHandedOff)
		if lines := r.logs.Lines("no merge_group run of the group's branch and head was listed by the three-minute bound"); !strings.Contains(lines, "guid-b") {
			t.Fatalf("no hand-off line of guid-b:\n%s", r.logs.String())
		}
	}},
	{"events-out-of-order", func(t *testing.T, r *rig) {
		a := groupRun(1001, 7, 1, 1001, ago(10))
		b := groupRun(1002, 7, 2, 1002, ago(5))
		c := groupRun(1003, 7, 3, 1003, ago(1))
		r.gh.add(a, b, c)
		w := r.worker("a", r.db.Pool)
		eventC := r.record(startedOf("guid-c", c))
		r.drain(w)
		r.requirePosts(1001, 1002)
		r.requireOutcome(eventC, "guid-c", cancel.OutcomeCancelled)
		r.clock.Advance(time.Second)
		eventA := r.record(startedOf("guid-a", a))
		r.drain(w)
		r.requirePosts(1001, 1002)
		r.requireVerdicts("guid-a", map[int64]string{1001: "keep", 1002: "keep", 1003: "keep"})
		r.requireOutcome(eventA, "guid-a", cancel.OutcomeKept)
		r.clock.Advance(time.Second)
		eventB := r.record(startedOf("guid-b", b))
		r.drain(w)
		r.requirePosts(1001, 1002)
		r.requireVerdicts("guid-b", map[int64]string{1001: "cancel", 1002: "keep", 1003: "keep"})
		r.requireOutcome(eventB, "guid-b", cancel.OutcomeCancelled)
	}},
}
