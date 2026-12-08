package cancel_test

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

var removalRows = []traceCase{
	{"removed-head-and-replacements", func(t *testing.T, r *rig) {
		a := r.removal(1101)
		done := &fakeRun{ID: 1103, HeadBranch: a.HeadBranch, HeadSHA: a.HeadSHA, Status: "completed", CreatedAt: ago(9)}
		elsewhere := &fakeRun{ID: 1104, HeadBranch: branchOf(9, 2), HeadSHA: a.HeadSHA, Status: "in_progress", CreatedAt: ago(7)}
		r.gh.add(replacement(1102, a, ago(8)), done, elsewhere)
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		passes := r.drain(r.worker("a", r.db.Pool))
		if want := []time.Time{t0, t0.Add(10 * time.Second)}; !slices.Equal(passes, want) {
			t.Fatalf("passes at %v, want the first snapshot's and the second's, ten seconds apart", passes)
		}
		for _, req := range r.gh.of("list") {
			if req.Query.Get("branch") != a.HeadBranch || req.Query.Get("head_sha") != a.HeadSHA || req.Query.Has("status") {
				t.Fatalf("listing %s, want the destroyed group's branch and head, every status", req)
			}
		}
		if compares := r.gh.of("compare"); len(compares) != 1 || compares[0].Path != repoAPI+"/compare/"+a.HeadSHA+"..."+baseSHA {
			t.Fatalf("compares %v, want one of the destroyed head with the base", compares)
		}
		r.requirePosts(1101, 1102)
		r.requireVerdicts("guid-a", map[int64]string{1101: "cancel", 1102: "cancel", 1103: "keep"})
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		line := r.outcome("guid-a")
		for _, snapshot := range []string{"first_snapshot", "second_snapshot"} {
			if read, ok := line[snapshot].(map[string]any); !ok || read["branch"] != "gone" || read["base"] != baseSHA || read["at"] == nil {
				t.Fatalf("the outcome line's %s is %v, want the branch gone, the base and the read's time", snapshot, line[snapshot])
			}
		}
	}},
	{"merged-head-kept", func(t *testing.T, r *rig) {
		a := r.removal(1201)
		r.gh.change(func(f *fakeGitHub) { f.merged[a.HeadSHA] = true })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireVerdicts("guid-a", map[int64]string{1201: "keep"})
		if why := r.why("guid-a", 1201); !strings.Contains(why, "base contains this head") {
			t.Fatalf("run 1201 is kept because %q, want because the base contains its head", why)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeKept)
	}},
	{"either-snapshot-keeps-head", func(t *testing.T, r *rig) {
		a := r.removal(1301)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(10*time.Second), sha(1399), a.HeadSHA) })
		id := r.record(destroyedOf("guid-a", a, "invalidated"))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireVerdicts("guid-a", map[int64]string{1301: "keep"})
		if why := r.why("guid-a", 1301); !strings.Contains(why, "a read names the branch at this head") {
			t.Fatalf("run 1301 is kept because %q, want because the second snapshot names its head", why)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeKept)
	}},
	{"missing-base-is-unknown", func(t *testing.T, r *rig) {
		a := r.removal(1401)
		b := groupRun(1402, 8, 1, 1402, ago(10))
		r.gh.add(b)
		r.gh.change(func(f *fakeGitHub) {
			f.refs[b.HeadBranch] = gone
			f.refs["main"] = func(now time.Time) string {
				switch {
				case now.Before(t0.Add(10 * time.Second)):
					return baseSHA
				case now.Before(t0.Add(time.Minute)):
					return ""
				}
				return "!500"
			}
		})
		w := r.worker("a", r.db.Pool)
		missing := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(w)
		r.clock.Set(t0.Add(time.Minute))
		failed := r.record(destroyedOf("guid-b", b, "dequeued"))
		r.drain(w)
		r.requirePosts()
		if compares := r.gh.of("compare"); len(compares) != 0 {
			t.Fatalf("compares %v with no base read", compares)
		}
		r.requireOutcome(missing, "guid-a", cancel.OutcomeHandedOff)
		r.requireOutcome(failed, "guid-b", cancel.OutcomeHandedOff)
		if second := r.outcome("guid-a")["second_snapshot"].(map[string]any); second["base"] != "unknown" {
			t.Fatalf("the missing base's snapshot is %v, want its base unknown", second)
		}
		baseReads := 0
		for _, req := range r.gh.of("ref") {
			if strings.HasSuffix(req.Path, "/main") && req.Status == http.StatusInternalServerError {
				baseReads++
			}
		}
		if baseReads != 6 {
			t.Fatalf("%d failed base reads, want three attempts at each of the two snapshots", baseReads)
		}
		for _, guid := range []string{"guid-a", "guid-b"} {
			if verdicts := r.verdicts(guid); len(verdicts) != 1 {
				t.Fatalf("decision lines of %s: %v", guid, verdicts)
			}
			for _, line := range r.lines(decisionLine, guid) {
				if line["unknown"] != true || line["verdict"] != "keep" {
					t.Fatalf("decision line %v, want an unknown keep", line)
				}
			}
		}
	}},
	{"reused-branch-other-head-kept", func(t *testing.T, r *rig) {
		a := r.removal(1501)
		again := &fakeRun{ID: 1502, HeadBranch: a.HeadBranch, HeadSHA: sha(1599), Status: "in_progress", CreatedAt: ago(2)}
		r.gh.add(again)
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(1501)
		r.requireVerdicts("guid-a", map[int64]string{1501: "cancel"})
		for _, req := range r.gh.of("list") {
			if req.Query.Get("head_sha") != a.HeadSHA {
				t.Fatalf("listing %s, want the destroyed head alone", req)
			}
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
	}},
	{"reason-merged", func(t *testing.T, r *rig) {
		a := r.removal(1601)
		id := r.record(destroyedOf("guid-a", a, "merged"))
		r.drain(r.worker("a", r.db.Pool))
		if sent := r.gh.sent(); len(sent) != 0 {
			t.Fatalf("reason merged sent %v, want no request", sent)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeKept)
		if line := r.outcome("guid-a"); line["reason"] != "merged" {
			t.Fatalf("the outcome line %v names no reason merged", line)
		}
	}},
	{"reason-dequeued", reasonRow("dequeued")},
	{"reason-invalidated", reasonRow("invalidated")},
	{"reason-absent", reasonRow("")},
	{"reason-unknown", reasonRow("unknownword")},
	{"branch-goes-before-60s", func(t *testing.T, r *rig) {
		a := r.removal(2101)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(35*time.Second), a.HeadSHA, "") })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		var branchReads []request
		for _, req := range r.gh.of("ref") {
			if strings.HasSuffix(req.Path, a.HeadBranch) {
				branchReads = append(branchReads, req)
			}
		}
		if got, want := moments(branchReads), append(every(0, 35*time.Second, 5*time.Second), 45*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the branch was read at %v, want at %v", got, want)
		}
		if lists := r.gh.of("list"); len(lists) == 0 || lists[0].At.Before(t0.Add(45*time.Second)) {
			t.Fatalf("listings %v, want none before the second snapshot at 45s", lists)
		}
		r.requirePosts(2101)
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
	}},
	{"branch-stays-through-60s", func(t *testing.T, r *rig) {
		a := r.removal(2201)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = func(time.Time) string { return a.HeadSHA } })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		var branchReads []request
		for _, req := range r.gh.of("ref") {
			if strings.HasSuffix(req.Path, a.HeadBranch) {
				branchReads = append(branchReads, req)
			}
		}
		if got, want := moments(branchReads), every(0, time.Minute, 5*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the branch was read at %v, want at %v", got, want)
		}
		if lists := r.gh.of("list"); len(lists) != 0 {
			t.Fatalf("listings %v while the branch named the destroyed head", lists)
		}
		r.requirePosts()
		r.requireOutcome(id, "guid-a", cancel.OutcomeKept)
		if last := r.outcome("guid-a")["last_read"].(map[string]any); last["branch"] != a.HeadSHA {
			t.Fatalf("the outcome line's last read is %v, want the branch at the destroyed head", last)
		}
	}},
	{"snapshots-ten-seconds-apart", func(t *testing.T, r *rig) {
		a := r.removal(2301)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(10*time.Second), a.HeadSHA, "") })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		passes := r.drain(r.worker("a", r.db.Pool))
		if want := []time.Time{t0, t0.Add(5 * time.Second), t0.Add(10 * time.Second), t0.Add(20 * time.Second)}; !slices.Equal(passes, want) {
			t.Fatalf("passes at %v, want %v", passes, want)
		}
		var first, second time.Time
		if err := r.db.Pool.QueryRow(t.Context(), `select first_snapshot_at, second_snapshot_at from merge_group_cancel_events where id = $1`, id).Scan(&first, &second); err != nil {
			t.Fatal(err)
		}
		if !first.Equal(t0.Add(10*time.Second)) || !second.Equal(t0.Add(20*time.Second)) {
			t.Fatalf("snapshots persisted at %s and %s, want 10s and 20s", first.Sub(t0), second.Sub(t0))
		}
		r.requirePosts(2301)
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
	}},
	{"gone-then-back", func(t *testing.T, r *rig) {
		a := r.removal(2401)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(10*time.Second), "", a.HeadSHA) })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireVerdicts("guid-a", map[int64]string{2401: "keep"})
		r.requireOutcome(id, "guid-a", cancel.OutcomeKept)
		line := r.outcome("guid-a")
		if line["first_snapshot"].(map[string]any)["branch"] != "gone" || line["second_snapshot"].(map[string]any)["branch"] != a.HeadSHA {
			t.Fatalf("the outcome line %v, want the first snapshot gone and the second at the head", line)
		}
	}},
	{"head-then-gone", func(t *testing.T, r *rig) {
		a := r.removal(2501)
		r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = until(t0.Add(5*time.Second), a.HeadSHA, "") })
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		r.drain(r.worker("a", r.db.Pool))
		for _, req := range r.gh.sent() {
			if (req.Kind == "list" || req.Kind == "cancel") && req.At.Before(t0.Add(15*time.Second)) {
				t.Fatalf("%s before the second snapshot, ten seconds after the first that no longer named the head", req)
			}
		}
		r.requirePosts(2501)
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		if line := r.outcome("guid-a"); !timeOf(t, line["first_snapshot"].(map[string]any)["at"]).Equal(t0.Add(5 * time.Second)) {
			t.Fatalf("the outcome line %v, want the first snapshot at 5s", line)
		}
	}},
}

// reasonRow is the row of a destroyed event of reason: judged by the keep rules, it cancels the
// group's unfinished run whose head the base does not contain and no snapshot names.
func reasonRow(reason string) func(t *testing.T, r *rig) {
	return func(t *testing.T, r *rig) {
		a := r.removal(1701)
		id := r.record(destroyedOf("guid-a", a, reason))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(1701)
		r.requireVerdicts("guid-a", map[int64]string{1701: "cancel"})
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		want := reason
		if want == "" {
			want = "absent"
		}
		if line := r.outcome("guid-a"); line["reason"] != want {
			t.Fatalf("the outcome line %v names reason %v, want %q", line, line["reason"], want)
		}
	}
}
