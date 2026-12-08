package cancel_test

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

var lifeRows = []traceCase{
	{"all-pages-read", func(t *testing.T, r *rig) {
		for i := range 23 {
			run := groupRun(int64(2000+i), 100+i, 1, 2000+i, t0.Add(-30*time.Minute+time.Duration(i)*time.Minute))
			run.Status = "queued"
			r.gh.add(run)
		}
		a := groupRun(2100, 7, 1, 2100, ago(40))
		a.Status = "queued"
		b := groupRun(2101, 7, 2, 2101, ago(5))
		second, asking := groupRun(2102, 8, 1, 2102, ago(50)), groupRun(2103, 8, 2, 2103, ago(4))
		r.gh.add(a, b, second, asking)
		r.gh.change(func(f *fakeGitHub) {
			f.fault = func(req request, attempt int) int {
				switch {
				case req.Kind != "list":
				case req.At.Before(t0.Add(time.Minute)) && req.Query.Get("status") == "queued" && req.Query.Get("page") == "2" && attempt == 1:
					return http.StatusInternalServerError
				case !req.At.Before(t0.Add(time.Minute)) && req.Query.Get("status") == "in_progress" && req.Query.Get("event") == "merge_group":
					return http.StatusBadGateway
				}
				return 0
			}
		})
		w := r.worker("a", r.db.Pool)
		id := r.record(startedOf("guid-b", b))
		r.drain(w)
		var pages []string
		for _, req := range r.gh.of("list") {
			if req.Query.Get("status") == "queued" && req.Query.Get("event") == "merge_group" {
				pages = append(pages, req.Query.Get("page"))
			}
		}
		if !slices.Equal(pages, []string{"1", "2", "2", "3"}) {
			t.Fatalf("pages of the queued listing %v, want 1, 2 (refused once), 2 again and 3", pages)
		}
		r.requirePosts(2100)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		r.clock.Set(t0.Add(time.Minute))
		failed := r.record(startedOf("guid-d", asking))
		r.drain(w)
		r.requirePosts(2100)
		r.requireOutcome(failed, "guid-d", cancel.OutcomeHandedOff)
		if verdicts := r.verdicts("guid-d"); len(verdicts) != 0 {
			t.Fatalf("decision lines %v of a listing that failed", verdicts)
		}
		if lines := r.logs.Lines("could not be decided on complete reads"); !strings.Contains(lines, "guid-d") {
			t.Fatalf("no hand-off line of guid-d:\n%s", r.logs.String())
		}
	}},
	{"thousand-results-split", func(t *testing.T, r *rig) {
		for i := range 1003 {
			run := groupRun(int64(100000+i), 1000+i, 1, 100000+i, t0.Add(-100*time.Minute+time.Duration(i)*5*time.Second))
			run.Status = "queued"
			r.gh.add(run)
		}
		a := groupRun(99999, 7, 1, 99999, ago(110))
		a.Status = "queued"
		b := groupRun(200000, 7, 2, 200000, ago(5))
		r.gh.add(a, b)
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts(99999)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		verdicts := r.verdicts("guid-b")
		for i := range 1003 {
			if verdicts[int64(100000+i)] != "keep" {
				t.Fatalf("run %d of the 1,004 queued runs was not judged: %d judged", 100000+i, len(verdicts))
			}
		}
		windows := map[string]bool{}
		for _, req := range r.gh.of("list") {
			if req.Query.Get("status") == "queued" && req.Query.Get("event") == "merge_group" {
				windows[req.Query.Get("created")] = true
				if page := req.Query.Get("page"); len(page) > 2 && page != "100" {
					t.Fatalf("listing %s asks past GitHub's thousandth result", req)
				}
			}
		}
		if len(windows) < 3 {
			t.Fatalf("the queued listing read %d creation windows, want its window split until GitHub serves each whole", len(windows))
		}
	}},
	{"oversized-page-fails", func(t *testing.T, r *rig) {
		_, b := r.olderAndAsking(2801, 2802)
		r.gh.change(func(f *fakeGitHub) {
			f.fault = func(req request, _ int) int {
				if req.Kind == "list" && req.Query.Get("status") == "in_progress" && req.Query.Get("event") == "merge_group" {
					return oversized
				}
				return 0
			}
		})
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts()
		r.requireOutcome(id, "guid-b", cancel.OutcomeHandedOff)
		oversizedReads := 0
		for _, req := range r.gh.of("list") {
			if req.Query.Get("status") == "in_progress" && req.Query.Get("event") == "merge_group" {
				oversizedReads++
			}
		}
		if oversizedReads != 1 {
			t.Fatalf("the oversized page was asked %d times, want once: its size is the same at every attempt", oversizedReads)
		}
		if why, _ := r.outcome("guid-b")["why"].(string); !strings.Contains(why, "exceeds the 1048576-byte limit") {
			t.Fatalf("the outcome line says %q, want the page past the response limit", why)
		}
	}},
	{"already-completed-409", func(t *testing.T, r *rig) {
		a, b := r.olderAndAsking(2901, 2902)
		r.gh.change(func(f *fakeGitHub) { f.cancels[a.ID] = []int{http.StatusConflict} })
		w := r.worker("a", r.db.Pool)
		id := r.record(startedOf("guid-b", b))
		r.drain(w)
		r.requirePosts(2901)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallAnswered || rows[0].Status != http.StatusConflict {
			t.Fatalf("the call of run %d is %+v, want answered 409", a.ID, rows)
		}
		if errors := r.logs.Lines(`"level":"ERROR"`) + r.logs.Lines(`"level":"WARN"`); errors != "" {
			t.Fatalf("a 409 logged an error or a warning:\n%s", errors)
		}
		r.clock.Advance(time.Minute)
		sent := len(r.gh.sent())
		if recorded := record(t, r.db.Pool, startedOf("guid-b", b), r.clock.Now()); recorded != cancel.EventUnchanged {
			t.Fatalf("a repeated delivery was %s, want unchanged", recorded)
		}
		r.drain(w)
		if len(r.gh.sent()) != sent {
			t.Fatalf("a repeated delivery after a recorded 409 sent %v", r.gh.sent()[sent:])
		}
	}},
	{"repeat-retries-failed-only", func(t *testing.T, r *rig) {
		a := groupRun(3001, 7, 1, 3001, ago(10))
		queued := groupRun(3002, 7, 3, 3002, ago(8))
		queued.Status = "queued"
		b := groupRun(3003, 7, 2, 3003, ago(5))
		r.gh.add(a, queued, b)
		r.gh.change(func(f *fakeGitHub) { f.cancels[queued.ID] = []int{http.StatusInternalServerError, http.StatusAccepted} })
		w := r.worker("a", r.db.Pool)
		id := r.record(startedOf("guid-b", b))
		r.drain(w)
		r.requirePosts(3001, 3002)
		r.requireOutcome(id, "guid-b", cancel.OutcomeFailed)
		r.clock.Set(t0.Add(30 * time.Second))
		if recorded := record(t, r.db.Pool, startedOf("guid-b", b), r.clock.Now()); recorded != cancel.EventReopened {
			t.Fatalf("a repeated delivery of a failed event was %s, want reopened", recorded)
		}
		r.drain(w)
		r.requirePosts(3001, 3002, 3002)
		reread := 0
		for _, req := range r.gh.of("list") {
			if !req.At.Before(t0.Add(30 * time.Second)) {
				reread++
			}
		}
		if reread == 0 {
			t.Fatal("the repeated delivery tried the failed run again with no read of the runs as they stand")
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"two-live-workers-one-event", func(t *testing.T, r *rig) {
		// The started event of pull request 7's group, beside a group of it queued after the
		// asking group, then the destroyed event of pull request 9's, whose first and second
		// snapshots are a pass each.
		started := func(r *rig) int64 {
			_, b := r.olderAndAsking(3101, 3102)
			r.gh.add(groupRun(3105, 7, 3, 3105, ago(1)))
			return r.record(startedOf("guid-b", b))
		}
		destroyed := func(r *rig) int64 {
			removed := groupRun(3103, 9, 1, 3103, ago(10))
			r.gh.add(removed, replacement(3104, removed, ago(8)))
			r.gh.change(func(f *fakeGitHub) { f.refs[removed.HeadBranch] = gone })
			r.clock.Set(t0.Add(time.Minute))
			return r.record(destroyedOf("guid-removed", removed, "dequeued"))
		}
		alone := newRig(t)
		solo := alone.worker("alone", alone.db.Pool)
		started(alone)
		alone.drain(solo)
		startedAlone := alone.gh.sent()
		destroyed(alone)
		alone.drain(solo)
		alone.requirePosts(3101, 3103, 3104)
		alone.requireEveryRequestLogged()

		one, two := r.worker("one", r.db.Pool), r.worker("two", r.otherPool())
		startedID := started(r)
		atOnceUntilDecided(t, r, one, two)
		r.requirePosts(3101)
		r.requireVerdicts("guid-b", map[int64]string{3101: "cancel", 3102: "keep", 3105: "keep"})
		if why := r.why("guid-b", 3105); why != "the run was not created strictly before the asking run, at whole-second precision" {
			t.Fatalf("run 3105, created after the asking run, is kept because %q, want for its creation after the asking run", why)
		}
		if got, want := kinds(r.gh.sent()), kinds(startedAlone); !maps.Equal(got, want) {
			t.Fatalf("two workers sent %v for the started event, want no more than one worker alone: %v", got, want)
		}
		destroyedID := destroyed(r)
		atOnceUntilDecided(t, r, one, two)
		sent := len(r.gh.sent())
		one.Pass(t.Context())
		two.Pass(t.Context())
		if len(r.gh.sent()) != sent {
			t.Fatalf("decided events sent %v", r.gh.sent()[sent:])
		}
		r.requirePosts(3101, 3103, 3104)
		// The runs' listings and reads, the ref and base reads, the compare and the force-cancels
		// are one worker's, whichever worker took each pass; the destroyed event's second pass may
		// fall to the worker that holds no token yet, which mints its own once.
		work := func(reqs []request) map[string]int {
			return kinds(slices.DeleteFunc(reqs, func(req request) bool { return req.Auth == "jwt" }))
		}
		if got, want := work(r.gh.sent()), work(alone.gh.sent()); !maps.Equal(got, want) {
			t.Fatalf("two workers sent %v, want no more than one worker alone: %v", got, want)
		}
		minted := map[string]int{}
		for _, req := range r.gh.of("mint") {
			minted[req.Worker]++
		}
		for worker, mints := range minted {
			if mints > 2 {
				t.Fatalf("worker %s minted %d tokens, want its read and its write token once each", worker, mints)
			}
		}
		r.requireOutcome(startedID, "guid-b", cancel.OutcomeCancelled)
		r.requireOutcome(destroyedID, "guid-removed", cancel.OutcomeCancelled)
	}},
	{"healthy-owner-keeps-its-event", func(t *testing.T, r *rig) {
		// Worker one's checks_requested event waits for the asking run, listed from 30 s, across
		// two deferred passes. Worker two, alive beside it, passes first at each due time and
		// claims and sends nothing, and worker one takes its event back at each due time under the
		// token of its first claim, no takeover.
		a, b := r.olderAndAsking(3301, 3302)
		b.ListedFrom = t0.Add(30 * time.Second)
		id := r.record(startedOf("guid-b", b))
		one, two := r.worker("one", r.db.Pool), r.worker("two", r.otherPool())
		if next := one.Pass(t.Context()); !next.Equal(t0.Add(15 * time.Second)) {
			t.Fatalf("worker one's first pass answered %s, want its next read at 15s", next.Sub(t0))
		}
		token := ""
		for _, moment := range []time.Duration{15 * time.Second, 30 * time.Second} {
			r.clock.Set(t0.Add(moment))
			events := due(t, r.db.Pool, r.clock.Now())
			if len(events) != 1 || events[0].ID != id || events[0].Owner == "" || events[0].WaitingWorker == "" ||
				!events[0].ClaimExpiresAt.Equal(r.clock.Now().Add(time.Minute)) || !events[0].RequestDeadline.Equal(r.clock.Now().Add(time.Minute)) {
				t.Fatalf("at %s the due events are %+v, want guid-b's waiting for worker one, held until a minute past its due time", moment, events)
			}
			if token == "" {
				token = events[0].Owner
			} else if events[0].Owner != token {
				t.Fatalf("at %s the event is held under %s, want worker one's first token %s", moment, events[0].Owner, token)
			}
			if next := two.Pass(t.Context()); !next.Equal(events[0].ClaimExpiresAt) {
				t.Fatalf("worker two's pass at %s answered %s, want worker one's hold's end, %s", moment, next.Sub(t0), events[0].ClaimExpiresAt.Sub(t0))
			}
			if after := due(t, r.db.Pool, r.clock.Now()); !reflect.DeepEqual(after, events) {
				t.Fatalf("worker two's pass at %s left the events %+v, want them as worker one left them: %+v", moment, after, events)
			}
			one.Pass(t.Context())
		}
		for _, req := range r.gh.sent() {
			if req.Worker == "two" {
				t.Fatalf("worker two sent %s while worker one held the event", req)
			}
		}
		if got := moments(r.lookups()); !slices.Equal(got, every(0, 30*time.Second, 15*time.Second)) {
			t.Fatalf("the asking run was read at %v, want at 0s, 15s and 30s", got)
		}
		r.requirePosts(a.ID)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		if line := r.outcome("guid-b"); line["worker"] != "one" {
			t.Fatalf("the outcome line is %v, want worker one's", line)
		}
		if lines := r.logs.Lines("took the event over"); lines != "" {
			t.Fatalf("a takeover of a healthy owner's event:\n%s", lines)
		}
	}},
	{"stalled-owner-taken-over-after-its-hold", func(t *testing.T, r *rig) {
		// Worker one takes the destroyed group's first snapshot, leaves the event waiting for the
		// second at 10 s, and never passes again, as a process stopped with no release does.
		// Worker two claims nothing before worker one's hold, a minute past that due time, has
		// passed, then takes the event over and resumes from the persisted snapshot.
		a := r.removal(3501)
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		one, two := r.worker("one", r.db.Pool), r.worker("two", r.otherPool())
		if next := one.Pass(t.Context()); !next.Equal(t0.Add(10 * time.Second)) {
			t.Fatalf("worker one's first pass answered %s, want the second snapshot at 10s", next.Sub(t0))
		}
		hold := t0.Add(70 * time.Second)
		for _, moment := range []time.Duration{10 * time.Second, 69 * time.Second} {
			r.clock.Set(t0.Add(moment))
			if next := two.Pass(t.Context()); !next.Equal(hold) {
				t.Fatalf("worker two's pass at %s answered %s, want worker one's hold's end, 1m10s", moment, next.Sub(t0))
			}
		}
		for _, req := range r.gh.sent() {
			if req.Worker == "two" {
				t.Fatalf("worker two sent %s before worker one's hold passed", req)
			}
		}
		r.clock.Set(hold)
		r.drain(two)
		if lines := r.logs.Lines("took the event over"); !strings.Contains(lines, `"worker":"two"`) {
			t.Fatalf("no line of worker two taking the event over:\n%s", r.logs.String())
		}
		var refs []request
		for _, req := range r.gh.of("ref") {
			if req.Worker == "two" {
				refs = append(refs, req)
			}
		}
		if len(refs) != 2 || !refs[0].At.Equal(hold) {
			t.Fatalf("worker two read the refs %v, want the second snapshot's branch and base alone, at 1m10s", refs)
		}
		r.requirePosts(a.ID)
		if post := r.gh.of("cancel")[0]; post.Worker != "two" {
			t.Fatalf("the force-cancel is %s, want worker two's", post)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		if line := r.outcome("guid-a"); line["worker"] != "two" || !timeOf(t, line["first_snapshot"].(map[string]any)["at"]).Equal(t0) {
			t.Fatalf("the outcome line is %v, want worker two's, with worker one's first snapshot at 0s", line)
		}
	}},
	{"stopping-worker-releases-its-waiting-event", func(t *testing.T, r *rig) {
		// Worker one runs, takes the destroyed group's first snapshot and leaves the event waiting
		// for the second at 10 s; its process stops before then, and the worker releases the event
		// as it stops, so worker two takes it at its due time rather than once worker one's hold
		// has passed.
		a := r.removal(3502)
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		one := r.worker("one", r.db.Pool)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan struct{})
		go func() {
			defer close(done)
			one.Run(ctx)
		}()
		second := t0.Add(10 * time.Second)
		testwait.Eventually(t, "worker one's event waiting for its second snapshot", func() bool {
			events := due(t, r.db.Pool, second)
			return len(events) == 1 && events[0].WaitingWorker != ""
		})
		stop()
		testwait.Receive(t, "worker one's Run, whose process stopped", done)
		released := due(t, r.db.Pool, second)
		if len(released) != 1 || released[0].Owner != "" || released[0].WaitingWorker != "" || !released[0].NextDueAt.Equal(second) || released[0].First == nil {
			t.Fatalf("after worker one stopped the events are %+v, want guid-a held by no pass, due at 10s with its first snapshot", released)
		}
		if lines := r.logs.Lines("the events this worker left waiting are released"); !strings.Contains(lines, `"worker":"one"`) {
			t.Fatalf("no line of worker one releasing the events it left waiting:\n%s", r.logs.String())
		}
		two := r.worker("two", r.otherPool())
		if next := two.Pass(t.Context()); !next.Equal(second) {
			t.Fatalf("worker two's pass answered %s, want the released event's due time, 10s", next.Sub(t0))
		}
		r.clock.Set(second)
		r.drain(two)
		if lines := r.logs.Lines("took the event over"); lines != "" {
			t.Fatalf("a takeover of a released event:\n%s", lines)
		}
		r.requirePosts(a.ID)
		if post := r.gh.of("cancel")[0]; post.Worker != "two" {
			t.Fatalf("the force-cancel is %s, want worker two's", post)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		if line := r.outcome("guid-a"); line["worker"] != "two" || !timeOf(t, line["first_snapshot"].(map[string]any)["at"]).Equal(t0) {
			t.Fatalf("the outcome line is %v, want worker two's, with worker one's first snapshot at 0s", line)
		}
	}},
	{"restart-keeps-recorded-202", restartRow(http.StatusAccepted)},
	{"restart-keeps-recorded-409", restartRow(http.StatusConflict)},
	{"unknown-attempt-now-completed", unknownRow(true)},
	{"unknown-attempt-still-unfinished", unknownRow(false)},
	{"lost-lease-stops-owner", func(t *testing.T, r *rig) {
		a, b := r.olderAndAsking(3601, 3602)
		lapsed := r.worker("lapsed", r.db.Pool)
		lapsed.SetClaimTiming(time.Minute, time.Hour)
		held := make(chan struct{}, 1)
		r.gh.change(func(f *fakeGitHub) {
			f.hold = func(req request) bool {
				if req.Worker != "lapsed" || req.Kind != "list" {
					return false
				}
				select {
				case held <- struct{}{}:
				default:
				}
				return true
			}
		})
		id := r.record(startedOf("guid-b", b))
		done := make(chan time.Time, 1)
		go func() { done <- lapsed.Pass(context.WithoutCancel(t.Context())) }()
		testwait.Receive(t, "the lapsed worker's held listing", held)
		next := r.worker("next", r.db.Pool)
		if due := next.Pass(t.Context()); !due.Equal(t0.Add(time.Minute)) {
			t.Fatalf("beside a live claim the next worker answered %s, want the claim's expiry and request deadline, 1m0s", due.Sub(t0))
		}
		before := len(r.gh.sent())
		for _, req := range r.gh.sent() {
			if req.Worker == "next" {
				t.Fatalf("the next worker sent %s while the claim lasted", req)
			}
		}
		r.clock.Set(t0.Add(61 * time.Second))
		r.drain(next)
		testwait.Receive(t, "the lapsed worker's pass", done)
		var lapsedSent []request
		for i, req := range r.gh.sent() {
			if req.Worker == "lapsed" {
				lapsedSent = append(lapsedSent, req)
				if i >= before {
					t.Fatalf("the lapsed worker sent %s after its claim's request deadline", req)
				}
			}
		}
		if lists := slices.DeleteFunc(lapsedSent, func(req request) bool { return req.Kind != "list" }); len(lists) != 1 {
			t.Fatalf("the lapsed worker listed %v, want the one listing its expired claim ended", lists)
		}
		// The listing the claim's request deadline cut has no answer, so its line names its answer
		// and every rate header unknown.
		cut, ok := logtest.LineWhere(r.lines(requestLine, "guid-b"), func(line map[string]any) bool {
			return line["worker"] == "lapsed" && line["call"] == "asking_lookup"
		})
		if !ok || cut["answer"] != "unknown" || cut["rate_remaining"] != "unknown" || cut["rate_limit"] != "unknown" ||
			cut["rate_resource"] != "unknown" || cut["installation"] != float64(testInstallation) {
			t.Fatalf("the cut listing's request line is %v, want its installation and an unknown answer and rate headers", cut)
		}
		r.requirePosts(a.ID)
		for _, req := range r.gh.of("cancel") {
			if req.Worker != "next" {
				t.Fatalf("%s, want the force-cancel from the worker that took the event", req)
			}
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
		if _, ok := logtest.LineWhere(r.lines(outcomeLine, "guid-b"), func(line map[string]any) bool {
			return line["outcome"] == "stopped" && line["worker"] == "lapsed"
		}); !ok {
			t.Fatalf("outcome lines %v, want the lapsed worker's stop", r.lines(outcomeLine, "guid-b"))
		}
	}},
	{"shutdown-releases-event", func(t *testing.T, r *rig) {
		// Worker one takes the destroyed group's first snapshot in a pass of its own; its next pass
		// takes the second, and its process stops while the fake holds the runs' listing.
		a := r.removal(3901)
		id := r.record(destroyedOf("guid-a", a, "dequeued"))
		one := r.worker("one", r.db.Pool)
		if next := one.Pass(t.Context()); !next.Equal(t0.Add(10 * time.Second)) {
			t.Fatalf("the first snapshot's pass answered %s, want the second snapshot due at 10s", next.Sub(t0))
		}
		r.clock.Set(t0.Add(12 * time.Second))
		r.stopMidRequest(one, "one", func(req request) bool { return req.Kind == "list" })
		released := r.requireReleased(id, "guid-a")
		if released.First == nil || released.Second == nil || !released.Second.At.Equal(t0.Add(12*time.Second)) {
			t.Fatalf("the released event holds snapshots %+v and %+v, want both, the second taken at 12s by the stopped pass", released.First, released.Second)
		}
		two := r.worker("two", r.otherPool())
		r.drain(two)
		for _, req := range r.gh.sent() {
			if req.Worker == "two" && req.Kind == "ref" {
				t.Fatalf("worker two sent %s, want it to resume from the snapshots the stopped pass persisted", req)
			}
		}
		r.requirePosts(a.ID)
		if post := r.gh.of("cancel")[0]; post.Worker != "two" || post.Status != http.StatusAccepted {
			t.Fatalf("the force-cancel is %s, want worker two's, answered 202", post)
		}
		r.requireOutcome(id, "guid-a", cancel.OutcomeCancelled)
		if line := r.outcome("guid-a"); line["worker"] != "two" {
			t.Fatalf("the outcome line is %v, want worker two's", line)
		}
	}},
	{"shutdown-mid-force-cancel", func(t *testing.T, r *rig) {
		// Worker one force-cancels the first of the two older groups' runs, and its process stops
		// while the fake holds the POST of the second, so no answer to it is read.
		a := groupRun(4001, 7, 1, 4001, ago(10))
		c := groupRun(4002, 7, 3, 4002, ago(8))
		b := groupRun(4003, 7, 2, 4003, ago(5))
		r.gh.add(a, c, b)
		id := r.record(startedOf("guid-b", b))
		r.clock.Set(t0.Add(5 * time.Second))
		r.stopMidRequest(r.worker("one", r.db.Pool), "one", func(req request) bool { return req.Kind == "cancel" && req.Run == c.ID })
		r.requireReleased(id, "guid-b")
		r.requirePosts(a.ID, c.ID)
		if rows := calls(t, r.db.Pool, a.ID, c.ID); len(rows) != 2 || !rows[0].Accepted() || rows[1].State != cancel.CallUnknown {
			t.Fatalf("the stopped pass's calls are %+v, want run %d answered 202 and run %d, whose POST the stop cut, unknown", rows, a.ID, c.ID)
		}
		two := r.worker("two", r.otherPool())
		r.drain(two)
		r.requirePosts(a.ID, c.ID, c.ID)
		if again := r.gh.of("cancel")[2]; again.Worker != "two" || again.Status != http.StatusAccepted {
			t.Fatalf("the repeat of run %d is %s, want worker two's, answered 202", c.ID, again)
		}
		if reads := r.runReads("two"); !slices.Equal(reads, []int64{c.ID}) {
			t.Fatalf("worker two read runs %v, want run %d once, before it asked again", reads, c.ID)
		}
		if lines := r.logs.Lines("result is unknown and the run is unfinished"); !strings.Contains(lines, `"worker":"two"`) {
			t.Fatalf("no line of worker two naming run %d's earlier result unknown:\n%s", c.ID, r.logs.String())
		}
		if lines := r.logs.Lines("recorded as accepted already"); !strings.Contains(lines, `"worker":"two"`) || !strings.Contains(lines, fmt.Sprint(a.ID)) {
			t.Fatalf("no line of worker two skipping run %d, recorded accepted:\n%s", a.ID, r.logs.String())
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"takeover-mark-failure-lapses", func(t *testing.T, r *rig) {
		// A worker stops after GitHub took its force-cancel of run a and before Postgres recorded
		// the answer, as the unknown-attempt rows' worker does; the worker that takes the event
		// over cannot mark that row unknown, so it leaves its own claim to lapse.
		a, b := r.olderAndAsking(4101, 4102)
		crashing := r.otherPool()
		var crashed sync.Once
		r.gh.change(func(f *fakeGitHub) { f.onCancel = func(int64) { crashed.Do(crashing.Close) } })
		id := r.record(startedOf("guid-b", b))
		r.worker("stopped", crashing).Pass(t.Context())
		r.requirePosts(a.ID)
		stoppedRows := calls(t, r.db.Pool, a.ID)
		if len(stoppedRows) != 1 || stoppedRows[0].State != cancel.CallAttempting {
			t.Fatalf("the stopped worker's call is %+v, want left attempting", stoppedRows)
		}
		r.clock.Set(t0.Add(61 * time.Second))
		failing := &failingDB{DB: r.db.Pool, fail: markUnknownSQL}
		if due := r.worker("failing", failing).Pass(t.Context()); !due.Equal(t0.Add(121 * time.Second)) {
			t.Fatalf("the pass whose mark failed answered %s, want its own claim's expiry, 2m1s", due.Sub(t0))
		}
		if refused := failing.refused.Load(); refused != 1 {
			t.Fatalf("the store refused %d statements, want MarkUnknown's one", refused)
		}
		held := r.requireLapsed(id, "guid-b", "failing", t0.Add(121*time.Second))
		if held.Owner == stoppedRows[0].Owner {
			t.Fatalf("the event is held by the stopped worker's token %s, want the token of the pass that took it over", held.Owner)
		}
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0] != stoppedRows[0] {
			t.Fatalf("the call after the failed mark is %+v, want it as the stopped worker left it: %+v", rows, stoppedRows)
		}
		for _, req := range r.gh.sent() {
			if req.Worker == "failing" {
				t.Fatalf("the pass whose mark failed sent %s, want no request", req)
			}
		}
		next := r.worker("next", r.db.Pool)
		r.takeOverAfterLapse(next, "next", t0.Add(121*time.Second))
		r.requirePosts(a.ID, a.ID)
		if again := r.gh.of("cancel")[1]; again.Worker != "next" || again.Status != http.StatusAccepted {
			t.Fatalf("the repeat is %s, want the next worker's, answered 202", again)
		}
		if reads := r.runReads("next"); !slices.Equal(reads, []int64{a.ID}) {
			t.Fatalf("the next worker read runs %v, want run %d once, before it asked again", reads, a.ID)
		}
		if lines := r.logs.Lines("result is unknown and the run is unfinished"); !strings.Contains(lines, `"worker":"next"`) {
			t.Fatalf("no line of the next worker naming the earlier result unknown:\n%s", r.logs.String())
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"unrecorded-cut-answer-lapses", func(t *testing.T, r *rig) {
		// Worker one's process stops while the fake holds its force-cancel of run a, and the store
		// refuses the record of that call unknown, so the row stays attempting under its token.
		a, b := r.olderAndAsking(4201, 4202)
		id := r.record(startedOf("guid-b", b))
		r.clock.Set(t0.Add(5 * time.Second))
		failing := &failingDB{DB: r.db.Pool, fail: recordAnswerSQL}
		r.stopMidRequest(r.worker("one", failing), "one", func(req request) bool { return req.Kind == "cancel" })
		if refused := failing.refused.Load(); refused != 1 {
			t.Fatalf("the store refused %d statements, want RecordAnswer's one", refused)
		}
		held := r.requireLapsed(id, "guid-b", "one", t0.Add(65*time.Second))
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallAttempting || rows[0].Owner != held.Owner {
			t.Fatalf("the call after the refused record is %+v, want it attempting under worker one's token %s", rows, held.Owner)
		}
		next := r.worker("next", r.db.Pool)
		r.takeOverAfterLapse(next, "next", t0.Add(65*time.Second))
		r.requirePosts(a.ID, a.ID)
		if again := r.gh.of("cancel")[1]; again.Worker != "next" || again.Status != http.StatusAccepted {
			t.Fatalf("the repeat is %s, want the next worker's, answered 202", again)
		}
		if reads := r.runReads("next"); !slices.Equal(reads, []int64{a.ID}) {
			t.Fatalf("the next worker read runs %v, want run %d once, before it asked again", reads, a.ID)
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"unrecorded-202-lapses", func(t *testing.T, r *rig) {
		// GitHub takes worker one's force-cancel of run a, and the store refuses the record of
		// its 202, so the row stays attempting under worker one's token; the run has completed by
		// the time the next worker reads it.
		a, b := r.olderAndAsking(4301, 4302)
		a.ReadStatus = "completed"
		id := r.record(startedOf("guid-b", b))
		failing := &failingDB{DB: r.db.Pool, fail: recordAnswerSQL}
		if due := r.worker("one", failing).Pass(t.Context()); !due.Equal(t0.Add(time.Minute)) {
			t.Fatalf("the pass whose record failed answered %s, want its claim's expiry, 1m0s", due.Sub(t0))
		}
		if refused := failing.refused.Load(); refused != 1 {
			t.Fatalf("the store refused %d statements, want RecordAnswer's one", refused)
		}
		held := r.requireLapsed(id, "guid-b", "one", t0.Add(time.Minute))
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallAttempting || rows[0].Owner != held.Owner {
			t.Fatalf("the call after the refused record is %+v, want it attempting under worker one's token %s", rows, held.Owner)
		}
		next := r.worker("next", r.db.Pool)
		r.takeOverAfterLapse(next, "next", t0.Add(time.Minute))
		r.requirePosts(a.ID)
		if reads := r.runReads("next"); !slices.Equal(reads, []int64{a.ID}) {
			t.Fatalf("the next worker read runs %v, want run %d once", reads, a.ID)
		}
		if lines := r.logs.Lines("result is unknown and the run has completed"); !strings.Contains(lines, `"worker":"next"`) {
			t.Fatalf("no line of the next worker finding the run completed:\n%s", r.logs.String())
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}},
	{"missing-actions-write", func(t *testing.T, r *rig) {
		_, b := r.olderAndAsking(3701, 3702)
		r.gh.change(func(f *fakeGitHub) {
			f.grant = map[string]string{"actions": "read", "contents": "read", "metadata": "read"}
		})
		id := r.record(startedOf("guid-b", b))
		r.drain(r.worker("a", r.db.Pool))
		r.requirePosts()
		if mints := len(r.gh.of("mint")); mints != 1 {
			t.Fatalf("%d mints, want the read token's alone", mints)
		}
		r.requireVerdicts("guid-b", map[int64]string{3701: "cancel", 3702: "keep"})
		r.requireOutcome(id, "guid-b", cancel.OutcomeHandedOff)
		if lines := r.logs.Lines("lacks actions: write, so no run is force-cancelled"); !strings.Contains(lines, "guid-b") {
			t.Fatalf("no line of the missing grant:\n%s", r.logs.String())
		}
	}},
	{"rate-hold-hands-to-ci", func(t *testing.T, r *rig) {
		_, b := r.olderAndAsking(3801, 3802)
		w := r.worker("a", r.db.Pool)
		for _, scope := range []string{githubapp.AppIDScope(testAppID), githubapp.InstallationScope(testInstallation)} {
			if err := r.limits.Record(t.Context(), scope, 30*time.Second); err != nil {
				t.Fatal(err)
			}
		}
		id := r.record(startedOf("guid-b", b))
		next := w.Pass(t.Context())
		if sent := r.gh.sent(); len(sent) != 0 {
			t.Fatalf("a held limit sent %v", sent)
		}
		if !next.After(t0.Add(20*time.Second)) || next.After(t0.Add(30*time.Second)) {
			t.Fatalf("a 30 s hold set the next pass at %s, want at the hold's end", next.Sub(t0))
		}
		if outcome := decision(t, r.db.Pool, id); outcome != "" {
			t.Fatalf("a held event is decided %q, want it open", outcome)
		}
		githubapptest.PassLimits(t, r.db)
		r.clock.Set(next)
		r.drain(w)
		r.requirePosts(3801)
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)

		r.clock.Advance(time.Minute)
		if err := r.limits.Record(t.Context(), githubapp.InstallationScope(testInstallation), time.Hour); err != nil {
			t.Fatal(err)
		}
		c := groupRun(3803, 7, 3, 3803, ago(1))
		r.gh.add(c)
		sent := len(r.gh.sent())
		held := r.record(startedOf("guid-c", c))
		r.drain(w)
		if len(r.gh.sent()) != sent {
			t.Fatalf("an hour's hold sent %v", r.gh.sent()[sent:])
		}
		r.requireOutcome(held, "guid-c", cancel.OutcomeHandedOff)
		if lines := r.logs.Lines("past the event's deadline"); !strings.Contains(lines, "guid-c") {
			t.Fatalf("no hand-off line of the hold:\n%s", r.logs.String())
		}
	}},
}

// restartRow is the row of a force-cancel GitHub answered status (202 or 409) and Postgres
// recorded, while the run still lists as unfinished: a worker started afresh makes no new
// force-cancel of it, neither for a repeated delivery nor for a later event that names it.
func restartRow(status int) func(t *testing.T, r *rig) {
	return func(t *testing.T, r *rig) {
		a, b := r.olderAndAsking(3201, 3202)
		c := groupRun(3203, 7, 3, 3203, ago(1))
		r.gh.add(c)
		r.gh.change(func(f *fakeGitHub) { f.cancels[a.ID] = []int{status} })
		before := r.worker("before", r.db.Pool)
		eventB := r.record(startedOf("guid-b", b))
		r.drain(before)
		r.requirePosts(a.ID)
		// A worker started afresh, with a memory of its own: a repeated delivery of B, then the
		// event of a later group C that names run a again, make no new force-cancel of it.
		after := r.worker("after", r.db.Pool)
		r.clock.Advance(time.Minute)
		repeated := record(t, r.db.Pool, startedOf("guid-b", b), r.clock.Now())
		r.drain(after)
		r.requirePosts(a.ID)
		eventC := r.record(startedOf("guid-c", c))
		r.drain(after)
		r.requirePosts(a.ID, b.ID)
		if repeated != cancel.EventUnchanged {
			t.Fatalf("a repeated delivery was %s, want unchanged", repeated)
		}
		r.requireOutcome(eventB, "guid-b", cancel.OutcomeCancelled)
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].Status != status || !rows[0].Accepted() {
			t.Fatalf("the call of run %d is %+v, want answered %d", a.ID, rows, status)
		}
		r.requireVerdicts("guid-c", map[int64]string{a.ID: "cancel", b.ID: "cancel", c.ID: "keep"})
		r.requireOutcome(eventC, "guid-c", cancel.OutcomeCancelled)
		if lines := r.logs.Lines("recorded as accepted already"); !strings.Contains(lines, fmt.Sprint(a.ID)) || !strings.Contains(lines, "guid-c") {
			t.Fatalf("no line of the recorded force-cancel:\n%s", r.logs.String())
		}
	}
}

// unknownRow is the row of a worker that stops after GitHub took its force-cancel and before
// Postgres recorded the answer: the worker that takes the event over reads the run, and makes the
// force-cancel again only while the run is unfinished.
func unknownRow(completed bool) func(t *testing.T, r *rig) {
	return func(t *testing.T, r *rig) {
		a, b := r.olderAndAsking(3401, 3402)
		if completed {
			a.ReadStatus = "completed"
		}
		r.gh.change(func(f *fakeGitHub) { f.cancels[a.ID] = []int{http.StatusAccepted, http.StatusConflict} })
		crashing := r.otherPool()
		var crashed sync.Once
		r.gh.change(func(f *fakeGitHub) { f.onCancel = func(int64) { crashed.Do(crashing.Close) } })
		stopped := r.worker("stopped", crashing)
		id := r.record(startedOf("guid-b", b))
		stopped.Pass(t.Context())
		r.requirePosts(a.ID)
		if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallAttempting {
			t.Fatalf("the stopped worker's call is %+v, want left attempting", rows)
		}
		r.clock.Set(t0.Add(61 * time.Second))
		next := r.worker("next", r.db.Pool)
		r.drain(next)
		if completed {
			r.requirePosts(a.ID)
		} else {
			r.requirePosts(a.ID, a.ID)
			if cancels := r.gh.of("cancel"); cancels[1].Worker != "next" || cancels[1].Status != http.StatusConflict {
				t.Fatalf("the repeat is %s, want the next worker's, answered 409", cancels[1])
			}
		}
		var reads []request
		for _, req := range r.gh.of("run") {
			if req.Run == a.ID && req.Worker == "next" {
				reads = append(reads, req)
			}
		}
		if len(reads) != 1 {
			t.Fatalf("the next worker read run %d %d times, want once before it judged a repeat", a.ID, len(reads))
		}
		earlier := "result is unknown and the run is unfinished"
		if completed {
			earlier = "result is unknown and the run has completed"
		}
		if lines := r.logs.Lines(earlier); !strings.Contains(lines, "guid-b") {
			t.Fatalf("no line naming the earlier result unknown:\n%s", r.logs.String())
		}
		if lines := r.logs.Lines("took the event over"); !strings.Contains(lines, `"worker":"next"`) {
			t.Fatalf("no takeover line:\n%s", r.logs.String())
		}
		r.requireOutcome(id, "guid-b", cancel.OutcomeCancelled)
	}
}
