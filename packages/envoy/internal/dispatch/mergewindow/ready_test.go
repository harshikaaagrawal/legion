package mergewindow

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
)

// Each row catches a change in what may protect another pull request: stale approvals,
// failed required checks, missing reads, GitHub's conflict answer, and the queue exception are
// independent inputs.
func TestReadyPullRequest(t *testing.T) {
	t.Parallel()
	const head = "abcdef0123456789"
	approved := PullRequest{Number: 7, Head: head, FactsHead: head, BaseRef: "main", ChecksHead: head, Approvals: []Approval{{Reviewer: "alice", Commit: head}}}
	rows := []struct {
		name   string
		change func(*PullRequest)
		ready  bool
		unread string
	}{
		{"approved at head", func(*PullRequest) {}, true, ""},
		{"old approval", func(p *PullRequest) { p.Approvals[0].Commit = "old" }, false, ""},
		{"required failed", func(p *PullRequest) { p.FailedChecks = []string{"ci-ok"} }, false, ""},
		{"old checks", func(p *PullRequest) { p.FailedChecks = []string{"ci-ok"}; p.ChecksHead = "old" }, true, ""},
		{"code scanning failed", func(p *PullRequest) { p.FailedChecks = []string{"CodeQL"} }, false, ""},
		{"window does not hold readiness", func(p *PullRequest) { p.FailedChecks = []string{"merge-window"} }, true, ""},
		{"optional failed", func(p *PullRequest) { p.FailedChecks = []string{"Large PR label"} }, true, ""},
		{"required running", func(*PullRequest) {}, true, ""},
		{"queued without approval", func(p *PullRequest) { p.Queued = true; p.Approvals = nil; p.Unread = []string{"reviews", "checks"} }, true, ""},
		{"forward merge carries", func(p *PullRequest) { p.Approvals[0].Commit = "old"; p.CarriedFrom = map[string]bool{"old": true} }, true, ""},
		{"changes requested replaces approval", func(p *PullRequest) { p.Approvals = nil }, false, ""},
		{"reviews unread", func(p *PullRequest) { p.Unread = []string{"reviews"} }, false, "the reviews of #7"},
		{"no checks fact", func(p *PullRequest) { p.ChecksHead = "" }, false, "the checks of #7 at abcdef0"},
		{"checks unread", func(p *PullRequest) { p.Unread = []string{"checks"} }, false, "the checks of #7 at abcdef0"},
		{"facts at old head", func(p *PullRequest) { p.FactsHead = "old" }, false, "the state of #7 at abcdef0"},
		{"state unread", func(p *PullRequest) { p.Unread = []string{"state"} }, false, "the state of #7 at abcdef0"},
		{"draft", func(p *PullRequest) { p.Draft = true }, false, ""},
		{"queued, its queue place unread, approved", func(p *PullRequest) { p.Queued = true; p.Unread = []string{"queue"} }, true, ""},
		{"queued, its queue place unread, not approved", func(p *PullRequest) { p.Queued = true; p.Approvals = nil; p.Unread = []string{"queue"} }, false, "the queue of #7"},
		{"not queued, its queue place unread, not approved", func(p *PullRequest) { p.Approvals = nil; p.Unread = []string{"queue"} }, false, "the queue of #7"},
		{"queued, draft, its queue place unread", func(p *PullRequest) { p.Queued = true; p.Draft = true; p.Unread = []string{"queue"} }, false, "the queue of #7"},
		{"queued, queue head differs from head, not approved", func(p *PullRequest) { p.Queued = true; p.Approvals = nil; p.QueueHead = "old" }, false, "the queue of #7"},
		// GitHub's CONFLICTING answer at the head and base (Conflicting) makes an unqueued pull
		// request not ready, after the head's state and before its reviews; a MERGEABLE answer at
		// the same head clears it. A queue place that was read keeps the queued basis, and one that
		// was not read is unread whatever GitHub answers.
		{"conflicting, not queued", func(p *PullRequest) { p.Conflicting = true }, false, ""},
		{"conflicting, reviews unread", func(p *PullRequest) { p.Conflicting = true; p.Unread = []string{"reviews"} }, false, ""},
		{"conflicting, facts at old head", func(p *PullRequest) { p.Conflicting = true; p.FactsHead = "old" }, false, "the state of #7 at abcdef0"},
		{"queued, conflicting", func(p *PullRequest) { p.Queued = true; p.Conflicting = true }, true, ""},
		{"queued, its queue place unread, conflicting", func(p *PullRequest) {
			p.Queued = true
			p.Conflicting = true
			p.Unread = []string{"queue"}
		}, false, "the queue of #7"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			p := approved
			p.Approvals = append([]Approval(nil), approved.Approvals...)
			row.change(&p)
			got := Ready(p, []string{"ci-ok", "pr-title", "CodeQL"})
			if got.Ready != row.ready || got.Unread != row.unread {
				t.Fatalf("Ready = %+v, want ready=%v unread=%q", got, row.ready, row.unread)
			}
			if got.Ready && got.Basis == "" {
				t.Fatal("ready without a basis")
			}
			if !got.Ready && got.Basis != "" || got.Ready && got.Reason != "" {
				t.Fatalf("Ready = %+v: a refusal has a basis or a ready approval has a refusal", got)
			}
			if got.Reason != "" && basisText(got) != "not ready: "+got.Reason {
				t.Fatalf("basisText = %q, want the refusal reason", basisText(got))
			}
			if p.Conflicting && !got.Ready && got.Unread == "" && !strings.Contains(got.Reason, "conflicts with main") {
				t.Fatalf("Ready = %+v: the refusal does not name GitHub's conflict with main", got)
			}
			// A queue place that was not read is never the "queued" basis: a queued pull request
			// whose queue fact is unread is ready by its approval or not at all.
			if p.Queued && queuePlaceUnread(p) && got.Basis == "queued" {
				t.Fatalf("Ready = %+v: ready on the queued basis with its queue place unread", got)
			}
		})
	}

	// A ranked pair whose changes conflict, every conflict question answered a conflict: #1 (P1)
	// ranks above #2 (P2) and holds it while #1 is ready. GitHub's CONFLICTING answer at #1's head
	// and base makes #1 not ready, so it holds nothing and #2 is free; the answer cleared, #1 holds
	// #2 again. A queued pull request lands whatever GitHub answers of its merge, so a queued #1
	// flagged conflicting still holds #2, and so does a queued #2 flagged conflicting hold #1,
	// which ranks above it: a queue entry holds at any rank.
	t.Run("a ranked conflicting pair", func(t *testing.T) {
		t.Parallel()
		pull := func(n, priority int, change ...func(*PullRequest)) PullRequest {
			h := fmt.Sprintf("h%d", n)
			p := PullRequest{Number: n, Head: h, FactsHead: h, HeadRef: fmt.Sprintf("b%d", n), BaseRef: "main", ChecksHead: h,
				Approvals: []Approval{{Reviewer: "alice", Commit: h}},
				Rank:      DeliveryRank{Known: true, HasIssue: true, IssueKey: fmt.Sprintf("ACME-%d", n), Project: "ACME", Priority: &priority, BoardRank: "A"}}
			for _, c := range change {
				c(&p)
			}
			return p
		}
		conflicting := func(p *PullRequest) { p.Conflicting = true }
		queued := func(p *PullRequest) { p.Queued, p.QueueHead = true, p.Head }
		verdicts := func(prs ...PullRequest) map[string]string {
			s := Snapshot{Repo: "acme/widgets", DefaultBranch: "main", BaseSHA: "base", RequiredChecks: []string{"ci-ok"}, PullRequests: prs}
			answers := Answers{}
			for _, q := range Needed(s) {
				answers[ConflictKey{Base: s.BaseSHA, Below: q.Below, Head: q.Head, Protected: q.Protected}] = conflicts.Answer{
					Question: q, Verdict: conflicts.VerdictConflict, Files: []string{"s.txt"}, Method: conflicts.MethodVersion}
			}
			got := map[string]string{}
			for _, v := range Evaluate(s, answers).Heads {
				got[v.Head] = v.Conclusion + " " + v.Title
			}
			return got
		}
		free := func(n int) string {
			return fmt.Sprintf("success No ready pull request of higher delivery rank conflicts with #%d", n)
		}
		for _, step := range []struct {
			name string
			prs  []PullRequest
			want map[string]string
		}{
			{"before the conflict", []PullRequest{pull(1, 1), pull(2, 2)},
				map[string]string{"h1": free(1), "h2": "failure Held by #1"}},
			{"#1 flagged conflicting", []PullRequest{pull(1, 1, conflicting), pull(2, 2)},
				map[string]string{"h1": free(1), "h2": free(2)}},
			{"#1's flag cleared", []PullRequest{pull(1, 1), pull(2, 2)},
				map[string]string{"h1": free(1), "h2": "failure Held by #1"}},
			{"#1 queued and flagged conflicting", []PullRequest{pull(1, 1, queued, conflicting), pull(2, 2)},
				map[string]string{"h1": "success In the merge queue: #1 lands", "h2": "failure Held by #1"}},
			{"#2 queued and flagged conflicting below #1", []PullRequest{pull(1, 1), pull(2, 2, queued, conflicting)},
				map[string]string{"h1": "failure Held by #2", "h2": "success In the merge queue: #2 lands"}},
		} {
			if got := verdicts(step.prs...); !maps.Equal(got, step.want) {
				t.Errorf("%s: the window judges %v, want %v", step.name, got, step.want)
			}
		}
	})
}

// A pull request ready on its approval is ready since the earliest standing approval that makes
// it ready was given: one at its head, or at a commit its head carries by forward merges alone.
// An approval at an older commit no merge carries makes it ready at no time, and the queued
// basis, or an approval whose time no record holds, gives no time.
func TestReadySinceIsWhenTheApprovalThatMakesItReadyWasGiven(t *testing.T) {
	t.Parallel()
	const head = "abcdef0123456789"
	seven, eight, nine := time.Date(2026, 12, 5, 7, 0, 0, 0, time.UTC), time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC), time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	for _, row := range []struct {
		name      string
		approvals []Approval
		carried   map[string]bool
		queued    bool
		want      time.Time
	}{
		{"one approval at the head", []Approval{{Reviewer: "alice", Commit: head, At: nine}}, nil, false, nine},
		{"the earlier of two at the head", []Approval{{Reviewer: "alice", Commit: head, At: nine}, {Reviewer: "bob", Commit: head, At: eight}}, nil, false, eight},
		{"an earlier one at a commit no merge carries", []Approval{{Reviewer: "alice", Commit: head, At: nine}, {Reviewer: "bob", Commit: "old", At: seven}}, nil, false, nine},
		{"an earlier one a forward merge carries", []Approval{{Reviewer: "alice", Commit: head, At: nine}, {Reviewer: "bob", Commit: "old", At: seven}}, map[string]bool{"old": true}, false, seven},
		{"no time recorded", []Approval{{Reviewer: "alice", Commit: head}}, nil, false, time.Time{}},
		{"a time beside one not recorded", []Approval{{Reviewer: "alice", Commit: head}, {Reviewer: "bob", Commit: head, At: nine}}, nil, false, nine},
		{"queued", nil, nil, true, time.Time{}},
	} {
		t.Run(row.name, func(t *testing.T) {
			p := PullRequest{Number: 7, Head: head, FactsHead: head, ChecksHead: head, Approvals: row.approvals, CarriedFrom: row.carried, Queued: row.queued}
			got := Ready(p, nil)
			if !got.Ready || !got.Since.Equal(row.want) {
				t.Fatalf("Ready = %+v, want ready since %v", got, row.want)
			}
		})
	}
}
