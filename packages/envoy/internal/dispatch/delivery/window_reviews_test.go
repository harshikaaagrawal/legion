package delivery

// The merge window's evidence that a reviewer can write to the repository: every read of reviews
// asks GitHub for the writers' alone, and a review event's approval counts only once such a read
// returns it.

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
)

// windowWritersOnly is nodes, a page of reviews, as GitHub answers it to query: with
// writersOnly:true, without each review of an account in readers; without it, whole.
func windowWritersOnly(query string, nodes []any, readers map[string]bool) []any {
	if !strings.Contains(query, "writersOnly:true") {
		return nodes
	}
	kept := []any{}
	for _, node := range nodes {
		review, _ := node.(map[string]any)
		author, _ := review["author"].(map[string]any)
		if login, _ := author["login"].(string); readers[login] {
			continue
		}
		kept = append(kept, node)
	}
	return kept
}

// windowWritersPull applies windowWritersOnly to the reviews in a copy of pull.
// It omits mergeable when query does not select that field.
// It never changes the fixture map.
func windowWritersPull(query string, pull map[string]any, readers map[string]bool) map[string]any {
	answered := maps.Clone(pull)
	asked := false
	for word := range strings.FieldsFuncSeq(query, func(r rune) bool { return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if word == "mergeable" {
			asked = true
			break
		}
	}
	if !asked {
		delete(answered, "mergeable")
	}
	reviews, ok := pull["latestOpinionatedReviews"].(map[string]any)
	if !ok {
		return answered
	}
	nodes, _ := reviews["nodes"].([]any)
	answered["latestOpinionatedReviews"] = map[string]any{"pageInfo": reviews["pageInfo"], "nodes": windowWritersOnly(query, nodes, readers)}
	return answered
}

// windowReviewLines is every review ReadWindow answers of acme/widgets, as "#<n> <reviewer>
// <state>", in its order.
func windowReviewLines(t *testing.T, r *WindowReconcile) []string {
	t.Helper()
	read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
	if err != nil {
		t.Fatalf("ReadWindow: %v", err)
	}
	var lines []string
	for _, p := range read.PullRequests {
		for _, review := range p.Reviews {
			lines = append(lines, fmt.Sprintf("#%d %s %s", p.Head.Number, review.Reviewer, review.State))
		}
	}
	return lines
}

// windowReviewNode is reviewer's approval of #number at its head, review id, as GitHub answers it.
func windowReviewNode(reviewer string, number, id int) map[string]any {
	return map[string]any{"databaseId": id, "state": "APPROVED", "submittedAt": fmt.Sprintf("2026-01-01T00:%02d:00Z", id%60),
		"author": map[string]any{"login": reviewer}, "commit": map[string]any{"oid": fmt.Sprintf("head-%d", number)}}
}

// recordWindowApproval records author's submitted approval of acme/widgets#number at its head, as
// review id, through the intake.
func recordWindowApproval(t *testing.T, r *WindowReconcile, author string, number, id int) {
	t.Helper()
	payload := fmt.Sprintf(`{"kind":"review","action":"submitted","repo":"acme/widgets","number":"%d","head_sha":"head-%d","author":%q,"review_id":"%d","state":"approved","commit_id":"head-%d","submitted_at":"2026-01-01T00:%02d:00Z"}`,
		number, number, author, id, number, id%60)
	if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, payload); err != nil {
		t.Fatal(err)
	}
}

// GitHub counts an approval only from an account that can write to the repository, and a public
// repository takes an approving review from any account. Each read of reviews asks GitHub for the
// writers' alone (windowReviewArgs), so mallory, who cannot write here, approves in vain on each
// of them: the first page of #7's reviews the list answers, a further page of them, the listed #8
// with no writer's approval, and the direct read of #8, which only mallory's review event approved.
// Alice's approval of #7 counts; the listed #8 with no writer's approval gets no facts row.
// Negative control: a read without writersOnly:true is answered mallory's approval, which the
// reconcile then writes as a writer's.
func TestAnApprovalCountsOnlyFromAnAccountThatCanWrite(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name        string
		setup       func(t *testing.T, r *WindowReconcile, fake *windowTestGitHub)
		wantNoFacts bool
	}{
		{"the list's first page of reviews", func(_ *testing.T, _ *WindowReconcile, fake *windowTestGitHub) {
			seven := windowTestPull(7, "main")
			seven["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false},
				"nodes": []any{windowReviewNode("alice", 7, 7), windowReviewNode("mallory", 7, 71)}}
			fake.pulls = []map[string]any{seven}
		}, false},
		{"a further page of reviews", func(_ *testing.T, _ *WindowReconcile, fake *windowTestGitHub) {
			seven := windowTestPull(7, "main")
			seven["latestOpinionatedReviews"].(map[string]any)["pageInfo"] = map[string]any{"hasNextPage": true, "endCursor": "page-1"}
			fake.pulls, fake.nextReviews = []map[string]any{seven}, map[int][]any{7: {windowReviewNode("mallory", 7, 71)}}
		}, false},
		{"the list without a writer's approval", func(t *testing.T, r *WindowReconcile, fake *windowTestGitHub) {
			seedWindowHead(t, t.Context(), r.pool, "acme/widgets", 8, "main")
			eight := windowTestPull(8, "main")
			eight["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false},
				"nodes": []any{windowReviewNode("mallory", 8, 81)}}
			fake.pulls = append(fake.pulls, eight)
		}, true},
		{"the direct read", func(t *testing.T, r *WindowReconcile, fake *windowTestGitHub) {
			seedWindowHead(t, t.Context(), r.pool, "acme/widgets", 8, "main")
			recordWindowApproval(t, r, "mallory", 8, 81)
			eight := windowTestPull(8, "main")
			eight["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{windowReviewNode("mallory", 8, 81)}}
			fake.direct[8] = eight
		}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
			fake.mu.Lock()
			fake.readers = map[string]bool{"mallory": true}
			row.setup(t, r, fake)
			fake.mu.Unlock()
			if err := r.Pass(t.Context()); err != nil {
				t.Fatalf("Pass: %v", err)
			}
			if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
				t.Fatalf("ReadWindow's reviews after the pass = %q, want %q: mallory cannot write here", got, want)
			}
			var kept int
			if err := r.pool.QueryRow(t.Context(), `select count(*) from pull_request_reviews where reviewer = 'mallory'`).Scan(&kept); err != nil || kept != 0 {
				t.Fatalf("%d rows keep mallory's approval (%v), want none", kept, err)
			}
			if row.wantNoFacts {
				if got := factsRow(t, r, 8); got != "" {
					t.Fatalf("#8's facts = %q, want no row: its only approving reviewer cannot write here", got)
				}
			}
		})
	}
}

// A review event proves no write access, so its approval counts only once a writers-only read of
// GitHub returns it. Until then ReadWindow answers no approval of #7. The event wakes that read
// (MergeWindowRefreshChannel); the refresh reads #7 directly, writers only, and alice's approval
// then counts, while mallory's, whose account cannot write here, is gone. Negative control: an
// event approval that counted at once would show both before the refresh.
func TestAReviewEventsApprovalCountsOnceAWritersOnlyReadReturnsIt(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	refresh := listenConn(t, t.Context(), r.pool, MergeWindowRefreshChannel)
	recordWindowApproval(t, r, "alice", 7, 1)
	recordWindowApproval(t, r, "mallory", 7, 2)
	if nextNotification(t, t.Context(), refresh, 2*time.Second) == nil {
		t.Fatal("an approval no writers-only read returned woke no refresh")
	}
	if got := windowReviewLines(t, r); len(got) != 0 {
		t.Fatalf("ReadWindow's reviews after the review events = %q, want none before a writers-only read", got)
	}
	answered := windowTestPull(7, "main")
	answered["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false},
		"nodes": []any{windowReviewNode("alice", 7, 1), windowReviewNode("mallory", 7, 2)}}
	fake.mu.Lock()
	fake.pulls, fake.readers, fake.direct[7] = nil, map[string]bool{"mallory": true}, answered
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
		t.Fatalf("ReadWindow's reviews after the writers-only read = %q, want %q", got, want)
	}
}

// A refresh reads directly only an approval no writers-only read has returned: once the read of
// #7 returned alice's approval, the next refresh asks GitHub nothing.
func TestARefreshReadsNoApprovalAWritersOnlyReadReturned(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.pulls, fake.direct[7] = nil, windowTestPull(7, "main")
	fake.mu.Unlock()
	for range 2 {
		if err := r.Refresh(t.Context()); err != nil {
			t.Fatalf("Refresh: %v", err)
		}
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.directReads != 1 {
		t.Fatalf("two refreshes made %d direct reads, want 1: the second had no approval left to read", fake.directReads)
	}
}

// A dismissal an event delivers while the writers-only read of the approval it dismisses is in
// flight stands over that read, as every reconcile write stands back for an event that reached
// the row after its read began.
func TestADismissalDuringTheWritersOnlyReadStands(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowApproval(t, r, "alice", 7, 3)
	answered := windowTestPull(7, "main")
	answered["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{windowReviewNode("alice", 7, 3)}}
	fake.mu.Lock()
	fake.pulls, fake.direct[7] = nil, answered
	fake.beforeDirect = sync.OnceFunc(func() {
		if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, `{"kind":"review","action":"dismissed","repo":"acme/widgets","number":"7","head_sha":"head-7","author":"alice","review_id":"3","state":"dismissed","commit_id":"head-7","submitted_at":"2026-01-01T00:03:00Z"}`); err != nil {
			t.Error(err)
		}
	})
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got := windowReviewLines(t, r); len(got) != 0 {
		t.Fatalf("ReadWindow's reviews after a dismissal during the read = %q, want none: the dismissal stands", got)
	}
	var row string
	if err := r.pool.QueryRow(t.Context(), `select review_id || ' ' || state from pull_request_reviews where repo = 'acme/widgets' and number = 7 and reviewer = 'alice'`).Scan(&row); err != nil || row != "3 DISMISSED" {
		t.Fatalf("alice's row after a dismissal during the read = %q (%v), want 3 DISMISSED", row, err)
	}
}
