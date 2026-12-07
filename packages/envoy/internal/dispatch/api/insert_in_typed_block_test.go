package api

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// typedInsertSpec is a spec marking one requirement, r1, beside an ask, a1, whose question comes
// before its two options, and a closing paragraph at the document's own level.
const typedInsertSpec = ":::requirement{#r1}\nThe read succeeds.\n:::\n\n" +
	":::ask{#a1 urgency=\"med\"}\nWhich transport?\n\n- NATS\n- HTTP\n:::\n\n" +
	"After.\n"

// paragraphIDOf is the id of the block GET …/blocks lists whose markdown is text alone: a
// paragraph, which a typed block holding it lists apart from itself.
func paragraphIDOf(t *testing.T, handler http.Handler, artifactID, text string) string {
	t.Helper()
	for markdown, id := range blockIDsByText(t, handler, artifactID) {
		if strings.TrimSpace(markdown) == text {
			return id
		}
	}
	t.Fatalf("no block of %s reads %q alone", artifactID, text)
	return ""
}

// insertAfter posts one insert of markdown after the block holding text alone, as the session.
func insertAfter(t *testing.T, handler http.Handler, artifactID, text, markdown string) (int, string, string) {
	t.Helper()
	return postEdits(t, handler, artifactID, []map[string]any{{
		"op": "insert", "after": "block:" + paragraphIDOf(t, handler, artifactID, text), "markdown": markdown,
	}})
}

// An insert anchored on a block inside a typed block lands next to that block, inside the typed
// block. Each row reads the block back where its anchor put it, and for the requirement and the
// check the coverage reading still finds the requirement, holding the inserted words and served by
// its one check.
func TestAnInsertAnchoredInsideATypedBlockLandsInsideIt(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		// verification is true where the insert is into the Verification document's check rather
		// than into the spec.
		verification     bool
		anchor, markdown string
		// holds is the stretch of the document that holds the insert inside its typed block.
		holds string
		// requirement is what the coverage reading's r1 must hold, "" where the row reads none.
		requirement string
	}{
		{
			name:        "a requirement",
			anchor:      "The read succeeds.",
			markdown:    "It answers within a second.",
			holds:       ":::requirement{#r1}\nThe read succeeds.\n\nIt answers within a second.\n:::\n",
			requirement: "It answers within a second.",
		},
		{
			name:     "an ask",
			anchor:   "Which transport?",
			markdown: "The one the daemon already holds.",
			holds:    "Which transport?\n\nThe one the daemon already holds.\n\n- NATS\n- HTTP\n:::\n",
		},
		{
			name:         "a check",
			verification: true,
			anchor:       "The read returns 200.",
			markdown:     "And within a second.",
			holds:        "\nThe read returns 200.\n\nAnd within a second.\n:::\n",
			requirement:  "The read succeeds.",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TYPED", "Insert into a typed block", typedInsertSpec)
			verification := uploadDocument(t, handler, "/api/v1/issues/"+issue.Key, "verification.md",
				checkServing("k1", "dispatch://"+issue.Key+"/spec#b-r1")+"\n"+
					":::check{#k2 serves=\"dispatch://"+issue.Key+"/spec#b-r1\" surface=\"api\" run=\"go test ./x\"}\nThe read returns 200.\n:::\n")
			artifactID := issue.PrimaryArtifactID
			if test.verification {
				artifactID = verification.Artifact.ID
			}
			if status, code, refusal := insertAfter(t, handler, artifactID, test.anchor, test.markdown); status != http.StatusOK {
				t.Fatalf("insert after %q: status=%d code=%q error=%q, want 200", test.anchor, status, code, refusal)
			}
			if markdown := documentMarkdown(t, handler, artifactID); !strings.Contains(markdown, test.holds) {
				t.Fatalf("document after the insert = %q, want the typed block to hold it: %q", markdown, test.holds)
			}
			if test.requirement == "" {
				return
			}
			coverage := readCoverage(t, handler, issue.Key)
			r1 := requirementOf(t, coverage, "r1")
			if !strings.Contains(r1.Text, test.requirement) || r1.Checks != 2 || len(coverage.Gaps) != 0 {
				t.Fatalf("coverage after the insert: r1 = %+v, gaps %q; want r1 holding %q, served by both checks, and no gap", r1, coverage.Gaps, test.requirement)
			}
		})
	}
}

// An insert anchored inside a typed block whose content rule cannot hold its markdown there is
// refused 400 INSERT_DOES_NOT_FIT, naming the block, its rule and what breaks it, and the
// document keeps its text and its versions: a requirement holds paragraphs alone, and an ask
// holds no paragraph after its options, which an insert anchored on the options list's own block
// writes (one anchored on an option's text lands in that option's item, beside its text). Nothing
// settles the spec while the row runs, so its versions are the ones the row read.
func TestAnInsertATypedBlockCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, anchor, markdown string
		wants                  []string
	}{
		{
			name:     "a heading in a requirement",
			anchor:   "The read succeeds.",
			markdown: "## Latency",
			wants:    []string{"operation 0", `requirement block "r1"`, "paragraph+", "a heading", `after: "block:r1"`},
		},
		{
			name:     "a paragraph after an ask's options",
			anchor:   "- NATS\n- HTTP",
			markdown: "Pick one by Friday.",
			wants:    []string{"operation 0", `ask block "a1"`, "paragraph+ bullet_list?", "a paragraph after its options", `after: "block:a1"`},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler, _, _ := newTestServer(t, testServerOptions{settle: time.Hour})
			issue := createInteractionIssue(t, handler, "TYPED", "Refused insert", typedInsertSpec)
			before, versions := documentMarkdown(t, handler, issue.PrimaryArtifactID), len(documentVersions(t, handler, issue.PrimaryArtifactID))
			status, code, refusal := insertAfter(t, handler, issue.PrimaryArtifactID, test.anchor, test.markdown)
			if status != http.StatusBadRequest || code != "INSERT_DOES_NOT_FIT" {
				t.Fatalf("insert of %q after %q: status=%d code=%q error=%q, want 400 INSERT_DOES_NOT_FIT", test.markdown, test.anchor, status, code, refusal)
			}
			for _, want := range test.wants {
				if !strings.Contains(refusal, want) {
					t.Fatalf("refusal = %q, want it to say %q", refusal, want)
				}
			}
			if after := documentMarkdown(t, handler, issue.PrimaryArtifactID); after != before {
				t.Fatalf("document after the refused insert = %q, want %q unchanged", after, before)
			}
			if after := len(documentVersions(t, handler, issue.PrimaryArtifactID)); after != versions {
				t.Fatalf("versions after the refused insert = %d, want %d", after, versions)
			}
		})
	}
}

// An insert anchored on a block at the document's own level lands beside it there, as it always
// has: after a paragraph, and after a typed block named by its own id rather than by a block
// inside it.
func TestAnInsertAnchoredOnATopLevelBlockLandsBesideIt(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TYPED", "Top-level insert", typedInsertSpec)
	if status, code, refusal := insertAfter(t, handler, issue.PrimaryArtifactID, "After.", "Closing."); status != http.StatusOK {
		t.Fatalf("insert after a top-level paragraph: status=%d code=%q error=%q, want 200", status, code, refusal)
	}
	response := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
		"ops":   []map[string]any{{"op": "insert", "after": "block:r1", "markdown": "Beside the requirement."}},
		"actor": sessionActor(),
	})
	if response.Code != http.StatusOK {
		t.Fatalf("insert after the requirement's own block: status=%d body=%s", response.Code, response.Body.String())
	}
	markdown := documentMarkdown(t, handler, issue.PrimaryArtifactID)
	for _, want := range []string{
		":::requirement{#r1}\nThe read succeeds.\n:::\n\nBeside the requirement.\n\n:::ask",
		"\nAfter.\n\nClosing.\n",
	} {
		if !strings.Contains(markdown, want) {
			t.Fatalf("document after the top-level inserts = %q, want %q", markdown, want)
		}
	}
}

// typedMoveSpec is a spec holding the paragraph the rows move, a requirement, r1, holding one
// paragraph, a heading, and a closing paragraph at the document's own level; typedMovePlan is a
// plan holding the paragraph the rows move and a plan task, t1, holding one paragraph.
const (
	typedMoveSpec = "Moved.\n\n:::requirement{#r1}\nThe read succeeds.\n:::\n\n## Latency\n\nAfter.\n"
	typedMovePlan = "Moved.\n\n:::plan_task{#t1 steps=\"implementer reviewer\"}\nDo the change.\n:::\n"
)

// moveBeside posts one move of the block holding moved alone, in field, "after" or "before", of
// anchor, as the session; a block: anchor names its id by the text its block holds alone.
func moveBeside(t *testing.T, handler http.Handler, artifactID, moved, field, anchor string) (int, string, string) {
	t.Helper()
	if text, ok := strings.CutPrefix(anchor, "block:"); ok {
		anchor = "block:" + paragraphIDOf(t, handler, artifactID, text)
	}
	return postEdits(t, handler, artifactID, []map[string]any{{
		"op": "move", "block": paragraphIDOf(t, handler, artifactID, moved), field: anchor,
	}})
}

// A move anchored on a paragraph inside a typed block lands next to that paragraph, inside the
// typed block, as an insert anchored there does: before it or after it, by its block: anchor or by
// a quote of it, in a requirement of the spec and in a plan task of a plan document. For the
// requirement, the coverage reading finds the moved words in it.
func TestAMoveAnchoredInsideATypedBlockLandsInsideIt(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		// plan is true where the move is in the plan's task rather than in the spec's requirement.
		plan bool
		// field and anchor are the move's anchor, where block:<text> names the block holding text
		// alone by its id.
		field, anchor string
		// holds is the stretch of the document that holds the moved paragraph inside its typed block.
		holds string
	}{
		{
			name: "before a requirement's paragraph, by its block", field: "before", anchor: "block:The read succeeds.",
			holds: ":::requirement{#r1}\nMoved.\n\nThe read succeeds.\n:::\n",
		},
		{
			name: "after a requirement's paragraph, by its block", field: "after", anchor: "block:The read succeeds.",
			holds: ":::requirement{#r1}\nThe read succeeds.\n\nMoved.\n:::\n",
		},
		{
			name: "before a requirement's paragraph, by a quote of it", field: "before", anchor: "read succeeds",
			holds: ":::requirement{#r1}\nMoved.\n\nThe read succeeds.\n:::\n",
		},
		{
			name: "after a requirement's paragraph, by a quote of it", field: "after", anchor: "read succeeds",
			holds: ":::requirement{#r1}\nThe read succeeds.\n\nMoved.\n:::\n",
		},
		{
			name: "before a plan task's paragraph, by its block", plan: true, field: "before", anchor: "block:Do the change.",
			holds: "\"}\nMoved.\n\nDo the change.\n:::\n",
		},
		{
			name: "after a plan task's paragraph, by its block", plan: true, field: "after", anchor: "block:Do the change.",
			holds: "\"}\nDo the change.\n\nMoved.\n:::\n",
		},
		{
			name: "before a plan task's paragraph, by a quote of it", plan: true, field: "before", anchor: "the change",
			holds: "\"}\nMoved.\n\nDo the change.\n:::\n",
		},
		{
			name: "after a plan task's paragraph, by a quote of it", plan: true, field: "after", anchor: "the change",
			holds: "\"}\nDo the change.\n\nMoved.\n:::\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TYPED", "Move into a typed block", typedMoveSpec)
			artifactID := issue.PrimaryArtifactID
			if test.plan {
				artifactID = createIssueDocument(t, handler, issue.Key, "plan.md", typedMovePlan).ID
			}
			if status, code, refusal := moveBeside(t, handler, artifactID, "Moved.", test.field, test.anchor); status != http.StatusOK {
				t.Fatalf("move %s %q: status=%d code=%q error=%q, want 200", test.field, test.anchor, status, code, refusal)
			}
			markdown := documentMarkdown(t, handler, artifactID)
			if !strings.Contains(markdown, test.holds) || strings.HasPrefix(markdown, "Moved.") {
				t.Fatalf("document after the move = %q, want the typed block to hold it: %q", markdown, test.holds)
			}
			if test.plan {
				return
			}
			if r1 := requirementOf(t, readCoverage(t, handler, issue.Key), "r1"); !strings.Contains(r1.Text, "Moved.") {
				t.Fatalf("coverage after the move: r1 = %+v, want it holding the moved words", r1)
			}
		})
	}
}

// lastTaskPlan is a plan whose last block is a plan task holding three paragraphs, and
// strayAfterTask the same plan with a paragraph after the task, at the document's own level.
const (
	lastTaskPlan = "Intro.\n\n:::plan_task{#s8f steps=\"implementer reviewer\"}\n**S8f. The scored Job.** It writes the gateway entries.\n\n" +
		"It carries no compaction role.\n\nChecks: the Job's surface, at each new head.\n:::\n"
	strayAfterTask = lastTaskPlan + "\nThe pin is the checkout's.\n"
)

// A plan task that is the plan's last block holds what an insert or a move anchored on one of its
// paragraphs puts beside that paragraph, so none of it lands at the end of the document: an insert
// after a paragraph's block: anchor, its middle one or its last, writes the paragraph inside the
// task; and a move of the paragraph that stands after the task, beside a quote of a paragraph
// inside it, takes the paragraph into the task and writes a version.
func TestAnEditAnchoredInsideAPlanTaskThatEndsThePlanLandsInsideIt(t *testing.T) {
	t.Parallel()
	const pin = "The pin is the checkout's."
	for _, test := range []struct {
		name string
		// plan is the document the row writes; op is "insert" or "move", and anchor the block: text
		// of an insert's anchor or the quote of a move's.
		plan, op, anchor string
		// holds is the stretch of the plan that holds the paragraph inside the task.
		holds string
	}{
		{
			name: "an insert after the task's middle paragraph", plan: lastTaskPlan, op: "insert", anchor: "It carries no compaction role.",
			holds: "It carries no compaction role.\n\n" + pin + "\n\nChecks: the Job's surface, at each new head.\n:::\n",
		},
		{
			name: "an insert after the task's last paragraph", plan: lastTaskPlan, op: "insert", anchor: "Checks: the Job's surface, at each new head.",
			holds: "Checks: the Job's surface, at each new head.\n\n" + pin + "\n:::\n",
		},
		{
			name: "a move after a quote of the task's last paragraph", plan: strayAfterTask, op: "move", anchor: "the Job's surface",
			holds: "Checks: the Job's surface, at each new head.\n\n" + pin + "\n:::\n",
		},
		{
			name: "a move after a quote of the task's middle paragraph", plan: strayAfterTask, op: "move", anchor: "no compaction role",
			holds: "It carries no compaction role.\n\n" + pin + "\n\nChecks: the Job's surface, at each new head.\n:::\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TYPED", "Edit a plan task that ends the plan", typedMoveSpec)
			artifactID := createIssueDocument(t, handler, issue.Key, "plan.md", test.plan).ID
			var status int
			var code, refusal string
			if test.op == "insert" {
				status, code, refusal = insertAfter(t, handler, artifactID, test.anchor, pin)
			} else {
				status, code, refusal = moveBeside(t, handler, artifactID, pin, "after", test.anchor)
			}
			if status != http.StatusOK {
				t.Fatalf("%s after %q: status=%d code=%q error=%q, want 200", test.op, test.anchor, status, code, refusal)
			}
			markdown := documentMarkdown(t, handler, artifactID)
			if !strings.Contains(markdown, test.holds) || !strings.HasSuffix(markdown, ":::\n") || strings.Count(markdown, pin) != 1 {
				t.Fatalf("plan after the %s = %q, want the task, the plan's last block, to hold the paragraph once: %q", test.op, markdown, test.holds)
			}
		})
	}
}

// A move of a block the content rule of the typed block it lands in cannot hold there is refused
// 400 INSERT_DOES_NOT_FIT, naming the move, its anchor, the block, its rule and what breaks it,
// and the anchor on the block itself that lands the moved block beside it; the document keeps its
// text and its versions. Nothing settles the spec while the row runs, so its versions are the ones
// the row read.
func TestAMovedBlockATypedBlockCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, field, anchor string
		wants               []string
	}{
		{
			name: "a heading after a requirement's paragraph, by its block", field: "after", anchor: "block:The read succeeds.",
			wants: []string{`operation 0: move after "block:`, `lands inside the requirement block "r1", whose content rule, paragraph+, cannot hold a heading there; anchor the move on the requirement block itself (after: "block:r1") to land the block beside it`},
		},
		{
			name: "a heading before a requirement's paragraph, by a quote of it", field: "before", anchor: "read succeeds",
			wants: []string{`operation 0: move before "read succeeds" lands inside the requirement block "r1", whose content rule, paragraph+, cannot hold a heading there; anchor the move on the requirement block itself (before: "block:r1") to land the block beside it`},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler, _, _ := newTestServer(t, testServerOptions{settle: time.Hour})
			issue := createInteractionIssue(t, handler, "TYPED", "Refused move", typedMoveSpec)
			before, versions := documentMarkdown(t, handler, issue.PrimaryArtifactID), len(documentVersions(t, handler, issue.PrimaryArtifactID))
			status, code, refusal := moveBeside(t, handler, issue.PrimaryArtifactID, "## Latency", test.field, test.anchor)
			if status != http.StatusBadRequest || code != "INSERT_DOES_NOT_FIT" {
				t.Fatalf("move of a heading %s %q: status=%d code=%q error=%q, want 400 INSERT_DOES_NOT_FIT", test.field, test.anchor, status, code, refusal)
			}
			for _, want := range test.wants {
				if !strings.Contains(refusal, want) {
					t.Fatalf("refusal = %q, want it to say %q", refusal, want)
				}
			}
			if after := documentMarkdown(t, handler, issue.PrimaryArtifactID); after != before {
				t.Fatalf("document after the refused move = %q, want %q unchanged", after, before)
			}
			if after := len(documentVersions(t, handler, issue.PrimaryArtifactID)); after != versions {
				t.Fatalf("versions after the refused move = %d, want %d", after, versions)
			}
		})
	}
}

// A move of a list item, by the paragraph GET …/blocks lists it as, lands among the items of the
// innermost list holding its anchor, beside the item the anchor stands in: after a nested item's
// text, the moved item is the nested list's.
func TestAMovedListItemJoinsItsAnchorsList(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TYPED", "Move a list item", "- alpha\n  - xray\n  - yankee\n- bravo\n\nAfter.\n")
	if status, code, refusal := moveBeside(t, handler, issue.PrimaryArtifactID, "bravo", "after", "block:xray"); status != http.StatusOK {
		t.Fatalf("move of an item after a nested item's text: status=%d code=%q error=%q, want 200", status, code, refusal)
	}
	if markdown, want := documentMarkdown(t, handler, issue.PrimaryArtifactID), "- alpha\n  - xray\n  - bravo\n  - yankee\n\nAfter.\n"; markdown != want {
		t.Fatalf("document after the move = %q, want %q", markdown, want)
	}
}

// A move anchored on a block at the document's own level lands beside it there: after a paragraph,
// and after a typed block named by its own id rather than by a block inside it.
func TestAMoveAnchoredOnATopLevelBlockLandsBesideIt(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TYPED", "Top-level move", typedMoveSpec)
	artifactID := issue.PrimaryArtifactID
	if status, code, refusal := moveBeside(t, handler, artifactID, "Moved.", "after", "block:After."); status != http.StatusOK {
		t.Fatalf("move after a top-level paragraph: status=%d code=%q error=%q, want 200", status, code, refusal)
	}
	if markdown := documentMarkdown(t, handler, artifactID); !strings.HasSuffix(markdown, "\nAfter.\n\nMoved.\n") {
		t.Fatalf("document after the move after a top-level paragraph = %q, want it ending After. and Moved.", markdown)
	}
	status, code, refusal := postEdits(t, handler, artifactID, []map[string]any{{
		"op": "move", "block": paragraphIDOf(t, handler, artifactID, "Moved."), "after": "block:r1",
	}})
	if status != http.StatusOK {
		t.Fatalf("move after the requirement's own block: status=%d code=%q error=%q, want 200", status, code, refusal)
	}
	if markdown, want := documentMarkdown(t, handler, artifactID), ":::requirement{#r1}\nThe read succeeds.\n:::\n\nMoved.\n\n## Latency\n\nAfter.\n"; markdown != want {
		t.Fatalf("document after the move after the requirement's own block = %q, want %q", markdown, want)
	}
}
