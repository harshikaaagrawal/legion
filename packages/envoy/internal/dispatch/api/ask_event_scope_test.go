package api

// ask_event_scope_test.go checks that each ask.* event a write appends names, as
// scope_artifact_id, the document whose question map the event changes - the ask's scope as refs
// reads it for no reader (refs.AskScopeColumn): the document its block is on, else the one its
// anchor names, else the one that owns it, else its issue's spec - and each /api/v2 ask answer
// carries the same id. An ask on no document carries none.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/modeltest"
	"github.com/sjawhar/envoy/internal/dispatch/reviewer"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The five ask shapes, by their letters below.
const (
	scopeShapeBlock      = 'a' // an ask on a block, with no anchor
	scopeShapeAnchored   = 'b' // an ask anchored to a document, on no block
	scopeShapeBoth       = 'c' // an ask on a block whose anchor names another document (raw SQL)
	scopeShapeIssueOnly  = 'd' // an issue's ask that names no document
	scopeShapeProjectDoc = 'e' // a project document's ask, on no block and with no anchor
)

// scopeShapes are the five shapes in the order each row of the table lists them.
var scopeShapes = []byte{scopeShapeBlock, scopeShapeAnchored, scopeShapeBoth, scopeShapeIssueOnly, scopeShapeProjectDoc}

// askScopeFixture is one issue SCOPE with its spec S, the document B whose blocks hold shapes (a)
// and (c), the document A that shapes (b) and (c) are anchored to, the document V an approval
// request of shape (d) is opened on, and the project documents P (shape (e)'s asks) and P2 (shape
// (e)'s approval request). B, A and V are not the spec, so an id that fell through to the spec
// tells itself apart.
type askScopeFixture struct {
	handler          http.Handler
	database         *store.Store
	documents        *docs.Service
	issue            string
	spec             string
	blocks           string
	anchors          string
	approvals        string
	projectDoc       string
	projectApprovals string
	next             int
	// byShape is every ask the test made of each shape, which the "no" cells are read over.
	byShape map[byte][]string
	// specForm is a server whose setting names a root of The Spec, on a database of its own, which
	// the test opens itself so the database outlives the scenario that writes into it.
	specForm specFormTree
}

// anchorsText is document A: each anchored ask quotes "quiet harbor", and each refresh row
// replaces a phrase of its own.
const anchorsText = "# Anchors\n\nThe quiet harbor keeps the boats.\n\nThe first lantern burns. The second lantern burns. The third lantern burns.\n"

func newAskScopeFixture(t *testing.T) *askScopeFixture {
	t.Helper()
	// Rewrite's model answers every ask with an option set none of them holds, so a press of
	// Rewrite runs (ask.rewriting) and fails (ask.rewrite_failed) on each shape alike.
	stand := modeltest.New(t, modeltest.Rule{
		Contains: rewriteMarker, Reply: modeltest.Reply{Text: rewriteJSON(t, rewriteBody, false, option("Ship it", "Release it today."))},
	})
	handler, database, documents := blockAskHandlerWithDocuments(t, func(input *DepsInput) {
		input.RewriteDefine = NewRewriteDefine(RewriteDefineConfig{Model: standInModel(stand.URL), Rules: reviewer.DefaultRules})
	})
	issue := createInteractionIssue(t, handler, "SCOPE", "Each ask event names its map", "# Spec\n\nThe spec.\n")
	awaitSettled(t, database, issue.PrimaryArtifactID)
	owner := "/api/v1/issues/" + issue.Key
	f := &askScopeFixture{
		handler:   handler,
		database:  database,
		documents: documents,
		issue:     issue.Key,
		spec:      issue.PrimaryArtifactID,
		blocks:    uploadDocument(t, handler, owner, "blocks.md", "# Blocks\n\nThe blocks.\n").Artifact.ID,
		anchors:   uploadDocument(t, handler, owner, "anchors.md", anchorsText).Artifact.ID,
		approvals: uploadDocument(t, handler, owner, "approval.md", "# Approval\n\nOne.\n").Artifact.ID,
		byShape:   map[byte][]string{},
	}
	f.projectDoc = uploadProjectDocument(t, handler, "SCOPE", "notes.md", "# Notes\n\nThe notes.\n")
	f.projectApprovals = uploadProjectDocument(t, handler, "SCOPE", "plan.md", "# Plan\n\nOne.\n")
	awaitSettled(t, database, f.blocks, f.anchors, f.approvals, f.projectDoc, f.projectApprovals)
	return f
}

// nextNumber is a number no earlier ask or marker of the fixture took.
func (f *askScopeFixture) nextNumber() int {
	f.next++
	return f.next
}

// scopedAsk is one ask a scenario drove, and the id its events must name. database is the store
// its events are in, nil for the fixture's. after, where not 0, is the newest event before the
// write the scenario drives, for a scenario whose own setup writes the event type it drives (a
// restore's ask.opened beside the opening's): only the events after it are the producer's.
type scopedAsk struct {
	id, scope string
	database  *store.Store
	after     int64
}

// since is ask with after set to the newest event the fixture holds now.
func (f *askScopeFixture) since(t *testing.T, ask scopedAsk) scopedAsk {
	t.Helper()
	ask.after = eventHead(t, f.database)
	return ask
}

// blockAsk is a new question block on doc written as the asking agent, indexed by settlement, and
// the block's markdown, which a restore writes back.
func (f *askScopeFixture) blockAsk(t *testing.T, doc string) (id, blockID, markdown string) {
	t.Helper()
	n := f.nextNumber()
	blockID = fmt.Sprintf("scope-q%d", n)
	question := fmt.Sprintf("Block question %d?", n)
	markdown = ":::ask{#" + blockID + " urgency=\"med\" multiple=\"false\"}\n" + question + "\n\n- Yes: Go on.\n- No: Stop.\n:::\n"
	written := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+doc+"/edits", map[string]any{
		"actor": sessionActor(),
		"ops":   []map[string]string{{"op": "insert", "after": "end", "markdown": markdown}},
	})
	if written.Code != http.StatusOK {
		t.Fatalf("write question block %s: status=%d body=%s", blockID, written.Code, written.Body.String())
	}
	awaitIndexedAskBlock(t, f.handler, doc, blockID, question)
	return blockAskID(t, f.handler, f.issue, blockID), blockID, markdown
}

// shapeBlock is a new ask of shape (a), on a block of B; its scope is B.
func (f *askScopeFixture) shapeBlock(t *testing.T) (scopedAsk, string, string) {
	t.Helper()
	id, blockID, markdown := f.blockAsk(t, f.blocks)
	f.byShape[scopeShapeBlock] = append(f.byShape[scopeShapeBlock], id)
	return scopedAsk{id: id, scope: f.blocks}, blockID, markdown
}

// shapeAnchored is a new ask of shape (b), anchored to quote in A; its scope is A.
func (f *askScopeFixture) shapeAnchored(t *testing.T, quote string) scopedAsk {
	t.Helper()
	created := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/issues/"+f.issue+"/asks", map[string]any{
		"question": fmt.Sprintf("Anchored question %d?", f.nextNumber()),
		"options":  []map[string]string{{"label": "Yes"}, {"label": "No"}},
		"anchor":   map[string]string{"artifact": f.anchors, "quote": quote},
		"actor":    sessionActor(),
	})
	if created.Code != http.StatusCreated {
		t.Fatalf("open an anchored ask: status=%d body=%s", created.Code, created.Body.String())
	}
	id := decodeBody[model.Ask](t, created).ID
	f.byShape[scopeShapeAnchored] = append(f.byShape[scopeShapeAnchored], id)
	return scopedAsk{id: id, scope: f.anchors}
}

// shapeBoth is a new ask of shape (c): an ask on a block of B whose anchor, written by raw SQL as
// docs/marks_test.go writes the pair, names A. No route writes it; its scope is B, the block's.
func (f *askScopeFixture) shapeBoth(t *testing.T) (scopedAsk, string, string) {
	t.Helper()
	id, blockID, markdown := f.blockAsk(t, f.blocks)
	seedExec(t, f.database, "an anchor naming another document on a block ask", `
		update asks set anchor = jsonb_build_object(
			'artifact_id', $2::text, 'block_id', null, 'mark_id', $3::text, 'version', 1,
			'quote', 'quiet harbor', 'orphaned', false)
		where id = $1
	`, id, f.anchors, "scope-mark-"+blockID)
	f.byShape[scopeShapeBoth] = append(f.byShape[scopeShapeBoth], id)
	return scopedAsk{id: id, scope: f.blocks}, blockID, markdown
}

// shapeIssueOnly is a new ask of shape (d), the issue's own; its scope is the issue's spec.
func (f *askScopeFixture) shapeIssueOnly(t *testing.T) scopedAsk {
	t.Helper()
	created := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/issues/"+f.issue+"/asks", map[string]any{
		"question": fmt.Sprintf("Issue question %d?", f.nextNumber()),
		"options":  []map[string]string{{"label": "Yes"}, {"label": "No"}},
		"actor":    sessionActor(),
	})
	if created.Code != http.StatusCreated {
		t.Fatalf("open an issue's ask: status=%d body=%s", created.Code, created.Body.String())
	}
	id := decodeBody[model.Ask](t, created).ID
	f.byShape[scopeShapeIssueOnly] = append(f.byShape[scopeShapeIssueOnly], id)
	return scopedAsk{id: id, scope: f.spec}
}

// shapeProjectDoc is a new ask of shape (e), on the project document P; its scope is P.
func (f *askScopeFixture) shapeProjectDoc(t *testing.T) scopedAsk {
	t.Helper()
	created := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+f.projectDoc+"/asks", map[string]any{
		"question": fmt.Sprintf("Document question %d?", f.nextNumber()),
		"options":  []map[string]string{{"label": "Yes"}, {"label": "No"}},
		"actor":    sessionActor(),
	})
	if created.Code != http.StatusCreated {
		t.Fatalf("open a project document's ask: status=%d body=%s", created.Code, created.Body.String())
	}
	id := decodeBody[model.Ask](t, created).ID
	f.byShape[scopeShapeProjectDoc] = append(f.byShape[scopeShapeProjectDoc], id)
	return scopedAsk{id: id, scope: f.projectDoc}
}

// everyShape is one new ask of each shape.
func (f *askScopeFixture) everyShape(t *testing.T) map[byte]scopedAsk {
	t.Helper()
	block, _, _ := f.shapeBlock(t)
	both, _, _ := f.shapeBoth(t)
	return map[byte]scopedAsk{
		scopeShapeBlock:      block,
		scopeShapeAnchored:   f.shapeAnchored(t, "quiet harbor"),
		scopeShapeBoth:       both,
		scopeShapeIssueOnly:  f.shapeIssueOnly(t),
		scopeShapeProjectDoc: f.shapeProjectDoc(t),
	}
}

// settle runs a settlement of doc and waits for it (settleDocument), under a marker of its own.
func (f *askScopeFixture) settle(t *testing.T, doc string) {
	t.Helper()
	settleDocument(t, f.handler, doc, f.issue, fmt.Sprintf("scope-marker%d", f.nextNumber()))
}

// answer answers the ask with its first option, as alice, on the wording it holds now.
func (f *askScopeFixture) answer(t *testing.T, id string) {
	t.Helper()
	answered := dispatchRequest(t, f.handler, http.MethodPost, "/api/v1/asks/"+id+"/answer", map[string]any{
		"selected": []string{"Yes"}, "expected_edited_at": readBlockAsk(t, f.handler, id).EditedAt,
	}, "alice")
	if answered.Code != http.StatusOK {
		t.Fatalf("answer ask %s: status=%d body=%s", id, answered.Code, answered.Body.String())
	}
}

// restoreBlock writes markdown back into B as alice and waits for B's settlement.
func (f *askScopeFixture) restoreBlock(t *testing.T, markdown string) {
	t.Helper()
	restored := dispatchRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+f.blocks+"/edits", map[string]any{
		"ops": []map[string]string{{"op": "insert", "after": "end", "markdown": markdown}},
	}, "alice")
	if restored.Code != http.StatusOK {
		t.Fatalf("write the block back: status=%d body=%s", restored.Code, restored.Body.String())
	}
	f.settle(t, f.blocks)
}

// removeBlock deletes the block from B as a person's editor does and waits for B's settlement.
func (f *askScopeFixture) removeBlock(t *testing.T, blockID string) {
	t.Helper()
	removeBlockAsABrowserDoes(t, f.documents, f.blocks, blockID)
	f.settle(t, f.blocks)
}

// askScopeScenario is one producer the table names, driven through the route or the settlement
// that runs it. run answers the ask of each shape it drove. Scenarios that share a key share one
// run: one approval request is opened, renewed, moved, handed back and answered by carry.
type askScopeScenario struct {
	producer string
	key      string
	run      func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk
}

// approvalChain opens an approval request on doc as the asking agent, and then, in order: a second
// session asks for it again unchanged (ask.follower_added), a revision moves it (ask.edited), the
// asking agent asks again (ask.handed_back), and a revision back to the text alice approved carries
// her approval, which answers the request (ask.answered).
func approvalChain(t *testing.T, f *askScopeFixture, doc string) string {
	t.Helper()
	reviewDocument(t, f.handler, doc, "alice", "approved", "")
	reviseDocument(t, f.handler, doc, "One.", "One, revised.", 2)
	request := requestApproval(t, f.handler, doc).ID
	another := map[string]any{"kind": "session", "id": "session-fedcba9876543210"}
	if renewed := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+doc+"/approval-requests",
		map[string]any{"actor": another}); renewed.Code != http.StatusOK {
		t.Fatalf("a second session asks for the approval again: status=%d body=%s", renewed.Code, renewed.Body.String())
	}
	reviseDocument(t, f.handler, doc, "One, revised.", "One, twice.", 3)
	if handedBack := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+doc+"/approval-requests",
		map[string]any{"actor": sessionActor()}); handedBack.Code != http.StatusCreated {
		t.Fatalf("hand the moved request back: status=%d body=%s", handedBack.Code, handedBack.Body.String())
	}
	reviseDocument(t, f.handler, doc, "One, twice.", "One.", 4)
	if carried := readBlockAsk(t, f.handler, request); carried.State != "answered" {
		t.Fatalf("the request after the revision back to the approved text = %q, want answered by the carried approval", carried.State)
	}
	return request
}

// askScopeScenarios are every producer the table names, in the order they run. The issue's close
// and reopen run after every other scenario of the fixture's issue.
var askScopeScenarios = map[string]askScopeScenario{
	"settlement opens a new block ask": {producer: "docs/ask_blocks.go reconcileAskBlocks", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		block, _, _ := f.shapeBlock(t)
		return map[byte]scopedAsk{scopeShapeBlock: block}
	}},
	"an issue's ask route": {producer: "api/asks.go openAsk", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		return map[byte]scopedAsk{scopeShapeAnchored: f.shapeAnchored(t, "quiet harbor"), scopeShapeIssueOnly: f.shapeIssueOnly(t)}
	}},
	"a project document's ask route": {producer: "api/asks.go openAsk, by /artifacts/{id}/asks", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		return map[byte]scopedAsk{scopeShapeProjectDoc: f.shapeProjectDoc(t)}
	}},
	"the edit route": {producer: "api/asks.go rewordAsk", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			edited := sessionRequest(t, f.handler, http.MethodPatch, "/api/v1/asks/"+asks[shape].id, map[string]any{
				"question": fmt.Sprintf("Reworded question %d?", f.nextNumber()), "actor": sessionActor(),
			})
			if edited.Code != http.StatusOK {
				t.Fatalf("edit the ask of shape (%c): status=%d body=%s", shape, edited.Code, edited.Body.String())
			}
		}
		return asks
	}},
	"settlement rewords a block ask": {producer: "docs/ask_blocks.go reconcileAskBlocks", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		block, _, _ := f.shapeBlock(t)
		both, _, _ := f.shapeBoth(t)
		for _, ask := range []scopedAsk{block, both} {
			question := readBlockAsk(t, f.handler, ask.id).Question
			edited := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+f.blocks+"/edits", map[string]any{
				"actor": sessionActor(),
				"ops":   []map[string]string{{"op": "replace", "find": question, "with": strings.TrimSuffix(question, "?") + ", reworded?"}},
			})
			if edited.Code != http.StatusOK {
				t.Fatalf("reword the block of ask %s: status=%d body=%s", ask.id, edited.Code, edited.Body.String())
			}
		}
		f.settle(t, f.blocks)
		for _, ask := range []scopedAsk{block, both} {
			if got := readBlockAsk(t, f.handler, ask.id).Question; !strings.HasSuffix(got, ", reworded?") {
				t.Fatalf("the block ask %s after its block's rewording reads %q, want the settlement to take the block's wording", ask.id, got)
			}
		}
		return map[byte]scopedAsk{scopeShapeBlock: block, scopeShapeBoth: both}
	}},
	"the answer route": {producer: "api/ask_transitions.go closeAskTx", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			f.answer(t, asks[shape].id)
		}
		return asks
	}},
	"the resolve route": {producer: "api/ask_transitions.go recordResolution to closeAskTx", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			resolved := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/asks/"+asks[shape].id+"/resolve", map[string]any{
				"kind": "resolved", "reason": "Settled in the thread.", "actor": sessionActor(),
			})
			if resolved.Code != http.StatusOK {
				t.Fatalf("resolve the ask of shape (%c): status=%d body=%s", shape, resolved.Code, resolved.Body.String())
			}
		}
		return asks
	}},
	"settlement retracts a block ask whose block left": {producer: "docs/ask_blocks.go settlementReconciliation.nameVersion", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		block, blockID, _ := f.shapeBlock(t)
		both, bothID, _ := f.shapeBoth(t)
		f.removeBlock(t, blockID)
		f.removeBlock(t, bothID)
		for _, ask := range []scopedAsk{block, both} {
			if got := readBlockAsk(t, f.handler, ask.id); got.State != "resolved" || got.Resolution == nil || got.Resolution.Kind != "retracted" {
				t.Fatalf("ask %s whose block left = %s %#v, want retracted by settlement", ask.id, got.State, got.Resolution)
			}
		}
		return map[byte]scopedAsk{scopeShapeBlock: block, scopeShapeBoth: both}
	}},
	"settlement restores a retracted block ask": {producer: "docs/ask_blocks.go reconcileAskBlocks", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		both, blockID, markdown := f.shapeBoth(t)
		f.removeBlock(t, blockID)
		both = f.since(t, both)
		f.restoreBlock(t, markdown)
		if got := readBlockAsk(t, f.handler, both.id); got.State != "open" {
			t.Fatalf("ask %s whose block came back = %s, want restored open", both.id, got.State)
		}
		return map[byte]scopedAsk{scopeShapeBoth: both}
	}},
	"settlement restores a retracted answered block ask": {producer: "docs/ask_blocks.go reconcileAskBlocks", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		// Settlement retracts only an open ask, so an answered ask's retraction is one a release
		// before that rule wrote, seeded by raw SQL as TestListMyAnswersCollapsesRestoredAnswerEvents
		// seeds it: the block leaves through a person's edit, and the row holds the retraction while
		// its answer survives in its ask.answered. The block's return restores the answer.
		block, blockID, blockMarkdown := f.shapeBlock(t)
		both, bothID, bothMarkdown := f.shapeBoth(t)
		for _, answered := range []struct{ id, blockID string }{{block.id, blockID}, {both.id, bothID}} {
			f.answer(t, answered.id)
			if deleted := dispatchRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+f.blocks+"/edits", map[string]any{
				"ops": []map[string]string{{"op": "delete", "block": answered.blockID}},
			}, "bob"); deleted.Code != http.StatusOK {
				t.Fatalf("delete the answered block %s: status=%d body=%s", answered.blockID, deleted.Code, deleted.Body.String())
			}
			f.settle(t, f.blocks)
			seedExec(t, f.database, "an earlier release's retraction of an answered ask", `
				update asks
				set state = 'resolved', answer = null,
				    resolution = jsonb_build_object(
				      'kind', 'retracted', 'reason', 'removed from the document in version 3',
				      'actor', jsonb_build_object('kind', 'system', 'id', 'document-settlement'), 'at', now())
				where id = $1
			`, answered.id)
		}
		block, both = f.since(t, block), f.since(t, both)
		f.restoreBlock(t, blockMarkdown)
		f.restoreBlock(t, bothMarkdown)
		for _, ask := range []scopedAsk{block, both} {
			if got := readBlockAsk(t, f.handler, ask.id); got.State != "answered" {
				t.Fatalf("answered ask %s whose block came back = %s, want restored answered", ask.id, got.State)
			}
		}
		return map[byte]scopedAsk{scopeShapeBlock: block, scopeShapeBoth: both}
	}},
	"the hand-on route": {producer: "api/ask_asked_of.go handAskOn", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			handAskOn(t, f.handler, asks[shape].id, "bob", "alice")
		}
		return asks
	}},
	"the follower routes": {producer: "api/ask_followers.go writeAskFollower", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			target := "/api/v1/asks/" + asks[shape].id + "/followers/session-scope-follower"
			if followed := dispatchRequest(t, f.handler, http.MethodPut, target, map[string]any{}, "alice"); followed.Code != http.StatusNoContent {
				t.Fatalf("follow the ask of shape (%c): status=%d body=%s", shape, followed.Code, followed.Body.String())
			}
			if left := dispatchRequest(t, f.handler, http.MethodDelete, target, map[string]any{}, "alice"); left.Code != http.StatusNoContent {
				t.Fatalf("unfollow the ask of shape (%c): status=%d body=%s", shape, left.Code, left.Body.String())
			}
		}
		return asks
	}},
	"the rewrite route": {producer: "api/ask_rewrite.go startAskRewrite, writeAskRewriteFailure", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		asks := f.everyShape(t)
		for _, shape := range scopeShapes {
			pressed := dispatchRequest(t, f.handler, http.MethodPost, "/api/v1/asks/"+asks[shape].id+"/rewrites", nil, "alice")
			if pressed.Code != http.StatusAccepted {
				t.Fatalf("rewrite the ask of shape (%c): status=%d body=%s", shape, pressed.Code, pressed.Body.String())
			}
		}
		for _, shape := range scopeShapes {
			waitAskRewrite(t, f.database, asks[shape].id, model.RewriteFailed)
		}
		return asks
	}},
	"a version of the anchor's document moves its quote": {producer: "docs/anchor_refresh.go anchorRefreshEvent", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		anchored := f.shapeAnchored(t, "first lantern burns")
		both, _, _ := f.shapeBoth(t)
		edited := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/artifacts/"+f.anchors+"/edits", map[string]any{
			"actor": sessionActor(),
			"ops":   []map[string]string{{"op": "replace", "find": "The first lantern burns.", "with": "The first lantern is out."}},
		})
		if edited.Code != http.StatusOK {
			t.Fatalf("revise the anchors' document: status=%d body=%s", edited.Code, edited.Body.String())
		}
		return map[byte]scopedAsk{scopeShapeAnchored: anchored, scopeShapeBoth: both}
	}},
	"an approval request on an issue's document": {producer: "api/reviews.go openApprovalAsk", key: "the issue's approval request", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		request := approvalChain(t, f, f.approvals)
		f.byShape[scopeShapeIssueOnly] = append(f.byShape[scopeShapeIssueOnly], request)
		return map[byte]scopedAsk{scopeShapeIssueOnly: {id: request, scope: f.spec}}
	}},
	"a renewal that adds a follower to an issue's approval request":         {producer: "api/reviews.go renewApprovalAsk", key: "the issue's approval request"},
	"a version that moves an issue's approval request":                      {producer: "docs/approval_ask.go rewriteApprovalAsk", key: "the issue's approval request"},
	"a hand-back of an issue's approval request":                            {producer: "api/reviews.go handBackApprovalAsk", key: "the issue's approval request"},
	"a carried approval that answers an issue's approval request":           {producer: "docs/approval_carry.go answerApprovalAsk", key: "the issue's approval request"},
	"an approval request on a project document":                             {producer: "api/reviews.go openApprovalAsk", key: "the project document's approval request", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk { return projectApproval(t, f) }},
	"a version that moves a project document's approval request":            {producer: "docs/approval_ask.go rewriteApprovalAsk", key: "the project document's approval request"},
	"a hand-back of a project document's approval request":                  {producer: "api/reviews.go handBackApprovalAsk", key: "the project document's approval request"},
	"a carried approval that answers a project document's approval request": {producer: "docs/approval_carry.go answerApprovalAsk", key: "the project document's approval request"},
	"the issue's close": {producer: "api/issue_ask_lifecycle.go recordWithdrawnAsksTx", key: "the issue's close and reopen", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		block, _, _ := f.shapeBlock(t)
		both, _, _ := f.shapeBoth(t)
		asks := map[byte]scopedAsk{
			scopeShapeBlock: block, scopeShapeAnchored: f.shapeAnchored(t, "quiet harbor"), scopeShapeBoth: both,
			scopeShapeIssueOnly: f.shapeIssueOnly(t),
		}
		for shape, ask := range asks {
			asks[shape] = f.since(t, ask)
		}
		closeIssue(t, f.handler, f.issue)
		if reopened := dispatchRequest(t, f.handler, http.MethodPatch, "/api/v1/issues/"+f.issue, map[string]string{"status": "todo"}, "alice"); reopened.Code != http.StatusOK {
			t.Fatalf("reopen %s: status=%d body=%s", f.issue, reopened.Code, reopened.Body.String())
		}
		for shape, ask := range asks {
			if got := readBlockAsk(t, f.handler, ask.id); got.State != "open" {
				t.Fatalf("the ask of shape (%c) after the reopen = %s, want restored open", shape, got.State)
			}
		}
		return asks
	}},
	"the issue's reopen": {producer: "api/issue_ask_lifecycle.go recordRestoredAsksTx", key: "the issue's close and reopen"},
	"a reopen that leaves an approval request resolved": {producer: "api/issue_ask_lifecycle.go recordRestoredAsksTx", run: func(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
		tree := f.specForm
		fault := formFaults[0]
		reopened := createFormIssue(t, tree.handler, tree.outside, "Reopened under the root", fault.document(fault.broken))
		request := requireFormRequestOpened(t, requestFormApproval(t, tree.handler, reopened.PrimaryArtifactID, nil)).Ask.ID
		reparentFormIssue(t, tree.handler, reopened.Key, tree.root)
		seq := reopenFormIssue(t, tree, reopened.Key)
		requireLeftResolved(t, tree.handler, tree.database, reopened.Key, seq, request, strings.Join(fault.lines(1), "\n"), model.Actor{Kind: "user", ID: "alice"})
		return map[byte]scopedAsk{scopeShapeIssueOnly: {id: request, scope: reopened.PrimaryArtifactID, database: tree.database}}
	}},
}

// projectApproval is approvalChain on the project document P2, an ask of shape (e) whose scope is
// P2, the document that owns it.
func projectApproval(t *testing.T, f *askScopeFixture) map[byte]scopedAsk {
	t.Helper()
	request := approvalChain(t, f, f.projectApprovals)
	f.byShape[scopeShapeProjectDoc] = append(f.byShape[scopeShapeProjectDoc], request)
	return map[byte]scopedAsk{scopeShapeProjectDoc: {id: request, scope: f.projectApprovals}}
}

// scenarioOrder is the order the scenarios run in: every one of the fixture's issue before the
// issue's close and reopen, and the spec-form server's on its own server last.
var scenarioOrder = []string{
	"settlement opens a new block ask",
	"an issue's ask route",
	"a project document's ask route",
	"the edit route",
	"settlement rewords a block ask",
	"the answer route",
	"the resolve route",
	"settlement retracts a block ask whose block left",
	"settlement restores a retracted block ask",
	"settlement restores a retracted answered block ask",
	"the hand-on route",
	"the follower routes",
	"the rewrite route",
	"a version of the anchor's document moves its quote",
	"an approval request on an issue's document",
	"an approval request on a project document",
	"the issue's close",
	"a reopen that leaves an approval request resolved",
}

// askScopeCell is one cell of the table: the scenarios that drive it, or the line that keeps every
// producer from writing it.
type askScopeCell struct {
	yes []string
	no  string
}

func driven(scenarios ...string) askScopeCell { return askScopeCell{yes: scenarios} }
func excluded(line string) askScopeCell       { return askScopeCell{no: line} }

// askScopeTable is the table of every ask.* type against each ask shape (a) to (e).
var askScopeTable = map[string][5]askScopeCell{
	"ask.opened": {
		driven("settlement opens a new block ask"),
		driven("an issue's ask route"),
		driven("settlement restores a retracted block ask", "the issue's reopen"),
		driven("an issue's ask route", "an approval request on an issue's document"),
		driven("a project document's ask route", "an approval request on a project document"),
	},
	"ask.edited": {
		driven("the edit route", "settlement rewords a block ask"),
		driven("the edit route"),
		driven("the edit route", "settlement rewords a block ask"),
		driven("the edit route", "a version that moves an issue's approval request"),
		driven("the edit route", "a version that moves a project document's approval request"),
	},
	"ask.answered": {
		driven("the answer route", "settlement restores a retracted answered block ask"),
		driven("the answer route"),
		driven("the answer route", "settlement restores a retracted answered block ask"),
		driven("the answer route", "a carried approval that answers an issue's approval request"),
		driven("the answer route", "a carried approval that answers a project document's approval request"),
	},
	"ask.resolved": {
		driven("the resolve route", "settlement retracts a block ask whose block left", "the issue's close"),
		driven("the resolve route", "the issue's close"),
		driven("the resolve route", "settlement retracts a block ask whose block left"),
		driven("the resolve route", "the issue's close", "a reopen that leaves an approval request resolved"),
		driven("the resolve route"),
	},
	"ask.handed_back": {
		excluded("api/reviews.go openApprovalAsk: only an approval request is handed back, and it is inserted with no anchor and no block"),
		excluded("api/reviews.go openApprovalAsk: only an approval request is handed back, and it is inserted with no anchor and no block"),
		excluded("api/reviews.go openApprovalAsk: only an approval request is handed back, and it is inserted with no anchor and no block"),
		driven("a hand-back of an issue's approval request"),
		driven("a hand-back of a project document's approval request"),
	},
	"ask.asked_of": {
		driven("the hand-on route"), driven("the hand-on route"), driven("the hand-on route"), driven("the hand-on route"), driven("the hand-on route"),
	},
	"ask.anchor_refreshed": {
		excluded("docs/marks.go anchorTarget.anchoredOn: the refresh reads the asks whose anchor names the document, and a block ask with no anchor names none"),
		driven("a version of the anchor's document moves its quote"),
		driven("a version of the anchor's document moves its quote"),
		excluded("docs/marks.go anchorTarget.anchoredOn: the refresh reads the asks whose anchor names the document, and an issue's ask on no document has no anchor"),
		excluded("docs/marks.go anchorTarget.anchoredOn: the refresh reads the asks whose anchor names the document, and a project document's ask with no anchor has none"),
	},
	"ask.follower_added": {
		driven("the follower routes"), driven("the follower routes"), driven("the follower routes"),
		driven("the follower routes", "a renewal that adds a follower to an issue's approval request"),
		driven("the follower routes"),
	},
	"ask.follower_removed": {
		driven("the follower routes"), driven("the follower routes"), driven("the follower routes"), driven("the follower routes"), driven("the follower routes"),
	},
	"ask.rewriting": {
		driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"),
	},
	"ask.rewrite_failed": {
		driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"), driven("the rewrite route"),
	},
}

// ruledAskTypes are the ask.* types of the two rule maps of textversions/rules.go (versionRules and
// unchangingTypes), which between them hold every type Dispatch writes, read out of that source so
// a type added there is one this test demands a row of.
func ruledAskTypes(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "../textversions/rules.go", nil, 0)
	if err != nil {
		t.Fatalf("parse textversions/rules.go: %v", err)
	}
	maps := map[string]bool{"versionRules": false, "unchangingTypes": false}
	var types []string
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok || len(spec.Names) != 1 || len(spec.Values) != 1 {
			return true
		}
		if _, wanted := maps[spec.Names[0].Name]; !wanted {
			return true
		}
		literal, ok := spec.Values[0].(*ast.CompositeLit)
		if !ok {
			t.Fatalf("textversions/rules.go: %s is not a map literal", spec.Names[0].Name)
		}
		maps[spec.Names[0].Name] = true
		for _, element := range literal.Elts {
			pair, ok := element.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, ok := pair.Key.(*ast.BasicLit)
			if !ok || key.Kind != token.STRING {
				continue
			}
			value, err := strconv.Unquote(key.Value)
			if err != nil {
				t.Fatalf("textversions/rules.go: unquote %s: %v", key.Value, err)
			}
			if strings.HasPrefix(value, "ask.") {
				types = append(types, value)
			}
		}
		return false
	})
	for name, found := range maps {
		if !found {
			t.Fatalf("textversions/rules.go holds no map %s", name)
		}
	}
	sort.Strings(types)
	return types
}

// storedAskEvent is one stored event of an ask, its payload as the row holds it.
type storedAskEvent struct {
	id      int64
	payload map[string]json.RawMessage
}

// storedAskEventsAfter reads every eventType event of ask after the event id after, from the events
// table itself, which every reader of an event reads.
func storedAskEventsAfter(t *testing.T, database *store.Store, eventType, ask string, after int64) []storedAskEvent {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `
		select id, payload from events
		where type = $1 and coalesce(payload->>'id', payload->>'ask_id') = $2 and id > $3
		order by id
	`, eventType, ask, after)
	if err != nil {
		t.Fatalf("read the %s events of ask %s: %v", eventType, ask, err)
	}
	defer rows.Close()
	var stored []storedAskEvent
	for rows.Next() {
		var event storedAskEvent
		var raw []byte
		if err := rows.Scan(&event.id, &raw); err != nil {
			t.Fatalf("scan a %s event of ask %s: %v", eventType, ask, err)
		}
		if err := json.Unmarshal(raw, &event.payload); err != nil {
			t.Fatalf("decode the %s event %d: %v", eventType, event.id, err)
		}
		stored = append(stored, event)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the %s events of ask %s: %v", eventType, ask, err)
	}
	return stored
}

// scopeOf is the scope_artifact_id a stored payload or an answer holds, and whether it holds one.
func scopeOf(t *testing.T, members map[string]json.RawMessage, what string) (string, bool) {
	t.Helper()
	raw, present := members["scope_artifact_id"]
	if !present {
		return "", false
	}
	var scope string
	if err := json.Unmarshal(raw, &scope); err != nil {
		t.Fatalf("%s: scope_artifact_id %s is no string: %v", what, raw, err)
	}
	return scope, true
}

// requireScopeID fails t unless members carries scope_artifact_id want.
func requireScopeID(t *testing.T, members map[string]json.RawMessage, want, what string) {
	t.Helper()
	got, present := scopeOf(t, members, what)
	if !present {
		t.Errorf("%s carries no scope_artifact_id, want %s", what, want)
		return
	}
	if got != want {
		t.Errorf("%s carries scope_artifact_id %s, want %s", what, got, want)
	}
}

// TestEveryAskEventNamesItsQuestionMapDocument checks every ask.* type of the text-version rules
// across the five ask shapes: each row of askScopeTable covers shapes (a) to (e), each "yes" cell
// is driven through the producer the table names and its stored payload read as raw JSON, and each
// "no" cell names the line that keeps every producer from writing it and is held to no event of
// the test's asks of that shape. The ask's /api/v2 reads and writes carry
// the same id, and a keyed repeat answers the bytes it kept.
func TestEveryAskEventNamesItsQuestionMapDocument(t *testing.T) {
	t.Parallel()
	ruled := ruledAskTypes(t)
	t.Run("every ask type of the rules has a row", func(t *testing.T) {
		for _, eventType := range ruled {
			if _, held := askScopeTable[eventType]; !held {
				t.Errorf("%s has no row in the table of ask shapes", eventType)
			}
		}
		for eventType, cells := range askScopeTable {
			if !slices.Contains(ruled, eventType) {
				t.Errorf("the table holds %s, which neither rule map of textversions/rules.go names", eventType)
			}
			for index, cell := range cells {
				if (len(cell.yes) == 0) == (cell.no == "") {
					t.Errorf("%s (%c) is neither driven nor excluded by a named line", eventType, scopeShapes[index])
				}
				for _, name := range cell.yes {
					if _, known := askScopeScenarios[name]; !known {
						t.Errorf("%s (%c) names the scenario %q, which the test does not hold", eventType, scopeShapes[index], name)
					}
				}
			}
		}
		for name, scenario := range askScopeScenarios {
			key := cmp.Or(scenario.key, name)
			if !slices.ContainsFunc(scenarioOrder, func(ordered string) bool { return cmp.Or(askScopeScenarios[ordered].key, ordered) == key }) {
				t.Errorf("the scenario %q runs at no point of scenarioOrder", name)
			}
		}
	})
	if t.Failed() {
		return
	}

	f := newAskScopeFixture(t)
	f.specForm = newSpecFormTree(t, testServerOptions{specRoots: "ACME-1"})
	type ran struct {
		after map[*store.Store]int64
		asks  map[byte]scopedAsk
	}
	results := map[string]ran{}
	for _, name := range scenarioOrder {
		scenario := askScopeScenarios[name]
		after := eventHead(t, f.database)
		var asks map[byte]scopedAsk
		if !t.Run(name, func(t *testing.T) { asks = scenario.run(t, f) }) {
			t.FailNow()
		}
		results[cmp.Or(scenario.key, name)] = ran{after: map[*store.Store]int64{f.database: after}, asks: asks}
	}

	for _, eventType := range ruled {
		cells := askScopeTable[eventType]
		for index, cell := range cells {
			shape := scopeShapes[index]
			t.Run(fmt.Sprintf("%s (%c)", eventType, shape), func(t *testing.T) {
				if cell.no != "" {
					// No producer writes it (the line names why): no event of the type names an ask
					// of the shape this test made.
					for _, ask := range f.byShape[shape] {
						if written := storedAskEventsAfter(t, f.database, eventType, ask, 0); len(written) != 0 {
							t.Errorf("%s was written for ask %s of shape (%c), which %s excludes: a producer writes it now, so the table needs a row driving it",
								eventType, ask, shape, cell.no)
						}
					}
					return
				}
				for _, name := range cell.yes {
					scenario := askScopeScenarios[name]
					result := results[cmp.Or(scenario.key, name)]
					ask, drove := result.asks[shape]
					if !drove {
						t.Fatalf("the scenario %q (%s) drove no ask of shape (%c)", name, scenario.producer, shape)
					}
					database := cmp.Or(ask.database, f.database)
					written := storedAskEventsAfter(t, database, eventType, ask.id, cmp.Or(ask.after, result.after[database]))
					if len(written) == 0 {
						t.Errorf("%s (%s) wrote no %s for ask %s of shape (%c)", name, scenario.producer, eventType, ask.id, shape)
					}
					for _, event := range written {
						requireScopeID(t, event.payload, ask.scope,
							fmt.Sprintf("%s event %d of ask %s, shape (%c), written by %s (%s)", eventType, event.id, ask.id, shape, name, scenario.producer))
					}
				}
			})
		}
	}

	t.Run("an event keeps the id of its write after the ask moves", func(t *testing.T) {
		moved, _, _ := f.shapeBlock(t)
		opened := storedAskEventsAfter(t, f.database, "ask.opened", moved.id, 0)
		if len(opened) == 0 {
			t.Fatalf("ask %s has no ask.opened", moved.id)
		}
		seedExec(t, f.database, "move the ask's block onto the spec", `update asks set block_artifact_id = $2 where id = $1`, moved.id, f.spec)
		for _, event := range storedAskEventsAfter(t, f.database, "ask.opened", moved.id, 0) {
			requireScopeID(t, event.payload, f.blocks, fmt.Sprintf("ask.opened %d of ask %s after the ask moved to the spec", event.id, moved.id))
		}
		requireScopeID(t, v2AskRead(t, f.handler, moved.id), f.spec, "GET /api/v2/asks/{id} of the moved ask")
	})

	t.Run("an event keeps the id of its write after its document is removed", func(t *testing.T) {
		removed := uploadDocument(t, f.handler, "/api/v1/issues/"+f.issue, "removed.md", "# Removed\n\nA quoted passage.\n").Artifact.ID
		awaitSettled(t, f.database, removed)
		created := sessionRequest(t, f.handler, http.MethodPost, "/api/v1/issues/"+f.issue+"/asks", map[string]any{
			"question": "What does this mean?", "anchor": map[string]string{"artifact": removed, "quote": "quoted passage"}, "actor": sessionActor(),
		})
		if created.Code != http.StatusCreated {
			t.Fatalf("open an ask anchored to the document: status=%d body=%s", created.Code, created.Body.String())
		}
		ask := decodeBody[model.Ask](t, created).ID
		// The anchor's mark is a write of the document, which owes it a settlement a moment after
		// the answer. A raw delete of the document while that settlement's transaction runs
		// deadlocks with it: the cascade from artifacts takes the pending-settlement row, then
		// waits on the document's document_block_versions row, which the settlement holds while it
		// waits to delete that pending row. So the seed removes the document once it owes no
		// settlement.
		awaitSettled(t, f.database, removed)
		for _, table := range []string{"doc_snapshots", "doc_updates", "doc_checkpoints", "artifact_versions", "events"} {
			seedExec(t, f.database, "delete the document's "+table, "delete from "+table+" where artifact_id = $1", removed)
		}
		seedExec(t, f.database, "delete the document", `delete from artifacts where id = $1`, removed)
		opened := storedAskEventsAfter(t, f.database, "ask.opened", ask, 0)
		if len(opened) == 0 {
			t.Fatalf("ask %s has no ask.opened after its document's removal", ask)
		}
		for _, event := range opened {
			requireScopeID(t, event.payload, removed, fmt.Sprintf("ask.opened %d of ask %s after its anchor's document was removed", event.id, ask))
		}
	})

	t.Run("the /api/v2 reads carry the id", func(t *testing.T) {
		asks := f.everyShape(t)
		onSpec, _, _ := f.blockAsk(t, f.spec)
		for _, shape := range scopeShapes {
			requireScopeID(t, v2AskRead(t, f.handler, asks[shape].id), asks[shape].scope, fmt.Sprintf("GET /api/v2/asks/{id} of shape (%c)", shape))
		}
		requireScopeID(t, v2AskRead(t, f.handler, onSpec), f.spec, "GET /api/v2/asks/{id} of a block ask on the spec")
		lists := []struct {
			what, path, member string
			shapes             []byte
		}{
			{"GET /api/v2/asks?source=", "/api/v2/asks?limit=200&source=" + url.QueryEscape("artifact:"+f.blocks), "items", []byte{scopeShapeBlock, scopeShapeBoth}},
			{"GET /api/v2/issues/{key}/asks", "/api/v2/issues/" + f.issue + "/asks?state=all&limit=200", "items", []byte{scopeShapeBlock, scopeShapeAnchored, scopeShapeBoth, scopeShapeIssueOnly}},
			{"GET /api/v2/artifacts/{id}/asks", "/api/v2/artifacts/" + f.projectDoc + "/asks?state=all&limit=200", "items", []byte{scopeShapeProjectDoc}},
			{"GET /api/v2/issues/{key}?include=open_asks", "/api/v2/issues/" + f.issue + "?include=open_asks", "open_asks", []byte{scopeShapeBlock, scopeShapeAnchored, scopeShapeBoth, scopeShapeIssueOnly}},
		}
		for _, list := range lists {
			rows := v2AskRows(t, f.handler, list.path, list.member)
			for _, shape := range list.shapes {
				row, listed := rows[asks[shape].id]
				if !listed {
					t.Errorf("%s lists no ask %s of shape (%c)", list.what, asks[shape].id, shape)
					continue
				}
				requireScopeID(t, row, asks[shape].scope, fmt.Sprintf("%s's row of shape (%c)", list.what, shape))
			}
		}
		questions := v2AskRows(t, f.handler, "/api/v2/issues/"+f.issue+"/decisions?include=open_questions", "open_questions")
		row, listed := questions[onSpec]
		if !listed {
			t.Fatalf("GET /api/v2/issues/{key}/decisions?include=open_questions lists no block ask %s of the spec", onSpec)
		}
		requireScopeID(t, row, f.spec, "GET /api/v2/issues/{key}/decisions?include=open_questions's row")
	})

	t.Run("the /api/v2 writes answer the id", func(t *testing.T) {
		opened := v2Write(t, f.handler, http.MethodPost, "/api/v2/issues/"+f.issue+"/asks", map[string]any{
			"question": "Opened through /api/v2?", "options": []map[string]string{{"label": "Yes"}, {"label": "No"}},
			"anchor": map[string]string{"artifact": f.anchors, "quote": "quiet harbor"},
		}, http.StatusCreated)
		requireScopeID(t, opened, f.anchors, "POST /api/v2/issues/{key}/asks's answer")
		id := v2ID(t, opened)
		edited := v2Write(t, f.handler, http.MethodPatch, "/api/v2/asks/"+id, map[string]any{"question": "Reworded through /api/v2?"}, http.StatusOK)
		requireScopeID(t, edited, f.anchors, "PATCH /api/v2/asks/{id}'s answer")
		answered := v2Write(t, f.handler, http.MethodPut, "/api/v2/asks/"+id+"/state", map[string]any{
			"state": "answered", "selected": []string{"Yes"}, "expected_edited_at": json.RawMessage(edited["edited_at"]),
		}, http.StatusOK)
		requireScopeID(t, answered, f.anchors, "PUT /api/v2/asks/{id}/state answered's answer")
		document := v2Write(t, f.handler, http.MethodPost, "/api/v2/artifacts/"+f.projectDoc+"/asks", map[string]any{
			"question": "A document's question through /api/v2?",
		}, http.StatusCreated)
		requireScopeID(t, document, f.projectDoc, "POST /api/v2/artifacts/{id}/asks's answer")
		resolved := v2Write(t, f.handler, http.MethodPut, "/api/v2/asks/"+v2ID(t, document)+"/state", map[string]any{
			"state": "resolved", "reason": "Settled elsewhere.",
		}, http.StatusOK)
		requireScopeID(t, resolved, f.projectDoc, "PUT /api/v2/asks/{id}/state resolved's answer")
	})

	t.Run("a keyed repeat answers the bytes its key kept", func(t *testing.T) {
		const key = "scope-keyed-open"
		target := "/api/v2/issues/" + f.issue + "/asks"
		body := map[string]any{"question": "Opened under a key?"}
		first := keyedRequest(t, f.handler, http.MethodPost, target, body, "alice", key)
		if first.Code != http.StatusCreated {
			t.Fatalf("the keyed open: status=%d body=%s", first.Code, first.Body.String())
		}
		members := decodeBody[map[string]json.RawMessage](t, first)
		requireScopeID(t, members, f.spec, "the keyed open's answer")
		// The answer a write made before the field existed kept: the same bytes with no
		// scope_artifact_id, written into the key's row.
		var kept []byte
		if err := f.database.Pool.QueryRow(context.Background(), `select response from request_keys where idempotency_key = $1`, key).Scan(&kept); err != nil {
			t.Fatalf("read the kept answer: %v", err)
		}
		field := []byte(`"scope_artifact_id":` + string(members["scope_artifact_id"]))
		if !bytes.Contains(kept, field) {
			t.Fatalf("the kept answer holds no %s:\n%s", field, kept)
		}
		kept = bytes.Replace(bytes.Replace(kept, append([]byte{','}, field...), nil, 1), field, nil, 1)
		seedExec(t, f.database, "keep the answer without the field", `update request_keys set response = $2 where idempotency_key = $1`, key, kept)
		events := eventHead(t, f.database)
		repeated := keyedRequest(t, f.handler, http.MethodPost, target, body, "alice", key)
		if repeated.Code != http.StatusCreated {
			t.Fatalf("the keyed repeat: status=%d body=%s", repeated.Code, repeated.Body.String())
		}
		if !bytes.Equal(repeated.Body.Bytes(), kept) {
			t.Fatalf("the keyed repeat answered\n%s\nwant the kept bytes\n%s", repeated.Body.Bytes(), kept)
		}
		if _, present := scopeOf(t, decodeBody[map[string]json.RawMessage](t, repeated), "the keyed repeat"); present {
			t.Fatalf("the keyed repeat carries scope_artifact_id, which its kept answer does not")
		}
		if after := eventHead(t, f.database); after != events {
			t.Fatalf("the keyed repeat appended events %d to %d", events+1, after)
		}
	})
}

// v2AskRead is GET /api/v2/asks/{id} as alice, its members as raw JSON.
func v2AskRead(t *testing.T, handler http.Handler, id string) map[string]json.RawMessage {
	t.Helper()
	read := dispatchRequest(t, handler, http.MethodGet, "/api/v2/asks/"+id, nil, "alice")
	if read.Code != http.StatusOK {
		t.Fatalf("GET /api/v2/asks/%s: status=%d body=%s", id, read.Code, read.Body.String())
	}
	return decodeBody[map[string]json.RawMessage](t, read)
}

// v2AskRows is the ask rows the member of path's answer lists, by id, each as raw JSON.
func v2AskRows(t *testing.T, handler http.Handler, path, member string) map[string]map[string]json.RawMessage {
	t.Helper()
	read := dispatchRequest(t, handler, http.MethodGet, path, nil, "alice")
	if read.Code != http.StatusOK {
		t.Fatalf("GET %s: status=%d body=%s", path, read.Code, read.Body.String())
	}
	var listed []map[string]json.RawMessage
	if err := json.Unmarshal(decodeBody[map[string]json.RawMessage](t, read)[member], &listed); err != nil {
		t.Fatalf("GET %s: decode %s: %v", path, member, err)
	}
	rows := make(map[string]map[string]json.RawMessage, len(listed))
	for _, row := range listed {
		rows[v2ID(t, row)] = row
	}
	return rows
}

// v2Write sends a /api/v2 write as alice and answers its body as raw JSON, failing t unless it
// answers want.
func v2Write(t *testing.T, handler http.Handler, method, path string, body any, want int) map[string]json.RawMessage {
	t.Helper()
	written := dispatchRequest(t, handler, method, path, body, "alice")
	if written.Code != want {
		t.Fatalf("%s %s: status=%d body=%s, want %d", method, path, written.Code, written.Body.String(), want)
	}
	return decodeBody[map[string]json.RawMessage](t, written)
}

// v2ID is the id an ask row carries.
func v2ID(t *testing.T, row map[string]json.RawMessage) string {
	t.Helper()
	var id string
	if err := json.Unmarshal(row["id"], &id); err != nil {
		t.Fatalf("the ask row's id %s: %v", row["id"], err)
	}
	return id
}

// TestAnAskOnNoDocumentCarriesNoScope is the other side of R3: an ask that names no document of an
// issue whose primary spec raw SQL took away is on no document, so its events and its /api/v2 rows
// carry no scope_artifact_id and its question map answers 404; and no route makes such an ask,
// since an issue the issue route makes holds its spec from its own transaction and the removal
// route refuses that spec.
func TestAnAskOnNoDocumentCarriesNoScope(t *testing.T) {
	t.Parallel()
	t.Run("an issue whose spec raw SQL took away", func(t *testing.T) {
		handler, database := newTestHandlerWithStore(t)
		issue := createInteractionIssue(t, handler, "NOSCOPE", "An issue with no spec", "A spec")
		seedExec(t, database, "take the issue's spec away", `update artifacts set is_primary = false where id = $1`, issue.PrimaryArtifactID)
		answered := createSessionAsk(t, handler, issue.Key, "Answer me?")
		resolved := createSessionAsk(t, handler, issue.Key, "Resolve me?")
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+answered+"/answer", map[string]any{"text": "Yes."}, "alice"); response.Code != http.StatusOK {
			t.Fatalf("answer: status=%d body=%s", response.Code, response.Body.String())
		}
		if response := sessionRequest(t, handler, http.MethodPost, "/api/v1/asks/"+resolved+"/resolve", map[string]any{
			"kind": "resolved", "reason": "Settled.", "actor": sessionActor(),
		}); response.Code != http.StatusOK {
			t.Fatalf("resolve: status=%d body=%s", response.Code, response.Body.String())
		}
		for _, written := range []struct{ ask, eventType string }{
			{answered, "ask.opened"}, {answered, "ask.answered"}, {resolved, "ask.opened"}, {resolved, "ask.resolved"},
		} {
			events := storedAskEventsAfter(t, database, written.eventType, written.ask, 0)
			if len(events) == 0 {
				t.Fatalf("ask %s has no %s", written.ask, written.eventType)
			}
			for _, event := range events {
				if scope, present := scopeOf(t, event.payload, written.eventType); present {
					t.Errorf("%s %d of ask %s on no document carries scope_artifact_id %s, want none", written.eventType, event.id, written.ask, scope)
				}
			}
		}
		rows := v2AskRows(t, handler, "/api/v2/issues/"+issue.Key+"/asks?state=all", "items")
		for _, ask := range []string{answered, resolved} {
			if scope, present := scopeOf(t, v2AskRead(t, handler, ask), "GET /api/v2/asks/{id}"); present {
				t.Errorf("GET /api/v2/asks/%s of an ask on no document carries scope_artifact_id %s", ask, scope)
			}
			row, listed := rows[ask]
			if !listed {
				t.Fatalf("GET /api/v2/issues/{key}/asks lists no ask %s", ask)
			}
			if scope, present := scopeOf(t, row, "GET /api/v2/issues/{key}/asks"); present {
				t.Errorf("GET /api/v2/issues/{key}/asks's row of ask %s on no document carries scope_artifact_id %s", ask, scope)
			}
			questions := dispatchRequest(t, handler, http.MethodGet, "/api/v1/references/questions?kind=ask&id="+ask, nil, "alice")
			if questions.Code != http.StatusNotFound {
				t.Errorf("the question map of ask %s on no document: status=%d body=%s, want 404", ask, questions.Code, questions.Body.String())
			}
		}
	})
	t.Run("no route leaves an issue with no spec", func(t *testing.T) {
		handler, database := newTestHandlerWithStore(t)
		issue := createInteractionIssue(t, handler, "SPECKEPT", "An issue holds its spec", "A spec")
		var primaries int
		var primary string
		if err := database.Pool.QueryRow(context.Background(), `
			select count(*), coalesce(min(id::text), '') from artifacts where issue_key = $1 and is_primary
		`, issue.Key).Scan(&primaries, &primary); err != nil {
			t.Fatalf("read the issue's spec: %v", err)
		}
		if primaries != 1 || primary != issue.PrimaryArtifactID {
			t.Fatalf("the new issue holds %d primary documents (%s), want its spec %s alone", primaries, primary, issue.PrimaryArtifactID)
		}
		removal := dispatchRequest(t, handler, http.MethodDelete, "/api/v1/artifacts/"+issue.PrimaryArtifactID, nil, "alice")
		if removal.Code < 400 || !strings.Contains(removal.Body.String(), "it is the issue's spec") {
			t.Fatalf("remove the issue's spec: status=%d body=%s, want a refusal naming the spec", removal.Code, removal.Body.String())
		}
		if err := database.Pool.QueryRow(context.Background(), `
			select count(*) from artifacts where issue_key = $1 and is_primary
		`, issue.Key).Scan(&primaries); err != nil || primaries != 1 {
			t.Fatalf("after the refused removal the issue holds %d primary documents (%v), want 1", primaries, err)
		}
	})
}
