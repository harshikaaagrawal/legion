//go:build !race

// The decisions step reaches the upload's rebuild only past maxUpdateItems, the fixed decode cap
// of 1 << 20 items. This history cannot shrink under the race detector. The full-size proof and
// its controls run in envoy-go-race-impossible's existing plain step; upload_rebuild_test.go keeps
// the shared rebuild's concurrent paths under the detector.

package docs

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/reearth/ygo/crdt"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// A loadable spec whose earlier versions leave too many deleted items for the conversion's next
// write is rebuilt through the upload's own path. An ordinary live writer, even one naming the
// step's actor, still refuses that result. A process that does not answer whether it holds a room
// rolls the issue's whole pass back, without retirement or lost debt. Once it leaves, the pass
// converts every section, retires the decisions document and owes nothing. Every saved version,
// existing block id, comment anchor and margin record survives the spec's rebuilt history.
func TestTheDecisionsStepRebuildsASpecWhoseNextWritePassesTheDecodeCap(t *testing.T) {
	// Not parallel: it holds a history of about a million CRDT items, as the upload regression does.
	const (
		kept      = "Kept paragraph."
		seed      = "# Spec\n\n" + kept + "\n\n:::requirement{#r1}\nThe store holds the corpus.\n:::\n"
		commentID = "00000000-0000-4000-8000-000000000049"
		paragraph = "Each reading stays in the database."
		other     = "We write no file beside the database."
	)
	issue := newRestoreIssue(t, seed+"\nThe first saved version keeps this sentence.\n")
	issue.replaceAsPerson(issue.spec, seed)
	service := issue.service
	ctx := context.Background()
	// The rollback assertions compare stored rows, so no background fold may change them.
	resume := service.compactions.pause(ctx)
	defer resume()
	versioned := NewPgVersioned(service.store)
	// The fixture's settlement leaves the spec's room resident in this process, which the rebuild
	// refuses as an open room (roomOpenHere). The history below is stored beside no room, as no
	// editor holds a document that has gone this long between writes.
	if service.srv.GetDoc(issue.spec) != nil {
		if err := closeRoomJoined(t, service, issue.spec, true); err != nil {
			t.Fatalf("close the spec's room: %v", err)
		}
		waitForNoLiveDocument(t, service, issue.spec)
	}

	// Grow the actual spec, not an unrelated seed: ParseForWrite carries its block ids through
	// every version, and Update writes each over the preceding tree, as the upload fixture does.
	// Store the versions as separate, individually decodable updates. The last returns to the
	// spec's own seeded text, with enough deleted items left that the conversion crosses the cap.
	loaded := loadDocument(t, versioned, issue.spec)
	writer := crdt.New(crdt.WithClientID(7))
	if err := crdt.ApplyUpdateV1(writer, crdt.EncodeStateAsUpdateV1(loaded.Doc, nil), nil); err != nil {
		t.Fatalf("copy the spec's loadable history: %v", err)
	}
	base := writer.StateVector()
	loaded = LoadedDocument{}
	tree, err := treeOf(writer)
	if err != nil {
		t.Fatalf("read the spec before growing its history: %v", err)
	}
	fragment := writer.GetXmlFragment(fragmentName)
	write := func(markdown string) {
		t.Helper()
		next, err := pmdoc.ParseForWrite(markdown, tree)
		if err != nil {
			t.Fatalf("parse a version over the spec's preceding tree: %v", err)
		}
		var update []byte
		stop := writer.OnUpdate(func(changed []byte, _ any) { update = append([]byte(nil), changed...) })
		err = writer.TransactE(func(txn *crdt.Transaction) error { return pmdoc.Update(txn, fragment, next) })
		stop()
		if err != nil {
			t.Fatalf("write a version over the spec's preceding tree: %v", err)
		}
		appendUpdates(t, versioned, issue.spec, update)
		tree = next
	}
	items := func() uint64 {
		t.Helper()
		count, ok := updateItems(crdt.EncodeStateAsUpdateV1(writer, base))
		if !ok {
			t.Fatal("the spec's added history names more than its writer's one client")
		}
		return count
	}
	version := func(index int) string {
		return seed + "\n" + strings.Repeat(string(rune('a'+index%26))+"\n\n", 4096)
	}
	const margin = 256 // Room for the original seed, the final short version and the comment.
	write(version(0))
	first := items()
	write(version(1))
	added := items() - first
	versions := 1 + int((maxUpdateItems-margin-first)/added)
	for index := 2; index < versions; index++ {
		write(version(index))
	}
	if count := items(); count > maxUpdateItems-margin || count+added <= maxUpdateItems-margin {
		t.Fatalf("%d versions left %d added items, %d each, want less than one version below %d", versions, count, added, maxUpdateItems-margin)
	}
	write(seed)
	writer, tree, fragment = nil, nil, nil

	alice := model.Actor{Kind: "user", ID: "alice"}
	if _, err := joinedMarkQuote(service, issue.spec, MarkSpec{Kind: MarkComment, ID: commentID, By: alice}, kept, nil); err != nil {
		t.Fatalf("mark the spec's comment anchor: %v", err)
	}
	anchor, err := json.Marshal(model.Anchor{ArtifactID: issue.spec, MarkID: commentID, Version: 2, Quote: kept})
	if err != nil {
		t.Fatalf("encode the spec's comment anchor: %v", err)
	}
	if _, err := issue.database.Pool.Exec(ctx, `
		insert into comments (id, issue_key, author, body, anchor)
		values ($1, 'DOC-1', '{"kind":"user","id":"alice"}', 'Anchored comment', $2)
	`, commentID, anchor); err != nil {
		t.Fatalf("create the spec's anchored comment: %v", err)
	}
	if err := joinedProjectMark(service, issue.spec, commentID, MarkRecord{Kind: "comment", By: "user:alice", Text: "Anchored comment"}, alice); err != nil {
		t.Fatalf("write the spec's comment margin record: %v", err)
	}

	// A successful load is not enough: establish that the current whole state is decodable too.
	// The refused state below is the write's RESULT, not an inherently undecodable fixture.
	loaded = loadDocument(t, versioned, issue.spec)
	if refusal := refuseUndecodable(loaded.Doc); refusal != nil {
		t.Fatalf("the spec's history is refused before the decisions step writes anything: %v", refusal)
	}
	before, err := treeOf(loaded.Doc)
	if err != nil {
		t.Fatalf("read the spec's tree before the conversion: %v", err)
	}
	if markdown, err := documentMarkdown(before); err != nil || markdown != issue.latest(issue.spec) {
		t.Fatalf("the history ends on %q (%v), want the spec's own saved text %q", markdown, err, issue.latest(issue.spec))
	}
	beforeIDs := heldBlockIDs(before)
	marginBefore := loaded.Doc.GetMap(marksMapName).Entries()
	before, loaded = nil, LoadedDocument{}

	// Twice a history version's paragraphs makes this write pass the cap whatever remainder
	// the history left below it, just as TestAnUploadPastTheDecodeCapRebuildsTheDocument does.
	body := strings.Repeat(paragraph+"\n\n", 8192)
	decisions := issue.document("decisions-md", "decisions.md", false, "decisions",
		"## Keep each reading\n\n"+body+"## Keep files out\n\n"+other+"\n")
	drainBlockIndex(t, service, "the complete decisions document before conversion")
	// JSONB's stable spelling captures each complete saved row, including persisted metadata.
	versionsOf := func(document string) map[int]string {
		t.Helper()
		rows, err := issue.database.Pool.Query(ctx, `select number, to_jsonb(v)::text from artifact_versions v where artifact_id = $1 order by number`, document)
		if err != nil {
			t.Fatalf("read the saved versions of %s: %v", document, err)
		}
		defer rows.Close()
		versions := map[int]string{}
		for rows.Next() {
			var number int
			var row string
			if err := rows.Scan(&number, &row); err != nil {
				t.Fatalf("read a saved version of %s: %v", document, err)
			}
			versions[number] = row
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("finish reading saved versions of %s: %v", document, err)
		}
		return versions
	}
	saved := versionsOf(issue.spec)
	decisionsSaved := versionsOf(decisions)
	historyBefore := historyCountOf(t, service, issue.spec)
	decisionsHistory := historyCountOf(t, service, decisions)
	owedBefore, err := countDecisionStepOwed(ctx, issue.database.Pool)
	if err != nil || owedBefore.DecisionsDocuments != 1 || owedBefore.Total == 0 {
		t.Fatalf("the step initially owes %+v (%v), want this decisions document", owedBefore, err)
	}

	t.Run("an ordinary live writer has no rebuild permission", func(t *testing.T) {
		err := joinedWrite(service, func(ctx context.Context) error {
			return service.applyLive(ctx, issue.spec, DecisionStepActor, func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error {
				next, err := pmdoc.ParseForWrite(seed+"\n"+body, current.Node())
				if err != nil {
					return err
				}
				fragment := doc.GetXmlFragment(fragmentName)
				return doc.TransactE(func(txn *crdt.Transaction) error { return pmdoc.Update(txn, fragment, next) })
			})
		})
		if !errors.Is(err, ErrDocumentTooLarge) || !strings.Contains(err.Error(), "this change would leave the document's live state past the 1048576 items ygo decodes in one update") {
			t.Fatalf("the ordinary live writer answered %v, want the unchanged decode-cap refusal even with the step's actor", err)
		}
		if history := historyCountOf(t, service, issue.spec); history != historyBefore {
			t.Fatalf("the refused ordinary live writer left history %+v, want unchanged %+v", history, historyBefore)
		}
	})

	leave := silentMember(t, service)
	t.Run("a room that may be open rolls back the pass and keeps its debt", func(t *testing.T) {
		step := NewDecisionStep(issue.database, "", nil)
		step.UseDocuments(service)
		pass, err := step.RestoreAndConvert(ctx, "DOC", true, false)
		if err != nil || len(pass.Done) != 0 || len(pass.Left) != 0 || len(pass.Failed) != 1 || pass.Failed[0].Issue != "DOC-1" {
			t.Fatalf("the pass beside a silent process answered %+v (%v), want DOC-1 alone failed and no conversion committed", pass, err)
		}
		// Report rollback and debt independently, even if the refusal names the wrong cause.
		if isRetired := readRetired(t, issue.database, decisions); isRetired {
			t.Error("the refused pass retired the decisions document, want it still live")
		}
		if owed, err := countDecisionStepOwed(ctx, issue.database.Pool); err != nil || owed != owedBefore {
			t.Errorf("the refused pass leaves debt %+v (%v), want unchanged %+v", owed, err, owedBefore)
		}
		if after := versionsOf(issue.spec); !reflect.DeepEqual(after, saved) {
			t.Errorf("the refused pass leaves spec versions %v, want unchanged %v", after, saved)
		}
		if after := versionsOf(decisions); !reflect.DeepEqual(after, decisionsSaved) {
			t.Errorf("the refused pass leaves decisions versions %v, want unchanged %v", after, decisionsSaved)
		}
		if after := historyCountOf(t, service, decisions); after != decisionsHistory {
			t.Errorf("the refused pass leaves decisions history %+v, want unchanged %+v", after, decisionsHistory)
		}
		if after := historyCountOf(t, service, issue.spec); after != historyBefore {
			t.Errorf("the refused pass leaves spec history %+v, want unchanged %+v", after, historyBefore)
		}
		rebuildRefused(t, service, issue.spec, "the decisions step beside a process that does not answer", pass.Failed[0].Err,
			roomUnanswered, "The decisions step will try again on its next tick", historyBefore)
	})
	leave()

	result := issue.run(true)
	if len(result.Restored) != 0 || result.Decisions != 2 || result.Dropped != 0 || result.Readings != 0 || result.Left != 0 || !result.Retired {
		t.Fatalf("the conversion did %+v, want both sections converted to decisions, none left and the document retired", result)
	}
	if len(result.Rebuilt) != 1 || result.Rebuilt[0].Artifact != issue.spec || result.Rebuilt[0].RemovedUpdates <= 0 {
		t.Errorf("the committed pass reports the rebuilds %+v, want the spec's alone, with its removed updates", result.Rebuilt)
	}
	issue.requireRetiredAndOwedNothing(decisions)
	markdown := issue.latest(issue.spec)
	if count := strings.Count(markdown, paragraph); count != 8192 || !strings.Contains(markdown, other) {
		t.Fatalf("the spec's newest version holds %d of 8192 reading paragraphs and the other decision %v, want every section's words", count, strings.Contains(markdown, other))
	}
	if after := versionsOf(issue.spec); len(after) != len(saved)+1 {
		t.Fatalf("the spec now has %d saved versions, want its %d earlier versions and the conversion's", len(after), len(saved))
	} else {
		for number, want := range saved {
			if got, exists := after[number]; !exists || got != want {
				t.Errorf("saved spec version %d exists %v and reads %q, want unchanged %q", number, exists, got, want)
			}
		}
	}
	decisionsAfter := versionsOf(decisions)
	for number, want := range decisionsSaved {
		if got, exists := decisionsAfter[number]; !exists || got != want {
			t.Errorf("saved decisions version %d exists %v and reads %.400q, want unchanged %.400q", number, exists, got, want)
		}
	}
	history := historyCountOf(t, service, issue.spec)
	if history.rows != 1 || history.head != historyBefore.head+1 {
		t.Fatalf("the rebuilt spec history is %+v, want one seed at the old head %d plus one", history, historyBefore.head)
	}
	var cursor int64
	if err := issue.database.Pool.QueryRow(ctx, `select doc_update_version from artifact_versions where artifact_id = $1 and number = $2`, issue.spec, result.SpecVersion).Scan(&cursor); err != nil || cursor != history.head {
		t.Fatalf("the conversion's spec version stands at update %d (%v), want the rebuilt head %d", cursor, err, history.head)
	}
	loaded = loadDocument(t, versioned, issue.spec)
	after, err := treeOf(loaded.Doc)
	if err != nil {
		t.Fatalf("read the rebuilt spec tree: %v", err)
	}
	if text, err := documentMarkdown(after); err != nil || text != markdown {
		t.Errorf("the rebuilt spec tree renders %d bytes (%v), want the conversion's saved %d bytes unchanged", len(text), err, len(markdown))
	}
	afterIDs := heldBlockIDs(after)
	for id := range beforeIDs {
		if _, held := afterIDs[id]; !held {
			t.Errorf("the rebuilt spec lost its existing block id %s, want every recorded id kept", id)
		}
	}
	if !holdsMark(after, MarkComment, commentID) {
		t.Error("the rebuilt spec holds no mark of its open comment")
	}
	if marginAfter := loaded.Doc.GetMap(marksMapName).Entries(); !reflect.DeepEqual(marginAfter, marginBefore) {
		t.Errorf("the rebuilt spec's margin is %#v, want unchanged %#v", marginAfter, marginBefore)
	}
	if storedAnchor := loadCommentAnchor(t, service, commentID); storedAnchor.Orphaned || storedAnchor.MarkID != commentID || storedAnchor.Quote != kept {
		t.Errorf("the rebuilt spec's comment anchor is %+v, want its mark over %q", storedAnchor, kept)
	}
	if refusal := refuseUndecodable(loaded.Doc); refusal != nil {
		t.Errorf("the rebuilt spec's result is still undecodable: %v", refusal)
	}
	retired, err := readRetiredClients(ctx, issue.database.Pool, issue.spec)
	if err != nil {
		t.Fatalf("read the spec's retired history clients: %v", err)
	}
	if _, listed := retired[7]; !listed {
		t.Errorf("the spec's retired clients are %v, want the replaced history's client 7 among them", retired)
	}
}
