package docs

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/persistence"
	"github.com/reearth/ygo/provider/websocket"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// documentRebuiltCloseReason is the reason refuseRetiredClients closes a browser with. The editor
// reads only the close's code (DocumentSchemaCloseCode).
const documentRebuiltCloseReason = "the document was rebuilt after this page loaded it"

// rebuildUpload stores op as a fresh history of the document in place of an append when
// refuseUndecodable refuses its live state and recordLiveOperation permits the rebuild: one seed
// update that holds what the write left in the fork - tree, every block id and anchor mark, and
// the fork's margin records - and none of the items the document's earlier versions deleted. Those
// deleted items are what take the live state past the decode cap. Each version an upload writes
// deletes the items of the tree before it and adds the items of its own, and the live state keeps
// both, so a document rewritten often enough refuses its next version whatever its size: a 12 KB
// document of 4,096 paragraphs does at its 127th version
// (TestAnUploadPastTheDecodeCapRebuildsTheDocument). The seed holds one version's items, which fit
// wherever that version's text does, and RebuildTx refuses a seed that does not as too large to
// store. It returns the seed and the version RebuildTx stores it at, which the record keeps as
// the operation's update and version, so the write's version, its credit and its publish follow
// as an append's do, and it seats the write on the fresh history (liveWrite.reseatRebuilt).
//
// It is a rebuild, so it first takes what a person's rebuild takes (holdRoomForRebuild), with
// roomHeld as its test of this process and every live process required to answer: a room
// resident or loading here, one another process holds, resident or loading, a live process it
// could not ask or that did not answer, and a live process of another build each refuse it. A
// rebuild under an open room would leave that room serving the replaced history, whose edits no
// store would then take. Such a refusal is still the decode cap's, ErrDocumentTooLarge, and says
// what works next (liveOperation.rebuildRefused). holdRoomForRebuild names the cases it does not
// fence: a room that starts to load elsewhere after its process answered, and a member that no
// longer counts as live hiding a live process that is no member. A fork the write read warm is
// refused first: a room stood when the write read, which roomHeld finds too unless it has closed
// since, so the cold check is a second guard.
//
// The transaction also stores every client of the replaced history as the document's retired
// clients (doc_retired_clients), outside the document, where no browser writes; the clients of an
// earlier rebuild's history stay there, since nothing but the document's delete removes a row. A
// room reads them at its load, so a browser that held the document before a rebuild and connects
// again after it cannot hand the old history back (refuseRetiredClients).
//
// A rebuild deletes the document's stored edit history, which on the rebuild route only a person
// may ask for. This automatic rebuild needs no person: every saved version stays, as do the tree's
// block ids, anchors and margin records. api's rebuildArtifact says on what that rests.
func (s *Service) rebuildUpload(ctx context.Context, op *liveOperation, tree *pmdoc.Node) ([]byte, persistence.Version, error) {
	artifactID := op.write.artifactID
	if !op.write.cold {
		return nil, 0, op.rebuildRefused(roomOpenHere)
	}
	cause, err := s.holdRoomForRebuild(ctx, op.tx, artifactID, s.roomHeld, true)
	if errors.Is(err, ErrDocumentLive) {
		return nil, 0, op.rebuildRefused(roomRebuilding)
	}
	if err != nil {
		return nil, 0, err
	}
	if cause != "" {
		return nil, 0, op.rebuildRefused(cause)
	}
	retired := op.fork.StateVector()
	seed, err := encodeDocumentTreeHolding(tree, tree, op.fork.GetMap(marksMapName).Entries())
	if err != nil {
		return nil, 0, fmt.Errorf("seed rebuilt document tree: %w", err)
	}
	// The write holds the document's advisory lock from its read on, so the head it reads here is
	// the head of the history its fork was read from, which RebuildTx replaces only while it stands.
	head, err := transactionHead(ctx, op.tx, artifactID)
	if err != nil {
		return nil, 0, err
	}
	report, err := s.persistence.RebuildTx(ctx, op.tx, artifactID, persistence.Version(head), seed)
	if err != nil {
		return nil, 0, err
	}
	if err := write(ctx, op.tx, func(b *store.WriteBatch) error {
		b.Queue("store the clients of the replaced document history", `
			insert into doc_retired_clients (artifact_id, client)
			select $1, unnest($2::bigint[])
			on conflict do nothing
		`, artifactID, retiredColumn(retired))
		return nil
	}); err != nil {
		return nil, 0, err
	}
	fork, err := op.write.reseatRebuilt(seed)
	if err != nil {
		return nil, 0, err
	}
	op.fork = fork
	// kept for one release: decisions-step
	if op.decisionsStep {
		// A later write of the step's pass can still roll this rebuild back, so the step logs it
		// once the pass has committed, or ended as a dry run (DecisionIssue.Rebuilt).
		ledger := ledgerFrom(ctx)
		ledger.stepRebuilt = append(ledger.stepRebuilt, RebuiltDocument{
			Artifact: artifactID, RemovedUpdates: report.RemovedUpdates, RemovedSnapshots: report.RemovedSnapshots,
			Head: report.Head, ReplacedHistoryClients: len(retired),
		})
		return seed, persistence.Version(report.Head), nil
	}
	s.log().Info("dispatch: an upload past the decode cap rebuilt its document's history",
		"room", artifactID, "removed_updates", report.RemovedUpdates, "removed_snapshots", report.RemovedSnapshots,
		"head", report.Head, "replaced_history_clients", len(retired))
	return seed, persistence.Version(report.Head), nil
}

func uploadRebuildRefused(cause string) error {
	next := closeThenUpload
	switch cause {
	case roomUnanswered:
		next = uploadAfterAnswer
	case roomOtherBuild:
		next = uploadAfterDeploy
	case roomRebuilding:
		next = readThenUpload
	}
	return fmt.Errorf("%w: this upload would leave the document's live state past the %d items ygo decodes in one update, because that state keeps every item the document's earlier versions deleted. An upload removes those items only while no Dispatch process may hold a room of the document, and the document %s. %s",
		ErrDocumentTooLarge, maxUpdateItems, cause, next)
}

func readRetiredClients(ctx context.Context, q Queryer, artifactID string) (map[crdt.ClientID]struct{}, error) {
	rows, err := q.Query(ctx, `select client from doc_retired_clients where artifact_id = $1`, artifactID)
	if err != nil {
		return nil, fmt.Errorf("read the document's retired clients: %w", err)
	}
	defer rows.Close()
	var retired map[crdt.ClientID]struct{}
	for rows.Next() {
		var client int64
		if err := rows.Scan(&client); err != nil {
			return nil, fmt.Errorf("read the document's retired clients: %w", err)
		}
		if retired == nil {
			retired = make(map[crdt.ClientID]struct{})
		}
		retired[crdt.ClientID(uint64(client))] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the document's retired clients: %w", err)
	}
	return retired, nil
}

func retiredColumn(retired crdt.StateVector) []int64 {
	clients := slices.Sorted(maps.Keys(retired))
	column := make([]int64, len(clients))
	for index, client := range clients {
		column[index] = int64(uint64(client))
	}
	return column
}

// refuseRetiredClients refuses a browser's update that carries the history a rebuild of its
// document replaced: a struct or a delete range of a client the document's rebuilds retired, which
// the room's instance read at its load (roomInstance.retired). Such a browser held the document
// before the rebuild and connects again with it, and its whole-state message hands back every
// struct of the old history, of which the rebuilt room holds none: applied, the old document would
// stand beside the rebuilt one, every block twice, and settle as the document's next version. A
// fresh browser never takes a retired client id, so any struct of one is refused, whatever its
// clock. The close is the one the deployed editor answers by dropping its copy of the document and
// loading it again from the room (DocumentSchemaCloseCode, which this is its second use of), which
// then holds only the rebuilt history. A room whose document no rebuild retired a client of reads
// nothing of the update. On a rebuilt room every update is read once here to find its clients
// (crdt.ContentIDsFromUpdateV1), beside the apply's own read. An update that read cannot decode is
// left to the apply, which refuses what ygo cannot decode.
func (s *Service) refuseRetiredClients(info websocket.PeerUpdateInfo) error {
	instance := s.instanceOf(info.Doc)
	if instance == nil || len(instance.retired) == 0 {
		return nil
	}
	ids, err := crdt.ContentIDsFromUpdateV1(info.Update)
	if err != nil {
		return nil
	}
	for _, carried := range []*crdt.IDSet{ids.Inserts, ids.Deletes} {
		for _, client := range carried.Clients() {
			if _, retired := instance.retired[client]; retired {
				s.log().Info("dispatch: refused a browser's update carrying the history its document's rebuild replaced",
					"room", info.Room, "update_bytes", len(info.Update), "client", uint64(client))
				return &websocket.PeerClose{Code: documentSchemaCloseCode, Reason: documentRebuiltCloseReason}
			}
		}
	}
	return nil
}
