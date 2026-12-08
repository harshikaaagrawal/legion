package docs

import (
	"context"
	"fmt"

	"github.com/reearth/ygo/crdt"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// applyDecisionsStep is applyLive for only the decisions step's three mutating writes. It grants
// those operations the upload's rebuild when refuseUndecodable refuses their result, with the same
// room and fleet refusals (rebuildUpload). Every other live writer, including the step's read-only
// hold of room removals, stays on applyLive and gains no permission from naming DecisionStepActor.
//
// No person is needed for the same reason api's rebuildArtifact permits the upload's rebuild:
// history that refuses its next version is a bug. The fork holds the whole current tree, so the
// seed keeps the resulting tree while replacing the CRDT history and item identities. Every
// saved version, block id, anchor mark and margin record remains.
//
// kept for one release: decisions-step
func (r *issueRestore) applyDecisionsStep(ctx context.Context, artifactID string, mutate func(doc *crdt.Doc, current pmdoc.ValidDocument, transact func(func(*crdt.Transaction))) error) error {
	return r.service.applyLiveOperation(ctx, artifactID, DecisionStepActor, nil, true, mutate)
}

// kept for one release: decisions-step
func (op *liveOperation) rebuildRefused(cause string) error {
	// kept for one release: decisions-step
	if op.decisionsStep {
		return fmt.Errorf("%w: this decisions step write would leave the document's live state past the %d items ygo decodes in one update, because that state keeps every item the document's earlier versions deleted. The decisions step removes those items only while no Dispatch process may hold a room of the document, and the document %s. The decisions step will try again on its next tick",
			ErrDocumentTooLarge, maxUpdateItems, cause)
	}
	return uploadRebuildRefused(cause)
}
