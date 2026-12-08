package delivery

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// errMergeGroupNotRecorded is a merge group event of a repository of the merge-group cancel's that
// recordMergeGroupCancel could not record, which deliver hands back to NATS for redelivery.
var errMergeGroupNotRecorded = errors.New("the merge group event was not recorded for the merge-group cancel")

// recordMergeGroupCancel records a merge group event of a repository the merge-group cancel's
// entries name (cancels, DISPATCH_MERGE_GROUP_CANCELS), once for each workflow they name for it
// (cancel.RecordEvent), under the envelope's dedupe key and with its source_event_id, GitHub's
// delivery GUID; never under its event_id, which each publish generates anew, so a repeated
// delivery of the same webhook finds the event the first recorded. It records only the two actions
// the cancel acts on, checks_requested and destroyed, of a group whose head_ref is a merge queue
// branch (cancel.QueueRefPrefix) and whose head it names, and ignores any other merge group event
// of such a repository with one log line; a repository the entries do not name it ignores with
// none, since such a merge group reaches the intake for the merge window alone. It makes no GitHub
// request and waits on no timer: the cancel worker reads GitHub, woken by the record's
// notification (cancel.Channel).
//
// A record that fails is errMergeGroupNotRecorded, which deliver hands back for redelivery as it
// hands back a head row that was not stored, since nothing else records the event: acknowledged,
// the envelope would lose its group's cancel. An envelope that carries no dedupe key or no
// delivery GUID is refused with another error, which deliver logs and acknowledges, since a
// redelivery carries the same envelope.
func (in *Intake) recordMergeGroupCancel(ctx context.Context, envelope *contracts.Envelope, payload map[string]string) error {
	repo := payload["repo"]
	listed := func(entry cancel.Entry) bool { return strings.EqualFold(entry.Repo, repo) }
	if !slices.ContainsFunc(in.cancels, listed) {
		return nil
	}
	action, headRef, headSHA := cancel.Action(payload["action"]), payload["head_ref"], payload["head_sha"]
	if (action != cancel.ChecksRequested && action != cancel.Destroyed) || !strings.HasPrefix(headRef, cancel.QueueRefPrefix) || headSHA == "" {
		in.tuning.log.Info("dispatch delivery: the merge-group cancel ignores a merge group event of an action or a ref it does not act on",
			"repo", repo, "action", action, "head_ref", headRef, "head_sha", headSHA, "delivery_guid", envelope.SourceEventID)
		return nil
	}
	if envelope.DedupeKey == "" || envelope.SourceEventID == "" {
		return fmt.Errorf("the merge group envelope of %s names no dedupe key or no delivery GUID (dedupe_key %q, source_event_id %q), so the merge-group cancel cannot record it",
			repo, envelope.DedupeKey, envelope.SourceEventID)
	}
	receivedAt := time.Now()
	for _, entry := range in.cancels {
		if !listed(entry) {
			continue
		}
		recorded, err := cancel.RecordEvent(ctx, in.pool, cancel.Delivery{
			Key: envelope.DedupeKey, GUID: envelope.SourceEventID, Repo: entry.Repo, Workflow: entry.Workflow, Action: action,
			HeadRef: headRef, HeadSHA: headSHA, BaseRef: payload["base_ref"], BaseSHA: payload["base_sha"],
			Reason: payload["reason"], IssuedAt: time.UnixMilli(envelope.IssuedAt),
		}, receivedAt)
		if err != nil {
			return fmt.Errorf("%w: %w", errMergeGroupNotRecorded, err)
		}
		in.tuning.log.Info("dispatch delivery: recorded a merge group event for the merge-group cancel",
			"record", recorded.String(), "repo", entry.Repo, "workflow", entry.Workflow, "action", action, "head_ref", headRef,
			"head_sha", headSHA, "reason", payload["reason"], "delivery_guid", envelope.SourceEventID)
	}
	return nil
}
