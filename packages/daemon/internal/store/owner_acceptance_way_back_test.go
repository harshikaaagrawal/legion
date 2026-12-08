package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// ownerDoesAStepExtract is this package's copy of the statements
// docs/rollbacks/20261128211638_step_owner_told.md gives under "Rolling back below the release
// whose owner does a step". No migration header carries those statements on the queued rows the
// release before cannot read, so that page is where an operator reads them. This file reads the
// copy alone, so the page stays out of this package's CI filter.
const ownerDoesAStepExtract = "owner_does_a_step_way_back_extract.txt"

// ownerDoesAStepWayBack is the block ownerDoesAStepExtract carries, with <PROJECT> for the project
// that rolls back: every byte under the blank line that ends the file's `#` header. A copy with no
// blank line under its header, or with nothing under it, stops the test by name, since a block this
// cannot read is a block the test would pass while running nothing.
func ownerDoesAStepWayBack(t *testing.T) string {
	t.Helper()
	text, err := os.ReadFile(ownerDoesAStepExtract)
	if err != nil {
		t.Fatalf("read %s: %v", ownerDoesAStepExtract, err)
	}
	body := string(text)
	for strings.HasPrefix(body, "#") {
		_, body, _ = strings.Cut(body, "\n")
	}
	body, ended := strings.CutPrefix(body, "\n")
	if !ended {
		t.Fatalf("%s carries no blank line under its `#` header: that line is what ends the header, and every byte under it is the block", ownerDoesAStepExtract)
	}
	if block := strings.TrimRight(body, "\n"); block != "" {
		return block
	}
	t.Fatalf("%s carries nothing under its header: its copy of the guide's block is gone", ownerDoesAStepExtract)
	return ""
}

// refusedBeforeOwnerDoesAStep is why the release before the one whose owner does a step refuses
// row, "" where it takes it. That release decodes every payload this release decodes, strictly,
// but for the notice kind owner-step this release adds, and it fails such a row at every attempt.
// This is a hand-written stand-in for that release's decode, since its code is not in the tree:
// it reads each row with this release's decoder and names what that release lacks.
func refusedBeforeOwnerDoesAStep(t *testing.T, row record.OutboxRow) string {
	t.Helper()
	if notice, ok := decodedRow(t, row).(record.Notice); ok && notice.Kind == record.OwnerStepNotice {
		return fmt.Sprintf("unknown notice kind %q", notice.Kind)
	}
	return ""
}

// decodedRow is this release's decode of row, which fails the test where it refuses the row.
func decodedRow(t *testing.T, row record.OutboxRow) record.OutboxPayload {
	t.Helper()
	value, err := record.DecodeOutboxPayload(row)
	if err != nil {
		t.Fatalf("this release's decode of row %d: %v", row.ID, err)
	}
	return value
}

// The operator's statement of the release whose owner does a step (ownerDoesAStepWayBack) leaves
// the project whose daemon rolls back only queued rows the release before reads: it deletes its
// owner-step notices. Another project's owner-step rows stand as they are, and so does every row
// the release before reads, of either project: a phase-finished notice, a task-stopped notice and
// a suspend. The rows are queued for LEGION, which rolls back, and OTHER, which does not, and the
// block runs as the guide gives it (ownerDoesAStepExtract), as one exec, with <PROJECT> LEGION.
// Then each row of LEGION left takes the release before's decode, and each row left, of either
// project, takes this release's decode with the payload it was queued with. The test queues outbox
// rows alone, for each project: an owner-step notice beside a task-stopped notice, a
// phase-finished notice and a suspend.
//
// Two controls. Before the block, the release before's decode refuses each owner-step row and
// takes each other row, so the test sees the rows the statement exists for. And the same block
// with its project predicate taken off deletes OTHER's owner-step rows too.
//
// What this cannot show is the earlier daemon running: its binary is not here, so its decode is
// the hand-written stand-in above (refusedBeforeOwnerDoesAStep).
func TestTheOwnersAcceptanceWayBackLeavesTheReleaseBeforeRowsItReads(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queuedAt := time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)
	type queued struct {
		name    string
		payload record.OutboxPayload
		deletes bool
	}
	rowsOf := func(project string) []queued {
		key, tree := project+"-208", project+"-208"
		token, err := claim.NewToken(strings.ToLower(project), key, claim.RoleArchitect)
		if err != nil {
			t.Fatalf("the token of %s's architect: %v", key, err)
		}
		return []queued{
			{name: "an owner-step", deletes: true, payload: record.Notice{Kind: record.OwnerStepNotice, Role: "acceptance",
				Phase: phase.Accepting, Reason: "Continue root. Issue: " + key + ". Phase: accepting.",
				OwnerStep: &record.NoticeStep{Task: "default", Kind: "step", Place: 5, Starts: 1}}},
			{name: "a task-stopped notice", payload: record.Notice{Kind: "task-stopped", Role: claim.RoleTester, Phase: phase.Testing,
				StoppedBy: token, Reason: "task a of " + key + " was stopped by its owner"}},
			{name: "a phase-finished notice", payload: record.Notice{Kind: "phase-finished", Role: claim.RoleReviewer, Phase: phase.Reviewing}},
			{name: "a suspend", payload: record.SuperviseRequest{Op: "suspend", Tree: tree, Role: claim.RoleImplementer, Generation: 1}},
		}
	}
	scoped := ownerDoesAStepWayBack(t)
	unscoped := strings.ReplaceAll(scoped, ownerStepsProjectPredicate, "")
	for _, tc := range []struct {
		name  string
		block string
		// otherKept says whether OTHER's rows stand as they were queued after the block.
		otherKept bool
	}{
		{name: "control: the block without its project predicate deletes the other project's rows too", block: unscoped},
		{name: "the block leaves the project that rolls back only rows the release before reads", block: scoped, otherKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.otherKept && unscoped == scoped {
				t.Fatalf("the block of %s holds no %q to take off: no statement of it names the project that rolls back", ownerDoesAStepExtract,
					ownerStepsProjectPredicate)
			}
			store := emptyStore(t)
			if _, err := store.Migrate(ctx); err != nil {
				t.Fatalf("migrate: %v", err)
			}
			type queuedRow struct {
				project string
				queued
				id int64
			}
			var rows []queuedRow
			for _, project := range []string{"LEGION", "OTHER"} {
				for _, q := range rowsOf(project) {
					row, err := record.NewOutboxRow(project+"-208", q.payload, queuedAt)
					if err != nil {
						t.Fatalf("queue %s of %s: %v", q.name, project, err)
					}
					var id int64
					if err := store.Pool().QueryRow(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error)
						values ($1, $2, $3, 0, $4, '') returning id`, string(row.Kind), row.Issue, row.Payload, row.NextAt).Scan(&id); err != nil {
						t.Fatalf("insert %s of %s: %v", q.name, project, err)
					}
					row.ID = id
					if refused := refusedBeforeOwnerDoesAStep(t, row); (refused != "") != q.deletes {
						t.Fatalf("the release before's decode of %s of %s refuses it with %q; the control wants it to refuse the owner-step rows alone, "+
							"or this test cannot see the rows the statement exists for", q.name, project, refused)
					}
					rows = append(rows, queuedRow{project: project, queued: q, id: id})
				}
			}

			if _, err := store.Pool().Exec(ctx, strings.ReplaceAll(tc.block, "<PROJECT>", "LEGION"), pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatalf("run the statements %s gives: %v", ownerDoesAStepExtract, err)
			}

			for _, q := range rows {
				rolledBack := q.project == "LEGION" || !tc.otherKept
				var kind string
				var payload []byte
				err := store.Pool().QueryRow(ctx, `select kind, payload from outbox where id = $1`, q.id).Scan(&kind, &payload)
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					t.Fatalf("read row %d: %v", q.id, err)
				}
				stands, gone := err == nil, rolledBack && q.deletes
				if stands == gone {
					t.Errorf("after the block %s of %s (row %d) stands: %t, want %t", q.name, q.project, q.id, stands, !gone)
				}
				if !stands {
					continue
				}
				row := record.OutboxRow{ID: q.id, Kind: record.OutboxKind(kind), Issue: q.project + "-208", Payload: payload}
				queuedAs, err := record.NewOutboxRow(row.Issue, q.payload, queuedAt)
				if err != nil {
					t.Fatalf("queue %+v of %s: %v", q.payload, row.Issue, err)
				}
				if !reflect.DeepEqual(decodedRow(t, row), decodedRow(t, queuedAs)) {
					t.Errorf("after the block %s of %s (row %d) holds %s, want the payload %+v", q.name, q.project, q.id, payload, q.payload)
				}
				if refused := refusedBeforeOwnerDoesAStep(t, row); rolledBack && refused != "" {
					t.Errorf("after the block the release before refuses %s of %s (row %d) with %q, want it read", q.name, q.project, q.id, refused)
				}
			}
		})
	}
}
