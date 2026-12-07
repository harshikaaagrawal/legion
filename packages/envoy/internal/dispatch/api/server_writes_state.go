package api

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sjawhar/envoy/internal/metrics"
)

// serverWriteState holds keyed-write configuration and write-only test seams.
type serverWriteState struct {
	// afterIssueLoad runs in writeIssue once the write has read the issue it writes (loadIssue),
	// holding that issue's owner lock and every lock it took before it, with the issue's key; nil,
	// which every server the deployment builds leaves it, runs nothing. Only a test sets it
	// (testServerOptions' afterIssueLoad): it is how a case holds one write there, its locks
	// held, while it sends a second write, to read whether the second waits for the first
	// (TestTwoPriorityWritesOnOneTreeEndWithRightEvents).
	afterIssueLoad func(ctx context.Context, key string)
	// unguardedReplacements counts the document replacements stored naming no token
	// (noteUnguardedReplacement), and unguardedFileReplacements the file and picture ones
	// (noteUnguardedFileReplacement); nil, which counts nothing, where Deps.Metrics is nil.
	unguardedReplacements     *metrics.Counter
	unguardedFileReplacements *metrics.Counter
	// inboxStatementBound overrides the statement_timeout of the mark-all's and the dismissal's
	// transactions (boundInboxStatements); zero, which every server the deployment builds leaves
	// it, means inboxReadStatementTimeout. Only a test sets it (testServerOptions'
	// inboxStatementBound): a case that holds a dismissal behind a lock of its own while it takes
	// its steps gives the dismissal a bound past any run, so the bound Postgres keeps from the
	// moment the dismissal queues never ends a correct run however long a loaded machine takes over
	// those steps (INFRA-3904).
	inboxStatementBound time.Duration
	// claimWalkStatement replaces legionManagedStatusSQL as the statement the claim's
	// Legion-managed walk runs (claimLegionManagedStatus); empty, which every server the
	// deployment builds leaves it, runs legionManagedStatusSQL. Only a test sets it
	// (testServerOptions' claimWalkStatement): it stands a statement Postgres refuses, or one that
	// hangs, in for the walk on that test's own server, so the test runs beside the others rather
	// than swapping a statement every server reads.
	claimWalkStatement string
	// claimWalkBound overrides the statement_timeout the claim's Legion-managed walk runs under
	// (boundClaimWalk); zero, which every server the deployment builds leaves it, means
	// claimWalkTimeout. Only a test sets it (testServerOptions' claimWalkBound): a case that reads
	// the walk's answer gives it a bound past any run, so whether a loaded machine met 500 ms is
	// not what it measures, and a case whose walk hangs gives it a short one, which the hanging
	// statement never finishes inside.
	claimWalkBound time.Duration
	// requestKeyLease, requestKeyRenewal and requestKeyRunLimit replace a keyed request's lease
	// (IdempotencyLease, a minute), how often a running handler renews it (keyedLeaseRenewal) and
	// how long a handler runs (keyedHandlerLimit); zero, which every server the deployment builds
	// leaves them, keeps those. The renewal and the run bound run on the server's clock
	// (Deps.Clock), so a test that needs a renewal or the bound moves that clock. Only a test sets
	// these: one that ages a lease in the database itself sets the renewal past the run, so no
	// renewal lands between its aging and the read it makes, and one whose key must stay inside its
	// lease however long the machine takes sets the lease to the run's time left or past it.
	requestKeyLease, requestKeyRenewal, requestKeyRunLimit time.Duration
	// repeatFoundInFlight is called when the keyed layer finds a repeat's key held by a first
	// request still running, before it reads a byte of the repeat's body; nil, which every server
	// the deployment builds leaves it, calls nothing. Only a test sets it, to send the rest of a
	// body it held back once the repeat is waiting on it.
	repeatFoundInFlight func()
	// statusChangeAfterStep is called after each step of a status change commits, with the
	// step's index in the call's plan (status_change.go); nil, which every server the deployment
	// builds leaves it, calls nothing. Only a test sets it, to make another writer's write between
	// two steps of one call.
	statusChangeAfterStep func(ctx context.Context, step int)
	// afterMentionCopyRule is called inside a comment mention's send once its copy rule answered
	// that the send waits for no earlier event, before the re-check of its claim
	// (deliverResolvedCommentMention); nil, which every server the deployment builds leaves it,
	// calls nothing. Only a test sets it, to commit a delete of the comment while the copy rule runs.
	afterMentionCopyRule func()
	// deleteLeavesSettlement has the delete of a comment whose pending insert suggestion it
	// rejects leave the document's next version to the settlement the reject arms, as the delete
	// did before it wrote that version itself (deleteCommentAs, docs.SettleVersion); false, which
	// every server the deployment builds leaves it, settles in the delete. Only a benchmark sets
	// it, to time the delete without its settle beside the delete with it
	// (BenchmarkDeleteOfAPendingInsertSettle).
	deleteLeavesSettlement bool
	// slowWrites is the slow-write test hook's delay for each keyed method and path it was armed
	// for (POST /api/v1/writes/_test/slow and POST /api/v2/_test/writes/slow), by "METHOD path"; it
	// holds nothing on a server without TestHooksEnabled, which mounts no hook.
	slowWrites sync.Map
	// slowWriteRuns is the slowWriteRecord of each route the slow-write test hook has delayed a
	// run of, by the same "METHOD path" slowWrites uses. A disarm takes the route out of
	// slowWrites and leaves its record here, so a test can disarm a route and still read what the
	// hook did before and since.
	slowWriteRuns sync.Map
	// newIssueOverride is what the new-issue test hook last set
	// (POST /api/v1/settings/new-issue/_test and POST /api/v2/_test/settings/new-issue), which GET
	// /api/v1/settings/new-issue and GET /api/v2/settings/new-issue answer in place of the two
	// settings Deps carries; nil until a hook call sets one, which is every server without
	// TestHooksEnabled, since that mounts no hook.
	newIssueOverride atomic.Pointer[newIssueSettings]
}
