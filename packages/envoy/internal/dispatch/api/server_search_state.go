package api

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/singleflight"

	"github.com/sjawhar/envoy/internal/metrics"
)

// serverSearchState holds search and related-item state shared by the server's handlers.
type serverSearchState struct {
	// searchLogKey is the key a search's request line hashes its request under
	// (searchRequestKey): 32 bytes from crypto/rand that register makes once, kept here and never
	// logged or written, so no setting names it and no deploy can pin it, and a reader of the log
	// cannot rebuild the hash of a guessed query. A server register did not build has none and
	// hashes under the empty key, which only a test's server does.
	searchLogKey []byte
	// searchPipeline is the version of the search pipeline this process runs
	// (searchPipelineVersion over searchPipelineInputsOf its Deps), which each search's record
	// names: register computes it once, since every input is fixed for the process's life. A
	// server register did not build has none, and its records name "", which only a test's server
	// does.
	searchPipeline string
	// searchRecordFailures counts the search records that could not be stored
	// (storeSearchRecord); nil, which counts nothing, where Deps.Metrics is nil.
	searchRecordFailures *metrics.Counter
	// beforeSearchAskStates runs on a route search's request once runSearch has answered, just
	// before the route reads its hits' ask states (attachAskStates, searchAnswer), and its error
	// stands in for that read failing; nil, which every server the deployment builds leaves it,
	// runs nothing. Only a test sets it: it is how a case fails a search after runSearch answered,
	// to read that the search's record names that failure and the handler's whole time.
	beforeSearchAskStates func(ctx context.Context) error
	// meaningSlots bounds the meaning work this process runs at once; the first call of
	// meaningSearchSlots makes it.
	meaningSlots     meaningSlots
	meaningSlotsOnce sync.Once
	adviceQueryHook  func(context.Context, pgx.Tx, string) error
	// suggestionTimeout overrides the allowance the related-item check runs under; zero, which
	// every server the deployment builds leaves it, means relatedCheckAllowance. Only tests set it
	// (newFailingAdviceHandler, and the check's bound tests), so a case's outcome is its own choice
	// rather than its machine's speed.
	suggestionTimeout time.Duration
	// beforeCrossProjectRead runs in relatedOtherProjects once the leg holds its slot, before it
	// reads, and its error stands in for the read failing. Only a test sets it: it is how a case
	// holds that one leg of the related-item check past its grace, holding its slot as a read
	// still running does, or makes it fail, while every other leg runs as it runs in production.
	beforeCrossProjectRead func(ctx context.Context) error
	// betweenPersonPageReads runs on a person page's read once it has decided the page is shown
	// and before it lists the rows (readPersonNodes, which GET /api/v1/people/{login}/nodes and
	// GET /api/v2/nodes both run), inside the transaction both reads share; nil, which every
	// server the deployment builds leaves it, runs nothing. Only a test sets it: it is how a case
	// commits a write between the decision and the list, to read that the list answers the
	// snapshot the decision read.
	betweenPersonPageReads func()
	// crossProjectWait overrides how long the related-item check waits for its cross-project leg
	// once its meaning stage has answered (awaitCrossProject); zero, which every server the
	// deployment builds leaves it, means crossProjectGrace. Only a test sets it, so a grace that
	// reaches past the meaning deadline is the test's choice rather than a race between the
	// meaning query and 300 ms of wall clock (INFRA-3904).
	crossProjectWait time.Duration
	// meaningBound overrides the meaning allowance of the related-item check
	// (relatedMeaningAllowance), which the check's own allowance still caps; zero, which every
	// server the deployment builds leaves it, means relatedMeaningAllowance. Only a test sets it,
	// so a meaning deadline no load reaches is the test's choice, and what ends a wait before it
	// can be told from that deadline without a clock (INFRA-3904).
	meaningBound time.Duration
	// keepLosingKeywordRead leaves running the keyword read a hedged search started and its meaning
	// answer then beat (runHedgedMeaningSearch), which every server the deployment builds cancels.
	// Only a test sets it: it is the control of the test that reads the cancelled read's backend
	// in pg_stat_activity
	// (TestAHedgedSearchWhoseMeaningAnswersAfterTheHedgeAnswersInFullAndCancelsItsKeywordRead).
	keepLosingKeywordRead bool
	// duplicateBound overrides the bound the near-copy gate's read runs under; zero, which every
	// server the deployment builds leaves it, means duplicateGateTimeout. Only a test sets it: a
	// case that reads the gate's verdict gives it a bound of its own (testServerOptions'
	// duplicateBound), and a forced create whose check does not answer a short one, so a case's
	// outcome is its own choice rather than its machine's speed.
	duplicateBound time.Duration
	// beforeDuplicateRead runs at the head of the near-copy gate's read, inside its bound, and its
	// error stands in for the read failing. Only a test sets it: it is how a case holds the read
	// until the bound ends it, so the bound and nothing else decides that case.
	beforeDuplicateRead func(ctx context.Context) error
	// nearCopyRowID overrides how a near_copy_checks row gets its id; nil, which every server the
	// deployment builds leaves it, means a random uuid. Only a test sets it, to put a refused row in
	// place under the id a create will write, as a refusal whose insert landed but whose answer the
	// server never read.
	nearCopyRowID func() string
	// searchFallbackBudget overrides the budget the keyword fallback after a meaning timeout of a
	// search of the present runs under (searchFallbackAllowance); zero, which every server the
	// deployment builds leaves it, means searchTimeoutFallbackBudget. A search at a cut keeps its
	// own share of the bound (searchBoundsAtACut). Only a test sets it, so a row whose verdict
	// needs the fallback to run is not a race against one second of wall clock.
	searchFallbackBudget time.Duration
	// cutStatementBound overrides the whole bound a search at a cut splits between its meaning
	// statement and keyword fallback (searchBoundsAtACut); zero keeps searchStatementBound.
	// Only a test sets it.
	cutStatementBound time.Duration
	// termStats is the per-project term-statistics refreshes a related-item check started
	// (ensureSearchTermStats), keyed by project, so a project's many checks start one.
	termStats singleflight.Group
	// readWorkers is an optional test barrier for read stages that can outlive their request.
	// A nil barrier leaves their scheduling and the production path unchanged.
	readWorkers *backgroundWork
	// relatedRecordRetrying is how many records being retried in the background (retryRecord:
	// related_checks and near_copy_checks rows, run as detached work) hold or wait on a pool
	// connection right now, at most relatedRecordRetryLimit.
	relatedRecordRetrying atomic.Int32
}
