package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/natsversion"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

const notificationStream = "ENVOY_NOTIFICATIONS"

const (
	defaultAckWait  = 30 * time.Second
	defaultNakDelay = 30 * time.Second
	// defaultHandlerLimit is the floor the derived limit never goes below (HandlerLimitFor). The
	// derivation gives one window to each bounded read and one more to the rest, four in all, so
	// every window at or below 2m30s yields these ten minutes. No caller outside this package
	// needs the number: HandlerLimitFor's second answer says whether the window lifted the limit
	// above it.
	defaultHandlerLimit = 10 * time.Minute
	// consumerFetchBatch is how many messages the client library may hold for one durable consumer
	// at once. It is one because JetStream starts a message's acknowledgement window when it
	// delivers the message, not when this loop reaches it: a message fetched into a buffer spends
	// that window queued behind the ones before it, and is redelivered while the consumer is still
	// working through them.
	consumerFetchBatch = 1
)

// boundedReadsPerFact is the most bounded reads one fact's handling makes, each of them bounded
// at AckWait. A review makes three — whether its pull request is recorded (recordedPullRequest),
// its truncated body (resolveReviewBody) and its author's repository permission
// (resolveReviewPermission) — and handleMessage makes them one after another, so they add up
// rather than overlap. Every other fact makes one read or none. The operator's sentence for the
// limit names those three reads in its own words (daemon.IntakeHandlerLimitLine), written by
// hand there, so a read added here has to be named there by hand too.
const boundedReadsPerFact = 3

// HandlerLimitCeiling is the derived limit above which a wedged handler's message no longer
// returns to the stream within one operator's look, which is what the limit is for. Nothing
// refuses a configuration whose window derives a limit above it; the daemon's boot line and
// `legion config check` say so instead (daemon.IntakeHandlerLimitLine), which is why it
// is exported.
const HandlerLimitCeiling = time.Hour

// WindowsPerLimit is how many acknowledgement windows HandlerLimitFor gives one fact's handling:
// one for each bounded read a fact may make (boundedReadsPerFact) and one more for the part
// nothing bounds. It is exported because the floor's sentence for the limit says what this window
// alone would derive, which is this many of it (daemon.IntakeHandlerLimitLine). A copy of the
// number written there by hand would go on printing the old one at every boot after a read was
// added here, once the limit rows that the change fails had been brought up to date.
const WindowsPerLimit = boundedReadsPerFact + 1

// HandlerLimitFor is the limit a caller that sets no HandlerLimit gets for a given AckWait:
// WindowsPerLimit * ackWait, floored at defaultHandlerLimit — derived true only when the window
// lifted the limit above that floor. boundedReadsPerFact of those windows are the bounded reads
// one fact may make, each of which handleMessage bounds at ackWait; the one window more is for
// what nothing bounds, ApplyFact's wait on the one advisory lock plus the transaction itself.
// So the bounded reads never take more than three quarters of the limit.
//
// That one window of headroom is a judgement, and what it is a judgement about is the lock wait:
// ApplyFact's wait on pg_advisory_xact_lock(hashtext('legion.apply_fact')) cannot be derived from
// the window at all, because Run works three durable consumers at once and the daemon's own
// lifecycle writes take the same lock, so what a fact waits for is what else is applying, not how
// long a read is given. The limit therefore states a share — a quarter of it left for the
// unbounded part — instead of a duration.
//
// The floor is there so that every window at or below 2m30s keeps the ten minutes this daemon has
// always had, which leaves every existing caller and the default configuration unchanged. An
// ackWait of zero or less, which normalizedSpec has defaulted away before it asks, derives a
// bound at or below zero and so yields the floor too.
func HandlerLimitFor(ackWait time.Duration) (limit time.Duration, derived bool) {
	bound := WindowsPerLimit * ackWait
	return max(bound, defaultHandlerLimit), bound > defaultHandlerLimit
}

// ConsumerSpec is the caller-supplied durable-consumer configuration. The daemon owns its project
// and the repositories GitHub intake hears at boot (SetRepositories changes them at runtime);
// intake owns only the fixed stream and consumer identities.
type ConsumerSpec struct {
	Project      string
	Repositories []ghrepo.Repository
	// RankWatch reports whether an issue of another project or one of its blockers matters
	// to admission's rank read. Nil leaves other projects' issues untouched.
	RankWatch func(key string, blockers []string) bool
	// Renames is the deployment's repository equivalence (`repository_renames`,
	// config.Config.RepositoryRenames): a pull request recorded under the name its repository
	// moved from is the one a fact naming the repository it moved to names (recordedPullRequest,
	// ghrepo.Under). The zero value, which answers as a comparison
	// without case does, while the deployment configures none.
	Renames ghrepo.Renames
	AckWait time.Duration
	// NakDelay is the wait before a failed message's second delivery; each later failure doubles
	// it, up to NakDelayCap (nakDelay), and a longer RetryLater wait takes its place, uncapped. A
	// RetryLater that is Waiting is no failure, and waits its own After, or NakDelay when that is
	// longer, at every delivery (retryDelay).
	NakDelay time.Duration
	// NakDelayCap is the longest the doubled NakDelay grows to; none is defaultNakDelayCap.
	NakDelayCap time.Duration
	// GiveUpDeliveries and GiveUpAfter are the bound on a decoded message whose handling fails:
	// it is given up once JetStream has delivered it GiveUpDeliveries times and its first failed
	// delivery is GiveUpAfter old (giveUpDue), the count JetStream's and the first failure the
	// record's, so a restart resets neither. None is defaultGiveUpDeliveries and
	// defaultGiveUpAfter, the production bound; a test shortens them, since it cannot wait an hour.
	GiveUpDeliveries int
	GiveUpAfter      time.Duration
	// RetentionMargin is how long before the stream would delete a message its next delivery must
	// come for the message not to be given up at once (retentionEnds); none is
	// defaultRetentionMargin.
	RetentionMargin time.Duration
	// WakeOutbox wakes the outbox lane that runs kind for issue once a give-up's transaction has
	// committed a notice of it (the controller's intake-gave-up notice, which each give-up
	// statement of the record counts it in), as the daemon's records wake a lane for every row
	// they write. None (a test) wakes nothing, and the outbox's sweep finds the row.
	WakeOutbox func(issue string, kind record.OutboxKind)
	// HandlerLimit is how long one message's handling may run before it is cut. A caller that
	// sets none gets HandlerLimitFor(AckWait), which gives one AckWait to each bounded read a
	// fact may make (boundedReadsPerFact names them) and one window more for the part nothing
	// bounds, ApplyFact's advisory-lock wait and its transaction, and never answers below
	// defaultHandlerLimit. Production sets none, so the daemon's worker_rpc_timeout_seconds,
	// which it passes as AckWait, decides it; tests set a short one. There is no legion.yaml key
	// for it. The cut cancels the handling's context, and keepInProgress runs on that context,
	// so intake stops reporting the message in progress at the limit. The handler returns once
	// its running step honours the cancelled context, which every step today, a pgx call or a
	// bounded HTTP read, does at once. Only then does consumeMessage write the cut warning and
	// nak the message at the delay its delivery count earns (nakDelay). Nothing reaches this
	// consumer while the handler runs, because the fetch batch is one (the first bullet below), so
	// JetStream sends the message again, and its delivered count rises, no sooner than that
	// return: one nak delay after the nak, or at the consumer's next pull where the step held the
	// handler past about one AckWait after the limit, whichever the server takes first. A step
	// that ignored its context would hold the message, and the warning, for the whole of its own
	// run.
	//
	// This comment is where the delivery mechanism is written whole, in the four parts
	// measured for dispatch://INFRA-1113. Every other site in this package that states the
	// mechanism points here and states none of its own: each keeps its own window, its own
	// measurement and its own point, and nothing more. Two sites are the exception, because
	// they are where the mechanism was measured: the file comment of ackprogress_test.go and
	// the second-delivery comment of cutcontext_test.go.
	//
	//   - The fetch batch of one defers a second delivery while the handler runs. This consumer
	//     asks for one message at a time (consumerFetchBatch as jetstream.PullMaxMessages in
	//     consumeConsumer), and nats.go v1.55.0 calls the consume callback and only then
	//     checkPending (jetstream/pull.go:291-295), which sends the next pull, so no pull is
	//     outstanding while a handler runs and nothing reaches this consumer. A reconnect, which
	//     pulls again, is the one exception.
	//   - The keeper prevents a second delivery while its reports reach the server before the
	//     window lapses. keepInProgress (ackprogress.go) reports the message in progress every
	//     third of AckWait, and each report the server gets inside the window starts that window
	//     again, so a handling whose every report and whose acknowledgement arrive in time is
	//     never made due again. Measured at a 200 ms window: 21 messages whose handler ran past
	//     the window were never delivered again (ackprogress.go, the comment on what the
	//     progress signal makes silent), and
	//     TestAFactHeldPastItsAcknowledgementWindowIsDeliveredOnceAndPreparedOnce asserts that
	//     prevention against a control that is delivered twice. The keeper promises nothing when
	//     one report is late.
	//   - A late signal lets the message fall due again. A late report lets it fall due while
	//     the handler still runs; a late acknowledgement, which goes out only after the
	//     handler's return and stop(), lets it fall due after that return.
	//   - A message that fell due is delivered again, and that redelivery races the
	//     acknowledgement or nak that the same return sends, which the server works on separate
	//     queues, o.ackMsgs and o.nextMsgReqs. Either side can win that race. Each measurement
	//     is of one condition: with the keeper removed, the redelivery reached the consumer in
	//     12 runs of 20 (the file comment of ackprogress_test.go); with a step that ignored its
	//     cancelled context and held the message past the window, it won all 15 runs on an idle
	//     machine and lost to the nak only under load (the second-delivery comment of
	//     cutcontext_test.go). Neither is the rate under a keeper whose reports arrive in time,
	//     nor under a cut whose step honours its cancelled context while its reports and its nak
	//     all reach the server inside the window: the message then never falls due, and the nak
	//     alone decides when it comes back. An acknowledgement the server works first takes the
	//     message out of its redelivery queue; a nak worked first takes it out and resets its
	//     timer, so the redelivery comes one nak delay later instead (nats-server 2.10.29
	//     server/consumer.go).
	HandlerLimit time.Duration
	Logger       *slog.Logger
	// Now is the clock Consumers reads when it records a consumer opened or a message handled,
	// and when Lag measures a stall and the oldest waiting message's age; nil is time.Now.
	Now func() time.Time
	// ReviewPermission answers whether review's author has write access or higher to its
	// repository, which is what lets a review decide a review round
	// (PullRequestReview.AuthorCanWrite). The workflow decides inside a transaction and performs no
	// I/O, so the answer is read here, before the fact is applied, only for a review that decides
	// (PullRequestReview.Decides) and has an author, and within AckWait, which bounds this one read
	// and not the delivery (the delivery mechanism: HandlerLimit's comment above), and
	// HandlerLimit is what ends a handling that never returns. The bound here is what keeps one
	// slow GitHub answer from holding the fact. An author GitHub gives no write access is false;
	// a lookup that fails is an error, and the message is retried, after the nak delay its
	// delivery count earns (nakDelay) or the longer wait a RetryLater names, rather than applied
	// with a permission nobody read. No resolver (a test, or a daemon without one) leaves every
	// review's AuthorCanWrite false, so only the review App's own reviews decide.
	ReviewPermission func(ctx context.Context, review PullRequestReview) (bool, error)
	// ReviewBody restores a review-App review's full body from GitHub when Envoy's normalizer
	// capped it (PullRequestReview.BodyTruncated), since the capped body can cut the trailing
	// Legion footer the workflow reads to tell the reviewer's review from any other review-App
	// session's (PullRequestReview.LegionSession). It is read here, before the fact is applied,
	// within AckWait, the same bound on the one read rather than on the delivery (ReviewPermission),
	// and only for a review the review App submitted, with an id and a truncated body
	// (resolveReviewBody); a failed read is returned, and the message is retried the same way a
	// failed ReviewPermission read is. No resolver (a test, or a daemon without one) leaves every
	// truncated review's body capped.
	ReviewBody func(ctx context.Context, review PullRequestReview) (string, error)
	// PrepareRepository readies what the workflow reads in memory of the repository a Dispatch
	// issue event resolves to (DispatchIssue.ResolvedRepo), before the fact is applied, within
	// AckWait, which bounds this one preparation rather than the delivery (ReviewPermission), and
	// returns the fact to apply: the workflow performs no I/O, and takes the repository
	// and its default branch when it first records an issue, so a retained event's missing
	// repository (ResolvedRepoMissing) is filled here. A failed preparation is retried after the
	// nak delay (nakDelay) rather than applied without it. No preparer (a test) applies the fact as
	// decoded.
	PrepareRepository func(ctx context.Context, issue DispatchIssue) (DispatchIssue, error)
	// PrepareArtifact readies what the workflow reads of the issue a Dispatch review event is on
	// (DispatchArtifact.Issue and StatusChangedSeq), before the fact is applied, within AckWait,
	// which bounds this one preparation rather than the delivery (ReviewPermission), and returns
	// the fact to apply: the workflow performs no I/O, and decides from Dispatch's view of the issue
	// and its event log whether a person's approval of a parked labelled root's primary document
	// queues that root, so the view is read here, for a person's approval that is not a carried
	// one, and the log for such an approval that the view shows can queue its root and that a
	// sequence places (DispatchArtifact.NeedsEventLog). A failed preparation is retried after the
	// nak delay (nakDelay) rather than applied without it. No preparer (a test) applies the fact
	// as decoded, with no view, which queues nothing.
	PrepareArtifact func(ctx context.Context, artifact DispatchArtifact) (DispatchArtifact, error)
}

// RetryLater is an error that asks for the delivery to be nacked with a delay of After, whole, or
// of the nak delay its delivery count earns (nakDelay) when that is longer (retryDelay). The
// daemon's preparations return one when a fact must wait for something outside the daemon, such
// as GitHub's rate limit, a review App token GitHub has not yet accepted, or a repository mapping
// that is being read again (internal/daemon's repositories.go, review_body.go and
// review_permission.go). The workflow returns one, with Waiting set, when a listener's wake report
// finds its claim in a release that has not ended (workflow's listenerWakeInRelease).
//
// Waiting marks a retry that is expected rather than a failure: nakResolve logs it at INFO, and
// every other retry at WARN. A wait that lasts minutes would otherwise write a WARN line each
// delay, and those lines would hide the one WARN that says a wake was dropped. Its delay does
// not grow with the delivery count: it is After, or NakDelay when that is longer, at every
// delivery, so the fact is applied again as soon as the wait it names is over.
type RetryLater struct {
	After   time.Duration
	Waiting bool
	Err     error
}

func (r *RetryLater) Error() string { return r.Err.Error() }
func (r *RetryLater) Unwrap() error { return r.Err }

// Consumers are this project's three durable JetStream consumers, created before intake runs so a
// daemon whose stream is missing refuses to boot instead of booting with no intake. repos is the
// set GitHub intake hears and decodes, which SetRepositories replaces under mu. pool is the
// Postgres every fact is applied on and every consumer's position is kept in (consumer_positions).
// progress is, per durable consumer, what JetStream does not keep: when this daemon opened it and
// when it last handled a message (Lag). js is the JetStream they were opened on, where each read of
// the stream's info opens a handle of its own (DispatchTarget, createConsumer); stream is the
// handle every other call shares. maxAge is how long the stream keeps a message, its own MaxAge (0
// for ever), which the early give-up reads (retentionEnds). remade is the open failures of the
// consumers made again in this boot (remadeFailures). sweepEvery is the failure sweep's period,
// failureSweepEvery, which a test shortens.
type Consumers struct {
	spec     ConsumerSpec
	pool     store.TxPool
	js       jetstream.JetStream
	stream   jetstream.Stream
	dispatch jetstream.Consumer
	github   jetstream.Consumer
	// wake is the durable on the Envoy listener's wake reports (legionWakeSubject): a message
	// published to a role topic of a released pod, a message sent to the agent subject of a
	// released session, a message on a topic a released session follows, and the listener's own
	// `listener_ready`. It is a durable of its own because every daemon consumes the subject:
	// the listener does not know which daemon owns a session, so each reads every report and
	// acts only on a claim of its own. A role report of another project decodes to no fact
	// (decodeListenerWake). A report that finds its own claim live in a release that has not
	// ended is sent back and applied again after its delay (RetryLater, Waiting), and one
	// that finds its claim released wakes it.
	wake jetstream.Consumer

	progress struct{ dispatch, github, wake *consumerProgress }

	maxAge     time.Duration
	remade     *remadeFailures
	sweepEvery time.Duration

	stageTiming *stageSample

	mu    sync.Mutex
	repos []ghrepo.Repository
}

// OpenConsumers creates or updates this project's Dispatch, GitHub and listener-wake durable
// consumers. A consumer created here for the first time starts at the next message, so a first
// daemon on a stream that already holds history (production keeps 72 hours of it) does not replay
// it into admission. Boot opens the consumers before it reads its Dispatch listing, so the listing
// covers the state before them and the consumers everything published since, including what lands
// while the listing is read. A consumer that exists keeps its position and the policy that created
// it, and takes the rest of this boot's configuration. A consumer that applied messages before and
// is now missing starts at the last one it applied (openConsumer). pool is required: it is where
// facts are applied and positions kept.
//
// Once the three are open, it deletes the consumers its earlier releases made for this project and
// this one no longer opens (deletePreviousConsumers, previousConsumerNames). A delete that fails,
// which a daemon whose NATS user lacks the grant for it meets at every start, is logged and does
// not stop the start. The deletes come after the opens, not before them: NATS keeps a refused
// delete as the connection's last error, and boot names that error as the cause of a failure of
// this call (natsauth.WithLastError), so a refusal sent before an open that then failed would be
// named as the open's cause. Nothing here fails after the deletes.
//
// A NATS server that can skip a message on a consumer filtering on a wildcard and a literal at the
// same token is refused before any consumer is opened, naming its version and the fixed releases
// (envoy's natsversion.ConnectedRefusal, the rule the listener refuses one by): the stream is the
// listener's, whose session consumers filter so and need such a server. The daemon's boot ends on
// the error.
// The version is decided on one the connection reports: a connection reconnecting or draining when
// the boot reaches this is looked at again, within ctx (the boot attempt's 30 s bootTimeout, the
// bound the stream lookup after this has), and is never read as a server of no version.
func OpenConsumers(ctx context.Context, js jetstream.JetStream, pool store.TxPool, spec ConsumerSpec) (*Consumers, error) {
	if pool == nil {
		return nil, errors.New("intake consumers need the Postgres pool facts are applied on")
	}
	if err := natsversion.ConnectedRefusal(ctx, js.Conn()); err != nil {
		return nil, fmt.Errorf("open the intake consumers: %w", err)
	}
	spec, err := normalizedSpec(spec)
	if err != nil {
		return nil, err
	}
	stream, err := js.Stream(ctx, notificationStream)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", notificationStream, err)
	}

	remade := &remadeFailures{}
	dispatch, err := openConsumer(ctx, js, stream, pool, spec, remade, dispatchConsumerConfig(spec, nil))
	if err != nil {
		return nil, fmt.Errorf("open the Dispatch durable consumer: %w", err)
	}
	github, err := openConsumer(ctx, js, stream, pool, spec, remade, githubConsumerConfig(spec, spec.Repositories))
	if err != nil {
		return nil, fmt.Errorf("open the GitHub durable consumer: %w", err)
	}
	wake, err := openConsumer(ctx, js, stream, pool, spec, remade, jetstream.ConsumerConfig{
		Durable:       wakeConsumerName(spec.Project),
		FilterSubject: legionWakeSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       spec.AckWait,
	})
	if err != nil {
		return nil, fmt.Errorf("open the listener wake durable consumer: %w", err)
	}
	consumers := &Consumers{spec: spec, pool: pool, js: js, stream: stream, dispatch: dispatch, github: github, wake: wake,
		maxAge: stream.CachedInfo().Config.MaxAge, remade: remade, sweepEvery: failureSweepEvery, repos: slices.Clone(spec.Repositories)}
	consumers.stageTiming = newStageSample(spec.Project, spec.Logger)
	opened := spec.Now()
	consumers.progress.dispatch = &consumerProgress{name: dispatchConsumerName(spec.Project), opened: opened}
	consumers.progress.github = &consumerProgress{name: githubConsumerName(spec.Project), opened: opened}
	consumers.progress.wake = &consumerProgress{name: wakeConsumerName(spec.Project), opened: opened}
	deletePreviousConsumers(ctx, stream, spec)
	return consumers, nil
}

// previousConsumerDeleteBound bounds the delete of one earlier release's consumer
// (deletePreviousConsumers). NATS answers a publish it refuses with an asynchronous -ERR alone, so
// the delete of a daemon whose user lacks its grant never answers. Without this bound such a
// delete would hold every start to the end of the boot attempt's 30 s bootTimeout, the bound
// OpenConsumers runs in; with it, the refusal costs each start this much.
const previousConsumerDeleteBound = 2 * time.Second

// deletePreviousConsumers deletes from stream each consumer an earlier release of the daemon made
// for spec.Project that this release no longer opens (previousConsumerNames). Each delete is one
// CONSUMER.DELETE request of that name and nothing before it: no list or info call, which a
// daemon's user may be refused while it holds the delete of exactly these names. A delete JetStream
// answers with 10014, consumer not found, is done: the consumer is gone already, as it is at every
// start after the one that deleted it. A delete cut by a cancel of ctx logs nothing and ends the
// deletes: the daemon stops, and its next start sends them again. A delete not answered in time,
// within previousConsumerDeleteBound or before ctx's own deadline, whichever comes first, is
// logged at warn with the consumer, the delete's subject, the bound and the error, saying that a
// NATS that is only slow may still delete the consumer: every delete the user's grant lacks is
// one, since NATS refuses it without an answer. Any other failure is logged at warn with the
// consumer, the subject and the error. Either way the start goes on: the consumer holds nothing
// this release reads, and the next start sends the delete again.
func deletePreviousConsumers(ctx context.Context, stream jetstream.Stream, spec ConsumerSpec) {
	for _, name := range previousConsumerNames(spec.Project) {
		deleting, cancel := context.WithTimeout(ctx, previousConsumerDeleteBound)
		err := stream.DeleteConsumer(deleting, name)
		cancel()
		switch {
		case err == nil:
			spec.Logger.Info("intake: an earlier release's durable consumer is deleted", "consumer", name)
		case errors.Is(err, jetstream.ErrConsumerNotFound):
		case errors.Is(ctx.Err(), context.Canceled):
			return
		case errors.Is(err, context.DeadlineExceeded):
			spec.Logger.Warn("intake: an earlier release's durable consumer's delete was not answered in time, and the daemon starts: NATS does not answer a delete the daemon's NATS user lacks the grant for, and a NATS that is only slow may still delete the consumer; the next start sends the delete again",
				"consumer", name, "subject", consumerDeleteSubject(name), "bound", previousConsumerDeleteBound, "error", err)
		default:
			spec.Logger.Warn("intake: an earlier release's durable consumer could not be deleted, and the daemon starts; the next start sends the delete again",
				"consumer", name, "subject", consumerDeleteSubject(name), "error", err)
		}
	}
}

// consumerDeleteSubject is the JetStream API subject of the delete of the notification stream's
// consumer name: the one request deletePreviousConsumers sends for it, and the subject a NATS
// user's grant names to allow that delete.
func consumerDeleteSubject(name string) string {
	return "$JS.API.CONSUMER.DELETE." + notificationStream + "." + name
}

func dispatchConsumerConfig(spec ConsumerSpec, projects []string) jetstream.ConsumerConfig {
	keys := append(slices.Clone(projects), spec.Project)
	slices.Sort(keys)
	filters := []string{"notifications.dispatch.issue.>"}
	for _, project := range slices.Compact(keys) {
		filters = append(filters, projectUpdatedSubject(project))
	}
	return jetstream.ConsumerConfig{
		Durable:        dispatchConsumerName(spec.Project),
		FilterSubjects: filters,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        spec.AckWait,
	}
}

// SetRankProjects sets which project updates the Dispatch durable hears besides its own.
// It keeps the durable's cursor. A refused update leaves the current filters unchanged.
func (c *Consumers) SetRankProjects(ctx context.Context, projects []string) error {
	for _, project := range projects {
		if !claim.IsProjectKey(project) {
			return fmt.Errorf("Dispatch intake cannot hear project key %q", project)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	dispatch, err := openConsumer(ctx, c.js, c.stream, c.pool, c.spec, c.remade, dispatchConsumerConfig(c.spec, projects))
	if err != nil {
		return fmt.Errorf("update the Dispatch durable consumer's rank projects: %w", err)
	}
	c.dispatch = dispatch
	return nil
}

func githubConsumerConfig(spec ConsumerSpec, repositories []ghrepo.Repository) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:        githubConsumerName(spec.Project),
		FilterSubjects: githubFilters(repositories),
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        spec.AckWait,
	}
}

// SetRepositories replaces the repositories GitHub intake hears: the GitHub consumer's filters,
// then, once JetStream has taken them, the set the decoder accepts an event's repository from. Both
// change under one lock every decode reads the set under, so no event is decoded against the one
// while the consumer filters on the other: an event of a repository added here is decoded from the
// moment the consumer delivers it, and one of a repository taken out is acknowledged untouched. An
// update JetStream refuses changes neither, so the caller can retry it. No repository is a daemon
// that serves none yet (githubHearsNoRepository); a zero one is refused.
func (c *Consumers) SetRepositories(ctx context.Context, repositories []ghrepo.Repository) error {
	if slices.ContainsFunc(repositories, ghrepo.Repository.IsZero) {
		return fmt.Errorf("GitHub intake cannot hear a zero repository")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	github, err := openConsumer(ctx, c.js, c.stream, c.pool, c.spec, c.remade, githubConsumerConfig(c.spec, repositories))
	if err != nil {
		return fmt.Errorf("update the GitHub durable consumer's repositories: %w", err)
	}
	c.repos, c.github = slices.Clone(repositories), github
	return nil
}

// repositories is the set GitHub intake hears now.
func (c *Consumers) repositories() []ghrepo.Repository {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.repos
}

// Records is what a replay and a discard of this project's give-ups read of the intake
// (NewGiveUps): the pool, the consumers' spec, and the repositories GitHub intake hears now.
func (c *Consumers) Records() Records {
	return Records{Pool: c.pool, Spec: c.spec, Repositories: c.repositories}
}

// openConsumer updates the durable consumer config names, keeping the start position it was created
// with (JetStream refuses to change it), or creates it. A consumer created where pool keeps a
// position for it (recordStreamPosition) starts at that position's stream time, so the messages
// published while it was missing are delivered; the one at that time, which it applied, is
// delivered again and dropped as a duplicate (processed_events). The start is logged; one older
// than the stream's first message (the stream keeps 72 hours) is warned of too. The position moves
// only when a fact is applied or a message is given up, never for a message acknowledged without a
// transaction, so on a quiet project an old position is no sign of loss: the messages between it
// and the stream's first may have been handled by the consumer before it went missing, or may have
// been missed. The daemon applied none of them, and nothing replays them. A consumer with no
// position starts at the next message.
func openConsumer(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, pool store.TxPool, spec ConsumerSpec, remade *remadeFailures, config jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	existing, err := stream.Consumer(ctx, config.Durable)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return createConsumer(ctx, js, stream, pool, spec, remade, config)
	}
	if err != nil {
		return nil, err
	}
	created := existing.CachedInfo().Config
	config.DeliverPolicy, config.OptStartSeq, config.OptStartTime = created.DeliverPolicy, created.OptStartSeq, created.OptStartTime
	return stream.UpdateConsumer(ctx, config)
}

// createConsumer creates the missing durable consumer config names, at its stored position when
// pool keeps one and at the next message otherwise (openConsumer). The stream's info it reads for
// a stored position comes through a handle of its own on js, as DispatchTarget's does, and never
// through stream, which other goroutines share. A consumer made at its stored position delivers
// again the messages after it, each with a delivery count of 1, so the open failures it had are
// read into remade as it is made, for their success to delete (remadeFailures). One made at the
// next message delivers none of them again, and the sweep gives up those it moved past.
func createConsumer(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, pool store.TxPool, spec ConsumerSpec, remade *remadeFailures, config jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	logger := spec.Logger
	start, stored, err := storedStreamTime(ctx, pool, config.Durable)
	if err != nil {
		return nil, err
	}
	if !stored {
		config.DeliverPolicy = jetstream.DeliverNewPolicy
		return stream.CreateConsumer(ctx, config)
	}
	if err := readRemadeFailures(ctx, pool, spec.Project, config.Durable, remade); err != nil {
		return nil, err
	}
	fresh, err := js.Stream(ctx, notificationStream)
	if err != nil {
		return nil, fmt.Errorf("read %s info: %w", notificationStream, err)
	}
	info := fresh.CachedInfo()
	config.DeliverPolicy, config.OptStartTime = jetstream.DeliverByStartTimePolicy, &start
	consumer, err := stream.CreateConsumer(ctx, config)
	if err != nil {
		return nil, err
	}
	logger.Info("intake: a missing durable consumer is created at the last message it applied",
		"consumer", config.Durable, "start", start.UTC().Format(time.RFC3339Nano))
	// The stored time keeps microseconds; the stream's, nanoseconds. A start at the stream's first
	// message itself is not before it.
	if first := info.State.FirstTime; start.Before(first.Truncate(time.Microsecond)) {
		logger.Warn("intake: a missing durable consumer's last applied message is older than the stream's first message; events published between may have been missed: the daemon applied none of them, and nothing replays them, so an issue one of them would have moved waits for its next event",
			"consumer", config.Durable, "start", start.UTC().Format(time.RFC3339Nano), "stream_first", first.UTC().Format(time.RFC3339Nano))
	}
	return consumer, nil
}

// DispatchTarget is the notification stream's own current last sequence, read fresh from
// JetStream. Boot reads it after Reconcile's own Dispatch listing (not before: a message
// published between an earlier read and the listing would be in the listing but not counted),
// so any record the listing shows behind Dispatch's log is caught up only once the Dispatch
// consumer's ack floor reaches this position — a stream position, not a per-issue or per-message
// count, so it needs no correction for redelivery, a nak, or messages the consumer's filter never
// matches. It reads through a handle of its own (js.Stream: one STREAM.INFO request, the handle's
// cached info that answer) rather than c.stream.Info: nats.go's Info writes the handle's cached
// info under no lock, and the refresher's recovery reads the target while a SetRepositories on
// another goroutine can read the stream's info (createConsumer), so reads on the shared handle
// raced (the race detector's find in the daemon's boot-listing test). A fresh handle shares
// nothing with another read.
func (c *Consumers) DispatchTarget(ctx context.Context) (int64, error) {
	stream, err := c.js.Stream(ctx, notificationStream)
	if err != nil {
		return 0, fmt.Errorf("read notification stream info: %w", err)
	}
	return int64(stream.CachedInfo().State.LastSeq), nil
}

// DispatchPosition is the Dispatch consumer's own current position, read fresh from JetStream:
// the measurement Reconcile holds against DispatchTarget (DispatchConsumerPosition.Reached). It
// reads through a handle of its own (stream.Consumer: one CONSUMER.INFO request, the handle's
// cached info that answer) rather than c.dispatch.Info: nats.go's Info writes the handle's cached
// info under no lock and Run's Consume reads it as it starts, so a position read while Run starts
// raced on the shared handle (the race detector's find in the daemon's retained-event test), and a
// fresh handle shares nothing with the one Run consumes. Nothing here may wait for Run instead:
// the boot's reconcile reads the position before Run starts, and pollHoldRelease beside it.
//
// Idle is the stream's store's answer, not the consumer's counts alone. nats-server answers a
// publish once it has stored the message, and only then queues the message for the stream's
// consumers, where a goroutine of the stream's own adds it to each matching consumer's pending
// count (v2.15.1: stream.go processJetStreamMsgWithBatch sends the PubAck, then pushes to sigq;
// signalConsumersLoop calls consumer.processStreamSignal, which raises npc). Until that goroutine
// runs, CONSUMER.INFO counts the message neither pending nor awaiting an ack, so a reading taken
// just after the publish answered read idle while the message waited on the stream, and Reconcile
// decided at once a key that message would still change. So when the counts say nothing waits,
// the reading asks the store for the first message after the consumer's delivered sequence on its
// filter subjects (firstStoredAfter), within consumerOldestBound, and a message there is waiting
// whatever the counts say.
//
// That read can fail: its bound passes on a loaded server, or the daemon's user lacks the
// stored-message get (STREAM.MSG.GET, which NATS refuses by not answering, so it too ends at the
// bound). DispatchPosition, the reading pollHoldRelease takes on its ticker, then keeps the
// counts' idle, which is what every reading was before this get, and says so at Warn: a daemon
// without the grant must still release its holds, and the poller reads again at its next tick.
// ReconcilePosition, the reading a reconcile decides on at once, reads such a failure as not idle
// instead (unconfirmed), so the keys a listing shows behind their log stay held until the poller
// releases them.
func (c *Consumers) DispatchPosition(ctx context.Context) (DispatchConsumerPosition, error) {
	position, unconfirmed, err := c.dispatchPosition(ctx)
	if err != nil {
		return DispatchConsumerPosition{}, err
	}
	if unconfirmed != nil {
		c.spec.Logger.Warn("intake: the Dispatch consumer's next stored message could not be read, so its idle is its own count alone, which can miss a message the server stored and has not counted yet; the read's bound passed, on a loaded NATS server or because the daemon's NATS user lacks $JS.API.STREAM.MSG.GET."+notificationStream,
			"consumer", dispatchConsumerName(c.spec.Project), "error", unconfirmed)
	}
	return position, nil
}

// ReconcilePosition is DispatchPosition for a reconcile, which decides on the reading at once:
// a counted idle the store could not confirm reads as not idle.
func (c *Consumers) ReconcilePosition(ctx context.Context) (DispatchConsumerPosition, error) {
	position, unconfirmed, err := c.dispatchPosition(ctx)
	if err != nil {
		return DispatchConsumerPosition{}, err
	}
	if unconfirmed != nil {
		position.Idle = false
		c.spec.Logger.Warn("intake: the Dispatch consumer's next stored message could not be read, so a reconcile reads the consumer as not idle and holds the keys its listing shows behind their log; the read's bound passed, on a loaded NATS server or because the daemon's NATS user lacks $JS.API.STREAM.MSG.GET."+notificationStream,
			"consumer", dispatchConsumerName(c.spec.Project), "error", unconfirmed)
	}
	return position, nil
}

// dispatchPosition is the reading DispatchPosition and ReconcilePosition share: the position, and
// the store read's error when the counts said idle and the store could not confirm it
// (unconfirmed, in which case position.Idle is the counts').
func (c *Consumers) dispatchPosition(ctx context.Context) (position DispatchConsumerPosition, unconfirmed, err error) {
	consumer, err := c.stream.Consumer(ctx, dispatchConsumerName(c.spec.Project))
	if err != nil {
		return DispatchConsumerPosition{}, nil, fmt.Errorf("read Dispatch consumer info: %w", err)
	}
	info := consumer.CachedInfo()
	position = DispatchConsumerPosition{
		AckFloorStream: int64(info.AckFloor.Stream),
		Idle:           info.NumPending == 0 && info.NumAckPending == 0,
	}
	if !position.Idle {
		return position, nil, nil
	}
	read, cancel := context.WithTimeout(ctx, consumerOldestBound)
	defer cancel()
	waiting, err := c.firstStoredAfter(read, info, info.Delivered.Stream)
	if err != nil {
		if ctx.Err() != nil {
			return DispatchConsumerPosition{}, nil, fmt.Errorf("read the Dispatch consumer's next stored message: %w", err)
		}
		return position, err, nil
	}
	position.Idle = waiting == nil
	return position, nil, nil
}

const (
	// consumerLagBound bounds one consumer's Lag read: the state route waits on it, so a NATS server
	// that does not answer costs a state read two seconds and an unavailable line, not the
	// request's life.
	consumerLagBound = 2 * time.Second
	// consumerOldestBound bounds the read of one consumer's oldest waiting message, all its
	// STREAM.MSG.GET together, from when the consumer's info answered. A NATS server that refuses a
	// publish answers only with an asynchronous -ERR, so a get the daemon's user lacks the grant
	// for never answers and waits this bound out; it ends within consumerLagBound, so the waiting
	// count and stalled flag the info gave are still the consumer's answer.
	consumerOldestBound = time.Second
	// consumerStallAfter is how long a consumer with messages waiting may go without handling one
	// before Lag calls it stalled: a healthy consumer handles a message in well under a second, and
	// a stalled one holds every event behind the message it is stuck on.
	consumerStallAfter = 60 * time.Second
)

// ConsumerLag is one durable consumer's lag as Lag reads it.
//
// Waiting is the messages the consumer has not handled, JetStream's NumPending (not yet delivered)
// plus NumAckPending (delivered and not yet acknowledged); it counts the messages the daemon will
// acknowledge without a transaction at decode too. OldestAt is the stream time of the oldest of
// them, the first message after the consumer's ack floor on one of its filter subjects, and
// OldestAge how long before the read it was stored; both are zero when nothing waits, and when that
// message could not be read. LastHandledAt is when this daemon last handled a message of the
// consumer — acknowledged it, or terminated it once a give-up record of it committed, with
// JetStream taking either — and is zero before the first; a nak is not handled. Stalled is true
// when messages wait and none was handled
// for consumerStallAfter, counted from the consumer's open while none has been.
//
// Unavailable names what NATS did not answer or refused: `read the consumer's info: <error>` when
// CONSUMER.INFO failed, and then Waiting is 0 and Stalled false, since neither is known; `read the
// oldest waiting message: <error>` when only the stored-message read (STREAM.MSG.GET) failed, and
// then Waiting and Stalled stand and OldestAt is zero. Empty when every read answered.
type ConsumerLag struct {
	Name          string
	Waiting       uint64
	OldestAt      time.Time
	OldestAge     time.Duration
	LastHandledAt time.Time
	Stalled       bool
	Unavailable   string
}

// consumerProgress is what Lag needs of one durable consumer that JetStream does not keep: when
// this daemon opened it (OpenConsumers) and when it last handled a message of it (Run). Run's
// consumer loop writes handled while a state read reads it, so it is kept under mu.
type consumerProgress struct {
	name   string
	opened time.Time

	mu      sync.Mutex
	handled time.Time
}

func (p *consumerProgress) handle(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handled = at
}

func (p *consumerProgress) lastHandled() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.handled
}

// Lag is the lag of the Dispatch, GitHub and listener-wake durable consumers, in
// that order (ConsumerLag), read fresh from JetStream: per consumer one CONSUMER.INFO and, while
// messages wait, one STREAM.MSG.GET per filter subject for the first message at or after the
// sequence above its ack floor on that subject, the smallest sequence's time being the oldest; a
// message at that sequence ends the reads, since no filter can give an older one. The consumers
// the same time, each within consumerLagBound of its own, and each consumer's gets within
// consumerOldestBound of their own, so a read that does not answer costs only its own consumer
// its answer: never another consumer's info, nor its own consumer's waiting count.
// Each consumer's info is read through a handle of its own, as DispatchPosition reads, so nothing
// races Run's. A read that fails or runs out of its bound is that consumer's Unavailable; Lag
// itself never fails, so the state that shows it is still served.
func (c *Consumers) Lag(ctx context.Context) []ConsumerLag {
	progress := []*consumerProgress{c.progress.dispatch, c.progress.github, c.progress.wake}
	lags := make([]ConsumerLag, len(progress))
	var reads sync.WaitGroup
	for i, consumer := range progress {
		reads.Go(func() { lags[i] = c.lagOf(ctx, consumer) })
	}
	reads.Wait()
	return lags
}

// lagOf reads one consumer's lag (Lag) within consumerLagBound, its oldest waiting message within
// consumerOldestBound of the info's answer.
func (c *Consumers) lagOf(ctx context.Context, progress *consumerProgress) ConsumerLag {
	ctx, cancel := context.WithTimeout(ctx, consumerLagBound)
	defer cancel()
	handled := progress.lastHandled()
	lag := ConsumerLag{Name: progress.name, LastHandledAt: handled}
	consumer, err := c.stream.Consumer(ctx, progress.name)
	if err != nil {
		lag.Unavailable = "read the consumer's info: " + err.Error()
		return lag
	}
	info := consumer.CachedInfo()
	lag.Waiting = info.NumPending + uint64(info.NumAckPending)
	if lag.Waiting == 0 {
		return lag
	}
	now := c.spec.Now()
	since := handled
	if since.IsZero() {
		since = progress.opened
	}
	lag.Stalled = now.Sub(since) >= consumerStallAfter
	read, cancelRead := context.WithTimeout(ctx, consumerOldestBound)
	defer cancelRead()
	oldest, err := c.oldestWaiting(read, info)
	if err != nil {
		lag.Unavailable = "read the oldest waiting message: " + err.Error()
		return lag
	}
	if !oldest.IsZero() {
		lag.OldestAt, lag.OldestAge = oldest, now.Sub(oldest)
	}
	return lag
}

// oldestWaiting is the stream time of the first message after info's ack floor on any of its
// consumer's filter subjects (firstStoredAfter), or zero when the stream holds none (the stream's
// MaxAge removed it since the info was read).
func (c *Consumers) oldestWaiting(ctx context.Context, info *jetstream.ConsumerInfo) (time.Time, error) {
	oldest, err := c.firstStoredAfter(ctx, info, info.AckFloor.Stream)
	if err != nil || oldest == nil {
		return time.Time{}, err
	}
	return oldest.Time, nil
}

// firstStoredAfter is the first message the stream stores after sequence after on any of info's
// consumer's filter subjects, one STREAM.MSG.GET per filter, or nil when it stores none. A message
// at the sequence right after is the first any filter can give, so the filters after it are not
// read.
func (c *Consumers) firstStoredAfter(ctx context.Context, info *jetstream.ConsumerInfo, after uint64) (*jetstream.RawStreamMsg, error) {
	filters := slices.Clone(info.Config.FilterSubjects)
	if info.Config.FilterSubject != "" {
		filters = append(filters, info.Config.FilterSubject)
	}
	var first *jetstream.RawStreamMsg
	for _, filter := range filters {
		message, err := c.stream.GetMsg(ctx, after+1, jetstream.WithGetMsgSubject(filter))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if first == nil || message.Sequence < first.Sequence {
			first = message
		}
		if first.Sequence == after+1 {
			break
		}
	}
	return first, nil
}

// Run consumes the three durable consumers until ctx ends, and returns the error of the one that
// stops first. Every decoded fact enters ApplyFact on the consumers' pool; a committed transaction
// is acknowledged, a rolled-back transaction is nacked with a delay that grows with each delivery
// until the bound gives the message up, a message that does not decode is given up at its first
// delivery, and a committed refusal is logged then acknowledged; a give-up is terminated once its
// record commits (consumeMessage). Beside the consumers it runs the failure sweep every
// sweepEvery (failureSweep). Each message acknowledged or terminated is recorded as its consumer's
// last handled (Lag). The Dispatch consumer's own position, and admission's hold on it, are the
// daemon's boot-owned concern (workflowRuntime.pollHoldRelease), not intake's: this loop knows
// nothing about either.
func (c *Consumers) Run(ctx context.Context, handlers ...Handler) error {
	c.stageTiming.start()
	defer c.stageTiming.stop()
	c.mu.Lock()
	dispatch, github := c.dispatch, c.github
	c.mu.Unlock()
	group, consumeContext := errgroup.WithContext(ctx)
	group.Go(func() error {
		return c.consumeConsumer(consumeContext, dispatch, c.progress.dispatch, &c.stageTiming.consumers[0], handlers)
	})
	group.Go(func() error {
		return c.consumeConsumer(consumeContext, github, c.progress.github, &c.stageTiming.consumers[1], handlers)
	})
	group.Go(func() error {
		return c.consumeConsumer(consumeContext, c.wake, c.progress.wake, &c.stageTiming.consumers[2], handlers)
	})
	group.Go(func() error {
		return c.sweepFailures(consumeContext)
	})
	return group.Wait()
}

// consumeConsumer works through one durable consumer's messages, asking JetStream for
// consumerFetchBatch of them at a time (jetstream.PullMaxMessages), which is what leaves each
// message's acknowledgement window to that message's own work; the constant says why. Each
// message handled is recorded in progress at spec.Now. A message's metadata is parsed once here,
// for the lag watch and the handling both: the parse tokenizes the acknowledgement subject and
// allocates.
func (c *Consumers) consumeConsumer(ctx context.Context, consumer jetstream.Consumer, progress *consumerProgress, timing *consumerSample, handlers []Handler) error {
	lag := &lagWatch{consumer: consumer.CachedInfo().Name, logger: c.spec.Logger, now: time.Now}
	names := &issueNames{}
	dropped := newDroppedSettlements()
	consuming, err := consumer.Consume(func(message jetstream.Msg) {
		metadata, err := message.Metadata()
		if err != nil {
			metadata = nil
		}
		lag.observe(message, metadata)
		run := consumerRun{spec: c.spec, repositories: c.repositories(), pool: c.pool, maxAge: c.maxAge, names: names, remade: c.remade, dropped: dropped, timing: timing}
		if consumeMessage(ctx, message, metadata, run, handlers) {
			progress.handle(c.spec.Now())
		}
	}, jetstream.PullMaxMessages(consumerFetchBatch))
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		consuming.Stop()
		<-consuming.Closed()
		return nil
	case <-consuming.Closed():
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("durable consumer %s stopped unexpectedly", consumer.CachedInfo().Name)
	}
}

// issueNames counts, for one durable consumer, the issue events it read named in the old form and
// the ones whose name carries a key in neither form (subjectforms.IssueEventKey), while both forms
// are read (dispatch://INFRA-3862). A name in neither form is a fault: each is given up as a
// message that does not decode, its give-up line at ERROR carrying the running count. An old-form
// name is not: Dispatch publishes every issue event in the old
// form until its producers move, and every daemon hears every project's, so the first is logged at
// INFO at once and then at most one each issueNameLogEvery, each line with the running count, which
// is what tells an operator the old form is still read here without a line per event.
type issueNames struct {
	legacy, neither atomic.Uint64
	// legacyLogged is when the last old-form name was logged, in Unix nanoseconds of the consumer
	// spec's clock; zero before the first.
	legacyLogged atomic.Int64
}

// issueNameLogEvery is the most often an old-form issue name is logged (issueNames).
const issueNameLogEvery = time.Minute

// legacyRead counts one issue event named in the old form, read at now, and answers the running
// count and whether this one is due to be logged.
func (n *issueNames) legacyRead(now time.Time) (uint64, bool) {
	count := n.legacy.Add(1)
	last := n.legacyLogged.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < issueNameLogEvery {
		return count, false
	}
	return count, n.legacyLogged.CompareAndSwap(last, now.UnixNano())
}

// DroppedSettlementsKept is how many checks settlements each line that names a dropped settlement
// remembers having logged (RecentKeys): the consumer's for the decoder's refusals, by event id,
// and for a settlement of a pull request the daemon does not record, by identity, and the
// workflow engine's for the settlements it does not apply. One settlement delivered many times
// writes one line, and a settlement forgotten past this bound, or after a restart, one more
// (dispatch://INFRA-4135 R6).
const DroppedSettlementsKept = 4096

// NoRecordedPullRequestLine is the line that names a checks settlement dropped because no pull
// request the daemon records matches its repository and number. One cause has one message text,
// whichever layer finds it, so a reader matches the line without knowing which did: the consumer
// finds it before any transaction (handleMessage, recordedPullRequest), which is where nearly
// every such settlement ends, and workflow's checks finds a record gone by the time the fact is
// applied. Hence the workflow prefix on a line intake writes too: it is the workflow's verdict
// that the settlement has no pull request to apply to, read early.
const NoRecordedPullRequestLine = "workflow: a checks settlement was dropped: no pull request is recorded for it"

// SettlementIdentity is a checks settlement as the lines that name its drop key it: its pull
// request, and the head, generation and snapshot the listener's line that published it names.
type SettlementIdentity struct {
	Repo       string
	Number     int
	Head       string
	Generation int64
	Snapshot   string
}

// Identity is the settlement's identity.
func (c PullRequestChecks) Identity() SettlementIdentity {
	return SettlementIdentity{Repo: c.Repo, Number: c.Number, Head: c.HeadSHA, Generation: c.Generation, Snapshot: c.Snapshot}
}

// Attributes is the identity as the log attributes every drop line begins with.
func (s SettlementIdentity) Attributes() []any {
	return []any{"repo", s.Repo, "number", s.Number, "head", s.Head, "generation", s.Generation, "snapshot", s.Snapshot}
}

// RecentKeys is a set of the last keys added to it, at most its bound, the oldest forgotten first,
// and safe for use by several goroutines at once. A line written once per key remembers its keys
// in one, so what the line costs stays at the bound however many keys come: a key forgotten, or a
// set made again when its process starts, writes its line once more.
type RecentKeys[K comparable] struct {
	mu    sync.Mutex
	bound int
	held  map[K]struct{}
	// order is the keys held in the order they were added; once it holds bound keys it is a ring
	// whose oldest key is at next.
	order []K
	next  int
}

// NewRecentKeys is an empty set of at most bound keys, and of one at the least.
func NewRecentKeys[K comparable](bound int) *RecentKeys[K] {
	return &RecentKeys[K]{bound: max(bound, 1), held: map[K]struct{}{}}
}

// Add holds key and reports whether it was not held already. A key added to a full set takes the
// place of the oldest one held.
func (r *RecentKeys[K]) Add(key K) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, held := r.held[key]; held {
		return false
	}
	if len(r.order) < r.bound {
		r.order = append(r.order, key)
	} else {
		delete(r.held, r.order[r.next])
		r.order[r.next] = key
		r.next = (r.next + 1) % r.bound
	}
	r.held[key] = struct{}{}
	return true
}

// droppedSettlements is what one durable consumer remembers of the checks settlements whose drop
// it logged: the event ids of those the decoder refused (decodedMessage.Refused), and the
// identities of those of a pull request the daemon does not record (handleMessage). An event id
// and an identity are keys of two kinds, so each has a set of its own.
type droppedSettlements struct {
	refused    *RecentKeys[string]
	unrecorded *RecentKeys[SettlementIdentity]
}

func newDroppedSettlements() *droppedSettlements {
	return &droppedSettlements{refused: NewRecentKeys[string](DroppedSettlementsKept), unrecorded: NewRecentKeys[SettlementIdentity](DroppedSettlementsKept)}
}

const (
	// consumerLagWarn is how long after its publish a message may reach its durable consumer before
	// lagWatch says the consumer is behind: well past the seconds a healthy consumer takes, and well
	// short of the hours a backlog of no-op events once held phase moves and pull request records
	// back with nothing in the daemon's log to say so.
	consumerLagWarn = 5 * time.Minute
	// consumerLagEvery bounds lagWatch to one line a minute per consumer, however many messages a
	// backlog delivers.
	consumerLagEvery = time.Minute
)

// lagWatch tells, at most once every consumerLagEvery, that its durable consumer is handling a
// message JetStream stored more than consumerLagWarn before: how far behind the consumer is, how
// many messages still wait behind that one, and how many times this one was delivered, since a
// message retried after a failure keeps the time it was first stored. Every event a consumer has
// not reached waits for it - a pull request's opened or synchronize, a Dispatch status change - so
// the line is the operator's sign that the daemon acts on old news. Nothing else watches the GitHub
// consumer's position; the Dispatch consumer's is watched only while admission holds roots for it.
// JetStream's Consume calls its handler for one message at a time, so observe takes no lock.
type lagWatch struct {
	consumer string
	logger   *slog.Logger
	now      func() time.Time
	last     time.Time
}

// observe reads metadata, the message's own, which consumeConsumer parsed; nil, metadata that did
// not parse, says nothing.
func (l *lagWatch) observe(message jetstream.Msg, metadata *jetstream.MsgMetadata) {
	if metadata == nil {
		return
	}
	now := l.now()
	behind := now.Sub(metadata.Timestamp)
	if behind < consumerLagWarn || (!l.last.IsZero() && now.Sub(l.last) < consumerLagEvery) {
		return
	}
	l.last = now
	l.logger.Warn("intake: a durable consumer is behind its stream; every event it has not reached yet waits for it",
		"consumer", l.consumer, "behindSeconds", int64(behind/time.Second), "pending", metadata.NumPending, "delivered", metadata.NumDelivered,
		"subject", message.Subject(), "stream_seq", metadata.Sequence.Stream, "published_at", metadata.Timestamp.UTC().Format(time.RFC3339))
}

// consumeMessage applies one message and reports whether it was handled: acknowledged, or
// terminated once a give-up record of it committed, with JetStream taking the acknowledgement or
// the termination, the two ways a message leaves its consumer's waiting count. A nak is not
// handled: the message waits again. metadata is the message's own, parsed once by
// consumeConsumer; nil is metadata that did not parse, a delivery the record has no key for.
//
// The order the work is done in is the point:
//
//  1. Decode. A message that does not decode is recorded as given up and terminated at once
//     (consumerRun.undecodable), before anything else starts, so it pays for neither a goroutine
//     nor a ticker.
//  2. No fact. Acknowledged at once, and its open failure, where it may have one, deleted after.
//  3. A redelivery, before its handling: noted in the record, which says whether the handler runs
//     at all (consumerRun.noteRedelivery). This is what bounds a message whose handling never
//     ends, since nothing here recovers a panic: the handler that killed the daemon would kill it
//     again.
//  4. Handle, under work, a context of spec.HandlerLimit, with keepInProgress reporting the
//     message in progress every third of AckWait for as long as that work runs (the delivery
//     mechanism: ConsumerSpec.HandlerLimit's comment). The work ends the message in no way: it
//     returns a messageOutcome, stop() ends the keeper, and only then does the one terminal call
//     that outcome asks for follow.
//  5. Acknowledged. An applied fact deleted its open failure in its own transaction
//     (streamPosition.record), and a duplicate writes its line first (logDuplicate); one
//     acknowledged with no transaction has its open failure deleted after.
//  6. Naked: a failure is recorded, and the message given up where the bound or the stream's
//     retention says so, a delivery a daemon stop ended written only for the retention
//     (consumerRun.failed).
//
// The keeper has to stop before that one call rather than in a defer after it. A progress signal
// that reached the server after a nak would stretch the retry the nak asked for: nats-server's
// processNak keeps the entry in o.pending with a timestamp that expires after the nak's delay,
// and progressUpdate resets that timestamp to now, so a one-second retry would become a whole
// AckWait (server/consumer.go). nats.go stops that tick on its own today — a nak marks the
// message acknowledged, so every later signal for it is refused and published nowhere — but that
// guard is the client library's, and what keeps the window between the work and the terminal call
// free of signals is this order.
//
// HandlerLimit is what the held delivery costs: a handler that hangs holds its message for as
// long as it hangs (the delivery mechanism: ConsumerSpec.HandlerLimit's comment). The handler is
// cut at that limit instead, its message naked and delivered again rather than held for the
// length of the hang.
//
// run.names counts the issue events this consumer read named in the old form, and the ones named
// in neither form, which do not decode (issueNames). run.dropped is what it remembers of the
// checks settlements whose drop it logged (droppedSettlements).
func consumeMessage(ctx context.Context, message jetstream.Msg, metadata *jetstream.MsgMetadata, run consumerRun, handlers []Handler) bool {
	spec := run.spec
	decoded, err := decodeMessage(message.Subject(), spec.Project, run.repositories, message.Data(), spec.RankWatch)
	if err != nil {
		return run.undecodable(ctx, message, metadata, err)
	}
	for _, field := range decoded.Unread {
		logMessage(spec.Logger, slog.LevelWarn, "unreadable field taken as absent", message, "event_id", decoded.EventID, "field", field)
	}
	// A checks settlement the decoder refused decodes to no fact and is acknowledged below as every
	// such message is, so this line is all that is left of it (dispatch://INFRA-4135 R6): the
	// field refused, and the head, generation and snapshot its payload gives, by which the
	// listener's line that published the settlement is found. It is written once for each event
	// id, so the same settlement delivered again writes no second line.
	if decoded.Refused != nil && run.dropped.refused.Add(decoded.EventID) {
		attributes := append([]any{"event_id", decoded.EventID, "reason", decoded.Refused.reason}, decoded.Refused.settlement.attributes()...)
		logMessage(spec.Logger, slog.LevelWarn, "intake: a checks settlement was dropped: the decoder refused it", message, attributes...)
	}
	// A pull request on an issue's branch whose head is not in the event's repository decodes to no
	// fact and is acknowledged below, so this line is all that is left of it: at INFO when it names
	// another repository, a fork; at WARN when it names none, which is a deleted fork or a listener
	// before legion-envoy-v29.1.0, whose every pull-request event the daemon drops.
	if foreign := decoded.ForeignHead; foreign != nil {
		level := slog.LevelInfo
		if foreign.headRepo == "" {
			level = slog.LevelWarn
		}
		logMessage(spec.Logger, level, "intake: a pull request on an issue's branch was dropped: its head is not in the event's repository", message,
			"event_id", decoded.EventID, "branch", foreign.branch, "head_repo", foreign.headRepo)
	}
	if decoded.LegacyName {
		if count, due := run.names.legacyRead(spec.Now()); due {
			logMessage(spec.Logger, slog.LevelInfo, "an issue event named in the old form", message, "legacy_count", count)
		}
	}
	mayHaveFailed := run.mayHaveFailed(metadata)

	// A message that decodes to no fact is acknowledged here rather than inside the work, for the
	// reason a message that does not decode is given up above it: it does nothing, and the
	// keeper, its ticker and the deadline would be the whole of its cost. Every consumer hears
	// more of these than of anything else — the Dispatch durable takes every project's issue
	// events, and decodeMessage answers with no fact for an unwatched foreign issue or an event
	// type the daemon does not read. It is also how a message the GitHub consumer's filter
	// no longer takes ends its open failure: it is delivered again and decodes to no fact.
	if decoded.Fact == nil {
		return acknowledged(ctx, message, metadata, run, mayHaveFailed, false)
	}
	if metadata != nil && metadata.NumDelivered >= 2 {
		if decided, handled := run.noteRedelivery(ctx, message, metadata, decoded); decided {
			return handled
		}
	}

	// One message's work is one entry point of the daemon's pool, and it takes a hold mark of its
	// own (store.ForConcurrentWorker): the three durable consumers run beside each other on one
	// context, so a mark they shared would have one consumer's open transaction refuse the other
	// two their first connection, while a mark per message refuses only the handling that already
	// holds one (store.ErrNestedAcquire). A consumer delivers its messages one at a time, so this
	// mark covers one handling and is gone with it.
	work, cancel := context.WithTimeout(store.ForConcurrentWorker(ctx), spec.HandlerLimit)
	defer cancel()
	stop := keepInProgress(work, message, spec.AckWait/3, spec.Logger)
	log := func(level slog.Level, line string, attributes ...any) {
		logMessage(spec.Logger, level, line, message, attributes...)
	}
	timing := run.timing.take()
	work = withFactTiming(work, timing)
	started := time.Now()
	outcome := handleMessage(work, log, run.position(metadata, mayHaveFailed), spec, run.pool, decoded, handlers, run.dropped)
	timing.mark(returnedStage)
	took := time.Since(started)
	stop()
	run.timing.finish(timing, decoded, metadata, outcome)

	// A fact outliving its acknowledgement window is what the progress signal makes harmless,
	// while its signals reach the server in time (the delivery mechanism: HandlerLimit's comment
	// above). The daemon reports every such fact, even after the bounded stage sample ends.
	// The consumer-lag warning (lagWatch) instead speaks only five minutes late.
	outlived := outcome.kind != outcomeNak && took > spec.AckWait
	// A handler the limit cut is otherwise hard to see while it still holds the message: for as
	// long as it holds, the cut shows neither as repeated preparation work nor as a rising
	// delivery count (the delivery mechanism: HandlerLimit's comment above), and the nak warning
	// nakResolve writes after it names the step and `context deadline exceeded`, which a single
	// read cut at its own AckWait bound also says. This line is the one that names the cut.
	// A live parent context is what tells the limit from the daemon shutting its consumers down.
	// The outcome belongs in the test because the line claims the message was naked and will be
	// delivered again: a deadline can pass after the work committed its fact, or on a read that
	// ignores the context it was handed, and the handling still asks for the acknowledgement
	// below. Such a message was never cut, and saying it was would send an operator looking for a
	// redelivery that is not coming of a fact that is already applied.
	cut := outcome.kind == outcomeNak && ctx.Err() == nil && errors.Is(work.Err(), context.DeadlineExceeded)
	if outlived || cut {
		if outlived {
			logMessage(spec.Logger, slog.LevelInfo, "an intake fact outlived its acknowledgement window and was held in progress while it ran", message,
				"consumer", consumerOf(metadata), "event_id", decoded.EventID, "delivered", deliveredCount(metadata), "took", took)
		}
		if cut {
			logMessage(spec.Logger, slog.LevelWarn, "an intake handler outran its limit and was cut", message,
				"consumer", consumerOf(metadata), "event_id", decoded.EventID, "fact", fmt.Sprintf("%T", decoded.Fact), "limit", spec.HandlerLimit)
		}
	}

	switch outcome.kind {
	case outcomeNak:
		return run.failed(ctx, message, metadata, decoded, outcome)
	case outcomeApplied:
		return acknowledged(ctx, message, metadata, run, mayHaveFailed, true)
	case outcomeDuplicate:
		logDuplicate(log, decoded, consumerOf(metadata), deliveredCount(metadata))
		return acknowledged(ctx, message, metadata, run, mayHaveFailed, true)
	default: // outcomeAcked
		return acknowledged(ctx, message, metadata, run, mayHaveFailed, false)
	}
}

// acknowledged acknowledges message and then, where it may have an open failure, deletes that
// failure: deleted says the fact's transaction deleted it already (withStreamPosition), so only
// the memory of the consumers made again forgets it (remadeFailures); otherwise, for a message
// handled with no transaction, it is deleted in a statement of its own (consumerRun.cleared). It
// reports whether the client sent the acknowledgement; one that was not sent leaves the row, and
// the message comes back.
func acknowledged(ctx context.Context, message jetstream.Msg, metadata *jetstream.MsgMetadata, run consumerRun, mayHaveFailed, deleted bool) bool {
	if !ackMessage(run.spec.Logger, message) {
		return false
	}
	switch {
	case mayHaveFailed && deleted:
		run.remade.forget(metadata.Consumer, metadata.Sequence.Stream)
	case mayHaveFailed:
		run.cleared(ctx, metadata)
	}
	return true
}

// outcomeKind is which of the four outcomes a message's handling asks for (messageOutcome).
type outcomeKind int

const (
	// outcomeAcked is the acknowledgement of a message handled with no transaction.
	outcomeAcked outcomeKind = iota
	// outcomeApplied is the acknowledgement of a fact ApplyFact committed, whose transaction
	// deleted the message's open failure.
	outcomeApplied
	// outcomeDuplicate is the acknowledgement of a fact ApplyFact found applied already
	// (Result.Duplicate), whose transaction deleted the open failure too, and whose line the
	// caller writes (logDuplicate).
	outcomeDuplicate
	// outcomeNak is a nak, with what nakResolve names the failure by.
	outcomeNak
)

// messageOutcome is what one message's handling asks of JetStream, with nothing of it taken yet:
// one of the outcomes outcomeKind names, and for a nak what nakResolve logs and the failure. Only
// its four constructors make one. handleMessage returns one rather than ending the message
// itself, so its caller can stop the progress keeper before the one terminal call, and so a
// replay, which has no message to end, reads it as the record's outcome (GiveUps.Replay).
type messageOutcome struct {
	kind    outcomeKind
	what    string
	nakWhat string
	err     error
}

// ackOutcome asks for the acknowledgement of a message handled with no transaction.
func ackOutcome() messageOutcome { return messageOutcome{kind: outcomeAcked} }

// appliedOutcome asks for the acknowledgement of a fact ApplyFact committed.
func appliedOutcome() messageOutcome { return messageOutcome{kind: outcomeApplied} }

// duplicateOutcome asks for the acknowledgement of a fact ApplyFact found applied already.
func duplicateOutcome() messageOutcome { return messageOutcome{kind: outcomeDuplicate} }

// nakOutcome asks for the nak nakResolve makes: what failed, which it logs at warn, nakWhat, which
// it logs at error if the nak itself fails, and the failure, whose RetryLater can widen the delay.
// A RetryLater that is Waiting is no failure: nakResolve logs it at info, with a line that says
// the fact waits, in place of what.
// The event both lines name is the caller's own, which holds the decoded message.
func nakOutcome(what, nakWhat string, err error) messageOutcome {
	return messageOutcome{kind: outcomeNak, what: what, nakWhat: nakWhat, err: err}
}

// messageLog writes one line about the message a handling is for: line at level with attributes,
// then the attributes that say which message it is. A delivery's are its subject and its stream
// and delivery sequences (logMessage); a replay's, its subject, its stream sequence and the
// give-up record it replays (GiveUps.Replay).
type messageLog func(level slog.Level, line string, attributes ...any)

// handleMessage does one decoded message's work — the reads its fact needs, then the fact's
// transaction, which records position (withStreamPosition) — under work, the deadline context of
// consumeMessage's handling, and says what should become of the message. It acknowledges, naks
// and terminates nothing, and reads nothing of a jetstream.Msg: log writes its lines, and a
// replay runs it with no message and no position (nil). Each read keeps its own AckWait bound,
// nested under work, so one dependency that is slow to answer is cut while the handling as a
// whole runs to HandlerLimit. dropped is the memory of the checks settlements whose drop was
// logged (droppedSettlements): the consumer's for a delivery, the replay's own for a replay.
func handleMessage(work context.Context, log messageLog, position *streamPosition, spec ConsumerSpec, pool store.TxPool, decoded decodedMessage, handlers []Handler, dropped *droppedSettlements) messageOutcome {
	// decoded.Fact is never nil here: consumeMessage acknowledges a message that decodes to none
	// before it starts the keeper this work runs under, and a replay answers such a message no fact.
	recorded, err := recordedPullRequest(work, spec, pool, decoded.Fact)
	if err != nil {
		return nakOutcome("read whether the pull request is recorded", "nak the pull request read", err)
	}
	if !recorded {
		log(slog.LevelDebug, "a GitHub event of a pull request the daemon does not record is acknowledged without a fact transaction",
			"event_id", decoded.EventID)
		// Each checks settlement of a pull request the daemon does not record is named once at
		// INFO (NoRecordedPullRequestLine), whatever the reason the record is missing — a pull
		// request no Legion issue runs, or one whose opened event never reached the daemon — so a
		// reader can tell such a drop from a lost settlement (dispatch://INFRA-4135 R6). The
		// DEBUG line above is written for each review and checks settlement of such a pull request.
		if checks, ok := decoded.Fact.(PullRequestChecks); ok {
			if identity := checks.Identity(); dropped.unrecorded.Add(identity) {
				log(slog.LevelInfo, NoRecordedPullRequestLine, identity.Attributes()...)
			}
		}
		return ackOutcome()
	}
	prepared, err := prepareRepository(work, spec, decoded.Fact)
	if err != nil {
		return nakOutcome("prepare the issue's repository", "nak the repository preparation", err)
	}
	decoded.Fact = prepared
	prepared, err = prepareArtifact(work, spec, decoded.Fact)
	if err != nil {
		return nakOutcome("prepare the review's issue", "nak the review's issue preparation", err)
	}
	decoded.Fact = prepared
	withBody, err := resolveReviewBody(work, spec, decoded.Fact)
	if err != nil {
		return nakOutcome("restore the review's truncated body", "nak the review body restore", err)
	}
	fact, err := resolveReviewPermission(work, spec, withBody)
	if err != nil {
		return nakOutcome("read the reviewer's repository permission", "nak the reviewer's permission read", err)
	}
	decoded.Fact = fact

	result, err := ApplyFact(withStreamPosition(work, position), pool, decoded.Source, decoded.EventID, decoded.Fact, handlers...)
	if err != nil {
		return nakOutcome("retryable intake processing failure", "nak intake processing failure", err)
	}
	// A duplicate is answered before the refusal branch, on its own, because it carries no
	// refusal: no handler ran to make one.
	if result.Duplicate {
		return duplicateOutcome()
	}
	if result.Refusal != nil {
		log(slog.LevelWarn, "committed refusal",
			"event_id", decoded.EventID,
			"status", result.Refusal.Status,
			"code", result.Refusal.Code,
			"error", result.Refusal.Message,
		)
	}
	return appliedOutcome()
}

// logDuplicate writes the duplicate line, at info, for a fact ApplyFact answered
// Result{Duplicate: true} for: the consumer whose delivery or replay dropped it, the fact's source
// and event id, and JetStream's count of the message's deliveries, then what log names the message
// by.
//
// Nothing else records how often a consumer is handed a fact it has already applied: a duplicate
// is dropped with no trace, since ApplyFact answers it before any handler runs (facts.go) and the
// message is acknowledged like an applied one. This line records every copy dropped, and the
// lines whose `delivered` is above 1 and that name no `replay` are the rate at which JetStream
// delivers again a fact the consumer had already applied.
//
// The line counts every copy a consumer drops, and a JetStream redelivery is one of six readings
// of it. A `delivered` above 1 on a line that names no `replay` is that redelivery. A
// `replay=<record id>` is the operator's or the controller's replay of a give-up
// (GiveUps.Replay), whose `delivered` is the count the record kept. A `delivered` of 1 is a
// second reading of one fact, in one of four ways: the listener's mention fan-out, which
// publishes a review or a comment that mentions the trigger on each of its mention topics beside
// its own as one fact under one dedupe key (decode.go, factID); a durable consumer created again
// at the last message it applied, which is delivered that message once more (openConsumer); a
// GitHub delivery the listener publishes again, which reaches the stream only where its own
// duplicate window did not refuse it; and, under a configured rename, the copy published under
// the repository's other name, which carries the same fact on a subject of its own. A
// `delivered` of 0 is a delivery whose metadata did not parse, which leaves the consumer empty
// too: the line is written all the same, since the duplicate happened and a line without its
// metadata is better evidence than no line. So the subject, the delivery count and the replay are
// what tell them apart, and the total of these lines is the consumer's share of what ApplyFact's
// lock-before-dedupe costs.
func logDuplicate(log messageLog, decoded decodedMessage, consumer string, delivered uint64) {
	log(slog.LevelInfo, "an intake fact was delivered again and dropped as already applied",
		"consumer", consumer,
		"source", decoded.Source,
		"event_id", decoded.EventID,
		"delivered", delivered,
	)
}

// consumerOf is the durable consumer of a delivery, "" for metadata that did not parse.
func consumerOf(metadata *jetstream.MsgMetadata) string {
	if metadata == nil {
		return ""
	}
	return metadata.Consumer
}

// recordedPullRequest says whether the daemon records the pull request a review or a checks
// settlement names (PullRequestReview, PullRequestChecks), by repository and number as the workflow
// looks it up (record.PullRequestRecorded), and is true for every other fact. It asks under the
// name the fact carries and then, when that finds nothing, under the other name of the pair that
// names it (ghrepo.Under, ConsumerSpec.Renames), as the workflow reads the row: a pull request
// already open when its repository was transferred is recorded under the name it moved from,
// while the fact names the one it moved to. It is one read-only transaction per name within the
// one AckWait, made before the review's GitHub reads (resolveReviewBody,
// resolveReviewPermission): the workflow applies either fact only to a recorded pull request, so
// one of any other pull request is acknowledged with no transaction under the fact lock
// (ApplyFact) and no GitHub read, whatever the number of other pull requests a repository the
// daemon hears reviews and checks. A pull request recorded after this read, by a later opened,
// gets its checks and reviews from their next event.
func recordedPullRequest(ctx context.Context, spec ConsumerSpec, pool store.TxPool, fact Fact) (bool, error) {
	var repo string
	var number int
	switch fact := fact.(type) {
	case PullRequestReview:
		repo, number = fact.Repo, fact.Number
	case PullRequestChecks:
		repo, number = fact.Repo, fact.Number
	default:
		return true, nil
	}
	read, cancel := context.WithTimeout(ctx, spec.AckWait)
	defer cancel()
	return ghrepo.Under(spec.Renames, repo, func(name string) (bool, error) {
		return store.ReadOnly(read, pool, fmt.Sprintf("read whether %s#%d is recorded", name, number), func(ctx context.Context, tx pgx.Tx) (bool, error) {
			return record.PullRequestRecorded(ctx, tx, name, number)
		})
	})
}

// prepareRepository runs ConsumerSpec.PrepareRepository for a Dispatch issue fact, within AckWait,
// and is the fact to apply. Every other fact passes through untouched.
func prepareRepository(ctx context.Context, spec ConsumerSpec, fact Fact) (Fact, error) {
	issue, ok := fact.(DispatchIssue)
	if !ok || spec.PrepareRepository == nil {
		return fact, nil
	}
	read, cancel := context.WithTimeout(ctx, spec.AckWait)
	defer cancel()
	return spec.PrepareRepository(read, issue)
}

// prepareArtifact runs ConsumerSpec.PrepareArtifact for a Dispatch review or version fact, within
// AckWait, and is the fact to apply. Every other fact passes through untouched.
func prepareArtifact(ctx context.Context, spec ConsumerSpec, fact Fact) (Fact, error) {
	artifact, ok := fact.(DispatchArtifact)
	if !ok || spec.PrepareArtifact == nil {
		return fact, nil
	}
	read, cancel := context.WithTimeout(ctx, spec.AckWait)
	defer cancel()
	return spec.PrepareArtifact(read, artifact)
}

// resolveReviewPermission fills a review's AuthorCanWrite from ConsumerSpec.ReviewPermission
// (ResolveAuthorCanWrite), before the fact enters its transaction, within AckWait. Every other fact
// passes through untouched.
func resolveReviewPermission(ctx context.Context, spec ConsumerSpec, fact Fact) (Fact, error) {
	review, ok := fact.(PullRequestReview)
	if !ok {
		return fact, nil
	}
	read, cancel := context.WithTimeout(ctx, spec.AckWait)
	defer cancel()
	review, err := ResolveAuthorCanWrite(read, review, spec.ReviewPermission)
	if err != nil {
		return nil, err
	}
	return review, nil
}

// ResolveAuthorCanWrite fills review's AuthorCanWrite from permission, the daemon's reader of the
// author's repository permission, for a webhook's review (resolveReviewPermission) and the daemon's
// own read of a pull request's reviews alike, so the workflow's DecidesRound judges both on the same
// answer. Only a review that decides (Decides) and names its author is looked up: a comment decides
// nothing whoever writes it, so it costs no GitHub call. No reader (a test, or a daemon without one)
// leaves AuthorCanWrite false. A failed read is returned with the review unchanged.
func ResolveAuthorCanWrite(ctx context.Context, review PullRequestReview, permission func(context.Context, PullRequestReview) (bool, error)) (PullRequestReview, error) {
	if permission == nil || review.Author == "" || !review.Decides() {
		return review, nil
	}
	canWrite, err := permission(ctx, review)
	if err != nil {
		return review, err
	}
	review.AuthorCanWrite = canWrite
	return review, nil
}

// resolveReviewBody restores a truncated review-App review's body from GitHub
// (ConsumerSpec.ReviewBody), before the fact enters its transaction and before
// resolveReviewPermission reads its author's permission, since a restored body carries the Legion
// footer the workflow needs. Only a review the normalizer capped (BodyTruncated), with an id to
// look it up by and an author, is read: one with no id (a listener that predates it) keeps its
// capped body and BodyTruncated true, so the workflow sets it aside as footer-less rather than
// guessing at a footer it cannot restore. Every other fact, and a review the normalizer did not
// cap, passes through untouched.
func resolveReviewBody(ctx context.Context, spec ConsumerSpec, fact Fact) (Fact, error) {
	review, ok := fact.(PullRequestReview)
	if !ok || spec.ReviewBody == nil || !review.BodyTruncated || review.ID == 0 || review.Author == "" {
		return fact, nil
	}
	read, cancel := context.WithTimeout(ctx, spec.AckWait)
	defer cancel()
	body, err := spec.ReviewBody(read, review)
	if err != nil {
		return nil, err
	}
	review.Body = body
	review.BodyTruncated = false
	return review, nil
}

// nakResolve naks message, whose delivery delivered failed as outcome says, at the delay that
// delivery earns (retryDelay: the doubled nak delay, or a longer RetryLater wait in outcome.err),
// logging outcome.what, the delay and the delivery count at warn, and outcome.nakWhat at error if
// the nak itself fails. A RetryLater that is Waiting is no failure: its line is at info and says
// the fact waits.
func nakResolve(spec ConsumerSpec, message jetstream.Msg, delivered uint64, eventID string, outcome messageOutcome) {
	delay, waiting := retryDelay(delivered, spec, outcome.err)
	level, what := slog.LevelWarn, outcome.what
	if waiting {
		level, what = slog.LevelInfo, "an intake fact waits and is applied again after its delay"
	}
	logMessage(spec.Logger, level, what, message, "event_id", eventID, "retry_in", delay, "delivered", delivered, "error", outcome.err)
	if nakErr := message.NakWithDelay(delay); nakErr != nil {
		logMessage(spec.Logger, slog.LevelError, outcome.nakWhat, message, "event_id", eventID, "error", nakErr)
	}
}

// ackMessage acknowledges message and reports whether the client sent the acknowledgement, logging
// the failure when it did not.
func ackMessage(logger *slog.Logger, message jetstream.Msg) bool {
	if err := message.Ack(); err != nil {
		logMessage(logger, slog.LevelError, "ack intake message", message, "error", err)
		return false
	}
	return true
}

func logMessage(logger *slog.Logger, level slog.Level, message string, delivery jetstream.Msg, attributes ...any) {
	metadata, err := delivery.Metadata()
	if err == nil {
		attributes = append(attributes,
			"subject", delivery.Subject(),
			"stream_seq", metadata.Sequence.Stream,
			"delivery_seq", metadata.Sequence.Consumer,
		)
	} else {
		attributes = append(attributes, "subject", delivery.Subject())
	}
	logger.Log(context.Background(), level, message, attributes...)
}

func normalizedSpec(spec ConsumerSpec) (ConsumerSpec, error) {
	if strings.TrimSpace(spec.Project) == "" {
		return ConsumerSpec{}, fmt.Errorf("intake consumer project is required")
	}
	if slices.ContainsFunc(spec.Repositories, ghrepo.Repository.IsZero) {
		return ConsumerSpec{}, fmt.Errorf("intake consumer repository is required")
	}
	if spec.AckWait <= 0 {
		spec.AckWait = defaultAckWait
	}
	if spec.NakDelay <= 0 {
		spec.NakDelay = defaultNakDelay
	}
	if spec.NakDelayCap <= 0 {
		spec.NakDelayCap = defaultNakDelayCap
	}
	if spec.GiveUpDeliveries <= 0 {
		spec.GiveUpDeliveries = defaultGiveUpDeliveries
	}
	if spec.GiveUpAfter <= 0 {
		spec.GiveUpAfter = defaultGiveUpAfter
	}
	if spec.RetentionMargin <= 0 {
		spec.RetentionMargin = defaultRetentionMargin
	}
	if spec.HandlerLimit <= 0 {
		spec.HandlerLimit, _ = HandlerLimitFor(spec.AckWait)
	}
	if spec.Logger == nil {
		spec.Logger = slog.Default()
	}
	if spec.Now == nil {
		spec.Now = time.Now
	}
	return spec, nil
}

// githubHearsNoRepository is the GitHub consumer's one filter while GitHub intake hears no
// repository: a subject Envoy publishes no repository's event on, since a GitHub owner's login
// never begins with a hyphen. A consumer with no filter would hear every subject of the stream.
const githubHearsNoRepository = "notifications.github.-.-"

func githubFilters(repositories []ghrepo.Repository) []string {
	if len(repositories) == 0 {
		return []string{githubHearsNoRepository}
	}
	filters := make([]string, 0, len(repositories))
	for _, repo := range repositories {
		filters = append(filters, githubRepositoryPrefix(repo)+".>")
	}
	return filters
}

// githubRepositoryPrefix is what every GitHub subject Envoy publishes for repo begins with: the
// owner and the name each one segment, every dot written `_`, since a repository name may hold a
// dot and a subject splits on dots. It is this module's copy of the contracts' githubRepositoryPrefix
// (packages/contracts/src/subject.ts), which the Go coordinator cannot import from Envoy; the golden
// tests hold the two to Envoy's published subjects. The spelling is lossy, `a.b` and `a_b` alike, so
// the payload's repository, not the subject, says whose event it is.
func githubRepositoryPrefix(repo ghrepo.Repository) string {
	return "notifications.github." + strings.ReplaceAll(repo.Owner(), ".", "_") + "." + strings.ReplaceAll(repo.Name(), ".", "_")
}

func dispatchConsumerName(project string) string {
	return "legion-go-" + project + "-dispatch"
}

func githubConsumerName(project string) string {
	return "legion-go-" + project + "-github"
}

func wakeConsumerName(project string) string {
	return "legion-go-" + project + "-wake"
}

// previousConsumerNames are the durable consumers of the notification stream that earlier releases
// of the daemon made for project and that this release no longer opens, each spelled as the release
// that made it spelled it. OpenConsumers deletes each at every start (deletePreviousConsumers), and
// deletes no other consumer. legion-go-<project>-dispatch-server is the durable on Dispatch's
// server.started announcement, which releases v13.19.0 to v19.29.3 opened and v19.30.0 stopped
// opening.
//
// A release that renames one of the consumers this one opens adds the old name here. The delete of
// each name here, $JS.API.CONSUMER.DELETE.ENVOY_NOTIFICATIONS.<name>, must be in the grant of the
// daemon's NATS user before a release that lists the name reaches the daemon: otherwise NATS refuses
// the delete at every start, and the consumer stays on the stream.
func previousConsumerNames(project string) []string {
	return []string{"legion-go-" + project + "-dispatch-server"}
}
