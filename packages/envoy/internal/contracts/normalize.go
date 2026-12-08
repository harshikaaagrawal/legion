package contracts

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type GithubEnvelopeInput struct {
	Event    string
	Delivery string
	Body     map[string]any
	EventID  string
	TraceID  string
}

func GithubEnvelope(input GithubEnvelopeInput) Envelope {
	owner, repo := githubRepo(input.Body)
	topic := githubTopic(owner, repo, input.Event, input.Body)
	return Envelope{
		EventID:        input.EventID,
		Source:         "github",
		SourceEventID:  input.Delivery,
		Topic:          topic,
		DedupeKey:      "github." + input.Delivery,
		IssuedAt:       NowMillis(),
		PayloadSummary: githubSummary(input.Event, input.Body),
		Payload:        githubPayload(input.Event, input.Body),
		TraceID:        input.TraceID,
	}
}

// The two workflow files whose runs Dispatch records the results of, as GitHub's path names each
// (workflow_run.path): CIResultsPath is the reusable workflow whose jobs run the checks and upload
// their reports, run on a schedule at main or called, and CIResultsPushPath is its caller on a push
// of a branch, whose one job calls main's copy of it. GithubEnvelopes relays a run of either
// whatever pull requests it names, and Dispatch's reader of such a run (package delivery's
// CIResults) holds a run to these two paths.
const (
	CIResultsPath     = ".github/workflows/ci-results.yaml"
	CIResultsPushPath = ".github/workflows/ci-results-push.yaml"
)

// GithubEnvelopes is the envelopes the listener publishes for one GitHub delivery, in the order it
// publishes them, and none for a delivery it publishes nowhere.
//
// A workflow_run that names a pull request is published nowhere, since the pull request's checks
// settlement carries it, unless it is a run of CIResultsPath or CIResultsPushPath: Dispatch hears of
// a CI-results run from its workflow_run event, and a push run of a branch that an open pull
// request of the repository's own has as its head names that pull request.
func GithubEnvelopes(input GithubEnvelopeInput, trigger string) []Envelope {
	if input.Event == "workflow_run" && len(sliceValue(nested(input.Body, "workflow_run", "pull_requests"))) > 0 &&
		!IsCIResultsPath(nestedString(input.Body, "workflow_run", "path")) {
		return nil
	}
	if _, _, ok := githubActionsJob(input.Event, input.Body); ok {
		return []Envelope{GithubEnvelope(input)}
	}
	if githubCIEvent(input.Event) {
		// A pull request's CI events fold into envoy_ci_state through the webhook handler's
		// CIRecorder, and the listener emits one settled pr.<n>.checks envelope. Any other CI
		// event but a finished Actions job is published nowhere.
		return nil
	}
	item := GithubEnvelope(input)
	if item.Topic == "" || item.Payload == "" {
		// The event is published nowhere: one the listener does not normalize, for which githubTopic
		// names no topic and githubPayload no payload (a commit status, a branch created, a webhook's
		// ping), or one it does that names no route (a push to a ref that is neither a branch nor a
		// tag). An envelope with no payload would go on the bus with none, since Payload is
		// omitempty, and every Legion daemon that hears the repository terminates such an envelope
		// as poison.
		return nil
	}
	if copied, ok := githubDefaultBranchWorkflowCopy(input, item); ok {
		// The copy goes first and keeps the envelope's dedupe key, as a mention copy does below: a
		// session that follows both topics takes the copy first, and its client writes one event id
		// and dedupe key once, so the session is handed the run once, on the topic that names its
		// event.
		return []Envelope{copied, item}
	}
	if !githubCommentEvent(input.Event) {
		return []Envelope{item}
	}
	body := githubCommentBody(input.Event, input.Body)
	if !ContainsMention(body, trigger) {
		return []Envelope{item}
	}
	owner, repo := githubRepo(input.Body)
	// Publish mention topic with same structure: type.number.mention
	num := githubNumber(input.Event, input.Body)
	base := githubParentKind(input.Event, input.Body)
	// Fan-out copies share the base dedupe key, and the MOST SPECIFIC copy is
	// published FIRST. The listener dedupes per (dedupe_key, session) and the
	// per-machine listener consumes in stream (= publish) order, so a session
	// whose subscriptions match several copies receives exactly one push,
	// labeled with the most specific matching topic. Publishing the base copy
	// first instead would silently starve the more specific subscriptions.
	mentions := []Envelope{}
	if num != "" {
		// notifications.github.owner.repo.pr.7706.mention
		mention := item
		mention.Topic = GithubSubject(owner, repo, base+"."+num+"."+githubMentionKind)
		mentions = append(mentions, mention)
	}
	// Also publish repo-wide mention: notifications.github.owner.repo.mention
	mention := item
	mention.Topic = GithubSubject(owner, repo, githubMentionKind)
	mentions = append(mentions, mention)
	return append(mentions, item)
}

// githubDefaultBranchWorkflowCopy is item, the envelope of a workflow_run, on its default-branch
// topic (GithubDefaultBranchWorkflowSubject), and whether the run has one. It has one when the run's
// event, its head branch, the repository's default branch and the run's head repository are all
// named, the head branch is the default branch exactly, and the head repository is the repository
// itself, compared without case as GitHub compares names: a fork's run on a branch of the fork
// named as the default branch (a pull_request run that names no pull request) is no run of the
// default branch. A copy whose topic is past SubjectMaxBytes is dropped with one line naming the
// run: the webhook handler publishes a delivery's envelopes in order and stops at the first that
// fails, so a copy the bus refuses, which goes first, would keep the workflow envelope from the bus
// on every redelivery.
func githubDefaultBranchWorkflowCopy(input GithubEnvelopeInput, item Envelope) (Envelope, bool) {
	if input.Event != "workflow_run" {
		return Envelope{}, false
	}
	body := input.Body
	event := nestedString(body, "workflow_run", "event")
	headBranch := nestedString(body, "workflow_run", "head_branch")
	defaultBranch := nestedString(body, "repository", "default_branch")
	headRepository := nestedString(body, "workflow_run", "head_repository", "full_name")
	if event == "" || headBranch == "" || defaultBranch == "" || headRepository == "" ||
		headBranch != defaultBranch || !strings.EqualFold(headRepository, nestedString(body, "repository", "full_name")) {
		return Envelope{}, false
	}
	owner, repo := githubRepo(body)
	filename := githubWorkflowFilename(body)
	topic := GithubDefaultBranchWorkflowSubject(owner, repo, filename, stringValue(body["action"]), event)
	if len(topic) > SubjectMaxBytes {
		log.Printf("github default branch workflow copy dropped: its subject is past the subject limit repo=%s/%s run_id=%s workflow=%q event=%q subject_bytes=%d subject_max_bytes=%d",
			owner, repo, nestedNumberString(body, "workflow_run", "id"), first(filename, 100), first(event, 100), len(topic), SubjectMaxBytes)
		return Envelope{}, false
	}
	item.Topic = topic
	return item, true
}

// IsCIResultsPath reports whether path, a workflow run's path as GitHub names it, is CIResultsPath or
// CIResultsPushPath, compared exactly as GitHub names a path. GithubEnvelopes relays a run of such a
// path whatever pull requests it names, and Dispatch's intake (package delivery's Intake) hands a
// completed one to the reader of CI-results runs, so the runs the listener relays and the runs the
// intake reads are told by one test.
func IsCIResultsPath(path string) bool {
	return path == CIResultsPath || path == CIResultsPushPath
}

// CIHead names one pull request head of the CI state aggregator: the identity a record's key is
// built from (cistore.Key). It is here rather than in cistore so that a writer of the CI store
// (Dispatch's CI reconcile) can speak to it through an interface without importing the store.
type CIHead struct {
	Owner  string `json:"owner"`
	Repo   string `json:"repo"`
	Number string `json:"number"`
	SHA    string `json:"sha"`
}

// CIVerifyRequest is one verify request of the CI store: a head whose settlement a listener holds
// until Dispatch's CI reconcile has read it from GitHub; the KV revision of the request as the
// reconcile read it, which its answer carries back (cistore.Writer.MarkVerified); the settlement
// episode it asks for, the generation of the claim it was written for, which every rewrite of one
// episode shares; and the identity of the bucket's stream the revision is of (its creation time in
// Unix nanoseconds), since a revision compares only with revisions of the same stream.
type CIVerifyRequest struct {
	Head     CIHead
	Revision uint64
	Episode  uint64
	Stream   int64
}

// CIReadRequest is one read request of the CI store: a head whose record the listener holds on a
// check run or a suite that has not finished, quiet long enough that the webhook of its end may be
// lost, which it asks Dispatch's CI verify loop to read from GitHub whole; and the KV revision of
// the request as the loop read it, which the loop deletes it at once it has answered
// (cistore.Writer.DoneReading), and when the bucket stored it, which tells a head a pull request
// moved on from after the listener asked from one its row has not learned yet.
type CIReadRequest struct {
	Head     CIHead
	Revision uint64
	Created  time.Time
}

// CIObservation is a per-PR check_run or check_suite fact for the CI state
// aggregator.
type CIObservation struct {
	Owner      string
	Repo       string
	Number     string
	SHA        string
	AppID      string
	CheckName  string
	CheckRunID uint64
	SuiteID    string
	// SuiteListsNoPullRequest says GitHub's check suite object carried a pull_requests list and it
	// was empty: GitHub names no pull request on a fork's suite, and names its pull request on the
	// suite of a head in the pull request's own repository. A suite object with no such list, and
	// every check run, leave it false. The CI store holds a workflow run waiting for approval only
	// on such a suite (cistore's suiteHolds).
	SuiteListsNoPullRequest bool
	URL                     string
	Status                  string
	Conclusion              string
	// ObservedAt orders observations of one run: completed_at, else started_at
	// (check runs) or updated_at (suites).
	ObservedAt string
}

// GithubCIObservations extracts one CI observation per associated PR. Both
// check runs and suites are folded into durable per-head state; neither emits a
// raw webhook envelope.
//
// A check_suite delivery whose action is requested or rerequested maps to none. GitHub sends it
// to the App that owns the suite alone, to ask that App to run its checks: it is an instruction,
// never a CI result, and the suite it carries is queued with no run. An App that never adds a run
// leaves that suite queued for ever, and the CI store, which settles no head while a suite of its
// record holds it (cistore's settlementReady), would hold the head for ever. This mapping is the
// one place a webhook's CI observations are built (the webhook route's only source of them), so
// the CI store takes a check suite only once it completes, as Dispatch's CI reconcile records
// only completed suites.
//
// A check suite the verdict App created (VerdictAppsOwnSuite) maps to nothing, in every action,
// and the listener logs a line for each one left out, a requested suite's too.
//
// A check suite whose App cannot hold a head (GithubSuiteCanHold) maps to nothing too, whatever
// the verdict App setting, and the listener logs a line for each one it leaves out. The App
// is the body's check_suite.app.id, which the delivery's signature covers; the delivery's target
// headers, which it does not, choose nothing here. Each check run maps whatever its App, the merge
// window's `merge-window` run included.
func GithubCIObservations(event string, body map[string]any, verdictAppID string) []CIObservation {
	numbers := githubCIPullRequests(event, body)
	if len(numbers) == 0 {
		// A check suite GitHub runs on a pull request's head carries that head's ref even when it
		// lists no pull request, so the head branch attributes what pull_requests leaves
		// unattributed (githubCIHeadBranchPullRequest).
		number := githubCIHeadBranchPullRequest(event, body)
		if number == "" {
			return nil
		}
		numbers = []string{number}
	}
	owner, repo := githubRepo(body)
	// The CI event name is also the key of its object in the body.
	object := mapValue(body[event])
	obs, ok := GithubCIObservation(event, object, owner, repo, numbers[0])
	if !ok {
		return nil
	}
	if VerdictAppsOwnSuite(obs, verdictAppID) {
		log.Printf("ci: left out the verdict App's own check suite suite=%s app_id=%s action=%s repo=%s/%s sha=%s pr=%s",
			obs.SuiteID, obs.AppID, stringValue(body["action"]), owner, repo, obs.SHA, strings.Join(numbers, ","))
		return nil
	}
	if event == "check_suite" {
		switch stringValue(body["action"]) {
		case "requested", "rerequested":
			return nil
		}
		if !GithubSuiteCanHold(obs.AppID) {
			log.Printf("ci: left out a check suite whose App cannot hold a head suite=%s app_id=%s action=%s repo=%s/%s sha=%s pr=%s",
				obs.SuiteID, obs.AppID, stringValue(body["action"]), owner, repo, obs.SHA, strings.Join(numbers, ","))
			return nil
		}
	}
	out := make([]CIObservation, 0, len(numbers))
	for _, number := range numbers {
		obs.Number = number
		out = append(out, obs)
	}
	return out
}

// VerdictAppsOwnSuite reports whether an observation is a check suite the verdict App created,
// in any state, which is no CI result: GitHub makes the App a check suite on every push, queued
// until the App writes a run in it, and a head's record that kept it would never settle. With no
// verdict App id nothing is the App's own.
func VerdictAppsOwnSuite(observation CIObservation, verdictAppID string) bool {
	return verdictAppID != "" && observation.CheckName == "" && observation.AppID == verdictAppID
}

// GithubActionsAppID is the id of the GitHub App GitHub Actions runs as (15368), the same on every
// repository. An Actions suite that is not completed holds its head, run or none (cistore's
// suiteHolds).
const GithubActionsAppID = "15368"

// GithubSuiteCanHold reports whether a check suite of the App appID can hold a head: GitHub
// Actions' (GithubActionsAppID), or a suite that names no App, which may be Actions'. Both writers
// of the CI record, the listener's webhook route (GithubCIObservations) and Dispatch's CI
// reconcile, record only such suites, and cistore's suiteHolds holds a head only on one of them
// that is not completed. Another App's suite is no CI result of the head: GitHub creates one for
// each App that may write checks, on every push, and the merge window's App completes its own
// when it posts its run. Recorded, that suite would change a settled record, re-arm it, and
// publish the head a second time. Every check run is recorded whatever its App.
func GithubSuiteCanHold(appID string) bool {
	return appID == "" || appID == GithubActionsAppID
}

// IsGithubAppID reports whether id is a GitHub App's id as GitHub's JSON gives it and an
// observation's AppID writes it (nestedNumberString): a whole number above 0, in decimal digits
// with no leading zero. Any other id would match no App's suite, so a verdict App setting of one
// is refused rather than read as a filter that leaves nothing out.
func IsGithubAppID(id string) bool {
	if id == "" || id[0] == '0' {
		return false
	}
	for _, digit := range []byte(id) {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

// GithubCIObservation maps one GitHub check-run or check-suite object (event is "check_run" or
// "check_suite") to the observation the CI store records under owner/repo and pull request
// number. ok is false when the object carries nothing recordable.
//
// object is the object itself, not the webhook body that carries it: GitHub's REST listing
// GET /repos/{owner}/{repo}/commits/{sha}/check-runs returns the same shape outside any webhook,
// so a reconcile pass over that listing and the webhook produce the same observation for the same
// object. The number comes from the caller, because that listing returns a short check_suite with
// no head_branch to attribute by.
func GithubCIObservation(event string, object map[string]any, owner, repo, number string) (CIObservation, bool) {
	sha := stringValue(object["head_sha"])
	if sha == "" {
		return CIObservation{}, false
	}
	// The listener writes an observation to its CI store with a publish, so each text it copies is
	// capped like an envelope's.
	text := func(key string) string {
		return truncateWithEllipsis(stringValue(object[key]), maxEnvelopeTextRunes)
	}
	obs := CIObservation{
		Owner:      owner,
		Repo:       repo,
		Number:     number,
		SHA:        sha,
		AppID:      nestedNumberString(object, "app", "id"),
		Status:     text("status"),
		Conclusion: text("conclusion"),
	}
	if event == "check_run" {
		checkRunID := githubPositiveUint64(object["id"])
		if checkRunID == 0 {
			log.Printf("github ci check run skipped: invalid id=%v", object["id"])
			return CIObservation{}, false
		}
		obs.CheckName = checkName(stringValue(object["name"]))
		obs.CheckRunID = checkRunID
		obs.URL = text("html_url")
		obs.ObservedAt = text("completed_at")
		if obs.ObservedAt == "" {
			obs.ObservedAt = text("started_at")
		}
		if obs.CheckName == "" {
			return CIObservation{}, false
		}
	} else {
		obs.SuiteID = nestedNumberString(object, "id")
		if listed, ok := object["pull_requests"].([]any); ok {
			obs.SuiteListsNoPullRequest = len(listed) == 0
		}
		obs.ObservedAt = text("updated_at")
		if obs.SuiteID == "" {
			return CIObservation{}, false
		}
	}
	return obs, true
}

// checkName is a check's name, or a commit status's context, as the CI store keys it: whole, or
// past maxEnvelopeTextRunes its first maxEnvelopeTextRunes runes and an ellipsis followed by a
// digest of the whole name, so two names that share the kept text stay two entries and one name
// keys the same entry every time. The name is the one text a repository chooses in an observation
// (a workflow's job names a check run, and whatever posts a status names its context).
func checkName(name string) string {
	if utf8.RuneCountInString(name) <= maxEnvelopeTextRunes {
		return name
	}
	digest := sha256.Sum256([]byte(name))
	return truncateWithEllipsis(name, maxEnvelopeTextRunes) + " " + hex.EncodeToString(digest[:8])
}

// StatusObservation is one commit status of a pull request's head for the CI state aggregator:
// the newest status GitHub holds for one context, in a state the record keeps
// (TerminalStatusState). A status is an entry of its own kind in the record, apart from any check
// run of the same name.
type StatusObservation struct {
	Owner  string
	Repo   string
	Number string
	SHA    string
	// Context names the status, as the CI store keys it (checkName).
	Context string
	// State is success, failure or error, as GitHub's REST answer spells it.
	State string
	// CreatedAt is GitHub's created_at, which orders two statuses of one context.
	CreatedAt   string
	URL         string
	Description string
}

// TerminalStatusState reports whether state is a commit status state the CI record keeps:
// success, failure or error. GitHub's other states, pending and GraphQL's EXPECTED, say the
// context has not finished, and the record keeps no such status, so a context that stays pending
// holds no head back.
func TerminalStatusState(state string) bool {
	switch state {
	case "success", "failure", "error":
		return true
	}
	return false
}

// GithubStatusObservation maps one commit status object to the observation the CI store records
// under owner/repo, pull request number and head sha. ok is false for a status with no context or
// no head, and for one in a state the record does not keep (TerminalStatusState): a pending status
// is never recorded, so a newer pending status leaves the recorded one in place.
//
// object is in the shape GitHub's REST answer GET /repos/{owner}/{repo}/commits/{ref}/status lists
// each status in: context, state, created_at, target_url and description. Dispatch's CI reconcile
// maps a status its GraphQL query read into that same shape, as it maps a check run into the
// webhook's, so one status read either way maps to one observation. The sha and the number come
// from the caller, because a listed status carries neither. The state is lower-cased, since
// GraphQL's StatusState is upper case (SUCCESS) where REST's is lower case (success). Each text is
// capped as a check run's is (GithubCIObservation), and a context past the cap keeps a digest of
// the whole context after its ellipsis (checkName), because the record is keyed by context.
func GithubStatusObservation(object map[string]any, owner, repo, number, sha string) (StatusObservation, bool) {
	name := checkName(stringValue(object["context"]))
	state := strings.ToLower(stringValue(object["state"]))
	if sha == "" || name == "" || !TerminalStatusState(state) {
		return StatusObservation{}, false
	}
	text := func(key string) string {
		return truncateWithEllipsis(stringValue(object[key]), maxEnvelopeTextRunes)
	}
	return StatusObservation{
		Owner:       owner,
		Repo:        repo,
		Number:      number,
		SHA:         sha,
		Context:     name,
		State:       state,
		CreatedAt:   text("created_at"),
		URL:         text("target_url"),
		Description: text("description"),
	}, true
}

// LegionVerdictCheck is the check run the Legion daemon writes on a head from its verdict.
const LegionVerdictCheck = "legion-verdict"

// ReviewerVerdict is what the shared rule says about one check run's name and the App that
// created it, against the verdict App's id.
type ReviewerVerdict int

const (
	// VerdictNotAVerdict: the check is not a verdict check (`legion-verdict`, `tester`,
	// `architect`); record it.
	VerdictNotAVerdict ReviewerVerdict = iota
	// VerdictNoVerdictApp: a verdict check while the verdict App's id is unset; drop it.
	VerdictNoVerdictApp
	// VerdictUntrusted: a verdict check another App created; drop it.
	VerdictUntrusted
	// VerdictTrusted: a `tester` or `architect` run the verdict App created; record it.
	VerdictTrusted
	// VerdictAppsOwnRun: the verdict App's own `legion-verdict` run, the Legion daemon's output
	// rather than a CI result; drop it.
	VerdictAppsOwnRun
)

// ReviewerVerdictDecision decides one check run. A `tester` or `architect` run says a review
// passed or failed, so it is recorded only when the verdict App created it. A `legion-verdict` run
// is recorded from no App: the verdict App's is the Legion daemon's own output, which a record
// that kept it would settle a head on and wake a role on a second time, and any other App's is
// untrusted. The caller logs what it drops; the rule itself logs nothing, so every caller of it
// decides alike.
//
// The rule is about check runs only. A check suite has no name, and its recorder runs before the
// gate, so a suite never goes through it. A commit status carries no App, so a status named for a
// verdict check never stands in for one: it is an entry of its own kind, and never goes through
// the rule.
func ReviewerVerdictDecision(checkName, appID, verdictAppID string) ReviewerVerdict {
	switch checkName {
	case LegionVerdictCheck, "tester", "architect":
	default:
		return VerdictNotAVerdict
	}
	if verdictAppID == "" {
		return VerdictNoVerdictApp
	}
	if appID != verdictAppID {
		return VerdictUntrusted
	}
	if checkName == LegionVerdictCheck {
		return VerdictAppsOwnRun
	}
	return VerdictTrusted
}

func GithubIsBotSender(body map[string]any) bool {
	return strings.EqualFold(nestedString(body, "sender", "type"), "Bot")
}

func githubRepo(body map[string]any) (string, string) {
	owner := nestedString(body, "repository", "owner", "login")
	repo := nestedString(body, "repository", "name")
	if owner == "" || repo == "" {
		owner2, name2, found := strings.Cut(nestedString(body, "repository", "full_name"), "/")
		if found && owner == "" {
			owner = owner2
		}
		if found && repo == "" {
			repo = name2
		}
	}
	if owner == "" {
		owner = "unknown"
	}
	if repo == "" {
		repo = "unknown"
	}
	return owner, repo
}

func ContainsMention(body string, trigger string) bool {
	body = strings.ToLower(body)
	trigger = strings.ToLower(strings.TrimSpace(trigger))
	if body == "" || trigger == "" {
		return false
	}
	idx := strings.Index(body, trigger)
	for idx >= 0 {
		if mentionEdge(body, idx, idx+len(trigger)) {
			return true
		}
		next := idx + len(trigger)
		if next >= len(body) {
			return false
		}
		more := strings.Index(body[next:], trigger)
		if more < 0 {
			return false
		}
		idx = next + more
	}
	return false
}

type SlackEnvelopeInput struct {
	Body    map[string]any
	EventID string
	TraceID string
}

func SlackEnvelope(input SlackEnvelopeInput) Envelope {
	team := stringValue(input.Body["team_id"])
	if team == "" {
		team = "unknown"
	}
	event := mapValue(input.Body["event"])
	channel := stringValue(event["channel"])
	if channel == "" {
		channel = "unknown"
	}
	text := slackDeliveredText(input.Body)
	return Envelope{
		EventID:        input.EventID,
		Source:         "slack",
		SourceEventID:  stringValue(input.Body["event_id"]),
		Topic:          SlackSubject(team, channel, slackKind(input.Body)),
		DedupeKey:      "slack." + stringValue(input.Body["event_id"]),
		IssuedAt:       NowMillis(),
		PayloadSummary: slackSummary(input.Body, text),
		Payload:        slackPayload(input.Body, text),
		TraceID:        input.TraceID,
	}
}

func SlackEnvelopes(input SlackEnvelopeInput) []Envelope {
	item := SlackEnvelope(input)
	out := []Envelope{item}
	event := mapValue(input.Body["event"])
	thread := stringValue(event["thread_ts"])
	if thread != "" {
		team := stringValue(input.Body["team_id"])
		channel := stringValue(event["channel"])
		if team != "" && channel != "" {
			threaded := item
			threaded.Topic = SlackThreadSubject(team, channel, thread, slackKind(input.Body))
			// Thread copy FIRST, sharing the base dedupe key: per-(key, session)
			// dedupe + publish-order delivery means a dual-subscribed session gets
			// one push labeled with the most specific topic, while thread-only and
			// channel-only subscribers each get their matching copy.
			out = []Envelope{threaded, item}
		}
	}
	return out
}

// githubTopic builds the full topic path with number hierarchy.
// PR #7706 opened:        pr.7706
// Comment on PR #7706:    pr.7706.comment
// Review on PR #7706:     pr.7706.review
// Issue #42 opened:       issue.42
// Comment on issue #42:   issue.42.comment
// Push to branch main:    push.branch.main
// Push to tag v1.0.0:     push.tag.v1_0_0 (dots sanitized to underscores)
// workflow_run:            workflow.<filename>.<action>
// Its default-branch copy: default_branch.workflow.<filename>.<action>.<event> (GithubEnvelopes)
// Actions job finished:   job.<run_id>.completed (a check_run on the default branch, of a run with no pull request)
// Returns empty string for events that should not be routed (e.g. push to refs that aren't heads or tags).
func githubTopic(owner string, repo string, event string, body map[string]any) string {
	if runID, _, ok := githubActionsJob(event, body); ok {
		return GithubJobSubject(owner, repo, runID, "completed")
	}
	if event == "push" {
		refType, refName, ok := githubPushRefSegments(body)
		if !ok {
			return ""
		}
		return GithubPushSubject(owner, repo, refType, refName)
	}
	if event == "workflow_run" {
		filename := githubWorkflowFilename(body)
		action := stringValue(body["action"])
		if filename == "" || action == "" {
			return ""
		}
		return GithubWorkflowSubject(owner, repo, filename, action)
	}
	kind := githubEventKinds[event]
	if kind == "" {
		return ""
	}
	num := githubNumber(event, body)
	parent := githubParentKind(event, body)
	if num != "" && kind != parent {
		// e.g., pr.7706.comment, pr.7706.review, issue.42.comment
		return GithubSubject(owner, repo, parent+"."+num+"."+kind)
	}
	if num != "" {
		// e.g., pr.7706, issue.42
		return GithubSubject(owner, repo, kind+"."+num)
	}
	// e.g., ci (un-PR'd; filtered out by GithubEnvelopes)
	return GithubSubject(owner, repo, kind)
}

// githubPushRefSegments splits a push event's ref field into (refType, refName).
// Returns false for refs other than refs/heads/... or refs/tags/...
func githubPushRefSegments(body map[string]any) (refType, refName string, ok bool) {
	ref := stringValue(body["ref"])
	switch {
	case strings.HasPrefix(ref, "refs/heads/"):
		return "branch", strings.TrimPrefix(ref, "refs/heads/"), true
	case strings.HasPrefix(ref, "refs/tags/"):
		return "tag", strings.TrimPrefix(ref, "refs/tags/"), true
	}
	return "", "", false
}

// githubWorkflowFilename returns the basename of the workflow_run.path field,
// e.g. ".github/workflows/ci.yml" -> "ci.yml". Returns "" if the path is missing.
func githubWorkflowFilename(body map[string]any) string {
	path := nestedString(body, "workflow_run", "path")
	if path == "" {
		return ""
	}
	if idx := strings.LastIndex(path, "/"); idx >= 0 {
		return path[idx+1:]
	}
	return path
}

// nestedNumberString formats a nested numeric (or any) value as a string,
// returning "" if missing. JSON numbers always unmarshal to float64; whole
// values are formatted as integers so large IDs (e.g. GitHub run_id) do not
// render in scientific notation.
func nestedNumberString(body map[string]any, keys ...string) string {
	v := nested(body, keys...)
	if v == nil {
		return ""
	}
	if f, ok := v.(float64); ok && !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return fmt.Sprintf("%v", v)
}

// githubParentKind returns the entity type that owns the number.
// For issue_comment, checks body["issue"]["pull_request"] to distinguish PR vs issue.
func githubParentKind(event string, body map[string]any) string {
	if event == "issue_comment" && nested(body, "issue", "pull_request") != nil {
		return "pr"
	}
	return githubEventParents[event]
}

// githubEventParents names the resource an event's number belongs to; an issue_comment on a pull
// request belongs to the pull request instead (githubParentKind).
var githubEventParents = map[string]string{
	"pull_request":                "pr",
	"pull_request_review":         "pr",
	"pull_request_review_comment": "pr",
	"issues":                      "issue",
	"sub_issues":                  "issue",
	"issue_comment":               "issue",
}

// githubEventKinds names the topic kind of each GitHub event the listener publishes.
var githubEventKinds = map[string]string{
	"pull_request":                "pr",
	"issues":                      "issue",
	"sub_issues":                  "sub_issue",
	"push":                        "push",
	"check_run":                   "ci",
	"check_suite":                 "ci",
	"workflow_run":                "workflow",
	"issue_comment":               "comment",
	"pull_request_review":         "review",
	"pull_request_review_comment": "comment",
	"merge_group":                 "merge_group",
}

// githubJobKind is the kind a finished Actions job on the default branch, of a run with no pull
// request, is published under (githubActionsJob), and its payload's kind.
const githubJobKind = "job"

// githubMentionKind is the kind a mention copy is published under, after the repository or after
// the mentioning resource.
const githubMentionKind = "mention"

// githubDefaultBranchKind is the token a run's default-branch copy is published under after the
// repository (GithubDefaultBranchWorkflowSubject, githubDefaultBranchWorkflowCopy).
const githubDefaultBranchKind = "default_branch"

// GithubTopicKinds are the tokens that follow a GitHub topic's owner and name, sorted: every kind
// and parent kind the two tables name, githubMentionKind, githubJobKind and githubDefaultBranchKind
// (the push, workflow and checks topics begin `push`, `workflow` and `pr`). A token there that is
// none of these is not a GitHub topic kind.
var GithubTopicKinds = githubTopicKinds()

func githubTopicKinds() []string {
	kinds := []string{githubMentionKind, githubJobKind, githubDefaultBranchKind}
	for _, kind := range githubEventKinds {
		kinds = append(kinds, kind)
	}
	for _, parent := range githubEventParents {
		kinds = append(kinds, parent)
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

// GithubPRNumber returns a non-negative integer encoded as a JSON number or decimal-digit string.
func GithubPRNumber(value any) string {
	switch number := value.(type) {
	case float64:
		if math.IsNaN(number) || math.IsInf(number, 0) || number < 0 || number != math.Trunc(number) {
			return ""
		}
		return strconv.FormatFloat(number, 'f', -1, 64)
	case int:
		if number < 0 {
			return ""
		}
		return strconv.Itoa(number)
	case int64:
		if number < 0 {
			return ""
		}
		return strconv.FormatInt(number, 10)
	case uint64:
		return strconv.FormatUint(number, 10)
	case string:
		if number == "" {
			return ""
		}
		for _, character := range number {
			if character < '0' || character > '9' {
				return ""
			}
		}
		return number
	default:
		return ""
	}
}

func githubPositiveUint64(value any) uint64 {
	number := GithubPRNumber(value)
	if number == "" {
		return 0
	}
	id, err := strconv.ParseUint(number, 10, 64)
	if err != nil || id == 0 {
		return 0
	}
	return id
}

func githubNumber(event string, body map[string]any) string {
	switch event {
	case "pull_request", "pull_request_review", "pull_request_review_comment":
		return GithubPRNumber(nested(body, "pull_request", "number"))
	case "issues":
		return GithubPRNumber(nested(body, "issue", "number"))
	case "sub_issues":
		// GitHub delivers a sub-issue's change to each issue's repository: sub_issue_* to the
		// parent's, parent_issue_* to the child's. The number is that repository's issue.
		if strings.HasPrefix(stringValue(body["action"]), "parent_issue_") {
			return GithubPRNumber(nested(body, "sub_issue", "number"))
		}
		return GithubPRNumber(nested(body, "parent_issue", "number"))
	case "issue_comment":
		return GithubPRNumber(nested(body, "issue", "number"))
	case "check_run", "check_suite":
		if nums := githubCIPullRequests(event, body); len(nums) > 0 {
			return nums[0]
		}
	}
	return ""
}

func githubCommentEvent(event string) bool {
	switch event {
	case "issue_comment", "pull_request_review_comment", "pull_request_review":
		return true
	}
	return false
}

func githubCIEvent(event string) bool {
	switch event {
	case "check_run", "check_suite":
		return true
	}
	return false
}

// githubActionsJobURL is the details_url GitHub Actions gives the check run of each job it runs:
// the run's id, then the job's.
var githubActionsJobURL = regexp.MustCompile(`^https://github\.com/[^/]+/[^/]+/actions/runs/(\d+)/job/(\d+)$`)

// githubPullHeadRef is the head branch GitHub gives a check suite it runs on a pull request's
// head: the ref that head is fetched by. The number is anchored and admits no leading zero,
// because the CI store keys a record by the number as it is written, and `refs/pull/007/head`
// would key a second record beside the one the webhook's own pull_requests list keys.
var githubPullHeadRef = regexp.MustCompile(`^refs/pull/([1-9][0-9]*)/head$`)

// githubActionsJob reports whether a webhook is a finished GitHub Actions job on the repository's
// default branch, of a run with no pull request, and its run and job ids: a completed check_run
// that lists no pull request, from the GitHub Actions App, whose check suite's head_branch is the
// repository's default_branch and whose details_url names the run and the job. A merge queue's
// commit and a branch push run with no pull request too, and are most of a busy repository's jobs,
// so they are left out. The check run of a job of a pull request's run lists it and goes to the CI
// store instead (GithubCIObservations).
func githubActionsJob(event string, body map[string]any) (runID, jobID string, ok bool) {
	if event != "check_run" || stringValue(body["action"]) != "completed" {
		return "", "", false
	}
	if len(sliceValue(nested(body, "check_run", "pull_requests"))) > 0 || nestedString(body, "check_run", "app", "slug") != "github-actions" {
		return "", "", false
	}
	defaultBranch := nestedString(body, "repository", "default_branch")
	if defaultBranch == "" || nestedString(body, "check_run", "check_suite", "head_branch") != defaultBranch {
		return "", "", false
	}
	match := githubActionsJobURL.FindStringSubmatch(nestedString(body, "check_run", "details_url"))
	if match == nil {
		return "", "", false
	}
	return match[1], match[2], true
}

func githubCIPullRequests(event string, body map[string]any) []string {
	if !githubCIEvent(event) {
		return nil
	}
	obj := mapValue(body[event])
	if obj == nil {
		return nil
	}
	prs := sliceValue(obj["pull_requests"])
	var nums []string
	for _, pr := range prs {
		prMap := mapValue(pr)
		if prMap == nil {
			continue
		}
		if number := GithubPRNumber(prMap["number"]); number != "" {
			nums = append(nums, number)
		}
	}
	return nums
}

// githubCIHeadBranchPullRequest is the pull request a CI event's check suite names through its
// head branch, and "" when it names none. GitHub leaves a check suite's pull_requests list empty
// whenever it cannot resolve the pull request itself (a fork's head above all), and the listener
// then has nothing to key the observation by; the suite's head_branch still carries the ref the
// pull request's head is fetched by, so it attributes the event where pull_requests cannot. Only
// refs/pull/<n>/head does: refs/pull/<n>/merge is GitHub's merge commit, a merge queue's branch
// is the queue's own, and a branch push names no pull request at all.
func githubCIHeadBranchPullRequest(event string, body map[string]any) string {
	var branch string
	switch event {
	case "check_run":
		branch = nestedString(body, "check_run", "check_suite", "head_branch")
	case "check_suite":
		branch = nestedString(body, "check_suite", "head_branch")
	default:
		return ""
	}
	match := githubPullHeadRef.FindStringSubmatch(branch)
	if match == nil {
		return ""
	}
	return match[1]
}

func githubCommentBody(event string, body map[string]any) string {
	action := stringValue(body["action"])
	if event == "pull_request_review" {
		if action != "submitted" {
			return ""
		}
		return nestedString(body, "review", "body")
	}
	if action != "created" {
		return ""
	}
	return nestedString(body, "comment", "body")
}

func githubSummary(event string, body map[string]any) string {
	owner, repo := githubRepo(body)
	repository := owner + "/" + repo
	action := stringValue(body["action"])
	number := githubNumber(event, body)

	var summary string
	switch event {
	case "issue_comment":
		author := nestedString(body, "comment", "user", "login")
		if action == "created" {
			summary = fmt.Sprintf(
				"comment on %s#%s by %s: %s",
				repository,
				number,
				author,
				first(nestedString(body, "comment", "body"), 100),
			)
		} else {
			summary = fmt.Sprintf("comment %s on %s#%s by %s", action, repository, number, author)
		}
	case "pull_request_review_comment":
		line := nestedNumberString(body, "comment", "line")
		if line == "" {
			line = nestedNumberString(body, "comment", "original_line")
		}
		author := nestedString(body, "comment", "user", "login")
		path := nestedString(body, "comment", "path")
		if action == "created" {
			summary = fmt.Sprintf(
				"review comment on %s#%s by %s (%s:%s): %s",
				repository,
				number,
				author,
				path,
				line,
				first(nestedString(body, "comment", "body"), 80),
			)
		} else {
			summary = fmt.Sprintf(
				"review comment %s on %s#%s by %s (%s:%s)",
				action,
				repository,
				number,
				author,
				path,
				line,
			)
		}
	case "pull_request_review":
		summary = fmt.Sprintf(
			"review %s on %s#%s by %s",
			nestedString(body, "review", "state"),
			repository,
			number,
			nestedString(body, "review", "user", "login"),
		)
		if reviewBody := nestedString(body, "review", "body"); reviewBody != "" {
			summary += ": " + first(reviewBody, 80)
		}
	case "pull_request":
		if action == "closed" && boolValue(nested(body, "pull_request", "merged")) {
			summary = fmt.Sprintf(
				"pr merged: %s#%s by %s → %s",
				repository,
				number,
				nestedString(body, "pull_request", "merged_by", "login"),
				shortSHA(nestedString(body, "pull_request", "merge_commit_sha")),
			)
		} else {
			summary = fmt.Sprintf(
				"pr %s: %s#%s %s",
				action,
				repository,
				number,
				first(nestedString(body, "pull_request", "title"), 90),
			)
		}
	case "sub_issues":
		summary = fmt.Sprintf("sub issue %s: %s#%s", action, repository, number)
	case "issues":
		summary = fmt.Sprintf(
			"issue %s: %s#%s %s",
			action,
			repository,
			number,
			first(nestedString(body, "issue", "title"), 90),
		)
	case "push":
		_, refName, _ := githubPushRefSegments(body)
		summary = fmt.Sprintf(
			"push to %s: %s (%s) by %s",
			refName,
			first(nestedString(body, "head_commit", "message"), 70),
			shortSHA(stringValue(body["after"])),
			nestedString(body, "pusher", "name"),
		)
	case "workflow_run":
		status := nestedString(body, "workflow_run", "status")
		if conclusion := nestedString(body, "workflow_run", "conclusion"); conclusion != "" {
			status += "/" + conclusion
		}
		summary = fmt.Sprintf(
			"workflow %s %s run %s %s",
			nestedString(body, "workflow_run", "name"),
			nestedString(body, "workflow_run", "head_branch"),
			nestedNumberString(body, "workflow_run", "id"),
			status,
		)
	case "check_run":
		runID, _, ok := githubActionsJob(event, body)
		if !ok {
			summary = fmt.Sprintf("%s %s", event, action)
			break
		}
		status := nestedString(body, "check_run", "status")
		if conclusion := nestedString(body, "check_run", "conclusion"); conclusion != "" {
			status += "/" + conclusion
		}
		summary = fmt.Sprintf("job %s run %s %s", first(nestedString(body, "check_run", "name"), 90), runID, status)
	default:
		summary = fmt.Sprintf("%s %s", event, action)
	}
	return OneLineSummary(summary)
}

// githubPayload encodes, as one JSON object, the fields a consumer reads of an event the listener
// normalizes. Every event githubEventKinds names has a case here but check_suite, and a check run
// has one only as a finished Actions job: a pull request's CI folds into the CI store instead.
func githubPayload(event string, body map[string]any) string {
	repo := nestedString(body, "repository", "full_name")
	if repo == "" {
		owner, name := githubRepo(body)
		if owner != "unknown" && name != "unknown" {
			repo = owner + "/" + name
		}
	}
	action := stringValue(body["action"])
	number := githubNumber(event, body)

	var data map[string]string
	switch event {
	case "issue_comment":
		commentBody := nestedString(body, "comment", "body")
		data = map[string]string{
			"kind":        "comment",
			"action":      action,
			"repo":        repo,
			"number":      number,
			"title":       nestedString(body, "issue", "title"),
			"parent_kind": githubParentKind(event, body),
			"author":      nestedString(body, "comment", "user", "login"),
			"url":         nestedString(body, "comment", "html_url"),
		}
		markLegionFooter(data, commentBody)
		if action == "edited" {
			data["body_changed"] = "true"
		} else {
			addCappedBody(data, commentBody)
		}
	case "pull_request_review_comment":
		commentBody := nestedString(body, "comment", "body")
		data = map[string]string{
			"kind":        "comment",
			"action":      action,
			"repo":        repo,
			"number":      number,
			"title":       nestedString(body, "pull_request", "title"),
			"parent_kind": githubParentKind(event, body),
			"author":      nestedString(body, "comment", "user", "login"),
			"url":         nestedString(body, "comment", "html_url"),
			"path":        nestedString(body, "comment", "path"),
			"head_sha":    nestedString(body, "pull_request", "head", "sha"),
		}
		line := nestedNumberString(body, "comment", "line")
		if line == "" {
			line = nestedNumberString(body, "comment", "original_line")
		}
		data["line"] = line
		markLegionFooter(data, commentBody)
		if action == "edited" {
			data["body_changed"] = "true"
		} else {
			addCappedBody(data, commentBody)
		}
	case "pull_request_review":
		reviewBody := nestedString(body, "review", "body")
		data = map[string]string{
			"kind":        "review",
			"action":      action,
			"repo":        repo,
			"number":      number,
			"title":       nestedString(body, "pull_request", "title"),
			"parent_kind": "pr",
			"author":      nestedString(body, "review", "user", "login"),
			"url":         nestedString(body, "review", "html_url"),
			"state":       nestedString(body, "review", "state"),
			// Consumers order reviews by submitted_at, then review_id, rather than by delivery. The id
			// alone is not enough: GitHub assigns it when a review is created, and a pending review
			// keeps it when it is submitted later.
			"review_id":    GithubPRNumber(nested(body, "review", "id")),
			"submitted_at": nestedString(body, "review", "submitted_at"),
			"commit_id":    nestedString(body, "review", "commit_id"),
			"head_sha":     nestedString(body, "pull_request", "head", "sha"),
		}
		markLegionFooter(data, reviewBody)
		addCappedBody(data, reviewBody)
	case "pull_request":
		data = map[string]string{
			"kind":     "pr",
			"action":   action,
			"repo":     repo,
			"number":   number,
			"title":    nestedString(body, "pull_request", "title"),
			"author":   nestedString(body, "pull_request", "user", "login"),
			"url":      nestedString(body, "pull_request", "html_url"),
			"head_sha": nestedString(body, "pull_request", "head", "sha"),
			// before is the head a synchronize moved the branch from (GitHub sends it, with after,
			// only on synchronize): the Legion daemon reads the move a head arrives by from it.
			"before": stringValue(body["before"]),
			// sender is the account whose push the synchronize reports (the webhook's sender): the
			// daemon takes the move's push by it.
			"sender":   nestedString(body, "sender", "login"),
			"head_ref": nestedString(body, "pull_request", "head", "ref"),
			// head_repo is the repository the head branch lives in, which is this repository for a
			// branch of it and another for a fork's. Dispatch compares a check's results with a
			// pull request's head only when the two are the same, since anyone may open a fork's
			// pull request at any commit and title it after an issue (delivery's headAttribution).
			// GitHub sends null for it once a fork is deleted, which normalizes to the empty string.
			"head_repo": nestedString(body, "pull_request", "head", "repo", "full_name"),
			"base_ref":  nestedString(body, "pull_request", "base", "ref"),
			// state is GitHub's word for the pull request when the event happened, open or closed
			// (a merged one is closed, and merged says so). Only opened, reopened and closed name
			// a state in the action: a label, an edit, a lock and every other action can come after
			// a close, so Dispatch stores the state from this field (delivery's
			// recordPullRequestHead).
			"state": nestedString(body, "pull_request", "state"),
			// draft is GitHub's draft flag, and stack_read says this listener read the pull request's
			// stack (below): Dispatch's merge window takes a payload without them for an older
			// listener's, which leaves the draft unknown and the stack as it was.
			"draft":            strconv.FormatBool(boolValue(nested(body, "pull_request", "draft"))),
			"stack_read":       "true",
			"merged":           strconv.FormatBool(boolValue(nested(body, "pull_request", "merged"))),
			"merge_commit_sha": nestedString(body, "pull_request", "merge_commit_sha"),
			// merged_at is when GitHub merged the pull request, null and so absent until it has:
			// Dispatch orders two merges of one issue by it, since updated_at moves with every
			// later edit (delivery's MergeOfIssue).
			"merged_at":  nestedString(body, "pull_request", "merged_at"),
			"merged_by":  nestedString(body, "pull_request", "merged_by", "login"),
			"updated_at": nestedString(body, "pull_request", "updated_at"),
		}
		addCappedBody(data, nestedString(body, "pull_request", "body"))
		// GitHub puts a stack object in the event of a pull request in a stack; with none, the pull
		// request is in no stack, which stack_read above lets a reader tell from an older listener.
		if _, ok := nested(body, "pull_request", "stack").(map[string]any); ok {
			data["stack_number"] = nestedNumberString(body, "pull_request", "stack", "number")
			data["stack_base_ref"] = nestedString(body, "pull_request", "stack", "base", "ref")
			data["stack_position"] = nestedNumberString(body, "pull_request", "stack", "position")
			data["stack_size"] = nestedNumberString(body, "pull_request", "stack", "size")
		}
	case "merge_group":
		// A merge group GitHub asks checks of, or destroys, for Dispatch's merge window and the merge
		// queue's webhook cancel; its other actions are published nowhere. A destroyed group carries
		// GitHub's reason (dequeued, invalidated or merged); GitHub sends none with checks_requested,
		// and payloadJSON drops the empty value.
		if action != "checks_requested" && action != "destroyed" {
			return ""
		}
		data = map[string]string{
			"kind":     "merge_group",
			"action":   action,
			"repo":     repo,
			"head_sha": nestedString(body, "merge_group", "head_sha"),
			"head_ref": nestedString(body, "merge_group", "head_ref"),
			"base_sha": nestedString(body, "merge_group", "base_sha"),
			"base_ref": nestedString(body, "merge_group", "base_ref"),
			"reason":   nestedString(body, "reason"),
		}
	case "issues":
		issueBody := nestedString(body, "issue", "body")
		data = map[string]string{
			"kind":   "issue",
			"action": action,
			"repo":   repo,
			"number": number,
			"title":  nestedString(body, "issue", "title"),
			"author": nestedString(body, "issue", "user", "login"),
			"url":    nestedString(body, "issue", "html_url"),
		}
		addCappedBody(data, issueBody)
	case "sub_issues":
		// The event is published on the topic of the issue in the webhook's own repository
		// (githubNumber), so number is that issue's. The two issues can be in two repositories:
		// GitHub names the other in parent_issue_repo or sub_issue_repo, and each falls back to
		// the webhook's own repository.
		data = map[string]string{
			"kind":             "sub_issue",
			"action":           action,
			"repo":             repo,
			"number":           number,
			"parent_number":    GithubPRNumber(nested(body, "parent_issue", "number")),
			"parent_title":     nestedString(body, "parent_issue", "title"),
			"parent_url":       nestedString(body, "parent_issue", "html_url"),
			"parent_repo":      cmp.Or(nestedString(body, "parent_issue_repo", "full_name"), repo),
			"sub_issue_number": GithubPRNumber(nested(body, "sub_issue", "number")),
			"sub_issue_title":  nestedString(body, "sub_issue", "title"),
			"sub_issue_url":    nestedString(body, "sub_issue", "html_url"),
			"sub_issue_repo":   cmp.Or(nestedString(body, "sub_issue_repo", "full_name"), repo),
			"sender":           nestedString(body, "sender", "login"),
		}
	case "push":
		data = map[string]string{
			"kind":   "push",
			"repo":   repo,
			"ref":    stringValue(body["ref"]),
			"after":  stringValue(body["after"]),
			"before": stringValue(body["before"]),
			"pusher": nestedString(body, "pusher", "name"),
			// sender is the account that pushed, as a pull request's synchronize names it.
			"sender":       nestedString(body, "sender", "login"),
			"head_subject": FirstNonEmptyLine(nestedString(body, "head_commit", "message")),
			"commit_count": strconv.Itoa(len(sliceValue(body["commits"]))),
			"compare_url":  stringValue(body["compare"]),
		}
	case "workflow_run":
		headBranch := nestedString(body, "workflow_run", "head_branch")
		data = map[string]string{
			"kind":           "workflow",
			"action":         action,
			"repo":           repo,
			"workflow":       nestedString(body, "workflow_run", "name"),
			"path":           nestedString(body, "workflow_run", "path"),
			"branch":         headBranch,
			"head_branch":    headBranch,
			"status":         nestedString(body, "workflow_run", "status"),
			"conclusion":     nestedString(body, "workflow_run", "conclusion"),
			"event":          nestedString(body, "workflow_run", "event"),
			"run_id":         nestedNumberString(body, "workflow_run", "id"),
			"run_attempt":    nestedNumberString(body, "workflow_run", "run_attempt"),
			"head_sha":       nestedString(body, "workflow_run", "head_sha"),
			"pr_numbers":     githubWorkflowPullRequestNumbers(body),
			"run_started_at": nestedString(body, "workflow_run", "run_started_at"),
			"updated_at":     nestedString(body, "workflow_run", "updated_at"),
			"url":            nestedString(body, "workflow_run", "html_url"),
		}
	case "check_run":
		runID, jobID, ok := githubActionsJob(event, body)
		if !ok {
			return ""
		}
		data = map[string]string{
			"kind":         githubJobKind,
			"repo":         repo,
			"run_id":       runID,
			"job_id":       jobID,
			"name":         nestedString(body, "check_run", "name"),
			"status":       nestedString(body, "check_run", "status"),
			"conclusion":   nestedString(body, "check_run", "conclusion"),
			"started_at":   nestedString(body, "check_run", "started_at"),
			"completed_at": nestedString(body, "check_run", "completed_at"),
			"head_sha":     nestedString(body, "check_run", "head_sha"),
			"url":          nestedString(body, "check_run", "html_url"),
		}
	default:
		return ""
	}
	return payloadJSON(data)
}

func githubWorkflowPullRequestNumbers(body map[string]any) string {
	var numbers []string
	for _, pullRequest := range sliceValue(nested(body, "workflow_run", "pull_requests")) {
		number := nestedNumberString(mapValue(pullRequest), "number")
		if number != "" {
			numbers = append(numbers, number)
		}
	}
	return strings.Join(numbers, ",")
}

func addCappedBody(data map[string]string, body string) {
	capped, truncated := capBody(body)
	data["body"] = capped
	if truncated {
		data["body_truncated"] = "true"
	}
}

// markLegionFooter checks the uncapped body, not the capped one stored in "body": the 2048-rune
// cap can cut off a trailing footer on a long body, and this flag must still reflect its presence.
func markLegionFooter(data map[string]string, body string) {
	if strings.Contains(body, "<!-- legion:") {
		data["legion_footer"] = "true"
	}
}

func mentionEdge(body string, start int, end int) bool {
	if !mentionLeft(body, start) {
		return false
	}
	return mentionRight(body, end)
}

func mentionLeft(body string, idx int) bool {
	if idx == 0 {
		return true
	}
	return !mentionWord(rune(body[idx-1]))
}

func mentionRight(body string, idx int) bool {
	if idx >= len(body) {
		return true
	}
	return !mentionWord(rune(body[idx]))
}

func mentionWord(ch rune) bool {
	if ch >= 'a' && ch <= 'z' {
		return true
	}
	if ch >= '0' && ch <= '9' {
		return true
	}
	if ch == '_' {
		return true
	}
	if ch == '@' {
		return true
	}
	if ch == '.' {
		return true
	}
	return false
}

func slackKind(body map[string]any) string {
	event := mapValue(body["event"])
	if stringValue(event["type"]) == "app_mention" {
		return "mention"
	}
	return "message"
}

// slackSummary describes a message in one line, text being the words it delivers.
func slackSummary(body map[string]any, text string) string {
	event := mapValue(body["event"])
	message := slackMessage(event)
	subtype := stringValue(event["subtype"])
	channel := slackEventString(event, message, "channel")
	if channel == "" {
		channel = "unknown"
	}

	var summary string
	switch {
	case stringValue(event["type"]) == "app_mention":
		summary = fmt.Sprintf(
			"slack mention in %s from %s: %s",
			channel,
			slackEventString(event, message, "user"),
			first(text, 100),
		)
	case subtype == "":
		if thread := slackEventString(event, message, "thread_ts"); thread != "" {
			summary = fmt.Sprintf(
				"slack thread reply in %s from %s (thread %s): %s",
				channel,
				slackEventString(event, message, "user"),
				thread,
				first(text, 100),
			)
		} else {
			summary = fmt.Sprintf(
				"slack message in %s from %s: %s",
				channel,
				slackEventString(event, message, "user"),
				first(text, 100),
			)
		}
	case subtype == "bot_message":
		summary = fmt.Sprintf("slack bot message in %s from %s: %s", channel, slackBotName(event), first(text, 100))
	case subtype == "message_changed":
		summary = fmt.Sprintf(
			"slack message edited in %s by %s at %s: %s",
			channel,
			slackEventString(event, message, "user"),
			slackEventString(event, message, "ts"),
			first(text, 100),
		)
	case subtype == "message_deleted":
		summary = fmt.Sprintf("slack message deleted in %s: %s", channel, stringValue(event["deleted_ts"]))
	default:
		summary = fmt.Sprintf("slack %s message in %s: %s", subtype, channel, first(text, 100))
	}
	if suffix := slackFilesSuffix(slackEventSlice(event, message, "files")); suffix != "" {
		summary += suffix
	}
	return OneLineSummary(summary)
}

// slackPayload encodes a message's fields, text being the words it delivers.
func slackPayload(body map[string]any, text string) string {
	event := mapValue(body["event"])
	message := slackMessage(event)
	subtype := stringValue(event["subtype"])
	data := map[string]string{"kind": slackKind(body)}
	data["event_type"] = stringValue(event["type"])
	data["subtype"] = subtype
	data["team_id"] = stringValue(body["team_id"])
	data["channel_id"] = slackEventString(event, message, "channel")
	data["channel_type"] = slackEventString(event, message, "channel_type")
	data["user_id"] = slackEventString(event, message, "user")
	data["bot_id"] = slackEventString(event, message, "bot_id")
	data["bot_name"] = slackBotName(event)
	data["ts"] = slackEventString(event, message, "ts")
	data["event_ts"] = stringValue(event["event_ts"])
	data["thread_ts"] = slackEventString(event, message, "thread_ts")
	if subtype == "thread_broadcast" {
		data["root_ts"] = nestedString(event, "root", "ts")
	}
	if text != "" {
		capped, truncated := capBody(text)
		data["text"] = capped
		if truncated {
			data["body_truncated"] = "true"
		}
	}
	if subtype == "message_changed" {
		data["edited_by"] = nestedString(message, "edited", "user")
	}
	if subtype == "message_deleted" {
		data["deleted_ts"] = stringValue(event["deleted_ts"])
	}
	files := slackEventSlice(event, message, "files")
	if len(files) > 0 {
		data["file_count"] = strconv.Itoa(len(files))
		var filePairs []string
		for _, file := range files {
			if len(filePairs) == 10 {
				break
			}
			fileData := mapValue(file)
			if fileData == nil {
				continue
			}
			filePairs = append(filePairs, stringValue(fileData["name"])+"|"+stringValue(fileData["filetype"]))
		}
		data["files"] = strings.Join(filePairs, ",")
	}
	if attachments := slackEventSlice(event, message, "attachments"); len(attachments) > 0 {
		data["attachment_count"] = strconv.Itoa(len(attachments))
	}
	return payloadJSON(data)
}

func slackMessage(event map[string]any) map[string]any {
	if stringValue(event["subtype"]) == "message_changed" {
		if message := mapValue(event["message"]); message != nil {
			return message
		}
	}
	return event
}

func slackEventString(event, message map[string]any, key string) string {
	if value := stringValue(message[key]); value != "" {
		return value
	}
	return stringValue(event[key])
}

func slackBotName(event map[string]any) string {
	if username := stringValue(event["username"]); username != "" {
		return username
	}
	if name := nestedString(event, "bot_profile", "name"); name != "" {
		return name
	}
	return stringValue(event["bot_id"])
}

// slackEventSlice is the list a message carries under key, or, when the message carries none and
// the event is an edit, the one the event carries beside the edited message.
func slackEventSlice(event, message map[string]any, key string) []any {
	if items := sliceValue(message[key]); len(items) > 0 {
		return items
	}
	if stringValue(event["subtype"]) == "message_changed" {
		return sliceValue(event[key])
	}
	return nil
}

// slackDisplayFields are the field names an attachment or a block shows words under, ranked in
// the order Slack renders them. alt_text is the string Slack renders in an image block's place,
// and author_subname the one it renders beside author_name. The ninth, slackFallbackField, is not
// ranked among them: it is read after everything else its object carries.
var slackDisplayFields = []string{
	"pretext", "author_name", "author_subname", "title", "text", "alt_text", "value", "footer",
}

// slackFallbackField is an attachment's fallback: the plain-text copy of the attachment that Slack
// shows only where the attachment itself cannot be shown, so nobody who sees the attachment's own
// fields and blocks render sees it. It is read last, once the object's whole subtree has been read,
// and only when that subtree has not already yielded it, so it never stands ahead of the body it
// copies and never says that body's words a second time.
const slackFallbackField = "fallback"

// slackOwnTextEntities resolves the three entities Slack escapes in a message's own text, in one
// left-to-right pass, so that a rich_text segment's unescaped copy of those same words reads as
// the copy it is.
var slackOwnTextEntities = strings.NewReplacer("&amp;", "&", "&lt;", "<", "&gt;", ">")

// slackDeliveredText is every word a Slack message delivers: its own text, then each display
// string its blocks and its attachments carry that neither repeats the message's own words nor a
// string the object showing it has already shown, a line apiece. Blocks come first because Slack
// renders them as the message body and an attachment after it, so an attachment's fallback is
// never read ahead of the body. An app posts its words there as often as in the message's own text,
// and a deleted message delivers none. A rich_text block that only repeats the message's own
// words is left unread: it is the Slack client's structured copy of them.
func slackDeliveredText(body map[string]any) string {
	event := mapValue(body["event"])
	if stringValue(event["subtype"]) == "message_deleted" {
		return ""
	}
	message := slackMessage(event)
	own := slackEventString(event, message, "text")
	var walk slackTextWalk
	if strings.TrimSpace(own) != "" {
		walk.own = slackOwnTextEntities.Replace(own)
	}
	walk.takeOwn(own)
	walk.walk(slackEventSlice(event, message, "blocks"))
	walk.walk(slackEventSlice(event, message, "attachments"))
	return walk.text
}

// slackTextWalk collects the display strings of an attachment or block tree into one text.
type slackTextWalk struct {
	text string
	// runes is the rune count of text, kept as it grows so no piece recounts the whole.
	runes int
	// ownWords is the message's own text and each of its non-blank lines, and it is the only
	// thing a piece is compared against walk-wide: those words the message already says itself,
	// so a block or an attachment saying them again, anywhere in the tree, says nothing new. No
	// piece gathered from the tree joins them — two objects carrying the same string are two
	// words a reader sees, and dropping the second loses one of them; what one object repeats
	// under its own keys is slackWalkPieces's to drop. takeOwn builds the set, so a message
	// with no text of its own allocates none.
	ownWords map[string]struct{}
	// own is the message's own text with Slack's entities resolved, kept only when that text
	// holds a word at all. It is what the outermost rich_text object is measured against before
	// the walk reads it, and it is read for nothing else: it never removes a piece already taken
	// and never bears on a piece gathered elsewhere in the message.
	own string
}

// full reports that the text has run past what an envelope carries. It bounds the work the walk
// does and nothing else: where the delivered text is cut is capBody's decision.
func (w *slackTextWalk) full() bool {
	return w.runes > maxEnvelopeTextRunes
}

// take appends a display string, unless it holds no word or is exactly the message's own words or
// one of their lines, which the message has delivered already.
func (w *slackTextWalk) take(piece string) {
	if w.full() || strings.TrimSpace(piece) == "" {
		return
	}
	if _, own := w.ownWords[piece]; own {
		return
	}
	if w.text == "" {
		w.text = piece
		w.runes = utf8.RuneCountInString(piece)
	} else {
		w.text += "\n" + piece
		w.runes += 1 + utf8.RuneCountInString(piece)
	}
}

// takeOwn delivers the message's own text as the one piece it is, and records it and each of its
// lines in ownWords beside it. Slack tells app authors to put a message's plain-text copy in text
// and its formatting in a rich_text block, which carries those same words a segment apiece, so a
// block that adds one line to them delivers that line and not the rest a second time. These are
// the only words compared across the whole walk, because they are the only ones the message is
// known to have delivered before the tree is read at all.
func (w *slackTextWalk) takeOwn(own string) {
	w.take(own)
	if strings.TrimSpace(own) == "" {
		return
	}
	w.ownWords = map[string]struct{}{own: {}}
	for _, line := range strings.Split(own, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		w.ownWords[line] = struct{}{}
	}
}

// walk delivers every display string an attachment or block tree carries, in the order
// slackWalkPieces reads them, and stops once the text has run past what an envelope carries.
func (w *slackTextWalk) walk(value any) {
	if w.full() {
		return
	}
	slackWalkPieces(value, w.own, func(piece string) bool {
		w.take(piece)
		return !w.full()
	})
}

// slackWalkPieces yields to visit every display string value carries, in the one order the walk
// reads them, and stops as soon as visit asks for no more; it reports whether to go on. An object
// is read through the key order slackWalkKeys gives it, a string under a display name is a piece
// and every other value is descended into, so that a block's nested text reaches visit in the
// place the object shows it; an array is descended in index order. A string that holds no word is
// never yielded.
//
// An object yields a given string once: an attachment whose title is also its text shows one word
// under two of its own names, and that is one piece. The comparison reaches the object's own keys
// and never its subtree — a nested text object, and each element of a fields array, is an object
// of its own with a tally of its own — because a subtree-wide tally would drop a nested block's
// word for matching a title above it, and nothing is compared across objects, so two attachments
// reading "web-1 ok" and "web-2 ok" both deliver their ok. At most one string is yielded per ranked
// display name, so the tally holds eight at the most and is scanned straight through.
//
// fallback is the one exception to both, and slackWalkFallback reads it: a string fallback that
// holds a word is yielded after every other key of its object, and only when nothing anywhere in
// that object's subtree yielded the same string, because it is the plain-text copy of exactly that
// subtree. An attachment whose fallback repeats its title, or the text of its own section block,
// delivers that line once. A fallback that is not a string is no piece, and is descended into in
// the alphabetical tail like any other container.
//
// measure is the message's own text, with Slack's entities resolved, while a rich_text object is
// still to be measured against it, and empty once one has been. rich_text is the only kind name
// the walk recognises, and only to skip the whole object — yielding nothing, descending nothing —
// when the object says nothing that text does not say already. The Slack client's structured copy
// of a person's words satisfies that by construction, since it is built from those words; an app's
// own rich text, which Slack tells app authors to post beside a short text field, does not, and so
// is read like any other block. The question is asked once, for the outermost rich_text object: an
// object that is read is read with measure cleared, so every rich_text nested inside it is read as
// part of it, and a chain of them costs one pass and not one per level.
func slackWalkPieces(value any, measure string, visit func(string) bool) bool {
	switch node := value.(type) {
	case map[string]any:
		if measure != "" && stringValue(node["type"]) == "rich_text" {
			if slackOwnWordsOnly(node, measure) {
				return true
			}
			measure = ""
		}
		if fallback, isString := node[slackFallbackField].(string); isString && strings.TrimSpace(fallback) != "" {
			return slackWalkFallback(node, fallback, measure, visit)
		}
		return slackWalkObject(node, measure, visit)
	case []any:
		for _, item := range node {
			if !slackWalkPieces(item, measure, visit) {
				return false
			}
		}
	}
	return true
}

// slackWalkFallback reads an object that carries fallback, a string holding a word: every other key
// of it first, through slackWalkObject, with visit wrapped to note whether the subtree yields
// fallback, then fallback itself unless it did. Only such an object pays for the wrapper, so every
// other object's pieces reach visit with no call in between.
func slackWalkFallback(node map[string]any, fallback, measure string, visit func(string) bool) bool {
	said := false
	if !slackWalkObject(node, measure, func(piece string) bool {
		said = said || piece == fallback
		return visit(piece)
	}) {
		return false
	}
	return said || visit(fallback)
}

// slackWalkObject reads an object's keys in the order slackWalkKeys gives them, as slackWalkPieces
// describes: a string under a display name is a piece unless the object has already yielded it
// under another, and every other value is descended into.
func slackWalkObject(node map[string]any, measure string, visit func(string) bool) bool {
	var yielded []string
	for _, key := range slackWalkKeys(node) {
		text, isString := node[key].(string)
		switch {
		case !isString:
			if !slackWalkPieces(node[key], measure, visit) {
				return false
			}
		case strings.TrimSpace(text) == "" || slices.Contains(yielded, text):
			// No word to read, or this object's own word under a second of its names.
		default:
			yielded = append(yielded, text)
			if !visit(text) {
				return false
			}
		}
	}
	return true
}

// slackOwnWordsOnly reports that every display string anywhere in value is already held by own,
// the message's own text with Slack's entities resolved. It reads value through slackWalkPieces,
// as the walk itself does, so the strings it measures are the strings the walk would deliver, and
// it stops at the first one own does not hold. It reads with no measurement left to make, so a
// rich_text object nested in value is traversed here once and measured nowhere. It reads nothing
// but value and own.
func slackOwnWordsOnly(value any, own string) bool {
	ownWords := true
	slackWalkPieces(value, "", func(piece string) bool {
		ownWords = strings.Contains(own, piece)
		return ownWords
	})
	return ownWords
}

// slackWalkKeys is the order an object's keys are read in: the display names it carries, ranked as
// slackDisplayFields ranks them, then its remaining keys alphabetically. A remaining key whose
// value is a string is left out: a string under a name Slack does not display is not a word a
// person reads, and a string is nothing to descend into, so such a key can contribute nothing. A
// string fallback is left out with them, because slackWalkFallback reads it once the rest is read;
// a fallback holding anything else is a remaining key like any other.
func slackWalkKeys(node map[string]any) []string {
	var keys []string
	for _, field := range slackDisplayFields {
		if _, has := node[field]; has {
			keys = append(keys, field)
		}
	}
	display := len(keys)
	for key, item := range node {
		if _, isString := item.(string); isString {
			continue
		}
		if slices.Contains(slackDisplayFields, key) {
			continue
		}
		keys = append(keys, key)
	}
	slices.Sort(keys[display:])
	return keys
}

func slackFilesSuffix(files []any) string {
	if len(files) == 0 {
		return ""
	}
	file := mapValue(files[0])
	label := nestedString(file, "title")
	if label == "" {
		label = stringValue(file["filetype"])
	}
	return fmt.Sprintf(" (%d file(s): %s)", len(files), first(label, 80))
}

// payloadJSON encodes a webhook payload without its empty fields. Every value is copied from the
// webhook and the listener publishes the envelope whole, so each is capped at maxEnvelopeTextRunes
// (a body, which says it was cut, caps itself first).
func payloadJSON(data map[string]string) string {
	for key, value := range data {
		if value == "" {
			delete(data, key)
			continue
		}
		data[key] = truncateWithEllipsis(value, maxEnvelopeTextRunes)
	}
	out, _ := json.Marshal(data)
	return string(out)
}

func nested(body map[string]any, keys ...string) any {
	var cur any = body
	for _, key := range keys {
		item := mapValue(cur)
		if item == nil {
			return nil
		}
		cur = item[key]
	}
	return cur
}

func nestedString(body map[string]any, keys ...string) string {
	return stringValue(nested(body, keys...))
}

func mapValue(value any) map[string]any {
	item, _ := value.(map[string]any)
	return item
}

func sliceValue(value any) []any {
	items, _ := value.([]any)
	return items
}

func stringValue(value any) string {
	switch text := value.(type) {
	case string:
		return text
	default:
		return ""
	}
}

func first(s string, maxRunes int) string {
	return truncateWithEllipsis(FirstNonEmptyLine(s), maxRunes)
}

// FirstNonEmptyLine is the first line of s that holds more than whitespace, without its leading
// spaces, tabs and carriage returns: the line OneLineSummary cuts, and the line Dispatch cuts
// where no reference crosses the cut (refs.FirstLine).
func FirstNonEmptyLine(s string) string {
	for line := range strings.SplitSeq(s, "\n") {
		line = strings.TrimLeft(line, " \t\r")
		if strings.TrimSpace(line) != "" {
			return line
		}
	}
	return ""
}

// OneLineSummary returns the first non-empty message line, capped at 160 runes
// including its ellipsis. It is the common human-facing summary contract for
// normalized webhooks, listener API messages, and settled CI notifications.
func OneLineSummary(s string) string {
	line := FirstNonEmptyLine(s)
	runes := []rune(line)
	if len(runes) <= 160 {
		return line
	}
	return string(runes[:159]) + "…"
}

func truncateWithEllipsis(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	if maxRunes <= 0 {
		return "…"
	}
	return string([]rune(s)[:maxRunes]) + "…"
}

// maxEnvelopeTextRunes caps each text an envelope copies from its webhook body. The listener
// publishes an envelope to NATS whole, and a publish larger than the server's max payload (1 MiB
// by default) fails, so no field may grow with the webhook it came from. The listener checks a
// delivery's signature, not its fields' lengths, so a field GitHub itself bounds (its interface
// stops a title at 256 characters) is capped as well as one it does not (a ref, a path, a workflow
// name, a commit message). A comment or review body, which GitHub allows up to 65,536 characters,
// is cut without an ellipsis and says so in body_truncated.
const maxEnvelopeTextRunes = 2048

func capBody(s string) (string, bool) {
	runes := []rune(s)
	if len(runes) <= maxEnvelopeTextRunes {
		return s, false
	}
	return string(runes[:maxEnvelopeTextRunes]), true
}

func shortSHA(sha string) string {
	runes := []rune(sha)
	if len(runes) <= 7 {
		return sha
	}
	return string(runes[:7])
}

func boolValue(value any) bool {
	flag, _ := value.(bool)
	return flag
}
