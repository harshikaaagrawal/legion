package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/envoy/httpoutage"
)

// Client is the Dispatch surface the daemon needs. It exposes only reads and writes the daemon owns.
type Client interface {
	ListIssues(ctx context.Context, project string, statuses []string) ([]IssueSummary, error)
	// ListChildren is every issue whose Dispatch parent is parent, in any project, as summaries in
	// Dispatch's order: a parent's children are not all of its own project, and the project
	// listing names none of another. A summary carries no project; its key names it.
	ListChildren(ctx context.Context, parent string) ([]IssueSummary, error)
	// DeliveryRank reads Dispatch's decision for exactly the given line, slot holders and keys of
	// the line that wait for a slot.
	DeliveryRank(ctx context.Context, project string, returned, starting, holding, waiting []string) (DeliveryRankAnswer, error)
	// ParkedLabelled is the project's issues that carry LegionLabel and stand in one of
	// ParkedStatuses, as Dispatch's listing answers them: the issues among which a person's approval
	// can queue that person's handover, read with none of an issue's documents, asks or children.
	ParkedLabelled(ctx context.Context, project string) ([]IssueSummary, error)
	// IssueRow reads one issue's row alone, GET /api/v2/issues/{key}?exclude=artifacts: the issue's
	// own fields, read with none of its documents, so the read's time does not grow with them. It is
	// the daemon's one read of one issue. Where Dispatch refuses that read as one it does not serve
	// (a 4xx other than a 404 IssueNotFound, a 408 and a 429: a Dispatch older than the row read
	// answers 400 QUERY_KEY_UNKNOWN), it reads the issue's whole detail, GET /api/v2/issues/{key},
	// and on the same refusal of that read GET /api/v1/issues/{key}, and returns the answer of the
	// last read it makes as it is, so a missing issue is Missing on every Dispatch and no refusal of
	// the row read is. Before each of those detail reads it logs one Warn line, "Dispatch does not
	// serve the issue row read; reading the issue's whole detail", with the issue, the refusal
	// (`refused`, its status and its code) and the read it makes next (`read`). A success, a 404
	// IssueNotFound and every other failure (a 5xx, a 408, a 429, a transport failure, a deadline)
	// are returned at once. It keeps no memory of a refusal, so the first read after Dispatch serves
	// the row read is the row read.
	IssueRow(ctx context.Context, key string) (Issue, error)
	// IssueChildren reads one issue's direct children as Dispatch lists them, every status, icebox
	// included, in Dispatch's order: GET /api/v2/issues/{key}?exclude=artifacts&include=children,
	// the issue's row with its children and none of its documents. It is the close's read of the
	// children beside its record (record.CheckReadAnswer.Children). Where Dispatch refuses that
	// read as one it does not serve (IssueRow's rule), it reads GET
	// /api/v2/issues/{key}?include=children, and on the same refusal of that read GET
	// /api/v1/issues/{key}, which lists the children unasked, and returns the answer of the last
	// read it makes as IssueRow does. Before each of those reads it logs one Warn line, "Dispatch
	// does not serve the issue children read; reading the issue's whole detail", with the issue,
	// the refusal (`refused`) and the read it makes next (`read`). An answer with no `children`
	// member is an error naming the read, so a read that lists none is never taken for an issue
	// with no child; `"children": []` is an issue with none, an empty slice.
	IssueChildren(ctx context.Context, key string) ([]IssueChild, error)
	// IssueResults is Dispatch's computed state of each check of the issue's Verification
	// document (GET /api/v1/issues/{key}/results, with no query), and IssueResultsAt the same
	// states with each check compared with commit alone (?at=<commit>).
	IssueResults(ctx context.Context, key string) (IssueResults, error)
	IssueResultsAt(ctx context.Context, key, commit string) (IssueResults, error)
	// SetStatusAt writes the issue's status as the daemon, fenced on the issue's sequence as the
	// caller read it (issue.LastSeq), so a change Dispatch recorded since that read is refused
	// ISSUE_CHANGED rather than written over. The daemon's own queued writes (the outbox's status
	// row) and every route that writes a status for its caller (set_status, release_children,
	// rerun_child) go through it; the todo that starts a next change goes marked
	// (SetStatusMarked), and through it only where Dispatch does not serve that route.
	SetStatusAt(ctx context.Context, issue Issue, status string) (Issue, error)
	// SetAcceptanceStatus is SetStatusAt for the daemon's own acceptance of an issue, retro or
	// done, sent with refuse_open_foreign_children: Dispatch refuses it while a child of another
	// project is open under the issue (409 ForeignChildOpen, an *Error naming each in its Issues),
	// and when anything was recorded on the issue since the caller read it (409 ISSUE_CHANGED).
	// sign_off and close_root write their status with it, before the daemon records the
	// acceptance or the close.
	SetAcceptanceStatus(ctx context.Context, write AcceptanceWrite) (Issue, error)
	// SetStatusMarked is SetStatusAt marked with writeID, a UUID of the caller's own, which
	// Dispatch stores on the write's own issue event (`write_id`) and on no other, so the caller
	// tells that event from any other write's: POST /api/v2/issues/{key}/status-writes, fenced on
	// issue.LastSeq, under a key of the write, that sequence and keyRound, the count of the
	// refusals that wrote nothing which the caller sent the write again after. Dispatch stores a
	// given UUID on at most one event, so a writeID an event already carries is refused 409
	// WriteIDTaken. The outbox sends the todo that starts a next change with it
	// (record.NextChangeStatusRow). Its error, nil included, reads as a Verdict (VerdictOf), and a
	// Dispatch that does not serve the route answers its router's 404 (NoRouteAtV2).
	SetStatusMarked(ctx context.Context, issue Issue, status, writeID string, keyRound int) (Issue, error)
	// ReleaseClaim clears the issue's Dispatch claim through DELETE
	// /api/v1/issues/{key}/claim, as the daemon's own session. Dispatch answers 409
	// ISSUE_CLAIMED when this caller may not release the holder, and 409 CLAIM_CONTENDED when
	// the holder changed twice while the request ran, so nothing was applied.
	ReleaseClaim(ctx context.Context, key string) error
	HandOver(ctx context.Context, issue Issue, status string) error
	PostMessage(ctx context.Context, key, body string) error
	MessageBodiesSince(ctx context.Context, key string, since time.Time) ([]string, error)
	Artifacts(ctx context.Context, key string) ([]Artifact, error)
	// UploadArtifact writes a markdown document on the issue under name, and answers the slug
	// Dispatch filed it under. It names no token, so it is meant as a first upload, and the outbox
	// uploads only a name the issue lists no document under (messageArtifact). Since
	// legion-envoy-v32.36.1 Dispatch stores an upload naming no token over a name the issue already
	// holds, as it did before it began to ask for one, and counts it
	// (envoy_dispatch_document_replacements_unguarded_total); a token behind the live document is
	// still refused 409 PRECONDITION_FAILED.
	UploadArtifact(ctx context.Context, key, name, content string) (slug string, err error)
	// ArtifactToken reads the whole-document token and the version of the issue's document at
	// slug, which an upload names to replace exactly what it read (UploadArtifactOver). A
	// document the issue does not hold is ErrDocumentNotFound.
	ArtifactToken(ctx context.Context, key, slug string) (DocumentToken, error)
	// UploadArtifactOver writes a markdown document on the issue under name over the version whose
	// token it names, and answers the slug Dispatch filed it under. An empty token names none, as
	// the first write of a document does. A token the document moved past is refused with the
	// token that stands (StaleDocument).
	UploadArtifactOver(ctx context.Context, key, name, content, token string) (slug string, err error)
	// EventsAfter is the issue's event log after a sequence, oldest first, each event as Dispatch
	// serves it: the boot catch-up's read of what a root's durable stream may not have delivered.
	EventsAfter(ctx context.Context, key string, after int64) ([]json.RawMessage, error)
	Approval(ctx context.Context, artifactID string) (Approval, error)
	// Ask reads one ask by its id (GET /api/v1/asks/{id}): its state and who resolved it (the
	// type Ask).
	Ask(ctx context.Context, id string) (Ask, error)
	// Reviews is every review Dispatch keeps of a document, newest first.
	Reviews(ctx context.Context, artifactID string) ([]Review, error)
	DocumentVersion(ctx context.Context, artifactID string, version int) (string, error)
	// PlanDocument reads one version of a document with its typed blocks and the issue carrying
	// it (the type DocumentVersion): what register_plan reads a plan from at the version its owner
	// gave. A Dispatch that predates the read with blocks answers ErrNoBlocks.
	PlanDocument(ctx context.Context, artifactID string, version int) (DocumentVersion, error)
	// ArtifactChanges is what changed in a document between two of its stored versions, as
	// Dispatch reads the two (GET /api/v1/artifacts/{id}/changes). A Dispatch that answers 404
	// ARTIFACT_NOT_FOUND there is ErrDocumentNotFound, and its router's 404 `no route for …` or a
	// 405 is ErrNoChangesRoute.
	ArtifactChanges(ctx context.Context, artifactID string, from, to int) (ArtifactChanges, error)
	// ApprovedVersionBefore is the highest version of the document below version that a review
	// approved (GET /api/v1/artifacts/{id}/reviews), 0 when no review approved one. A Dispatch
	// that answers 404 ARTIFACT_NOT_FOUND there is ErrDocumentNotFound.
	ApprovedVersionBefore(ctx context.Context, artifactID string, version int) (int, error)
	Handoff(ctx context.Context, id string) (Handoff, error)
	// PutGatedSteps publishes the design-gate steps the deployment gates onto project's Dispatch
	// project row, in the order it gates them; an empty list is a deployment that gates none.
	PutGatedSteps(ctx context.Context, project string, steps []string) error
	// PutDesignGates publishes the document each of the issue's design-gate steps records onto
	// the issue's Dispatch row, replacing whatever set it holds; an empty list is an issue whose
	// gates record none.
	PutDesignGates(ctx context.Context, key string, gates []DesignGateDocument) error
	// PutRoleHolders publishes the session that holds each Legion role of the issue onto the
	// issue's Dispatch row, replacing whatever set it holds; an empty list is an issue where no
	// session holds a role.
	PutRoleHolders(ctx context.Context, key string, holders []RoleHolder) error
	// PutStep writes one start or one end of a step onto Dispatch's record id of the issue's
	// steps. Dispatch writes each field once and keeps every field the write leaves out.
	PutStep(ctx context.Context, key, id string, write StepWrite) error
	// PutStepRating writes the rating a retro gave the plan onto the retro's record id of the
	// issue, with the record's identity in write, on the record's rating route. Dispatch writes
	// each field once, so a rating sent again changes nothing.
	PutStepRating(ctx context.Context, key, id string, write StepWrite, rating PlanRating) error
	// PutStepExperiment writes the experiment and the variant of the record's issue onto the
	// record id of the issue, with the run's identity in write, on the record's experiment route.
	// Dispatch writes each field once, so a pair sent again changes nothing.
	PutStepExperiment(ctx context.Context, key, id string, write StepWrite, experiment StepExperiment) error
	// PutPlan writes the plan one run of the issue carries out onto Dispatch's plan id of the
	// issue. Its source, document, version and tasks are one fact: a write whose version is above
	// the version Dispatch holds replaces all four, and one at or below it changes nothing (a
	// version left out, the source default, counts as 0), so a plan sent again or late changes nothing.
	PutPlan(ctx context.Context, key, id string, plan PlanWrite) error
	// WebhookAppInstalled is whether Dispatch's GitHub App, the one GitHub sends a repository's
	// webhook events through, is installed on repo (owner/name).
	WebhookAppInstalled(ctx context.Context, repo string) (bool, error)
}

// DesignGateDocument is one entry of an issue's design-gate publication, as Dispatch's route
// takes and answers it: Step is `criteria` or `spec`, ArtifactID the document that step's gate
// recorded, and Holds whether the issue's tree is gated on that step, which Dispatch's advice
// reads in place of the project's gated steps. Holds is sent as null only for an entry an older
// daemon queued without it, which Dispatch answers by the project's list. The step is a string
// here rather than the record's own type, because this package names Dispatch's wire shapes and
// imports no record of the daemon's.
type DesignGateDocument struct {
	Step       string `json:"step"`
	ArtifactID string `json:"artifact_id"`
	Holds      *bool  `json:"holds"`
}

// RoleHolder is one entry of an issue's role-holder publication, as Dispatch's route takes it: Role
// is one of the six Legion roles and Session the session that holds it on the issue, Claim the claim
// it holds the role by and WorksStep whether that claim works the role's step. The role is a
// string here rather than claim.Role, because this package names Dispatch's wire shapes.
type RoleHolder struct {
	Role      string `json:"role"`
	Session   string `json:"session"`
	Claim     string `json:"claim,omitempty"`
	WorksStep bool   `json:"works_step,omitempty"`
}

// StepWrite is the body of a step record's write, as Dispatch's route takes it, the actor aside:
// every identity field of the step, written whatever its value, and each field the write may not
// know as a pointer, left out when nil. Dispatch writes each field once and keeps what a write
// leaves out, and it takes a text field sent as "" as left out; a time and ReturnedTo are pointers
// because their zero is a value (a moment, and the retro's place 0). Answers is a pointer because
// an empty list is a value too, a step with no call, apart from not knowing. It mirrors the
// record's own StepRecord, the rating and the experiment aside, because this package imports no
// record of the daemon's.
type StepWrite struct {
	Task       string        `json:"task"`
	Step       int           `json:"step"`
	Kind       string        `json:"kind"`
	Role       string        `json:"role"`
	Type       string        `json:"type"`
	Agent      string        `json:"agent"`
	Generation uint64        `json:"generation"`
	Session    *string       `json:"session,omitempty"`
	Model      *string       `json:"model,omitempty"`
	SetModel   *string       `json:"set_model,omitempty"`
	Answers    *[]ModelCalls `json:"answers,omitempty"`
	StartedAt  *time.Time    `json:"started_at,omitempty"`
	EndedAt    *time.Time    `json:"ended_at,omitempty"`
	Result     *string       `json:"result,omitempty"`
	ReturnedTo *int          `json:"returned_to,omitempty"`
	Report     *string       `json:"report,omitempty"`
}

// ModelCalls is one model that answered a step's agent and the calls it answered, as Dispatch's
// step route takes an entry of answers. It mirrors the record's own ModelCalls, which the outbox
// converts to it; internal/daemon's TestAStepRecordReachesDispatchWithEveryField holds the two to
// the same fields.
type ModelCalls struct {
	Model string `json:"model"`
	Calls uint64 `json:"calls"`
}

// PlanRating is a retro's rating of the plan, from 1 to 5, and its reason, as the record's rating
// route takes them beside the step write (HTTPClient.PutStepRating). It mirrors the record's own
// PlanRating, which the outbox converts to it, because this package imports no record of the
// daemon's; internal/daemon's TestAStepRecordReachesDispatchWithEveryField holds the two to the
// same fields.
type PlanRating struct {
	Rating int    `json:"rating"`
	Reason string `json:"rating_reason"`
}

// StepExperiment is the experiment a draw put an issue in and the variant it drew there, as the
// record's experiment route takes them beside the run's identity (HTTPClient.PutStepExperiment),
// both written or neither. It mirrors the record's own StepExperiment, which the outbox converts to
// it, because this package imports no record of the daemon's; internal/daemon's
// TestAStepRecordReachesDispatchWithEveryField holds the two to the same fields.
type StepExperiment struct {
	Experiment string `json:"experiment"`
	Variant    string `json:"variant"`
}

// PlanWrite is the body of a plan's write, as Dispatch's route takes it, the actor aside: the run
// the plan is of, its source (default or owner), the owner's document with its version, which a
// plan of the source default leaves out because Dispatch refuses either on one, and each task with
// its steps in order. It mirrors the record's own PlanRecord, because this package imports no
// record of the daemon's.
type PlanWrite struct {
	Generation uint64 `json:"generation"`
	Source     string `json:"source"`
	*PlanDocument
	Tasks []PlanTask `json:"tasks"`
}

// PlanDocument is the owner's document a plan of the source owner was taken from, as the plan
// route takes it: embedded in PlanWrite, its artifact_id and version are members of the body, both
// written or neither. It mirrors the record's own PlanDocument, which publishPlanRecord converts
// to it, because this package imports no record of the daemon's.
type PlanDocument struct {
	ArtifactID string `json:"artifact_id"`
	Version    int    `json:"version"`
}

// PlanTask is one task of a plan's write: its id, its steps in order, each a role or `role:key`,
// and the tasks it needs, each by its id, [] for a task that needs none. A nil Needs writes no
// member, which Dispatch reads as needs not recorded.
type PlanTask struct {
	ID    string    `json:"id"`
	Steps []string  `json:"steps"`
	Needs *[]string `json:"needs,omitempty"`
}

// LegionLabel is the Dispatch label that hands an issue to Legion. A human sets it from the issue
// header in the Dispatch dashboard, an agent with Dispatch's issue tools. A label is the mark, and
// not the issue's route, because a route has Dispatch publish every event of the issue to the
// route's topic, while a label only marks it.
const LegionLabel = "legion"

// ParkedStatuses are the statuses of a parked issue: a person's approval of the primary document of
// a labelled root in one of them queues that root as the person's handover
// (intake.DispatchArtifact.MayQueueHandover), and ParkedLabelled lists the issues in them.
var ParkedStatuses = []string{"backlog", "icebox"}

// Parked says whether status is one of ParkedStatuses.
func Parked(status string) bool { return slices.Contains(ParkedStatuses, status) }

// CarriesLegionLabel says whether labels include LegionLabel. Dispatch keeps a label's case as it
// was typed and holds labels differing only in case as one label, so the match ignores case.
func CarriesLegionLabel(labels []string) bool {
	for _, label := range labels {
		if strings.EqualFold(label, LegionLabel) {
			return true
		}
	}
	return false
}

// IssueSummary is one issue from Dispatch's project list. Rank is Dispatch's fractional key;
// callers preserve the list's order when filtering. HandedOver is resolved once here, at the
// client boundary, from the raw labels Dispatch's list route answers, and every decision acts on
// this bool; Labels is the raw list itself, whose one reader is the copy of Dispatch's issues.
type IssueSummary struct {
	Key        string
	Title      string
	Status     string
	Parent     *string
	Rank       string
	HandedOver bool
	// Priority is the issue's own priority as Dispatch serves it: 0 for P0 to 3 for P3, nil for
	// none. The workflow record keeps it as record.Priority (intake's ListedIssue).
	Priority *int
	// Resolved is the priority Dispatch resolves the issue to and the issue it comes from
	// (`resolved_priority` and `priority_from`), nil where the read
	// carries no `resolved_priority` at all, as an older Dispatch release serves none.
	Resolved *ResolvedPriority
	// Labels is the issue's labels as the listing answers them, in Dispatch's order. The copy of
	// Dispatch's issues writes them with the rest of the summary (blockers.Observed, or the Issue
	// a release reads from the summary), and no decision reads them: a decision reads HandedOver.
	Labels []string
	// PrimaryArtifactID is the issue's spec, as Issue's is; "" for an issue that holds none.
	PrimaryArtifactID string
	// LastSeq is how far Dispatch's own event log for the issue has run. A record whose applied
	// sequence is behind it has events still to come on the stream, which carry the actor this
	// snapshot does not.
	LastSeq int64
	// ResolvedRepo is the repository (owner/name) Dispatch resolves the issue to: its own, else its
	// nearest ancestor's, else its project's default; empty when it resolves to none.
	ResolvedRepo string
	// BlockedBy is the keys of the issues that this issue waits on, in the order Dispatch lists
	// them; none when it waits on nothing. A key may belong to another project.
	BlockedBy []string
	// ClaimedBy is who Dispatch shows holding the issue's claim, as Claim.Holder writes it, or
	// empty for nobody. ClaimUnread says Dispatch showed a claim naming no actor: neither nobody
	// nor anyone the daemon can name, so the read says nothing of the claim.
	ClaimedBy   string
	ClaimUnread bool
}

func (s IssueSummary) Issue() Issue {
	var claim *Claim
	if kind, id, ok := strings.Cut(s.ClaimedBy, ":"); ok {
		claim = &Claim{Kind: kind, ID: id}
	}
	return Issue{Key: s.Key, Title: s.Title, Status: s.Status, Parent: s.Parent, Rank: s.Rank, Priority: s.Priority, Resolved: s.Resolved, Labels: s.Labels, HandedOver: s.HandedOver,
		PrimaryArtifactID: s.PrimaryArtifactID, LastSeq: s.LastSeq, ResolvedRepo: s.ResolvedRepo, BlockedBy: s.BlockedBy, Claim: claim, ClaimUnread: s.ClaimUnread}
}

// Issue is the workflow data from Dispatch's issue-detail route. HandedOver is resolved here, at
// the client boundary, as IssueSummary's is. Labels remain available to readers, while HandOver
// adds LegionLabel through Dispatch's additive labels_add update rather than rewriting them.
type Issue struct {
	Key               string
	Project           string
	Title             string
	Status            string
	Parent            *string
	Rank              string
	Labels            []string
	HandedOver        bool
	PrimaryArtifactID string
	// VerificationArtifactID is the issue's Verification document (Approval.Role
	// ArtifactRoleVerification), empty when the issue holds none.
	VerificationArtifactID string
	LastSeq                int64
	// Priority is IssueSummary.Priority.
	Priority *int
	Resolved *ResolvedPriority
	// ResolvedRepo is IssueSummary.ResolvedRepo.
	ResolvedRepo string
	// BlockedBy is IssueSummary.BlockedBy.
	BlockedBy []string
	// Claim is the issue's claim Dispatch shows, nil for none; ClaimUnread is IssueSummary's.
	Claim       *Claim
	ClaimUnread bool
	// Links is the issue's external links as the issue's row read lists them (IssueRow, its
	// external_links), in Dispatch's order. The merge read takes a link to a pull request as a
	// candidate of the issue's merge. It is empty for an issue with none, and for an Issue made from
	// a listing (IssueSummary.Issue), which carries none.
	Links []IssueLink
}

// IssueChild is one direct child of an issue as Dispatch's read of its children lists it (its
// model.IssueChild): its key and its status, the only fields of Dispatch's child it keeps, since
// record.ChildOpen reads the status alone. The JSON names are Dispatch's own, which the read
// decodes a child by, so the close's stored read (record.CheckRead.Answer) keeps a child as
// Dispatch answered it.
type IssueChild struct {
	Key    string `json:"key"`
	Status string `json:"status"`
}

// IssueLink is one external link of an issue as Dispatch's issue row read lists it (its
// model.ExternalLink): the URL, and the kind Dispatch names it by, "" for none.
type IssueLink struct {
	URL  string `json:"url"`
	Kind string `json:"kind"`
}

// ResolvedPriority is a resolved priority as a Dispatch read serves it: Priority its level, 0 for P0
// to 3 for P3 and nil for a present null, which is no priority; From the key of the issue it comes
// from, empty where it is the issue's own or none.
type ResolvedPriority struct {
	Priority *int
	From     string
}

// Claim is the actor Dispatch records as an issue's holder: a session or a person.
type Claim struct {
	Kind string
	ID   string
}

func (c *Claim) Holder() string {
	if c == nil {
		return ""
	}
	return c.Kind + ":" + c.ID
}

// IssueResults is Dispatch's computed state of each check of an issue's Verification document,
// as GET /api/v1/issues/{key}/results answers it (its issueCheckResults): the issue, the
// document's id, empty where the issue has none, and each check in document order. An issue with
// no Verification document answers no check. The JSON names are Dispatch's own (its
// model.CheckBlock, model.CheckBasis, model.CheckPassStands and model.PassStandsSubject), and the
// close's stored read (record.CheckRead.Answer) keeps the answer in them, so a stored read decodes
// as the read did. No mechanism shares a value between this module and Dispatch's, so the
// spellings change together. A field of Dispatch's answer that these types do not name is not
// decoded.
type IssueResults struct {
	Issue                  string       `json:"issue"`
	VerificationArtifactID string       `json:"verification_artifact_id"`
	Checks                 []CheckBlock `json:"checks"`
}

// CheckBlock is one check of the Verification document as the results read answers it: its block
// id, the document it is in, when it is proved (CheckBeforeMerge, CheckAfterMerge,
// CheckDefaultBranch), the CI check that proves it where one does, what it reads and the deployed
// program it reads, every commit and branch its results are compared with, why there are none
// where none is, and whether a pass of it stands there. Subject is "" where the block names none,
// which reads as CheckSubjectCode, and Program is "" where it names none. Its results are read by
// the ids that decide its answer (PassStands.Results), so the list of every result is not kept.
type CheckBlock struct {
	BlockID         string       `json:"block_id"`
	ArtifactID      string       `json:"artifact_id"`
	When            string       `json:"when"`
	CICheck         string       `json:"ci_check,omitempty"`
	Subject         string       `json:"subject,omitempty"`
	Program         string       `json:"program,omitempty"`
	ComparedWith    []CheckBasis `json:"compared_with"`
	ComparedNothing string       `json:"compared_nothing,omitempty"`
	PassStands      PassStands   `json:"pass_stands"`
}

// CheckBasis is one commit or branch a check's results are compared with. Kind is CheckBasisNamed
// (the commit a read's ?at= names), CheckBasisPullRequest (a pull request's head, Merged where that
// pull request merged and the commit is its final head) or CheckBasisBranch. Repo is the
// `owner/repo` of a basis in a repository the issue links a pull request in, and "" for the
// issue's own repository.
// MergeCommit is set on a branch basis where Dispatch holds the merge of the issue's work on that
// branch: a result stands at the branch only at a commit whose history holds it. A branch basis
// names none where no merge is asked of its commits, where no commit of it can count, and where
// Dispatch cannot learn or order the merge now.
type CheckBasis struct {
	Kind        string `json:"kind"`
	Repo        string `json:"repo,omitempty"`
	Commit      string `json:"commit,omitempty"`
	Branch      string `json:"branch,omitempty"`
	MergeCommit string `json:"merge_commit,omitempty"`
	PullRequest *int   `json:"pull_request,omitempty"`
	Merged      bool   `json:"merged,omitempty"`
}

// PassStands is Dispatch's answer for one check: whether a pass of it stands (PassStandsYes,
// PassStandsNo, PassStandsUnknown) and, for an answer that is not yes, why (the PassStandsReason
// values). Results is the ids of the results that decide the answer, where the rule that answers
// names them, the pass before the fail for PassStandsReasonPassAndFail, and Commit is their
// commit, "" where Results is empty. A before_merge check carries a subject for each head a pass
// must stand at: each open pull request's head, or, where none is open, the newest merged one's
// final head. Deploy is the current deploy of the program a live check reads (subject
// production or graph), nil for a check of code and for a live check whose program Dispatch holds
// no deploy of.
type PassStands struct {
	Answer   string              `json:"answer"`
	Reason   string              `json:"reason,omitempty"`
	Subjects []PassStandsSubject `json:"subjects,omitempty"`
	Results  []string            `json:"results,omitempty"`
	Commit   string              `json:"commit,omitempty"`
	Deploy   *CheckDeploy        `json:"deploy,omitempty"`
}

// CheckDeploy is the current deploy of the program a live check reads, as Dispatch names it beside
// the check's branch bases (its model.CheckDeploy): the program, the commit it runs, and when that
// build was deployed. A result of the check counts only at that commit, recorded at or after
// DeployedAt.
type CheckDeploy struct {
	Program    string    `json:"program"`
	Commit     string    `json:"commit"`
	DeployedAt time.Time `json:"deployed_at"`
}

// PassStandsSubject is one head a before_merge check's pass must stand at, its Basis, and the
// check's state there: its answer, its reason where the answer is not yes, and the ids of the
// results that decide it.
type PassStandsSubject struct {
	Basis   CheckBasis `json:"basis"`
	Answer  string     `json:"answer"`
	Reason  string     `json:"reason,omitempty"`
	Results []string   `json:"results,omitempty"`
}

// The answers of PassStands and PassStandsSubject, as Dispatch spells them.
const (
	PassStandsYes     = "yes"
	PassStandsNo      = "no"
	PassStandsUnknown = "unknown"
)

// The reasons of PassStands and PassStandsSubject, as Dispatch spells them: the newest result that
// counts is a fail; no result counts; a pass and a fail count at one commit; the newest result is
// one Dispatch could not place; and a read Dispatch makes did not answer. A live check has four
// more: it names no program; Dispatch holds no deploy of its program; the current deploy does not
// hold the merge; and no result counts at the current deploy.
const (
	PassStandsReasonFail               = "fail"
	PassStandsReasonNoResult           = "no_result"
	PassStandsReasonPassAndFail        = "pass_and_fail"
	PassStandsReasonNotPlaced          = "not_placed"
	PassStandsReasonReadFailed         = "read_failed"
	PassStandsReasonProgramNotNamed    = "program_not_named"
	PassStandsReasonNoDeploy           = "no_deploy"
	PassStandsReasonDeployNotMerged    = "deploy_not_merged"
	PassStandsReasonNoResultFromDeploy = "no_result_from_deploy"
)

// The kinds of CheckBasis, as Dispatch names and spells them (its model.CheckBasisNamed,
// model.CheckBasisPullRequest and model.CheckBasisBranch).
const (
	CheckBasisNamed       = "named"
	CheckBasisPullRequest = "pull_request"
	CheckBasisBranch      = "branch"
)

// The values of a check's `when`, and of its `subject`, as Dispatch's block schema spells them
// (pmdoc/schema/blocks.json, block `check`).
const (
	CheckBeforeMerge       = "before_merge"
	CheckAfterMerge        = "after_merge"
	CheckDefaultBranch     = "default_branch"
	CheckSubjectCode       = "code"
	CheckSubjectProduction = "production"
	CheckSubjectGraph      = "graph"
)

// Actor is who Dispatch names as having made a change: Kind `user` is a person, `session` an agent
// session, and `system` Dispatch itself (its document settlement among them). Every Dispatch event
// carries one.
type Actor struct {
	Kind string
	ID   string
}

func (a Actor) Person() bool { return a.Kind == "user" }

// Name is the actor as `<kind>:<id>`, the form a claim's holder takes and Legion's notices name a
// decision's author in (record.Notice.Actor), or empty for no actor.
func (a Actor) Name() string {
	if a == (Actor{}) {
		return ""
	}
	return a.Kind + ":" + a.ID
}

// SettlementActor is Dispatch's document settlement, which closes an ask whose ask block left
// its document in its own name (Dispatch's docs.SettlementActor).
var SettlementActor = Actor{Kind: "system", ID: "document-settlement"}

// Approval is the current approval state Dispatch derives for a document, and the issue carrying
// the document (empty for a project document). While an approval request is open (State
// `awaiting`), AskID names it and WaitingOn is whose reply it needs next, `human` or `agent`; both
// are empty in every other state. At and Seq identify the document's latest review,
// whatever State shows: At is Dispatch's time of it (its `created_at`, which its artifact.* event
// shares, since one transaction writes both), and Seq that event's sequence on the issue. Each is
// zero when Dispatch gave none: At when the document has no review, Seq also for a review Dispatch
// recorded before it kept the sequence, and from a Dispatch that predates it. By is who gave the
// review State shows (an approval or a changes request), zero when Dispatch names nobody.
//
// CurrentSHA256 and DigestOwed are Dispatch's hash-gate verdict on the latest version (R1 of
// dispatch://INFRA-6065): the latest version's digest, nil while it is owed and from a Dispatch
// that sends none, and whether Dispatch still owes that digest, nil from a Dispatch that sends no
// digest_owed, so an absent field reads apart from false. Stands, OwesDigest and DigestFound read
// them.
//
// Primary and Role are what the document is on its issue, which is how a design-gate step finds
// the document it binds to (api's gateRegister): Primary is the issue's primary document, and Role
// the part it plays beside it (ArtifactRoleVerification, or "" for none). Slug is the name
// Dispatch filed it under, which a reference to one of its blocks names (DocumentRef, api's
// planAt).
type Approval struct {
	IssueKey      string
	State         string
	LatestVersion int
	Version       *int
	Reason        *string
	AskID         string
	WaitingOn     string
	At            time.Time
	Seq           int64
	By            Actor
	Primary       bool
	Role          string
	Slug          string
	CurrentSHA256 *string
	DigestOwed    *bool
}

// ArtifactRoleVerification is the part Dispatch records a Verification document playing on its
// issue (model.Artifact.Role), and VerificationSlug the name it files that document under, which a
// reference to it names (workflow's stepRef). No mechanism shares a value between this module and
// Dispatch's, so the spellings change together.
const (
	ArtifactRoleVerification = "verification"
	VerificationSlug         = "verification-md"
)

// DocumentRef is a document of issue as a reference to one of its blocks names it before its
// `#b-`, as Dispatch writes one (FormatBlockRef in packages/envoy/internal/dispatch/text):
// `dispatch://<issue>/spec` for the issue's primary document, and
// `dispatch://<issue>/artifact/<slug>` for any other, which Dispatch files under slug. It is the
// daemon's one writer of that form: the document a design-gate step reviews (workflow's stepRef)
// and the plan document a block's `parent` is read against (api's planAt) are both named by it.
func DocumentRef(issue string, primary bool, slug string) string {
	if primary {
		return "dispatch://" + issue + "/spec"
	}
	return "dispatch://" + issue + "/artifact/" + slug
}

func (a Approval) ApprovedLatest() int {
	if a.State == "approved" && a.Version != nil && *a.Version == a.LatestVersion {
		return *a.Version
	}
	return 0
}

// Stands says whether Dispatch's approval of the document stands for its latest version, the one
// question each reader that asks it asks here (R5 of dispatch://INFRA-6065). Where Dispatch sends
// digest_owed, the approval stands when State is approved and Dispatch owes no digest, whatever
// the version approved, which stays Version. Where it sends none, it stands only when it is an
// approval of the latest version (ApprovedLatest).
func (a Approval) Stands() bool {
	if a.DigestOwed != nil {
		return a.State == "approved" && !*a.DigestOwed
	}
	return a.ApprovedLatest() != 0
}

// OwesDigest says whether Dispatch sends digest_owed and still owes the digest of the latest
// version, so its verdict on that version is still to come (R1 of dispatch://INFRA-6065). It is
// false from a Dispatch that sends no digest_owed.
func (a Approval) OwesDigest() bool {
	return a.DigestOwed != nil && *a.DigestOwed
}

// DigestFound is what a read of the approval found of Dispatch's hash gate, as the id of the fact
// that carries the read names it (api's gateRegister, the outbox's gate seed and pending-basis
// seed): whether Dispatch owes the latest version's digest and, where it gave one, that digest
// (current_sha256), each as Dispatch sent it (R3 of dispatch://INFRA-6065), so a later read whose
// only change is the digest Dispatch filled since is a fact of its own. A read of a Dispatch that
// sends no digest_owed finds "", and its fact keeps the id it always had.
func (a Approval) DigestFound() string {
	if a.DigestOwed == nil {
		return ""
	}
	found := ":digest-owed:" + strconv.FormatBool(*a.DigestOwed)
	if a.CurrentSHA256 != nil {
		found += ":current:" + *a.CurrentSHA256
	}
	return found
}

func (a Approval) ChangesRequestedLatest() (int, string) {
	if a.State != "changes_requested" || a.Version == nil || *a.Version != a.LatestVersion {
		return 0, ""
	}
	reason := "Dispatch reports changes requested"
	if a.Reason != nil && *a.Reason != "" {
		reason = *a.Reason
	}
	return *a.Version, reason
}

// Ask is one ask as Dispatch reads it by its id (GET /api/v1/asks/{id}). State is the ask's state,
// `open`, `answered` or `resolved`, the word the type of the ask.* event that closed it ends in
// (intake's DispatchAskClosed.State). ClosedBy is who closed it, the actor of the ask.* event that
// closed it (intake's DispatchAskClosed.Actor): for an answered ask the person its answer names,
// and for a resolved ask the actor its resolution names, the session or the person that resolved
// it, whoever set its issue done for the withdrawal that close records, or Dispatch's settlement.
// It is zero for an open ask, and for a close that names no actor.
type Ask struct {
	State    string
	ClosedBy Actor
}

// Review is one review Dispatch keeps of a document, pinned to the version it was given on. State
// is `approved` or `changes_requested`. Actor is who Dispatch names as having given it, At its
// time (Dispatch's `created_at`), and Reason the reason the reviewer gave, empty for none (an
// approval given with nothing written beside it).
type Review struct {
	Version int
	State   string
	Actor   Actor
	At      time.Time
	Reason  string
}

// Artifact is one document or file an issue holds, as Dispatch lists it: its id, the slug Dispatch
// filed it under, its kind (Document), whether it is the issue's primary document, the part it
// plays beside it (ArtifactRoleVerification, `plan`, or "" for none) and its latest version, 0 for
// one with none.
type Artifact struct {
	ID            string
	Slug          string
	Kind          string
	Primary       bool
	Role          string
	LatestVersion int
}

// Document says whether the artifact is a markdown document (Dispatch's kind `doc`), the one kind
// whose version Client.DocumentVersion reads: a version of an image or a file is its bytes.
func (a Artifact) Document() bool { return a.Kind == "doc" }

// DocumentVersion is one version of a document as the daemon reads a plan from it (PlanDocument on
// HTTPClient): the document, the issue carrying it (empty for a project document), the version
// read, and that version's typed blocks in document order. The blocks are the version's own, read
// from its stored text by Dispatch, never the live document's, so the same version reads the same
// blocks whenever it is read.
type DocumentVersion struct {
	ArtifactID string
	IssueKey   string
	Version    int
	Blocks     []DocumentBlock
}

// DocumentBlock is one typed block of a document version: its id, which its opening line writes
// and so stays the same in every version that keeps the block; its type (plan_task, requirement,
// check, ...); its attributes by name, each value as the opening line writes it (a block[]
// attribute's references space-separated); and Text, its body: the markdown between its opening
// line and its closing fence.
type DocumentBlock struct {
	ID         string
	Type       string
	Attributes map[string]string
	Text       string
}

// ErrNoBlocks is PlanDocument's answer to a version read that carries no blocks: a Dispatch of a
// release before the version read with blocks ignores ?blocks=true and answers the version's text
// alone. No plan can be read from that Dispatch until it is upgraded; an empty plan is never
// assumed.
var ErrNoBlocks = errors.New("Dispatch answered the document version without its blocks: it predates the version read with ?blocks=true")

// ArtifactChanges is what changed in a document from version From to version To, as Dispatch's
// GET /api/v1/artifacts/{id}/changes answers it (its artifactChanges), whose JSON it decodes as it
// stands, as DesignGateDocument names its route's shape. Both versions are compared with their
// ask blocks cut out, so an answer a person gave, or an ask added or moved, changes no
// section and no block. Dispatch makes exactly one of three things true of an answer:
// DecisionOnly, the cut is the whole change (the stored texts differ and cut to the same text);
// Unchanged, the two versions differ in nothing any section, run or block holds (their stored
// texts are the same, or what differs is in none of them); or Sections or Blocks names at least
// one item. So an answer that names nothing says which of the first two it is. A Dispatch from
// before Unchanged sends no such field, so an identical version from it decodes as an answer that
// names nothing and is neither. Two versions of a document never change, so the answer for one
// pair never goes stale. DecisionOnly is the route's field decision_only, which names ask blocks:
// the cut keeps every `decision` block, so a change to one is a change of the work.
type ArtifactChanges struct {
	ArtifactID   string `json:"artifact_id"`
	From         int    `json:"from"`
	To           int    `json:"to"`
	DecisionOnly bool   `json:"decision_only"`
	Unchanged    bool   `json:"unchanged"`
	// Sections are the document's top-level units whose text differs, that moved, or that one
	// version alone holds: each `##` section, and each run of the text outside every `##`
	// section, which carries the place it stands at (SectionChange). They are in the later
	// version's order, and then the units only the earlier version holds, in its order.
	Sections []SectionChange `json:"sections"`
	// Blocks are the typed blocks other than ask blocks whose text or any attribute differs.
	Blocks []BlockChange `json:"blocks"`
}

// SectionChange is one top-level unit of a document that changed, and how it changed:
// ChangeChanged, ChangeAdded, ChangeRemoved or ChangeMoved. A `##` section is named by its
// heading's text and by how many sections before it carry that heading, 0 for the first; a `##`
// heading with no words is counted from 1. The heading "" with occurrence 0 is one run of the text
// outside every `##` section, and Place says where it stands: PlaceBeforeFirstSection, or
// PlaceAfterSection with AfterHeading and AfterOccurrence naming the `##` section directly before
// it. The place is the run's in the later version for a changed, added or moved run, and in the
// earlier version for a removed one. A `##` section carries no place, and neither does a run from
// a Dispatch that predates the place. AfterHeading and AfterOccurrence decode to "" and 0 where
// Dispatch leaves them out, which they are only beside a place other than PlaceAfterSection.
type SectionChange struct {
	Heading         string `json:"heading"`
	Occurrence      int    `json:"occurrence"`
	Change          string `json:"change"`
	Place           string `json:"place,omitempty"`
	AfterHeading    string `json:"after_heading,omitempty"`
	AfterOccurrence int    `json:"after_occurrence,omitempty"`
}

// PlaceBeforeFirstSection and PlaceAfterSection are the two places a run of the text outside
// every `##` section stands at (SectionChange's Place): above the first `##` section, or directly
// after the one AfterHeading and AfterOccurrence name. They are as Dispatch spells them (its
// api.placeBeforeFirstSection and api.placeAfterSection). No mechanism shares a value between this
// module and Dispatch's, so the spellings change together.
const (
	PlaceBeforeFirstSection = "before_first_section"
	PlaceAfterSection       = "after_section"
)

// BlockChange is one typed block that changed: its `#id`, its type in the later version (in the
// earlier one for a removed block), and how it changed.
type BlockChange struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	Change string `json:"change"`
}

// ChangeChanged, ChangeAdded and ChangeRemoved are the three ways a top-level unit or a block
// stands between two versions of a document, and ChangeMoved a fourth that a unit alone takes: both
// versions hold it with the same text, at another place among the document's top-level units (its
// `##` sections and the runs of text outside them). They are as Dispatch spells them (its
// api.changeChanged and the three beside it). No mechanism shares a value between this module and
// Dispatch's, so the spellings change together.
const (
	ChangeChanged = "changed"
	ChangeAdded   = "added"
	ChangeRemoved = "removed"
	ChangeMoved   = "moved"
)

// DeliveryRankAnswer carries either a decision or Dispatch's reason it could not read one.
type DeliveryRankAnswer struct {
	Decision *RankDecision
	Unread   *RankUnread
}

// RankDecision is Dispatch's ordering of the exact line and its comparison of the first key that
// waits for a slot with each holder. First is "" where Dispatch answers null: no key waits.
type RankDecision struct {
	Project      string       `json:"project"`
	Setting      string       `json:"rank_order"`
	Bands        []RankBand   `json:"bands"`
	First        string       `json:"first"`
	Holders      []RankHolder `json:"holders"`
	ReadSet      RankReadSet  `json:"read_set"`
	HiddenInputs bool         `json:"hidden_inputs"`
	ReadAt       time.Time    `json:"read_at"`
}

// RankBand carries the ordered returned and starting parts of a band.
type RankBand struct {
	Band     string   `json:"band"`
	Returned []string `json:"returned"`
	Starting []string `json:"starting"`
}

// RankHolder says whether the decision's first waiting key ranks above a holder.
type RankHolder struct {
	Issue      string `json:"issue"`
	BelowFirst bool   `json:"below_first"`
}

// RankReadSet carries the sequences Dispatch read for visible inputs.
type RankReadSet struct {
	Issues   map[string]int64 `json:"issues"`
	Projects map[string]int64 `json:"projects"`
}

// deliveryRankResponse decodes both top-level response shapes.
type deliveryRankResponse struct {
	RankDecision
	Unread *RankUnread `json:"unread"`
}

// RankUnread is Dispatch's refusal to give a partial decision.
type RankUnread struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
}

// ErrNoDeliveryRankRoute wraps the router's 404 from a Dispatch without the delivery-rank route.
var ErrNoDeliveryRankRoute = errors.New("dispatch has no delivery-rank route")

// ErrNoChangesRoute is a Dispatch build that cannot say what changed between two versions: it
// answered GET /api/v1/artifacts/{id}/changes with its router's 404 `no route for <METHOD> <path>`
// (NoRoute), or with a 405, which is what a build without the route answers. ArtifactChanges wraps
// it around Dispatch's own refusal, so errors.Is finds it and the message keeps what Dispatch
// said. It is no reason to stop asking: while a release of Dispatch rolls out, two builds serve,
// and the next attempt can reach the one with the route (packages/envoy/cmd/dispatch/README.md,
// two builds at once), so a caller retries it as any failure of the read, and records the pair
// unreadable only once its bounded attempts have all failed.
var ErrNoChangesRoute = errors.New("dispatch has no changes route")

// ErrDocumentNotFound is a Dispatch that holds no document of the id a read of one document
// names, GET /api/v1/artifacts/{id}/changes or GET /api/v1/artifacts/{id}/reviews, or no
// document of the slug a read of an issue's document names (ArtifactToken): it answered 404
// ARTIFACT_NOT_FOUND (ArtifactNotFound), a document deleted since its gate recorded it, or one
// never written. A build without a route answers its router's own 404, whose code is not this one
// (NoRoute), so the two stay apart and the reason recorded says which it was. ArtifactChanges,
// ApprovedVersionBefore and ArtifactToken wrap it around Dispatch's own refusal. A caller of the
// first two records what it asked unreadable at once: a deleted document does not come back with
// a wait.
var ErrDocumentNotFound = errors.New("dispatch holds no such document")

// DocumentToken is a document's whole-document token and the number of its newest version, as GET
// /api/v1/issues/{key}/artifacts/{slug}/text answers them (ArtifactToken). The token is what an
// upload names to replace the document it read (UploadArtifactOver). Version is 0 where Dispatch
// names none.
type DocumentToken struct {
	Token   string
	Version int
}

// StaleDocument is Dispatch's 409 PRECONDITION_FAILED to an upload that named a token of a version
// that no longer stands (UploadArtifactOver). Current is the token of the version that stands,
// which an upload names to replace it, and "" where Dispatch named none: a token named where no
// document stands, or a document that has no token. Err is Dispatch's own refusal, which
// PermanentRefusal reads as it reads any coded 409.
type StaleDocument struct {
	Current string
	Err     *Error
}

func (e *StaleDocument) Error() string { return e.Err.Error() }
func (e *StaleDocument) Unwrap() error { return e.Err }

// ArtifactNotFound is Dispatch's own spelling of the 404 its artifact routes answer for an id
// that names no artifact (packages/envoy/internal/dispatch/api/artifacts.go,
// scanArtifactOrNotFound). No mechanism shares a value between this module and Dispatch's, so the
// spellings change together.
const ArtifactNotFound = "ARTIFACT_NOT_FOUND"

func artifactNotFound(refusal *Error) bool {
	return refusal.Status == http.StatusNotFound && refusal.Code == ArtifactNotFound
}

// Handoff is one phase handoff record Dispatch keeps on an issue, as a phase completion names it:
// the issue carrying it, its phase word (plan, implement, test or review; phase.Handoff), its
// version among that phase's records, and the actor that wrote it. The record's text is not read
// here: the daemon holds a completion to who wrote which record, and what a handoff says is the
// next role's to read with `dispatch handoff-read`.
type Handoff struct {
	ID       string
	IssueKey string
	Phase    string
	Version  int
	Author   HandoffAuthor
}

// HandoffAuthor is the actor that wrote a handoff record: Kind is `session` for a record a session
// wrote with `dispatch handoff-write`, ID that session.
type HandoffAuthor struct {
	Kind string
	ID   string
}

func (a HandoffAuthor) IsSession(id string) bool { return a.Kind == "session" && a.ID == id }

// Caller is who Dispatch takes a credential for, as GET /api/v1/whoami answers a credential that is
// not a person's browser session (its whoamiAgent): Session is the session the credential proved,
// Project the project its token names, and Owner the person it acts for, each nil where Dispatch
// names none. The daemon's own broker token names the session of the daemon's project
// (DaemonSession), that project and a person, and the boot refuses any other (internal/daemon's
// checkDaemonCaller).
type Caller struct {
	Session *string `json:"session"`
	Project *string `json:"project"`
	Owner   *string `json:"owner"`
}

// Error is a non-success response from Dispatch. Code is empty only when the response did not
// carry Dispatch's normal error body. Issues is the children a refusal of an acceptance write
// names as holding it (ForeignChildrenOpen): each open child of another project of a
// ForeignChildOpen refusal, and each child entry of a ParentStatusConflict refusal; empty for
// every other refusal. Echoed and Replayed are set on the answer to a keyed write alone
// (HTTPClient.SetAcceptanceStatus): whether it named the request's key back, and whether Dispatch
// replayed it from the key's first request (KeyedVerdict).
type Error struct {
	Status   int
	Code     string
	Message  string
	Issues   []ForeignChild
	Echoed   bool
	Replayed bool
}

// ForeignChild is one child that Dispatch names as holding an acceptance write: its key, its
// project and the status it shows. A ForeignChildOpen refusal names its project; a
// ParentStatusConflict refusal names none, and its key's project is taken.
type ForeignChild struct {
	Key     string `json:"key"`
	Project string `json:"project"`
	Status  string `json:"status"`
}

// ForeignChildOpen is Dispatch's own spelling of its refusal of an acceptance write
// (HTTPClient.SetAcceptanceStatus) while a child of another project is open: any status but done
// and icebox, as record.ChildOpen reads a child the daemon does not record
// (packages/envoy/internal/dispatch/api/issue_parent.go, refuseOpenForeignChildren). No mechanism
// shares a value between this module and Dispatch's, so the spellings change together.
const ForeignChildOpen = "FOREIGN_CHILD_OPEN"

// ParentStatusConflict is Dispatch's refusal of a status write that its parent status rule
// (R24, DISPATCH_PARENT_STATUS_RULE) refuses, which it judges before the open-child check: a done
// is refused while any child is not done, in any project, an iceboxed child of another project
// included, which ForeignChildOpen lets through. Its issues name each issue that holds the rule,
// with its relation to the issue written, "parent" or "child".
const ParentStatusConflict = "PARENT_STATUS_CONFLICT"

// ForeignChildrenOpen is the children that err, Dispatch's refusal of an acceptance write, names
// as holding it, and whether err is such a refusal: a 409 ForeignChildOpen, or a 409
// ParentStatusConflict that names at least one child (a parent entry holds no child, so one that
// names only the parent is no such refusal).
func ForeignChildrenOpen(err error) ([]ForeignChild, bool) {
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Status != http.StatusConflict {
		return nil, false
	}
	switch refusal.Code {
	case ForeignChildOpen:
		return refusal.Issues, true
	case ParentStatusConflict:
		return refusal.Issues, len(refusal.Issues) > 0
	}
	return nil, false
}

// Missing says whether a Dispatch call failed because what it asked for is not there, as against
// a call that failed: the one answer a handler turns into its own 404 rather than a 502.
func Missing(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusNotFound
}

// Claimed is whether err is Dispatch's refusal that the issue's claim is held by someone this
// caller may not release (409 IssueClaimed).
func Claimed(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusConflict && refusal.Code == IssueClaimed
}

// Contended is whether err is Dispatch's answer that the claim changed twice while the request
// ran, so nothing was applied and nobody's liveness was checked (409 ClaimContended).
func Contended(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusConflict && refusal.Code == ClaimContended
}

// ParentContended is the code Dispatch answers an issue PATCH with when a concurrent reparent
// moved the issue's parent at every attempt to lock it, applying nothing
// (packages/envoy/internal/dispatch/api/issue_parent.go, lockPatchOwnersAndParent, which answers
// apicode.ParentContended). No mechanism shares a value between this module and Dispatch's, so
// the two spellings change together.
const ParentContended = "PARENT_CONTENDED"

// WriteIDTaken is Dispatch's 409 to a marked status write (HTTPClient.SetStatusMarked) whose UUID
// an event already carries, on that issue or another: Dispatch stores a given UUID on at most one
// event, so the write wrote nothing
// (packages/envoy/internal/dispatch/api/route_api_v2_issues_{key}_status-writes+post.go, which
// answers apicode.WriteIDTaken). Dispatch judges the request's fence first, so the event that
// carries the UUID stands at or below the request's sequence, or on another issue. PermanentRefusal
// takes it as permanent, as it takes every coded 409 but two; the outbox reads the issue's whole
// log first (internal/daemon's nextChangeWrite.answer, which calls recover after 0). No mechanism
// shares a value between this module and Dispatch's, so the two spellings change together.
const WriteIDTaken = "WRITE_ID_TAKEN"

// IssueClaimed and ClaimContended are Dispatch's own spellings of the two 409s a claim release
// meets, neither of them final: ISSUE_CLAIMED is the holder still holding the claim
// (packages/envoy/internal/dispatch/api/issue_claim.go, writeClaimError), and CLAIM_CONTENDED is
// a holder that changed twice while the request ran, so Dispatch applied nothing
// (answerContendedClaim). No mechanism shares a value between this module and Dispatch's, so the
// spellings change together.
const (
	IssueClaimed   = "ISSUE_CLAIMED"
	ClaimContended = "CLAIM_CONTENDED"
)

// IssueNotFound is Dispatch's own spelling of the 404 its issue routes answer for an issue it
// does not know. It is the one refusal a design-gates publish ends on, which is why the daemon
// names the code rather than the status: a Dispatch whose release has no design-gates route at
// all answers its router's own 404 under the code NOT_FOUND (measured against a built server and
// against this deployment's own Dispatch; the router writes it in
// packages/envoy/internal/dispatch/routes/router.go), which is not this code, so that publication
// is retried and waits for the upgrade. Narrowing the test to the status alone would end every
// one of them. No mechanism shares a value between this module and Dispatch's, so the spellings
// change together.
const IssueNotFound = "ISSUE_NOT_FOUND"

// NoRoute is whether err is a Dispatch process's answer that it has no route for the request: its
// router's 404 under the code NOT_FOUND for an /api/v1 path, or NO_ROUTE for an /api/v2 one, whose
// message starts "no route for " (packages/envoy/internal/dispatch/routes/router.go, writeNoRoute;
// the TypeScript clients' NO_ROUTE_MESSAGE_PREFIX). A Dispatch older than a route answers it this
// way, and so does the older build while a release rolls out, so no handler ran and the request is
// taken once the release that serves the route is live. A handler's own 404 NOT_FOUND, for a
// resource it does not hold, carries another message ("the document has no version 5" among them),
// so the message is what tells the router's answer apart from a v1 handler's. No mechanism shares a
// value between this module and Dispatch's, so the spellings change together.
func NoRoute(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusNotFound &&
		(refusal.Code == noRouteCodeV1 || refusal.Code == noRouteCodeV2) &&
		strings.HasPrefix(refusal.Message, noRouteMessagePrefix)
}

const (
	noRouteCodeV1        = "NOT_FOUND"
	noRouteCodeV2        = "NO_ROUTE"
	noRouteMessagePrefix = "no route for "
)

// NoRouteAtV2 is whether err is a Dispatch process's answer that it has no route for a request
// under /api/v2: its router's 404 under the code NO_ROUTE
// (packages/envoy/internal/dispatch/routes/router.go, writeNoRoute;
// testdata/issue-row/no-route-status-writes-v2.json). Only the router answers that code, so the
// code alone tells its answer from a handler's own 404, ISSUE_NOT_FOUND among them, with no
// reading of the message, as NoRoute needs under /api/v1. A Dispatch older than the marked status
// write (HTTPClient.SetStatusMarked) answers it so, and so does the older build while a release
// rolls out: no handler ran, and nothing was written. No mechanism shares a value between this
// module and Dispatch's, so the spellings change together.
func NoRouteAtV2(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Status == http.StatusNotFound && refusal.Code == noRouteAtV2Code
}

const noRouteAtV2Code = "NO_ROUTE"

// PermanentRefusal is a write Dispatch will refuse the same way however many times it is made:
// the issue is gone, or what it carries is something Dispatch will not take. Only a refusal
// Dispatch itself made counts, which is a 4xx carrying one of its error codes.
//
// Everything else is an outage a caller rides out: every 5xx, every transport failure, "come back
// later" (408, 429), a codeless 4xx from whatever sits in front of Dispatch, a credential answer
// (401, 403), and 409 PARENT_CONTENDED. A revoked or expired token says nothing about the write —
// an operator restores it and the same body is taken — so reading one as permanent would drop the
// write for good. PARENT_CONTENDED is an issue PATCH that found its parent moved by a concurrent
// reparent at every attempt to lock it, so nothing was applied and the same body is taken once the
// reparents stop. So is an older Dispatch refusing a field this daemon added (newerFields): the
// refusal ends when that Dispatch is upgraded, so the two can deploy in either order.
func PermanentRefusal(err error) (*Error, bool) {
	var refusal *Error
	if !errors.As(err, &refusal) {
		return nil, false
	}
	switch {
	case refusal.Code == "ISSUE_CHANGED",
		refusal.Code == "",
		refusal.Status < 400 || httpoutage.Is(refusal.Status),
		refusal.Status == http.StatusUnauthorized,
		refusal.Status == http.StatusForbidden,
		refusal.Status == http.StatusConflict && refusal.Code == ParentContended,
		refusal.Status == http.StatusBadRequest && refusal.Code == "INVALID_JSON" && unknownNewerField(refusal.Message):
		return nil, false
	}
	return refusal, true
}

// newerFields are the request fields this daemon sends that an older Dispatch refused by
// name: a hand-over's labels_add and expected_sequence. A newer Dispatch ignores a body member
// it does not declare (decodeJSON in its api package) and refuses no field by name, so this retry
// serves only a Dispatch from before that change; a field whose loss would change a write ships as
// a route of its own instead (the record's rating route, HTTPClient.PutStepRating, and its
// experiment route, HTTPClient.PutStepExperiment). Any other malformed body stays a permanent
// refusal.
var newerFields = []string{"labels_add", "expected_sequence"}

func unknownNewerField(message string) bool {
	for _, field := range newerFields {
		if strings.Contains(message, `unknown field "`+field+`"`) {
			return true
		}
	}
	return false
}

// TransientError wraps a Dispatch request failure that is a transport problem — no response at
// all (a dial refused or reset, a lookup that resolved nothing yet, the request's own bounded
// timeout firing before an answer came back) or the response cut off before its body was fully
// read — rather than anything Dispatch itself answered. request wraps every such failure in it
// (client.go), the way appauth.TransientError wraps GitHub's, so a caller can tell "Dispatch
// never answered" from "Dispatch answered and refused" without inspecting the wrapped error's
// own type. A refusal of the transport no wait fixes (TransportRefusal) is deliberately not
// wrapped.
type TransientError struct{ Err error }

func (e *TransientError) Error() string { return e.Err.Error() }
func (e *TransientError) Unwrap() error { return e.Err }

// Unreachable reports whether err means Dispatch is not reachable yet, the same outage
// PermanentRefusal already rides out rather than drops a queued write over: a TransientError (no
// answer came back at all), or an *Error whose refusal PermanentRefusal does not call permanent —
// every 5xx, a codeless 4xx, 408, 429, 409 PARENT_CONTENDED, and a credential answer (401, 403;
// the Dispatch token (dispatch_token_file) is read once at boot, so a corrected file takes a
// restart to take effect, same as a queued write already accepts). Anything else — a genuine coded
// refusal PermanentRefusal does call permanent, or an error that is neither a TransientError nor
// a Dispatch *Error at all, such as a 200 response whose body is not the JSON it promised — is not
// an outage this waits out. A refusal of the transport (TransportRefusal) is read first and wins
// over an outage it is joined with — a TLS alert on one read beside a TransientError of another,
// as the boot's catch-up joins the reads of one root — so a boot gate stops on it rather than
// wait it out, as internal/natsauth's Unreachable lets an alert win.
func Unreachable(err error) bool {
	if TransportRefusal(err) {
		return false
	}
	var transient *TransientError
	if errors.As(err, &transient) {
		return true
	}
	var refusal *Error
	if !errors.As(err, &refusal) {
		return false
	}
	_, permanent := PermanentRefusal(err)
	return !permanent
}

func (e *Error) Error() string {
	if e.Code == "" {
		return e.Message
	}
	return e.Code + ": " + e.Message
}
