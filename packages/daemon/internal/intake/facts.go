// Package intake turns durable Envoy notifications and Go API observations into one transactional fact path.
package intake

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/steprecord"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghbranch"
	"github.com/sjawhar/legion/daemon/internal/githubrest"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/reviewround"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// Fact is a closed vocabulary of observations that can change Legion's workflow record. Each fact
// type says, by its one unexported method, which issue it names: one issue's key and true, or false
// for a fact that names none or several (a pull request's by its repository and number, a push, a
// tree's adoption of its children, the controller's tick, the daemon's own sweeps). So a fact type
// cannot be added without that answer (IssueOf), and the method keeps arbitrary external values out
// of the transaction path.
type Fact interface{ namedIssue() (string, bool) }

// DispatchIssue records Dispatch's complete issue observation. Rank is Dispatch's fractional key,
// compared as bytes — the order rank.Between generates. HandedOver is resolved once at decode
// (decodeDispatchEvent), from the event's own raw labels, and every decision acts on this bool;
// the raw list rides on the fact as well (Labels), for the copy of Dispatch's issues, which is
// its one reader (blockers.Mirror).
type DispatchIssue struct {
	Key    string
	Seq    int64
	Type   string
	Status string
	Title  string
	Parent string
	Rank   string
	// HandedOver is whether the event's own labels carried dispatch.LegionLabel.
	HandedOver bool
	// Priority is the issue's own Dispatch priority as the observation showed it: an event's
	// payload, the listing's or the detail's (record.DispatchPriority over Dispatch's 0 to 3 or
	// null). The record takes it wherever it takes the observation's rank.
	Priority record.Priority
	// Resolved is the priority Dispatch resolves the issue to, with the issue it comes from, as the
	// same observation showed it (record.Resolved): Known is false where the observation carried no
	// `resolved_priority`, and a present null is no priority. The record takes it with Priority.
	Resolved record.Resolved
	// ResolvedOnly says the event changed nothing of the issue but the priority Dispatch resolves it
	// to: its `changed` names `resolved_priority` or `priority_from` and nothing else, as the event
	// Dispatch appends on an issue whose ancestor's priority or parent changed (J3 of
	// dispatch://INFRA-5793). It is no work of the issue's own, so it marks no movement
	// (record.Issue.MovedAt).
	ResolvedOnly bool
	// Labels is the issue's labels as the observation showed them, in Dispatch's order. The copy
	// of Dispatch's issues writes them with the rest of the observation (blockers.Mirror), and
	// nothing else reads them: a decision reads HandedOver.
	Labels []string
	// ActorSession is the id of a non-daemon session that wrote the event. DaemonActor tells its
	// own status write from a user or an untyped actor: a pending hand-over fence is consumed only
	// by its daemon-authored todo event.
	ActorSession string
	DaemonActor  bool
	// PersonActor is the id of the person whose event wrote the state: a Dispatch user actor's
	// nonempty id as decoded, or the operator's own write through its grant (api's
	// recordOwnStatusWrite). It is empty for a session, for Dispatch's own system actor, for an
	// event naming no actor, and for a view or listing, which no one event wrote. Only a person may
	// confirm never-merged work, so a door reads it, never ActorSession or DaemonActor.
	PersonActor string
	// WriteID is the UUID of the marked status write that made the event: the `write_id` that
	// Dispatch's POST /api/v2/issues/{key}/status-writes stores on the issue of its own event and
	// of no other. The daemon sends that write for the todo that starts a next change
	// (record.NextChangeStatusRow), so the workflow tells the event of that todo by it from any
	// other. Empty for an event of any other write, of a Dispatch that does not store it, and for
	// a fact no event made.
	WriteID string
	// WriteSeq is the sequence of the status event that carried WriteID: a decoded event's own
	// sequence, and for a listed fact the sequence of the status change the boot listing's
	// preparation took WriteID from (the daemon's listedWrite), which a comment after that change
	// moves the listing's own sequence (Seq) past. Seq stays the observation's sequence, which the
	// fences and freshness of the engine and admission read; the workflow tells the write's own
	// event by WriteSeq and records its match at it (record.StatusWriteID.MatchedSeq). Zero where
	// WriteID is empty.
	WriteSeq int64
	// Requester is who asked for the status a route's own write made (OwnStatusWrite): the
	// controller's set_status, an architect's rerun_child or release_children, or a person's,
	// the operator's legion issue status among them. A request for new work on a merged issue
	// carries it to the request it writes. It is empty for a decoded event, whose actor says who
	// wrote it.
	Requester claim.Role
	// ResolvedRepo is the repository (owner/name) Dispatch resolves the issue to at the event: its
	// own, else its nearest ancestor's, else its project's default; empty when it resolves to none.
	// The workflow takes it when it first records the issue, and a recorded issue's record follows
	// it onto another repository (workflow.Engine.ApplyRepositoryChange).
	ResolvedRepo string
	// Blockers is the keys of the issues the event says this issue waits on, in Dispatch's own
	// order. An event retained from a Dispatch that did not yet send them carries none, as an issue
	// waiting on nothing does: no reader needs to tell those two apart.
	Blockers []string
	// ResolvedRepoMissing is an event JetStream retained from before Dispatch resolved an issue's
	// repository: its payload has no resolved_repo, so ResolvedRepo says nothing. The consumer's
	// PrepareRepository fills ResolvedRepo from the issue's record, or from Dispatch for an issue
	// not yet recorded, and clears this; the workflow fills a recorded issue's from its record, and
	// never records an issue from a fact still missing it.
	ResolvedRepoMissing bool
	// RepositoryRefusal is why the GitHub reads this event's preparation made for the repository
	// the issue resolves to record the issue on no repository: the role App that is not installed
	// on it, a repository GitHub does not have, or a name that is no <owner>/<name> at all. It is
	// read where the fact is applied, in place of what the daemon holds in memory
	// (workflow.Engine.ResolveIssueRepository), because no such refusal decides a later
	// preparation: the next preparation of the issue reads GitHub again, so an operator who
	// installs the App is taken at that preparation with no wait and no restart. Empty for every
	// other fact, the decode's own among them: only a preparation sets it.
	RepositoryRefusal string
	// RepositoryRefusalKind is what refused the repository RepositoryRefusal names a reason for,
	// set beside it by the same preparation, so a reader that acts on the kind reads it here and
	// never parses the name again: GitHub's answer for a repository name, or a name that is no
	// <owner>/<name>, which asks GitHub nothing. RefusedNothing for every fact RepositoryRefusal is
	// empty on.
	RepositoryRefusalKind RepositoryRefusalKind
	// RepositoryRead is what GitHub answered this event's preparation for the repository a
	// recorded issue's resolution moves it onto: GitHub's own spelling of the repository and its
	// default branch, read at that preparation, with both role Apps answered installed on it (the
	// daemon's prepareRecorded). The correction writes it (workflow.Engine.ApplyRepositoryChange)
	// and never a read the daemon kept from an earlier preparation, so an App uninstalled since,
	// or a default branch renamed since, is what the record follows. Nil for every other fact, the
	// decode's own among them, and for a preparation whose reads GitHub did not answer or refused:
	// only a preparation sets it.
	RepositoryRead *ghbranch.Repository
	// PreparedAgainst is the repository the issue's record held when this fact was prepared (the
	// daemon's prepareRecorded, from the record that preparation read), kept in memory with the
	// fact and never stored. The record's correction is written only while the record still holds
	// it; workflow.Engine.ApplyRepositoryChange says why. Empty for every fact no preparation of a
	// recorded issue made, the decode's own among them, an event prepared while its issue had no
	// record, and an event prepared while its record held no repository (record.Issue.Unfilled),
	// which the preparation stamps empty: such a fact carries no RepositoryRead, so where it moves
	// the record its correction writes nothing and asks a follow of the issue instead
	// (ApplyRepositoryChange says why).
	PreparedAgainst string
	// Ancestry is the keys of the issue's Dispatch parent chain, from its parent upward to the top,
	// stopping only at a repeated key or back at the issue: the chain release_children's own walk
	// reads. It is read from Dispatch when the fact is prepared, outside the fact lock, for a
	// labelled todo of an unrecorded issue or a recorded root under a parent, recorded or not;
	// empty for any other fact. Admission records it, and keeps such a root out of its waiting line
	// while any live root is on it (record.Waiting).
	Ancestry []string
	// Reread is the Ancestry read again, when an event of an issue the workflow does not record, or
	// a fresh event of a recorded issue whose Dispatch parent differs from its record's, is
	// prepared, of every labelled todo root whose recorded Ancestry holds the issue's key, keyed by
	// that root, for each one the read changes (nil for none now): a person may have moved that
	// very issue, and the root under it has no event of its own. Nil when none changes. Admission
	// writes each before anything else it applies; the workflow reads none of it.
	Reread map[string][]string
	// ClaimedBy is who the observation shows holding the issue's Dispatch claim, `<kind>:<id>`, or
	// "" for nobody, and ClaimKnown says the observation showed the claim at all: an event retained
	// from a Dispatch that did not yet send it, or an event or read whose claim names no actor
	// (dispatch.IssueSummary.ClaimUnread), says nothing of it. blockers.Mirror writes a known claim
	// at the observation's Seq, behind the claim's own fence (record.PutDispatchClaim).
	ClaimedBy  string
	ClaimKnown bool
	// Observed is a fact made from Dispatch's view of an issue the workflow did not record when the
	// fact was prepared (ObservedIssue), not from one event, so no actor is known to have written
	// its state. It reaches only an issue still unrecorded when it applies, and only while no later
	// issue fact of the issue has applied (the copy's applied sequence,
	// record.Store.DispatchIssueApplied): ApplyFact,
	// under the fact lock, applies Delivered in its place once the issue is recorded
	// (release_children, or another delivery, recording it meanwhile), or nothing when Delivered is
	// nil, so a state the view shows never reaches a record without the actor of the event that
	// wrote it.
	Observed bool
	// Delivered is the event an Observed fact was prepared in place of, as it was delivered, or the
	// event a route's own status write made (api's recordOwnStatusWrite); nil for a view prepared in
	// place of no event (release_children's view of a child Dispatch already showed todo).
	Delivered *DispatchIssue
	// StatusMove is a status Dispatch confirmed the daemon wrote: the fact an API route applies for
	// its own write (OwnStatusWrite), at the sequence Dispatch answered it with. The workflow takes
	// its status as a move even when the record already shows Dispatch at that status: the record
	// can be behind events the consumer has not delivered (a session's status and the daemon's
	// re-assert of its own), so Dispatch's status at the event before this one is not known, and the
	// edit test (a status equal to the one Dispatch showed before) does not hold for it. Never set by
	// a decoded event.
	StatusMove bool
	// LabelSetter is the kind of the Dispatch actor (`user`, `session` or `system`) that added
	// dispatch.LegionLabel to the issue, by the rule the function LabelSetter states: the actor of
	// the newest issue.created or issue.updated event in the issue's Dispatch event log whose
	// labels carry the label while the previous such event's did not. The triggering event's own
	// actor decides nothing. It is read from the log when the fact is prepared, outside the fact
	// lock, only for an unrecorded root in `triage` that carries the label: by the prepare stage
	// (the daemon's workflowRuntime.prepareIssue) and by the boot listing (reconcileListing). It is
	// "" for every other fact, when the log shows no such transition, and when nothing read it.
	// Only "user" has admission queue a person's handover (a todo through the outbox); every other
	// value, "" included, keeps today's `triage` wake of the controller.
	LabelSetter string
}

// RepositoryRefusalKind is what refused a repository (DispatchIssue.RepositoryRefusal), which is
// what a person can do about it: install an App on the repository, or set another one.
type RepositoryRefusalKind uint8

const (
	// RefusedNothing is no refusal.
	RefusedNothing RepositoryRefusalKind = iota
	// RefusedByGitHub is GitHub's answer for a repository name: a role App not installed on it,
	// or no such repository, which one answer covers. Installing the App, or setting another
	// repository, answers it.
	RefusedByGitHub
	// RefusedName is a name that is no <owner>/<name> at all, which asks GitHub nothing and which
	// no App can be installed on: only setting a repository answers it.
	RefusedName
)

// LabelledTriageRoot says whether the fact shows, in triage and carrying the label, a root (no
// Dispatch parent) or an issue at the top of a tree of its own (a parent of another project:
// topOfATree): the one kind of issue whose label's setter the prepare stage and the boot listing
// read (LabelSetter), and admission then judges, so the two sides test one predicate.
func (i DispatchIssue) LabelledTriageRoot() bool {
	return i.Status == "triage" && topOfATree(i.Key, i.Parent) && i.HandedOver
}

// topOfATree says whether the issue keyed key, under the Dispatch parent parent ("" for none),
// stands at the top of a tree for a person's handover: it is a root, with no parent, or it is at
// the top of a tree of its own, its parent of another project than the issue's own
// (claim.KeyOfProject), whose own daemon runs that parent's tree. An issue under a parent of its
// own project is a child, which runs in its tree.
func topOfATree(key, parent string) bool {
	return parent == "" || !claim.KeyOfProject(claim.ProjectOfKey(key), parent)
}

// UnderParentOfItsProject says whether the issue stands under a Dispatch parent of its own project
// (claim.KeyOfProject), which makes it a child that runs in that parent's tree: the one rule of
// topOfATree, read from the other side. An issue with no parent, or with a parent of another
// project, which is at the top of a tree of its own, is not.
func (i DispatchIssue) UnderParentOfItsProject() bool {
	return !topOfATree(i.Key, i.Parent)
}

// AdmissionBound says whether the fact is an event admission records an unrecorded issue from: in
// todo, handed to Legion or under a parent of its own project (UnderParentOfItsProject), which
// makes it a child of that parent's tree. An unlabelled todo issue under a parent of another
// project is at the top of a tree of its own, which nothing records until its own label hands it
// over. The daemon's preparation of an event and of its boot listing read an unrecorded issue's
// repository and its view in Dispatch only for such an event.
func (i DispatchIssue) AdmissionBound() bool {
	return i.Status == "todo" && (i.HandedOver || i.UnderParentOfItsProject())
}

// QueuesUnderParent says whether the fact's issue, recorded as recorded (nil when the workflow does
// not record it), is a root the waiting line may hold under an unreleased child of an ancestor's
// tree (the ancestry hold): a labelled todo under a Dispatch parent, unrecorded or recorded as a
// root. Its preparation reads its Dispatch parent chain (Ancestry) for such a fact alone.
func (i DispatchIssue) QueuesUnderParent(recorded *record.Issue) bool {
	return i.Status == "todo" && i.HandedOver && i.Parent != "" &&
		(recorded == nil || claim.IsTreeRoot(recorded.Key, recorded.Tree))
}

// ParentKey is the key a Dispatch parent names, as Dispatch's issue and listing and the record
// hold one (nil for none), "" for none.
func ParentKey(parent *string) string { return deref(parent) }

// LabelSetByPerson says whether a person set the label (LabelSetter), by the one rule the daemon
// has for who is a person (dispatch.Actor.Person): a session's or Dispatch's own label is not,
// and neither is a setter nothing read.
func (i DispatchIssue) LabelSetByPerson() bool {
	return dispatch.Actor{Kind: i.LabelSetter}.Person()
}

// ObservedIssue is issue as Dispatch's row of it shows it now (dispatch.Client.IssueRow), as an
// Observed fact at the sequence Dispatch has run to: its status, title, parent, rank, priority,
// labels, hand-over, blockers and repository, with no event's type or actor, since no one event
// wrote that state. release_children's todo child and an unrecorded issue's admission event are
// applied from it.
func ObservedIssue(issue dispatch.Issue) DispatchIssue {
	parent := ""
	if issue.Parent != nil {
		parent = *issue.Parent
	}
	return DispatchIssue{Key: issue.Key, Seq: issue.LastSeq, Status: issue.Status, Title: issue.Title, Parent: parent,
		Rank: issue.Rank, Priority: dispatchPriority(issue.Priority), Resolved: dispatchResolved(issue.Resolved), HandedOver: issue.HandedOver,
		Labels: issue.Labels, ResolvedRepo: issue.ResolvedRepo,
		Blockers: issue.BlockedBy, ClaimedBy: issue.Claim.Holder(), ClaimKnown: !issue.ClaimUnread, Observed: true}
}

// OwnStatusWrite is the event the daemon's own status write makes, as the Dispatch consumer
// decodes it (decodeDispatchEvent): written is the issue Dispatch answered that write with
// (dispatch.Client.SetStatusAt), the state the event carries, at the event's sequence, and its actor
// is the daemon's own session. An API route that writes a status applies it in the request, so the
// record does not wait for the event to come back through the consumer; the event, at a sequence no
// later than this one, then finds its fence. requester is who asked the route for the write
// (DispatchIssue.Requester), and personActor the person who asked through the operator's grant,
// "" for any other asker (DispatchIssue.PersonActor): Dispatch records every such write as the
// daemon's, so only the route can say who asked.
func OwnStatusWrite(written dispatch.Issue, requester claim.Role, personActor string) DispatchIssue {
	event := ObservedIssue(written)
	event.Observed, event.DaemonActor, event.StatusMove, event.Type = false, true, true, "issue.updated"
	event.Requester, event.PersonActor = requester, personActor
	if written.Status == "done" {
		event.Type = "issue.closed"
	}
	return event
}

// ListedIssue is issue as Dispatch's issue listing shows it, as a fact at the issue's sequence, with
// no event's type or actor: what a boot's reconcile records or prepares from.
func ListedIssue(issue dispatch.IssueSummary) DispatchIssue {
	parent := ""
	if issue.Parent != nil {
		parent = *issue.Parent
	}
	return DispatchIssue{Key: issue.Key, Seq: issue.LastSeq, Status: issue.Status, Title: issue.Title, Parent: parent,
		Rank: issue.Rank, Priority: dispatchPriority(issue.Priority), Resolved: dispatchResolved(issue.Resolved), HandedOver: issue.HandedOver,
		ResolvedRepo: issue.ResolvedRepo, Blockers: issue.BlockedBy, ClaimedBy: issue.ClaimedBy, ClaimKnown: !issue.ClaimUnread}
}

// dispatchPriority is level, the priority a Dispatch read serves, as the record keeps it. The
// listing and the detail answer no event's fields the decoder could report, and Dispatch writes
// no level outside 0 to 3, so a level it could not read is none here (record.DispatchPriority).
func dispatchPriority(level *int) record.Priority {
	priority, _ := record.DispatchPriority(level)
	return priority
}

// dispatchResolved is the resolved priority a Dispatch read serves, as the record keeps it: unknown
// where the read carried none, else its level, none for a present null, and the issue it comes from.
func dispatchResolved(resolved *dispatch.ResolvedPriority) record.Resolved {
	if resolved == nil {
		return record.Resolved{}
	}
	return record.Resolved{Priority: dispatchPriority(resolved.Priority), From: resolved.From, Known: true}
}

// Handover is the outbox's direct completion of a hand-over whose Dispatch state is already todo
// with the legion label, so PATCH would make no event. Admission validates the durable fence.
type Handover struct {
	Issue      string
	Tree       string
	Generation uint64
	// ResolvedRepo is the repository (owner/name) Dispatch resolved the issue to at the read the
	// outbox made of it just before it applied this fact (its status executor), carried here so
	// that this door follows Dispatch's resolution as every other one does (the engine's
	// ApplyRepositoryChange): it raises a generation with no Dispatch event and no PATCH, so a
	// root handed over while its repository changed in Dispatch would otherwise come back on the
	// repository the record holds. It is empty where that read answered no repository and where
	// nothing read one: the absence of a resolution is no statement by Dispatch about which
	// repository the issue is on, so admission corrects nothing and the record stands, as a
	// retained event's missing repository leaves it (workflow.SettleRetainedRepository).
	ResolvedRepo string
	// Seq is the sequence Dispatch had run to at that read (dispatch.Issue.LastSeq), zero where
	// nothing read one. A record that took a later event (record.Issue.LastDispatchSeq above it)
	// holds a newer statement by Dispatch of the issue's repository than this read, so admission
	// corrects nothing from it, as the daemon's follow pass leaves a record a later event carried
	// past its listing: the outbox reads GitHub between its Dispatch read and this fact's apply,
	// and a person's change of the repository applied in that time would otherwise be undone.
	Seq int64
	// RepositoryRead, RepositoryRefusal and RepositoryRefusalKind are what the outbox's
	// preparation of the fact read of GitHub for ResolvedRepo where it names another repository
	// than the record holds (the daemon's prepareHandover), as an event's preparation carries them
	// (DispatchIssue.RepositoryRead, RepositoryRefusal, RepositoryRefusalKind): the read the
	// correction is written from, or GitHub's refusal it waits with. All empty where nothing was
	// read, and the correction then writes nothing.
	RepositoryRead        *ghbranch.Repository
	RepositoryRefusal     string
	RepositoryRefusalKind RepositoryRefusalKind
	// PreparedAgainst is the repository the issue's record held at the outbox's preparation of
	// the fact (the daemon's prepareHandover), as an event's preparation carries it
	// (DispatchIssue.PreparedAgainst), kept in memory and never stored: admission's correction is
	// written only while the record still holds it. Empty where nothing prepared the fact.
	PreparedAgainst string
}

func (f Handover) namedIssue() (string, bool) { return f.Issue, true }

// ChildAdoption is an architect's release of children recorded outside its tree Tree, the root
// key its grant names: each a root that queued in admission before a person made it a child of
// Tree, under the Dispatch parent the release read. Admission adopts every one into Tree or, when
// any cannot join it (workflow's AdoptionRefusal, or Tree is not live), refuses the whole fact and
// writes nothing.
type ChildAdoption struct {
	Tree     string
	Children []AdoptedChild
}

// AdoptedChild is one child a ChildAdoption moves into its tree, as the release's own Dispatch
// read showed it: its Dispatch parent, the status and the keys it waits on, and the sequence
// Dispatch had run to at that read. The daemon's copy of those links can be older than the read
// — a person's re-parent and link are one edit of Dispatch, whose event the consumer may not have
// delivered — and an adopted root is already recorded, so no observation of it applies to correct
// the copy (settleObserved). The read therefore travels with the fact: the mirror takes it
// (blockers.Mirror) before the adoption judges the child, as a reading of the parent, the status
// and the blockers at Seq, each of which it changes only where the copy holds it from an older
// reading or from none, leaving the labels and the rank, which the read does not carry, as the
// copy holds them; and the workflow holds the child on it as well as on the copy's row (workflow's
// enterChild).
type AdoptedChild struct {
	Issue     string
	Parent    string
	Status    string
	BlockedBy []string
	Seq       int64
}

func (ChildAdoption) namedIssue() (string, bool) { return "", false }

func (f DispatchIssue) namedIssue() (string, bool) { return f.Key, true }

// DispatchArtifactKind identifies the four Dispatch artifact observations that affect a gate.
type DispatchArtifactKind string

const (
	DispatchArtifactApproved         DispatchArtifactKind = "approved"
	DispatchArtifactChangesRequested DispatchArtifactKind = "changes_requested"
	DispatchArtifactVersion          DispatchArtifactKind = "version"
	// DispatchArtifactDigest is Dispatch's verdict on a version (artifact.digest): whether the
	// approval of the document stands for that version (DispatchArtifact.Verdict).
	DispatchArtifactDigest DispatchArtifactKind = "digest"
)

// DispatchArtifact records one review, version or digest event for a registered design document,
// from a live event or from the daemon's own read of Dispatch's approval (the gate seed). Every
// source applies alike: a key per review, not the source, keeps the architect from hearing one changes
// request twice (the workflow's tellChanges). Mark places the event in the issue's Dispatch event log: the event's
// sequence and Dispatch's time of it, from the event itself, or, for a review, from the read's
// latest review (dispatch.Approval's Seq and At), whichever of them that read gave. A version the
// gate seed read from Dispatch carries none, and says instead whether that read showed the
// document's approval request waiting on the agent (RequestWaitsOnAgent), which is what a newer
// version does to it: a version with neither a mark nor that cannot be placed against a root's
// wait on its gate, and answers none. Actor is the event's actor: for a review, the person who
// reviewed, named on the notice the review sends, since that notice goes to the controller when
// nobody in its tree can hear it (the daemon's parkDecision); the gate seed's read names the
// reviewer that read found (ReadApproval).
type DispatchArtifact struct {
	Key                 string
	ArtifactID          string
	Kind                DispatchArtifactKind
	Version             int
	Reason              string
	Mark                record.EventMark
	RequestWaitsOnAgent bool
	// Actor is who Dispatch names as having made the review: the event's own actor, decoded from an
	// artifact.approved or artifact.changes_requested event wherever one is decoded (the live
	// consumer, the boot catch-up's DecodeDispatchEvent). It is zero for a version event and for a
	// fact the gate seed builds from its read of Dispatch's approval, which names nobody. A
	// person's (Actor.Person()) approval of a parked labelled root's primary document is what has
	// the workflow queue that root; a review a session or Dispatch itself wrote queues nothing.
	Actor dispatch.Actor
	// Issue is Dispatch's view of the issue the review is on, read when the fact is prepared by
	// the daemon's workflowRuntime.prepareArtifact, for a person's approval that is not a carried
	// one (CarriedApproval), outside the fact lock: the issue's row in the listing of its project's
	// parked labelled issues (dispatch.Client.ParkedLabelled). It is nil for an issue that listing
	// holds no row of, which is not parked or carries no label, and for every other fact, a seed's
	// or the boot catch-up's among them. MayQueueHandover reads its parent, label, status and
	// primary document, for the preparation to decide whether to read the issue's event log and
	// for the workflow to decide whether the approval queues the root: a nil view queues nothing
	// and is never an error, since nothing but that decision reads it.
	Issue *dispatch.Issue
	// StatusChangedSeq is the sequence of the first issue event of the issue's Dispatch event log
	// after the approval (Mark.Seq) that carries another status than the issue event before it
	// (WithStatusChange), set when the daemon prepares a person's approval that needs the log
	// (NeedsEventLog). It is 0 when no later event changed the status, and for every fact
	// nothing read the log for.
	StatusChangedSeq int64
	// The hash-gate fields (R1 of dispatch://INFRA-6065): each nil or zero where the event or the
	// read sent none, which is a Dispatch that gives no verdict and keeps today's rules.
	// DigestOwed is an artifact.version's or a read's digest_owed, whether Dispatch still owes the
	// digest of the version. Verdict is a digest's approval_current, or a read's verdict at its
	// latest version: whether the approval stands for that version. VerdictMark is a read's mark of
	// that verdict; a digest's verdict takes the event's Mark. Latest is a read's latest_version.
	// ContentSHA256 is the version's digest an artifact.version or an artifact.digest names,
	// CurrentSHA256 the latest version's a read names, and ApprovedSHA256 the approved version's an
	// artifact.digest names. A digest's approved_version is read for nothing: the version approved
	// stays the one of the approval the gate applied.
	DigestOwed     *bool
	Verdict        *bool
	VerdictMark    record.EventMark
	Latest         int
	ContentSHA256  string
	CurrentSHA256  string
	ApprovedSHA256 string
}

func (f DispatchArtifact) namedIssue() (string, bool) { return f.Key, true }

// IsRead says whether the fact is a read of Dispatch's approval (the gate seed's) rather than a
// live event: a read carries Dispatch's latest version (Latest), and a live event none.
func (f DispatchArtifact) IsRead() bool { return f.Latest > 0 }

// ApprovalRead is what a read of a document's approval on Dispatch records (ReadApproval): the
// review the read shows, what it found of Dispatch's hash gate, and its verdict at the latest
// version.
type ApprovalRead struct {
	// Kind is the review the read shows: an approval (DispatchArtifactApproved), a changes request
	// of the latest version (DispatchArtifactChangesRequested), or neither (DispatchArtifactVersion).
	// Version is the version of that approval or changes request, and the latest version for
	// neither. Mark is where Dispatch recorded the review, Actor who gave it and Reason a changes
	// request's reason, each zero for neither.
	Kind    DispatchArtifactKind
	Version int
	Mark    record.EventMark
	Actor   dispatch.Actor
	Reason  string
	// DigestOwed and CurrentSHA256 are the read's digest_owed and current_sha256, nil and "" from
	// a Dispatch that sends no digest_owed. Verdict is the read's verdict at its latest version
	// where Dispatch owes no digest, nil otherwise, and VerdictMark its mark.
	DigestOwed    *bool
	CurrentSHA256 string
	Verdict       *bool
	VerdictMark   record.EventMark
}

// ReadApproval is what a read of approval records, the one rule of both readers of a gated
// document's approval, register_gate (api's gateRegister) and the gate seed (the outbox's
// seedGateDocument), so the two record the same of one Dispatch body. since is the issue's last_seq
// the reader read before the approval, readAt the read's own time, and carried says the read is of
// a carried copy's document, an old root's.
//
// The review is approval.version where Dispatch shows an approval: in hash mode (Dispatch sends
// digest_owed) wherever state is approved, of whatever version, with its reviewer (approval.By),
// since a read records approval.version as the approved version and never records the latest
// version as approved (R3 of dispatch://INFRA-6065, "A read"), also while a digest is owed; in
// version mode only an approval of the latest version (dispatch.Approval.Stands), as before.
// Otherwise it is a changes request of the latest version, with its reason, else none, at the
// latest version. The review is marked where Dispatch recorded it (approval.Seq, approval.At).
//
// Where Dispatch sends digest_owed false, the read gives its verdict at its latest version: whether
// the approval stands (dispatch.Approval.Stands), marked at a sequence floor and the read's own
// time, each raised to the review's where Dispatch's runs ahead, so no review the read shows is
// marked after the verdict, and every event the read does not show, a review whose transaction
// began before the read and committed after it among them, has a later sequence and is ordered
// after the verdict. The floor is since, or the review's sequence where it is higher; a carried
// copy's read takes the review's sequence alone, a place in the old root's event log, since its
// since is the copy's and no place in that log. A read that owes the digest, and one of a Dispatch
// that sends no digest_owed, give no verdict: nil and the zero mark.
func ReadApproval(approval dispatch.Approval, since int64, readAt time.Time, carried bool) ApprovalRead {
	read := ApprovalRead{Kind: DispatchArtifactVersion, Version: approval.LatestVersion}
	review := record.EventMark{Seq: approval.Seq, At: approval.At}
	changes, reason := approval.ChangesRequestedLatest()
	hash := approval.DigestOwed != nil
	switch {
	case approval.State == "approved" && approval.Version != nil && (hash || approval.Stands()):
		read.Kind, read.Version, read.Mark, read.Actor = DispatchArtifactApproved, *approval.Version, review, approval.By
	case changes != 0:
		read.Kind, read.Version, read.Mark, read.Actor, read.Reason = DispatchArtifactChangesRequested, changes, review, approval.By, reason
	}
	if !hash {
		return read
	}
	read.DigestOwed = approval.DigestOwed
	if approval.CurrentSHA256 != nil {
		read.CurrentSHA256 = *approval.CurrentSHA256
	}
	if *approval.DigestOwed {
		return read
	}
	floor := max(since, approval.Seq)
	if carried {
		floor = approval.Seq
	}
	stands := approval.Stands()
	read.Verdict, read.VerdictMark = &stands, record.EventMark{Seq: floor, At: readAt}
	if approval.At.After(readAt) {
		read.VerdictMark.At = approval.At
	}
	return read
}

// CarriedApprovalReasonPrefix opens the reason of a carried approval: the review Dispatch writes
// in a person's name at a later version that holds nothing they have not agreed to - one whose
// text is the text of the version they approved, or one whose only change is readings, the
// answered ask blocks the restore writes back, the decisions the conversion writes, or the ask
// attributes the server drops (packages/envoy/internal/dispatch/docs/approval_carry.go,
// restoreReason, restoreCarriedReason and carriedReasonPrefix, whose format is "Carried forward
// from the approval of version %d: ..."). A person's answer, resolve or decline of an ask writes
// one version. When the answer, resolve or decline is that version's whole change (that package's
// changesAskAttributesAlone: text a person was editing in the browser can settle into the same
// version), the version changes only the server-owned attributes of the ask's block (`state`, and
// `answered_by` and `answered_at` where it is answered), so its carry is the last of these, a
// carried approval like any other. The daemon cannot import that package, so it holds the prefix
// before the version number as a literal of its own.
const CarriedApprovalReasonPrefix = "Carried forward from the approval of version"

// CarriedApproval says whether the review is a carried approval, by its reason's prefix
// (CarriedApprovalReasonPrefix). A carry is Dispatch's bookkeeping of an earlier approval, not a
// person's new act, so it queues no parked root. An empty reason (a null `reason` on the event, as
// an approval given with none carries) is not a carry.
func (a DispatchArtifact) CarriedApproval() bool {
	return strings.HasPrefix(a.Reason, CarriedApprovalReasonPrefix)
}

// PersonApproval says whether the review is an approval a person made themselves: an approval,
// not a changes request or a version, by an actor Dispatch names a person, and not a carried one
// (CarriedApproval). It is the one review the daemon reads the issue for when it prepares the
// fact, and the one that can queue a parked labelled root as the person's handover, so the read
// side and the deciding side test one predicate.
func (a DispatchArtifact) PersonApproval() bool {
	return a.Kind == DispatchArtifactApproved && a.Actor.Person() && !a.CarriedApproval()
}

// MayQueueHandover says whether the review is a person's approval (PersonApproval) of the primary
// document of an issue that Dispatch's view (Issue) shows parked at the top of a tree
// (topOfATree: a root, with no parent, or an issue at the top of a tree of its own, under a parent
// of another project), with the legion label and a status of dispatch.ParkedStatuses. Such an
// approval queues the issue as the person's handover unless its tree is live or its status changed
// after the approval (StatusChangedSeq), which the workflow decides. The daemon reads the issue's
// event log for it when it prepares the fact (NeedsEventLog), and the workflow decides from it, so
// the read side and the deciding side test one predicate.
func (a DispatchArtifact) MayQueueHandover() bool {
	if a.Issue == nil || !a.PersonApproval() {
		return false
	}
	view := a.Issue
	parent := ""
	if view.Parent != nil {
		parent = *view.Parent
	}
	return topOfATree(a.Key, parent) && view.HandedOver && dispatch.Parked(view.Status) && view.PrimaryArtifactID == a.ArtifactID
}

// GateAboveDispatch is the gate seed of a generation (Generation) finding the document at a version
// below the one the seed was queued at (Above): Read is what the seed read of Dispatch, as the fact
// it would otherwise apply, at Dispatch's latest version. Dispatch's versions only rise and the
// seed reads after the daemon applied whatever moved the gate, so the gate stands above any version
// Dispatch wrote, and is reset to Dispatch's.
type GateAboveDispatch struct {
	Generation uint64
	Above      int
	Read       DispatchArtifact
}

func (f GateAboveDispatch) namedIssue() (string, bool) { return f.Read.Key, true }

// BasisReview is one review of an ancestor's document that a seed read from Dispatch for a step on
// that ancestor's approval (dispatch://INFRA-3320, R1 and R3): where Dispatch recorded it in the
// ancestor's event log (Mark: its time, and its sequence where the read gave one: the review list
// gives none, so only the review the document's approval shows carries it), who gave it (Actor),
// and the reason it gave (dispatch.Review.Reason), "" for none.
type BasisReview struct {
	Mark   record.EventMark
	Actor  dispatch.Actor
	Reason string
}

// AncestorRead is Dispatch's view now of the issue of an ancestor whose approval request a step
// of another root waits on, read as register_gate reads it (dispatch://INFRA-3320, R1's first
// condition): its status, and whether it carries dispatch.LegionLabel (dispatch.Issue.HandedOver).
type AncestorRead struct {
	Status     string
	HandedOver bool
}

// BasisRead is Dispatch's state now of what a step waits on, closed, when it waits on an
// ancestor's request for a person's approval of a version of the ancestor's document
// (dispatch://INFRA-3320, R1): the document's approval as Dispatch derives it (Approval: its
// latest version, its latest review with that review's sequence, time and reviewer, and the
// request open on it), the ancestor's issue (Ancestor), and, where the approval shows that request
// no longer open with no approval of the version (workflow's RequestClosed), the request's close as
// Dispatch records it (Closed; nil for every other read). The step's pending-basis seed reads it
// (PendingBasisRead), which every event that is a cue for the step queues (workflow's
// pendingBasisCue), and the workflow opens or ends the wait from it alone, never from the event:
// an event delivered late, or replayed, says what Dispatch was when it was written, and the read
// says what Dispatch is.
type BasisRead struct {
	Approval dispatch.Approval
	Ancestor AncestorRead
	Closed   *BasisClose
}

// BasisClose is the close of the approval request a step waits on, read from Dispatch by the ask's
// id (dispatch.Client.Ask) where the approval shows the request closed with no approval of the
// version: who closed it (Actor, the person its answer names for an answered ask or the actor its
// resolution names for a resolved one, zero where Dispatch names none) and in what state (State,
// `answered` or `resolved`), as DispatchAskClosed.Actor and State hold them for the ask.* event of
// that close. The end of the wait names that actor as the one who closed the request (workflow's
// judgeBasisRead).
type BasisClose struct {
	Actor dispatch.Actor
	State string
}

// PendingBasisRead is the pending-basis seed's read (record.PendingBasisSeed) of the ancestor's
// document a root's step waits on, closed, at the version the step names: the root (Issue), its
// step, its own document (ArtifactID), the generation that registered the step and when that wait
// registered (RegisteredAt, the seed's own, which record.PendingBasisSeedOf normalized once to the
// precision the store keeps); the ancestor's document, the version and the approval request the
// step waits on; and Dispatch's state of the document and of the ancestor's issue (Read), which
// the workflow judges by its one verdict (workflow's judgeBasisRead): the one fact that opens or
// ends such a wait on what Dispatch shows.
//
// It is a fact of its own and never the gate seed's (intake.DispatchArtifact), whose rows are the
// root's own document's: applied as one of those, the ancestor's read would reach the ancestor's
// own gate as well. The workflow applies it only to a step of that generation still pending on
// that request and registration, so a read of a wait that has ended or opened since changes
// nothing.
type PendingBasisRead struct {
	Issue           string
	Step            record.DesignStep
	Generation      uint64
	RegisteredAt    time.Time
	ArtifactID      string
	BasisArtifactID string
	BasisVersion    int
	Ask             string
	Read            BasisRead
}

func (f PendingBasisRead) namedIssue() (string, bool) { return f.Issue, true }

// BasisChangesRead is the gate seed's read (record.GateSeed) of the ancestor's document a root's
// step stands open on: a person's changes request on the version the step's basis names, which
// Dispatch recorded after the approval the step opened on (Changes). Nothing done to the
// ancestor's document moves an open step (R3), so the workflow only tells it, as the live event of
// that review tells it (basis-changes-requested, once per review), and only for a step of that
// generation standing open on that same basis. The root is Issue, and Step its step.
type BasisChangesRead struct {
	Issue           string
	Step            record.DesignStep
	Generation      uint64
	BasisArtifactID string
	BasisVersion    int
	Changes         BasisReview
}

func (f BasisChangesRead) namedIssue() (string, bool) { return f.Issue, true }

// ReparentRead is the re-parent seed's read (record.ReparentSeed) of the new Dispatch parent of a
// root that ran as a tree of its own and that a person made a child of a live tree: the root
// (Issue), the parent, the root of the live tree the parent is in (Tree), and why the root stays a
// tree of its own (Ran). BasisVersion is the version of the parent's primary document that R1's
// path can rest the root on (dispatch://INFRA-3320, R1 and R2): the document's latest version,
// where a person approved that version, the parent carries the legion label, Dispatch shows it
// neither retro nor done, and that version marks requirement blocks. It is 0 where any of those
// fails. The workflow posts the message on the root and tells the architect of Tree, and names
// R1's path only where BasisVersion is set.
type ReparentRead struct {
	Issue        string
	Parent       string
	Tree         string
	Ran          string
	BasisVersion int
}

func (f ReparentRead) namedIssue() (string, bool) { return f.Issue, true }

// DispatchAskOpened is an ask a session or a person opened on an issue, with its kind (Kind:
// record.AskQuestion, record.AskApproval, or "" for a kind this daemon does not know, such as an
// event retained from before Dispatch had the two), the document an approval request asks a person
// to approve (Artifact, "" for a question; every ask.* event of an approval ask carries it), the
// session that opened it (AuthorSession, "" for a person), and its event's place in the issue's
// Dispatch event log (Mark). On a root it opens the ask's mirror row (record.RootAsk).
type DispatchAskOpened struct {
	Key           string
	Ask           string
	Kind          string
	Artifact      string
	AuthorSession string
	Mark          record.EventMark
}

func (f DispatchAskOpened) namedIssue() (string, bool) { return f.Key, true }

// DispatchAskRestored is Dispatch's settlement restoring an ask block it retracted: the ask
// opened again (Open), or closed again with the answer given before the retraction. Nobody acted,
// so it moves the ask's mirror row alone and is never a person's act.
type DispatchAskRestored struct {
	Key      string
	Ask      string
	Kind     string
	Artifact string
	Open     bool
	Mark     record.EventMark
}

func (f DispatchAskRestored) namedIssue() (string, bool) { return f.Key, true }

// DispatchAskClosed is an answered or resolved ask (State `answered` or `resolved`), its kind and
// document as DispatchAskOpened names them, the actor who closed it, and where Dispatch recorded
// that act (Mark).
//
// Decline is the person's decline to answer, set where the close carries a resolution of the one
// kind this daemon acts on (ResolutionDeclined) and nil for every other close: an answer, a close
// whose payload carries no resolution, and a resolution kind this daemon does not know, which is
// no defect to report — Dispatch resolves asks for several reasons and the daemon acts on this
// one. It carries the person's own note and Dispatch's own words apart (record.AskDecline), each
// as Dispatch recorded it.
type DispatchAskClosed struct {
	Key      string
	Ask      string
	Kind     string
	Artifact string
	State    string
	Decline  *record.AskDecline
	Actor    dispatch.Actor
	Mark     record.EventMark
}

// ResolutionDeclined is the resolution kind of an ask a person chose not to answer
// (DispatchAskClosed.Decline), which Dispatch writes on its POST /api/v1/asks/{id}/decline.
const ResolutionDeclined = "declined"

func (f DispatchAskClosed) namedIssue() (string, bool) { return f.Key, true }

// DispatchAskReply is a comment on an ask (comment.created, or comment.answered for a reply sent
// through a delivery's callback), or Dispatch's ask.handed_back of an approval request (Kind
// record.AskApproval and its Artifact; a comment names neither), with whose turn it leaves the ask
// on (WaitingOn: `agent` or `human` on an open ask, a hand-back `human`, and "" on a closed one),
// the actor who made it, its event's place in the issue's Dispatch event log (Mark), and the
// comment's own id (Comment, empty for a hand-back), which is where in Dispatch a person's reply
// relayed to the controller was made (workflow's relayParkedDecision).
type DispatchAskReply struct {
	Key       string
	Ask       string
	Kind      string
	Artifact  string
	WaitingOn string
	Actor     dispatch.Actor
	Mark      record.EventMark
	Comment   string
}

func (f DispatchAskReply) namedIssue() (string, bool) { return f.Key, true }

// DispatchApprovalMoved is an approval request of Artifact that a version of its document moved
// past the version its agent last handed to the person (Dispatch's ask.edited of an approval ask
// whose requested_version is below its version), at Mark: Dispatch shows such a request waiting on
// its agent until the agent hands it back. Nobody replied, so it is never a person's act.
type DispatchApprovalMoved struct {
	Key      string
	Ask      string
	Artifact string
	Mark     record.EventMark
}

func (f DispatchApprovalMoved) namedIssue() (string, bool) { return f.Key, true }

// DispatchClaim is the holder Dispatch records for an issue at Seq, from its issue.claimed or
// issue.released event: ClaimedBy is `<kind>:<id>`, or "" when the release cleared the claim.
// blockers.Mirror writes it to the claims mirror (record.PutDispatchClaim) behind the claim's own
// fence, whether or not the issue has a mirrored row yet.
type DispatchClaim struct {
	Key       string
	Seq       int64
	ClaimedBy string
}

func (f DispatchClaim) namedIssue() (string, bool) { return f.Key, true }

// DispatchResultChanged is a change of what Dispatch computes for the checks of Key's
// Verification document, at Seq in Key's event log: a result recorded against one of them
// (result.recorded, with its id, its check's block id and its verdict), a retraction of one
// (result.retracted, with no verdict), a pull request that reached Key or left it
// (issue.pull_request_attribution_changed), or a new deploy of a program a live check of Key reads
// (deploy.recorded), the last two with no result and no check. Dispatch appends a result's events
// on the issue whose document holds the check, whichever issue the result was recorded on, so Key
// is the issue whose close the change may decide. None of them decides a check: the read of the
// checks does (record.CloseRead), which each queues for an issue whose close waits.
type DispatchResultChanged struct {
	Key      string
	Seq      int64
	ResultID string
	Check    string
	Verdict  string
	Commit   string `json:",omitempty"`
}

func (f DispatchResultChanged) namedIssue() (string, bool) { return f.Key, true }

// DispatchConsumerPosition is one measurement of the Dispatch consumer's own position: its ack
// floor as a stream sequence — the point before which every matching message is acknowledged,
// redeliveries and naks included — and whether it is idle, nothing pending or unacknowledged at
// all. The daemon's boot-owned poll reads one (Consumers.DispatchPosition) for Reconcile, and
// again on a ticker while admission holds anything back, applying each changed reading through
// ApplyFact as a synthetic fact — never decoded from a real Dispatch event. Admission is the only
// handler that acts on it: it releases every hold whose target the position has Reached, applies
// each released key's own listing snapshot, and promotes, all in the same transaction.
type DispatchConsumerPosition struct {
	AckFloorStream int64
	Idle           bool
}

func (DispatchConsumerPosition) namedIssue() (string, bool) { return "", false }

// Reached says whether the consumer at this position has caught up to target, a notification
// stream sequence: its ack floor is at or past it, or it is idle. Idle covers a target the ack
// floor alone can never reach — one set past the consumer's own last matching message, since the
// stream also carries GitHub subjects the Dispatch consumer's filter never matches, or past
// messages that landed before a consumer created at DeliverNewPolicy existed, which it will never
// be given.
func (p DispatchConsumerPosition) Reached(target int64) bool {
	return p.AckFloorStream >= target || p.Idle
}

// IssueStatus is one issue as Dispatch shows it now: its key, the project that key names, its
// status, the keys it says it is blocked by, its Dispatch parent, its labels, its board rank and
// the Dispatch sequence that view stands at. The periodic turn's re-read carries them on its
// ControllerTick, as a listing does (blockers.Observed), and blockers.Mirror writes each as one
// reading of all five values: each value keeps the sequence of the reading that wrote it, and a
// reading changes it only at a higher sequence or where no reading wrote it
// (record.PutDispatchIssue), so a view older than an event already applied changes nothing that
// event wrote. ClaimedBy and ClaimKnown are DispatchIssue's: the issue read behind this view shows
// the claim unless it names no actor.
type IssueStatus struct {
	Key string
	// Project is the Dispatch project of Key, as the read that saw the issue reports it, since a
	// turn re-reads blockers of other projects too (workflowRuntime.readObserved) and the mirror
	// row of such a key is that project's rather than the daemon's (blockers.Mirror.put).
	Project    string
	Status     string
	Blockers   []string
	Seq        int64
	ClaimedBy  string
	ClaimKnown bool
	// Parent is the key of the issue's Dispatch parent, empty for an issue Dispatch shows under
	// none. The children-first rule reads the copy's parent column to find what hangs under an
	// issue (record.Store.DispatchChildren), so every observation carries the parent it saw, and
	// empty is the observation that the issue has no parent: it takes the child out from under
	// the parent the copy holds wherever it is the newer reading of the parent
	// (record.PutDispatchIssue).
	Parent string
	// Labels and Rank are the issue's labels, in Dispatch's order, and its board rank as the view
	// showed them. The copy of Dispatch's issues is their one reader.
	Labels []string
	Rank   string
}

// ControllerTick is the daemon's periodic wake for the project's controller, applied as a
// synthetic fact every `controller_wake_interval_seconds` and never decoded from an event. Three
// handlers act on it, in the order the daemon wires them (the workflow runtime's openWorkflow):
// blockers.Mirror writes what the tick's own Dispatch read saw, the workflow engine runs its
// status repair (workflow.Engine.correctStatuses), and admission decides whether to wake the
// controller (admit.Admission.wakeController and its callers).
type ControllerTick struct {
	// Observed is what the turn's own re-read of Dispatch saw: the issues anything is currently
	// waiting on, as Dispatch answers for them now (workflowRuntime.tickController reads them
	// before the fact is applied, since no handler may perform I/O). The mirror handler writes
	// them, ahead of the handlers that judge from the mirror in this same transaction, so a
	// blocker whose closing event never arrived is caught here — at the cost of one wake interval
	// rather than standing until the next boot's listing. Empty is the tick as it always was: an
	// ordinary wake that writes nothing, which is almost every turn, and also what a failed read
	// leaves.
	Observed []IssueStatus
}

func (ControllerTick) namedIssue() (string, bool) { return "", false }

// EntrySweep is the daemon's periodic convergence of the phase entries, applied as a synthetic
// fact every entrySweepInterval by the workflow runtime's own ticker (internal/daemon's
// tickEntrySweep) and never decoded from an event. Admission sends each role that is behind
// the entry its phases row names that entry's work (admit.Admission.convergeEntries).
// Workflow also ends a deferred technical review's wait after its deadline.
//
// It carries nothing, because the difference it closes is one the record already holds and the
// handler reads the whole project. What it is for is the running: an admission pass runs on the
// facts its rule names (admit.Admission.Apply), and a daemon with none arriving — a quiet
// project, a transition whose own start row the outbox fenced out — would otherwise leave a role
// behind its entry until something else happened. Going through ApplyFact takes the one lock
// every fact takes, so the sweep reads no record a transition is in the middle of writing.
type EntrySweep struct{}

func (EntrySweep) namedIssue() (string, bool) { return "", false }

// LingerDeadline is the moment a root's linger the admission block reads runs out, applied as a
// synthetic fact by the daemon's one timer for it (internal/daemon's wakeAtLingerDeadlines) and
// never decoded from an event: the block changes at that deadline with no write at all (admit's
// queueAdmissionBlock), and an admission pass runs only on a fact, so this is the fact that runs
// one there. Admission is the only handler that acts on it, and does nothing but end its pass with
// the block judged, which admit's block rule (Admission.Apply) always does for this fact, and
// written where it moved, which queues that change's state event. It carries nothing: the pass
// reads the whole project and the clock.
type LingerDeadline struct{}

func (LingerDeadline) namedIssue() (string, bool) { return "", false }

// ProjectResumed is the resume of the daemon's project's pause, applied as a synthetic fact once
// the resume has committed and never decoded from an event (internal/daemon's
// projectPause.Resumed, decision 22 of dispatch://INFRA-3759). It is the resume's one admission
// pass: the pause held every promotion, and the pass runs now rather than at the next pass the
// rule of admit.Admission.Apply runs, which names this fact among those that run it whatever they
// wrote; the workflow engine and the blockers mirror do nothing for it. Unlike the controller's
// tick, which queues a tick notice, it queues none: a slot its pass's own release leaves free
// wakes the controller as any fact's pass does (admit.Admission.wakeForFreeSlot), and nothing
// else. The rows a re-admission freed while the pause held (admit's releaseTreeSlots) wake
// nothing; the resume's notice tells the controller of that capacity. Where the pass fails, the
// next pass the rule runs promotes the line, and any other fact that writes nothing runs none.
//
// It carries nothing, as EntrySweep carries nothing: the pass reads the whole project. Its event
// is keyed on the pause the resume ended (internal/daemon's applyResumePass), so a resume applies
// its pass once.
type ProjectResumed struct{}

func (ProjectResumed) namedIssue() (string, bool) { return "", false }

// SignalDeadline is the moment a signal that admission by signals reads would cross its limit with
// no event, applied as a synthetic fact and never decoded from an event: the one admission pass
// that a project's one timer asks for at the next such moment. At is that moment. Admission
// promotes on it as on every fact that is not a Dispatch issue, as a pass of kind deadline
// (signals.PassDeadline), which starts below P0 where a tick's pass does not; the workflow engine
// and the blockers mirror do nothing for it. It carries nothing else, since the pass reads the
// whole project and the signals as its caller supplies them (admit.Admission.UseSignals).
//
// No live code emits it: the daemon registers no timer in this version.
type SignalDeadline struct {
	At time.Time
}

func (SignalDeadline) namedIssue() (string, bool) { return "", false }

// P0BoundChanged is a change of the project's P0 bound while the daemon runs (dispatch://INFRA-5636
// C3), applied as a synthetic fact by the P0 bound routes (api's changeP0Bound) and never decoded
// from an event. Change is the change as the store records it: a set to a number
// (store.P0BoundSet, Bound from 1 to 2147483647, which the route refused anything else against), a
// set to none (store.P0BoundUnbounded, no bound whatever legion.yaml says), or a clear
// (store.P0BoundCleared, which returns the project to legion.yaml's admission_p0_bound), with who
// made it, in a pause's actor shape, why and when. The routes leave Change.Project empty: admission
// writes its own project there. Admission is its one handler: it appends the change
// (store.RecordP0BoundChangeTx) and then runs the admission pass whatever it wrote, in the same
// transaction, so the bound is in force from that pass on (admit.Admission.applyFact). The workflow
// engine and the blockers mirror do nothing for it.
type P0BoundChanged struct {
	Change store.P0BoundChange
}

func (P0BoundChanged) namedIssue() (string, bool) { return "", false }

// PullRequestOpened registers a pull request whose branch or body identifies a Dispatch issue.
type PullRequestOpened struct {
	Repo    string
	Number  int
	Branch  string
	HeadSHA string
	// Base is the branch the pull request merges into (the listener's `base_ref`, GitHub's
	// base.ref), empty from a listener that predates the field; the workflow records it so a push
	// onto that branch finds the pull request again (record.PullRequest.Base).
	Base      string
	Body      string
	URL       string
	UpdatedAt time.Time
	// Reopened is GitHub's reopened action; false is opened, which GitHub sends once per pull
	// request.
	Reopened bool
	// ForCompletion is whether this opened stands for the read of GitHub an implementer's
	// completion of implementing made, which the completion route (api's implementationPullRequest)
	// applies ahead of that completion in the same request; OpenedRead, which builds that opened,
	// marks it. The completion decides the issue then, so the opened tells the architect nothing of
	// a completion held at another head than the pull request's (workflow's
	// heldImplementationReady); it still moves the issue on one held at its head. False for the
	// webhook's opened and the daemon's per-issue read.
	ForCompletion bool
}

func (PullRequestOpened) namedIssue() (string, bool) { return "", false }

// OpenedRead is the PullRequestOpened the implementer's completion's read of GitHub that found
// pull open on branch of repo stands for (api's implementationPullRequest, its one caller), as its
// webhook would have carried it - its base, which the reads of the merge state follow on before
// any of them has answered, and a reopen when recorded is the same pull request - and the event
// id, under source "github", it is applied under: the project, the repository and number, what the
// read observed, the head and GitHub's updated_at, and what the workflow decides an opened by
// beside it, the issue's generation and its pull request record as the read found it (nil for
// none: its number, state and clock). It marks the opened for the completion
// (PullRequestOpened.ForCompletion), which follows the read in the same request and decides the
// issue. The id holds no read time and no boot, so the same observation applied twice against
// the same record is one fact (ApplyFact answers the second Duplicate, and Applied finds it
// before), as a completion sent again makes it, while a pull request that changed since, or a
// record that changed since (a new generation removes a closed one the opened was declined
// against), makes a new one. The daemon's per-issue read builds its own opened, under an id of
// each read's own (daemon's issuePullRequest).
func OpenedRead(project, repo, branch string, pull githubrest.PullRequest, generation uint64, recorded *record.PullRequest) (PullRequestOpened, string) {
	fact := PullRequestOpened{Repo: repo, Number: pull.Number, Branch: branch, Base: pull.Base.Ref, HeadSHA: pull.Head.SHA, Body: pull.Body,
		URL: pull.HTMLURL, UpdatedAt: pull.UpdatedAt, Reopened: recorded != nil && recorded.Number == pull.Number, ForCompletion: true}
	against := "none"
	if recorded != nil {
		against = fmt.Sprintf("%d/%s/%s", recorded.Number, recorded.State, recorded.HeadUpdatedAt.UTC().Format(time.RFC3339Nano))
	}
	return fact, fmt.Sprintf("opened-read:%s:%s#%d:%s:%s:%d:%s", project, repo, pull.Number, pull.Head.SHA, pull.UpdatedAt.UTC().Format(time.RFC3339Nano), generation, against)
}

// PullRequestSynchronized records a new observed head, including the fields the shipped reducer
// reads to fence stale observations and find its issue. Before is the head GitHub's synchronize
// says the branch moved from, the move the head arrives by (classify.AdvancePullRequestHead):
// empty from a listener that predates the field, and from the daemon's own read of the head
// (daemon's followHead), which knows no move. Sender is the login of the account whose push moved
// the branch (the webhook's sender), empty from a listener that predates the field and from the
// daemon's own read.
type PullRequestSynchronized struct {
	Repo    string
	Number  int
	Branch  string
	Before  string
	Sender  string
	HeadSHA string
	// Base is the branch the pull request merges into, as PullRequestOpened.Base is; empty from a
	// listener that predates the field and from the daemon's own read of the head, and an empty
	// one leaves the recorded base as it is.
	Base      string
	Body      string
	UpdatedAt time.Time
}

func (PullRequestSynchronized) namedIssue() (string, bool) { return "", false }

// PullRequestReview is a submitted review on a pull request.
type PullRequestReview struct {
	Repo   string
	Number int
	// ID is GitHub's review id, assigned when the review is created: a pending review (a draft)
	// keeps the id it was created with when it is submitted later. Zero when the listener did not
	// carry it.
	ID int64
	// SubmittedAt is when the review was submitted, zero when the listener did not carry it or
	// carried one that could not be read. Reviews are ordered by it, then by ID
	// (record.ReviewOrder).
	SubmittedAt time.Time
	State       string
	CommitID    string
	HeadSHA     string
	Author      string
	// AuthorCanWrite is whether Author has write access or higher to the repository, as GitHub's
	// collaborator permission answers it (ConsumerSpec.ReviewPermission reads it before the fact is
	// applied, since the workflow decides inside a transaction and performs no I/O). It is never
	// looked up, and stays false, for a review that does not decide (Decides), one with no author,
	// one on a pull request the daemon does not record, and one the review App submitted, which
	// decides by its login and the reviewer's session (workflow's DecidesRound). It is also false
	// for an author GitHub does not give write access.
	AuthorCanWrite bool
	// BodyTruncated is whether Envoy's normalizer capped the review's body before the daemon saw
	// it (`body_truncated: "true"`), which can cut a long review's trailing Legion footer off
	// (LegionSession). ConsumerSpec.ReviewBody restores the full body from GitHub for a truncated
	// review-App review before the fact is applied, and clears this.
	BodyTruncated bool
	Body          string
	// ReadFromList is whether the daemon's own read of GitHub's list of the pull request's
	// reviews produced this fact (daemon's reviewToApply) rather than the review's webhook, which
	// the decoder never sets it from. The list answers with GitHub's current commit_id for every
	// review it holds (LegionHead, dispatch://INFRA-1557), where the webhook's envelope carries
	// the commit_id the event was delivered with, so the workflow lets a person's listed review
	// decide no round while the same person's webhook review decides as it always has
	// (workflow's refusesRound).
	ReadFromList bool
}

func (PullRequestReview) namedIssue() (string, bool) { return "", false }

// Decides says whether the review's state can decide a review round: an approval or a request for
// changes, in whatever case its producer spelled it. A comment decides nothing, whoever writes it.
// Intake reads the author's permission only for a review that decides, and the workflow lets only
// such a review decide, so both ask this.
func (r PullRequestReview) Decides() bool {
	state := strings.ToLower(r.State)
	return state == "approved" || state == "changes_requested"
}

// legionFooterMarker opens the Legion footer every Legion role appends to a pull-request review:
// a JSON object naming the session and phase that wrote it and the head it read, and in the
// reviewer's review the entry of the round it is of (the reviewer template and its footer,
// prompts/roles/reviewer.md).
const legionFooterMarker = "<!-- legion:"

// legionFooter is what the daemon reads out of that JSON object: the session that submitted the
// review (LegionSession), the head the review says it read (LegionHead) and the entry of the
// round it says it is of (LegionEntry). A role writes its phase there too, which nothing here
// reads. The entry is kept raw and read on its own, so an entry of the wrong JSON type costs the
// entry alone and never the session and head beside it, which decide the round.
type legionFooter struct {
	Session string          `json:"session"`
	Head    string          `json:"head"`
	Entry   json.RawMessage `json:"entry"`
}

// lastLegionFooter decodes the last Legion footer in the review's body: the JSON object between
// the last occurrence of legionFooterMarker and the next `-->`. Every field is empty when the
// body carries no footer, no `-->` closes the last one, or its JSON cannot be parsed. The last
// occurrence wins, since an earlier footer quoted in the body (a reply, a reviewer's own draft)
// is not the one that closes it.
func (r PullRequestReview) lastLegionFooter() legionFooter {
	at := strings.LastIndex(r.Body, legionFooterMarker)
	if at < 0 {
		return legionFooter{}
	}
	rest := r.Body[at+len(legionFooterMarker):]
	end := strings.Index(rest, "-->")
	if end < 0 {
		return legionFooter{}
	}
	var footer legionFooter
	if err := json.Unmarshal([]byte(rest[:end]), &footer); err != nil {
		return legionFooter{}
	}
	return footer
}

// LegionSession is the session named in the last Legion footer in the review's body
// (lastLegionFooter). It is "" when the body carries no such footer, the last one's JSON cannot
// be parsed, or its session is empty. The footer is JSON, whose \u0000 escape decodes to a NUL
// that the body as stored never shows, so the session is given as the store would keep it
// (storetext.Text): the workflow compares it with the reviewer claim's stored session.
func (r PullRequestReview) LegionSession() string {
	return storetext.Text(r.lastLegionFooter().Session)
}

// LegionHead is the head the review says it read: the head field of the last Legion footer in the
// review's body (lastLegionFooter). It is "" when the body carries no footer, the footer's JSON
// cannot be parsed, it names no head, or the head it names is not spelled as a head is
// (reviewround.IsHead) - a short SHA or a branch name names no commit, since only the whole of it
// says which code was read.
//
// The workflow holds a review the review App submitted to this rather than to CommitID because
// GitHub rewrites commit_id to the pull request's current head, so its REST record of a review
// can name a head the review never saw (dispatch://INFRA-1557). Nothing rewrites the body a
// review was submitted with, so the footer is the review's own word for the code it read, and it
// is the only thing a force push back to an earlier head cannot forge: no clock tells those
// heads apart.
func (r PullRequestReview) LegionHead() string {
	head := r.lastLegionFooter().Head
	if !reviewround.IsHead(head) {
		return ""
	}
	return head
}

// LegionEntry is the entry of the round the review says it is of: the entry field of the last
// Legion footer in the review's body (lastLegionFooter), the number the reviewer's task names
// (reviewround.EntryLabel, record.PhaseRow.Entry). The reviewer's texts write it as a JSON
// string of digits (`"entry":"<entry>"`), so a placeholder left unfilled keeps the footer JSON,
// and it is read as a positive whole number written either that way or as a JSON integer. It is
// 0 when the body carries no footer, the footer's JSON cannot be parsed, it names no entry, or
// the entry is anything else: an unfilled placeholder, an empty string, a word, a fraction, an
// exponent, a sign, zero, one past int64, null, a boolean, an array or an object names no entry.
// Such a footer still names its session and head, so the review decides its round as before;
// only the commit the reviewer read (record.PhaseRow.ReviewedHead) waits for a review that names
// the entry that stands (workflow's review).
func (r PullRequestReview) LegionEntry() int64 {
	digits := string(r.lastLegionFooter().Entry)
	if strings.HasPrefix(digits, `"`) {
		if err := json.Unmarshal([]byte(digits), &digits); err != nil {
			return 0
		}
	}
	entry, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || entry > math.MaxInt64 {
		return 0
	}
	return int64(entry)
}

// Order is where the review falls among the pull request's reviews (record.ReviewOrder): when it
// was submitted, then GitHub's review id. The workflow orders a deciding review against the pull
// request's newest by it, and the daemon's read of a pull request's reviews orders what GitHub
// lists by it, so both order reviews alike.
func (r PullRequestReview) Order() record.ReviewOrder {
	return record.ReviewOrder{SubmittedAt: r.SubmittedAt, ID: r.ID}
}

// CheckRun is one latest-run identity in a checks settlement.
type CheckRun = record.AttemptRun

// PullRequestChecks is Envoy's settled checks observation: the latest run of each check, and the
// checks the settlement names as failed (any failing conclusion) and as cancelled, kept apart since
// a cancellation is a property of the run - a later push can cancel it - where a failure is of the
// code. What they come to is told to the roles that work the issue, which decide it
// (workflow's tellChecks).
//
// Statuses are the commit statuses the settlement names, each with its context, its state and
// GitHub's created_at, in context order and with no stamp (record.CommitStatus): entries of their
// own kind, apart from the check runs, which a context sharing a check run's name never joins. A
// settlement that names none, a listener's of an earlier release among them, carries an empty
// list. The pull request keeps the newest status of each context the settlements of the head
// named (classify.ApplySettlement), so a context a settlement leaves out stays as it is kept.
// StatusesUnread is a list the decoder could not read (decodeChecks): the rest of the settlement
// stands, it names no status, and the pull request keeps the statuses it holds for the head, since
// the merge keeps a context a settlement leaves out (classify.ApplySettlement). The flag's one
// reader is the task of a role the settlement wakes, which names the failed ones of those kept
// statuses (workflow's wakeOnSettlement).
type PullRequestChecks struct {
	Repo           string
	Number         int
	HeadSHA        string
	CheckRuns      []record.AttemptRun
	Generation     int64
	Snapshot       string
	Failing        []string
	Cancelled      []string
	Statuses       []record.CommitStatus
	StatusesUnread bool
}

func (PullRequestChecks) namedIssue() (string, bool) { return "", false }

// PullRequestMergeability is GitHub's lazily computed verdict for whether a pull request's head
// can be merged into Base without a conflict, decoded from GitHub's nullable `mergeable` field on
// readPullRequest's own /pulls/{number} read, which also names the base branch: never
// decoded from an event, applied as a synthetic fact by the daemon's own read of one issue's pull
// request (workflowRuntime.readIssuePullRequest). Mergeable is record.MergeabilityUnknown while
// GitHub is still computing it, record.MergeabilityMergeable or record.MergeabilityConflicting
// once it has. MergeState is
// GitHub's own merge state for the head from the same answer's `mergeable_state`, and it is what
// an approval standing on the head waits for; what each state comes to for the round is
// classify.MergeOutcomeOf, the one place the rule is written. It tells a head GitHub holds on a
// check that is still running, a review, or a rule about the reader from one GitHub would merge
// now, which Mergeable cannot.
//
// ReviewsRequested and HeadChecks are the rest of the answer MergeOutcomeOf reads for a `blocked`
// head, written beside MergeState (record.PullRequest.ReviewsRequested and HeadChecks): how many
// review requests GitHub holds open, people, Apps and teams alike, and whether a check or a
// commit status of the head was still running. A REST read counts `requested_reviewers` and
// `requested_teams` and reads the head's `statusCheckRollup` from GitHub's GraphQL API when it
// answers `blocked` and MERGEABLE; a base's GraphQL batch reads `reviewRequests { totalCount }`
// and the same rollup in its one query. A nil count and record.HeadChecksUnread are an answer that
// gave neither, which the round does not end on. A fact minted by anything that did not read
// GitHub states them as it states MergeState.
//
// HeadSHA is the head GitHub answered both of them for, from the same answer's `head.sha`. Every
// read fills it, and the engine records the answer only while the record still stands at that
// head (workflow's mergeability): a read is one round trip to GitHub, a push can land during it,
// and a verdict about another head's tree says nothing about this one.
//
// BaseSHA is the base commit GitHub's answer names: the same answer's `base.sha` on a GET
// /pulls/{number}, and `baseRefOid` on a base's batch query, empty where GitHub names none. It
// decides nothing and is recorded nowhere; the engine logs it with the read (workflow's
// MergeStateReadLine), so the log names the base of each read. It is the
// commit the answer names and no more: GitHub does not say it is the base commit its
// mergeability was computed against (record.ConflictRead).
//
// ReadAt is the moment the reader had GitHub's answer in hand, taken from the reader's own clock
// rather than from the clock of whoever applies the fact: the engine takes no clock of its own, so
// what it records is the time of the read rather than the time of the apply, and its tests stay
// deterministic because every time they record is one their own fact named. It is what
// record.PullRequest.StateReadAt is written from, and a confirming read moves it exactly as a read
// that changes something does, since it is the age of the knowledge and not the age of the last
// change to it. A read whose ReadAt is before the stamp the record holds is dropped whole, as one
// of another head is: GitHub answered the recorded read later, so the older answer can be one it
// has since changed. A fact minted by anything that did not read GitHub - every test that states
// a verdict rather than reading one - leaves it zero, and the engine then writes no stamp, erases
// none and drops nothing for it.
//
// Rules is what the daemon read of the base branch's rules for its required status checks
// (record.BaseRules), which a confirmed conflict is decided on (workflow's mergeability,
// classify.ConflictNeedsMerge). It is set only on a read whose Mergeable is
// record.MergeabilityConflicting, since a head that merges cleanly needs no decision of that kind,
// and nil on every other read; the reader that fills it is the daemon's, which reads the base's
// rulesets and its classic protection beside the pull request. A CONFLICTING read that carries
// none is a read whose rules the daemon does not know, and it is decided as rules it could not
// read are.
type PullRequestMergeability struct {
	Repo       string
	Number     int
	Base       string
	BaseSHA    string
	HeadSHA    string
	Mergeable  record.Mergeability
	MergeState record.MergeState
	// ReviewsRequested and HeadChecks are the rest of a `blocked` answer (above).
	ReviewsRequested *int
	HeadChecks       record.HeadChecks
	ReadAt           time.Time
	Rules            *record.BaseRules
}

func (PullRequestMergeability) namedIssue() (string, bool) { return "", false }

// PullRequestMergeStateUnread is the daemon's own fact that a read of GitHub's merge state for the
// pull request at head HeadSHA failed - GitHub refused it, timed out or answered nothing - while
// the record holds a `blocked` answer of that head with `mergeable` null. It carries no answer:
// it asks the review round again at the moment it is applied (workflow's mergeStateUnread), since
// a persistent null is told once classify.NullMergeableTellAfter has passed since its first read,
// whatever the count of reads, and when every read fails no answer comes to ask the round.
type PullRequestMergeStateUnread struct {
	Repo    string
	Number  int
	HeadSHA string
}

func (PullRequestMergeStateUnread) namedIssue() (string, bool) { return "", false }

// PullRequestReviewRequests is GitHub's pull_request action `review_requested` or
// `review_request_removed`: the review requests GitHub holds open on the pull request changed, at
// head HeadSHA. It carries no count: the read it asks for counts them (workflow's askMergeState),
// since a request opened or withdrawn is what moves a `blocked` head's round between waiting for
// a review and ending (classify.MergeOutcomeOf), and GitHub sends no other event of it.
type PullRequestReviewRequests struct {
	Repo    string
	Number  int
	HeadSHA string
}

func (PullRequestReviewRequests) namedIssue() (string, bool) { return "", false }

// PullRequestMerged records GitHub's terminal merged observation: the merge commit, HeadSHA, the
// head the pull request merged at, "" when the observation names none, Base, the branch it merged
// into, and MergedAt, GitHub's merged_at of the pull request, which orders a later merge of the
// issue after an earlier one. A field is zero where the observation omits it, and MergedAt where it
// carries one that does not parse: no reader invents one.
type PullRequestMerged struct {
	Repo     string
	Number   int
	MergeSHA string
	HeadSHA  string
	Base     string
	MergedAt time.Time
}

func (PullRequestMerged) namedIssue() (string, bool) { return "", false }

// PullRequestClosed records GitHub's unmerged close observation: the head the pull request closed
// at, and its updated_at, which orders the close against a reopen and the synchronizes before it.
type PullRequestClosed struct {
	Repo      string
	Number    int
	HeadSHA   string
	UpdatedAt time.Time
}

func (PullRequestClosed) namedIssue() (string, bool) { return "", false }

// PullRequestDequeued is GitHub's pull_request action `dequeued`: the pull request left the merge
// queue, and HeadSHA is the head it left the queue at. GitHub's payload names why it left (its
// `reason`), but the listener drops that field (packages/envoy/internal/contracts/normalize.go,
// the pull_request payload), so the fact carries no reason.
type PullRequestDequeued struct {
	Repo    string
	Number  int
	HeadSHA string
}

func (PullRequestDequeued) namedIssue() (string, bool) { return "", false }

// MergeQueueReadDone is the outbox's merge-queue read (record.MergeQueueRead) finishing with no
// merge: never decoded from an event. GitHub answered that pull request Number of Issue is open,
// or closed unmerged, or, with Unread, no read of it succeeded, so the daemon does not know
// whether GitHub merged it. Head is the head that left the merge queue (PullRequestDequeued). The
// workflow writes the message that tells the issue's merger, while the issue still stands in
// merging at Head (workflow's mergeQueueReadDone). A merged answer applies PullRequestMerged
// instead, as the webhook's merge would.
type MergeQueueReadDone struct {
	Issue  string
	Number int
	Head   string
	Unread bool
}

func (f MergeQueueReadDone) namedIssue() (string, bool) { return f.Issue, true }

// CloseChecksRead is the outbox's read of Dispatch's states for the close of Issue
// (record.CloseRead), carried back as a fact: never decoded from an event. Generation is the
// generation the read was queued for, and ReadAt the moment its row began its first Dispatch call,
// so a read in flight across an entry into verifying is not taken as a read after it. Answer is
// what Dispatch answered, in the layout the close's stored read keeps (record.CheckReadAnswer): the
// results, the results at the newest merge's final head where the close needs them, the issue's
// children, and the Verification document's approval. It is nil where the read failed, and Failure
// then says why. The workflow stores it as the issue's newest read (record.CheckRead) and judges
// the close on it.
type CloseChecksRead struct {
	Issue      string
	Generation uint64
	ReadAt     time.Time
	Failure    string
	Answer     *record.CheckReadAnswer
}

func (f CloseChecksRead) namedIssue() (string, bool) { return f.Issue, true }

// MergeSnapshotRead is the close read's read from GitHub of the pull request that Issue's
// incomplete merge snapshot names (record.Merge.Complete), carried back as a fact before the read
// of the checks: never decoded from an event (daemon's closeRead). Generation is the issue's
// generation when the read began. Merged is whether GitHub shows that pull request merged, and
// Branch the head branch GitHub answers it from. Merge is GitHub's answer in the snapshot's
// fields: Number the snapshot's number, Head the final head, SHA the merge commit
// (merge_commit_sha), Base the base branch, Repo the repository the read was made of and MergedAt
// GitHub's merged_at, a field GitHub did not answer left zero. The workflow fills only the fields
// the snapshot lacks with it (workflow's mergeSnapshotRead), and only where the snapshot still
// names that pull request and GitHub answers it merged, from a branch of the issue, into no other
// issue's branch.
type MergeSnapshotRead struct {
	Issue      string
	Generation uint64
	Merged     bool
	Branch     string
	Merge      record.Merge
}

func (f MergeSnapshotRead) namedIssue() (string, bool) { return f.Issue, true }

// MergeRead is the outbox's read of an older issue's merge (record.MergeRead) finding it, carried
// back as a fact: never decoded from an event. Issue and Generation are the pending row's. Merge is
// the newest merged pull request that names the issue, as GitHub answered it, in the snapshot's
// fields (record.Store.PutMergeSnapshot), with a field GitHub did not answer left zero. The
// executor posts no fact for a read with no answering candidate: an unread merge is no merge. No
// handler has a case for it, the workflow's included, so applying it changes nothing of the issue
// (daemon's answerMergeRead).
type MergeRead struct {
	Issue      string
	Generation uint64
	Merge      record.Merge
}

func (f MergeRead) namedIssue() (string, bool) { return f.Issue, true }

// ConflictConfirmDone is the outbox's second read of a conflicting head (record.ConflictConfirm)
// finishing with no answer that decides: never decoded from an event. GitHub answered UNKNOWN for
// pull request Number of Issue at the row's last attempt, or, with Unread, no read of it
// succeeded, so no second read confirmed the first read's conflict at Head, made at FirstReadAt
// (record.ConflictConfirm.FirstReadAt), and none released it. The workflow then clears the first
// read while the record still holds that one, of Head and made at FirstReadAt (workflow's
// conflictConfirmDone), so the next read that finds the head conflicting is a first read again. A
// first read of Head made at another time is one a later read made after this row's was released,
// with a row of its own, and it is left standing. A CONFLICTING or MERGEABLE answer applies
// PullRequestMergeability instead, as every read of the pull request does.
type ConflictConfirmDone struct {
	Issue       string
	Number      int
	Head        string
	FirstReadAt time.Time
	Unread      bool
}

func (f ConflictConfirmDone) namedIssue() (string, bool) { return f.Issue, true }

// PullRequestMissing is the daemon's per-issue read of GitHub finding no open pull request on
// Branch, the branch of Issue, whose implementer recorded its handoff at HandoffCommit while Issue
// is in implementing with no open or merged pull request recorded: never decoded from an event.
// The issue waits in implementing for a pull request nobody is told is missing, so the workflow
// tells its architect (workflow's pullRequestMissing), once per handoff commit: the read applies it
// under an event id naming the issue and the commit (the daemon's tellMissing).
type PullRequestMissing struct {
	Issue         string
	Repo          string
	Branch        string
	HandoffCommit string
}

func (f PullRequestMissing) namedIssue() (string, bool) { return f.Issue, true }

// Push records a branch push.
type Push struct {
	Repo   string
	Branch string
	// Before is the head the push replaced, After the head it left. A push that deleted the branch
	// leaves no head: its After is record.NoCommit, which decodePush makes no fact.
	Before string
	After  string
	// Pusher is the push's pusher login (the listener's `pusher`, GitHub's pusher.name).
	Pusher string
	// Sender is the login of the account that pushed (the webhook's sender), which a synchronize's
	// sender names; empty from a listener that predates the field.
	Sender string
}

func (Push) namedIssue() (string, bool) { return "", false }

// BasePush is a push to a branch that is no issue's (decodePush), which is the shape of a branch
// pull requests sit on: a base. GitHub recomputes whether each head on that base still merges into
// it and sends no event for the pull request when it does, so a head the record holds as clean can
// already be behind or dirty; this fact is the only notice the daemon gets. The workflow finds the
// open pull requests recorded on Branch and records that their base moved to After (workflow's
// basePush), so the next read of each is known to be needed. Nothing in it is a decision: a push
// to a branch no pull request is on changes nothing.
type BasePush struct {
	Repo   string
	Branch string
	// After is the commit the push left the base branch at.
	After string
}

func (BasePush) namedIssue() (string, bool) { return "", false }

// HandoffComplete is an API-originated phase-completion fact.
type HandoffComplete struct {
	Issue string
	Role  claim.Role
	Claim claim.Token
	// Task is the task of the issue's plan the completion is of: the task of the step the claim
	// runs (record.Issue.StepOfClaimAgent), else of the step the latest phases row naming the
	// claim runs, else the task that merges (api's completingTask); "" for an issue with no plan
	// rows, whose completion is of the issue itself. The workflow reads the completion on the scope
	// of that task (workflow's completionScope).
	Task string
	// Generation is the run whose task the worker took, which the daemon reads from the claim —
	// the delivery whose turn is running, or the run the claim is left serving once that turn
	// ends. A child taken back to todo can leave the prior run's worker live: its completion names
	// that prior generation and is refused. Nothing on the worker's own request tells the two apart,
	// since the claim token is stable across runs and the session is kept live. For a claim serving
	// no run the route takes the run of the task the claim is holding, when that task is of the
	// issue's own current generation and phase, and refuses a completion it can attribute to no run
	// at all, so a fact reaching the workflow always names a run.
	Generation uint64
	Summary    string
	Verdict    string
	// Commit is the commit the completion reports: for the planner, the implementer's implementing
	// round, the tester and the reviewer the head their handoff record names, empty where a
	// planner's, a tester's or a reviewer's record names none; and the commit retro and merging
	// stand on.
	Commit string
	// GitHubUnread is whether the route could not read GitHub's open pull request on the branch of
	// an implementer completing implementing (api's implementationPullRequest: a repository the
	// record cannot name, a failed token mint or a failed read), so that only the record says where
	// that pull request stands. The workflow then moves the issue on a pull request the record
	// holds open only at Commit, and holds the completion otherwise (workflow's handoff). A
	// completion the route read GitHub for found its pull request open at Commit, a push the
	// record's head can lag, or found none open with the record holding it merged, and it moves
	// on the record as it stands.
	GitHubUnread bool
	// HandoffRecord and HandoffVersion name the Dispatch handoff record the completion of a phase
	// with a handoff ends with (phase.Handoff): the route read it back from Dispatch and held it to
	// the issue, the phase's word, this version and the claim's session before it applied the fact.
	// Empty and zero for a phase that writes none.
	HandoffRecord  string
	HandoffVersion int
	// PlanRating is the rating of the plan the issue ran, as the completion named it: the route held
	// it to the scale and to a reason (api's planRatingOf, its one producer), and nil is a
	// completion that named none. Only the completion that ends the retro carries one, and which
	// completion that is the workflow judges where it ends the retro, on the issue as the fact's
	// own transaction reads it (workflow's planRatingRefusal); it writes the rating onto the
	// retro's record as it stands.
	PlanRating *record.PlanRating
	// MustRate is whether the completion that ends the retro must carry PlanRating: the claim's
	// plugin declared the contract that added the rating (api.PlanRatingContract) or a later one,
	// whose tool takes it. The route reads it from the claim, which no state of the issue changes;
	// a plugin before that contract sends no rating, and its retro ends with none.
	MustRate bool
	// ReturnTo is the step of the issue's running task that a failed step names as the one the
	// task returns to: the place of that step in the task, 1 for its first. The route takes
	// it only on a completion whose verdict is fail, and holds it to 1 or above; which step it may
	// name is the workflow's to judge against the task's steps. 0 on every other completion, which
	// returns to the step the workflow reads from the steps' types.
	ReturnTo int
	// Entry is the entry of the role's phase the completing claim serves (the claim's
	// ServingEntry, or the held task's on the route's fallback): the one value the route's entry
	// fence reads. The workflow judges it again on the role's phases row under the fact's lock,
	// with the same rule (EntryFence). 0 where the claim serves no entry, which is judged by
	// neither.
	Entry int64
}

func (f HandoffComplete) namedIssue() (string, bool) { return f.Issue, true }

// BackwardMove asks the workflow to return to an earlier phase. By, Generation and Entry are the
// architect's request from accepting (Requester claim.RoleArchitect, api's phaseBackward): the
// claim of the architect, the issue's generation and the run of the step the issue stood in
// (record.Store.OpenStep) as its route read them, which the workflow judges again under the fact
// lock (ArchitectRequest, EnteredRequest). A phase worker's move carries By alone of the three,
// the token of the claim that asked it whole, the role's own included, which the workflow holds to
// the claim on the requester's step (BACKWARD_REFUSED); it carries PhaseEntry too, which the
// architect's move does not: each check reads its own field.
type BackwardMove struct {
	Issue      string
	Requester  claim.Role
	To         phase.Phase
	Reason     string
	By         claim.Token
	Generation uint64
	Entry      record.StepEntry
	// Task is the task of the issue's plan the move is of: for the owner's move, the task it names
	// or the one task at accepting where it names none (workflow's actScope); for a phase worker's
	// move, the task of the step its claim's agent runs (api's taskOfAgent). "" for an issue with
	// no plan rows, which holds no task: a move of it that names one is refused (TaskOfNoPlan).
	Task string
	// PhaseEntry is, for a phase worker's move, the entry of the requester's phases row its claim
	// serves (supervise.Claim.ServingEntry, the entry of the task its turn is on), which the route
	// sets for a phase worker's grant alone (api's phaseBackward): the move is the decision of a
	// turn on that entry's task. The workflow judges it on the requester's phases row under the
	// fact's lock (workflow's backward) and refuses the move where the row stands on a later entry:
	// the phase was handed to the role again after that turn took its task, and the move would send
	// the new entry's work back on a reason written about the work before it. It is
	// not Entry: Entry is the run of accepting the architect's route read, judged against the run
	// that stands (record.Store.OpenStep), which a worker's turn behind its entry can match. 0 for
	// the architect's move and for a claim that serves no entry, which nothing of an entry judges.
	PhaseEntry int64
}

func (f BackwardMove) namedIssue() (string, bool) { return f.Issue, true }

// RetryOrEscalateDecision is the architect's response to a held phase.
type RetryOrEscalateDecision string

const (
	RetryDecision    RetryOrEscalateDecision = "retry"
	EscalateDecision RetryOrEscalateDecision = "escalate"
)

// RetryOrEscalate is an API-originated response to a held phase. Reason is why the architect
// answered as it did, which a retry writes into the task the restarted role is given and into
// the daemon's own log line for the release; it is empty for a response that names none, which
// leaves the daemon's own words in both. By and Generation are the architect's retry_or_escalate
// (api's phaseRetry): its claim and the issue's generation its route read, which the workflow
// judges again under the fact lock (ArchitectRequest). The operator's retry of a held claim
// (`legion claims retry`, api's retryClaim) is no architect's request, and carries neither; Claim
// is the claim that operator retries, its token whether or not it is the held role's own, and ""
// for an architect's response, which names no claim: the workflow refuses a retry asked for one
// claim where another works the role's step now (workflow's stepMovedRefusal), so the role's own
// claim and a response that names none must not read alike. The fact is no row, so the token rides
// it whole.
//
// Task is the task of the issue's plan the decision is of, "" where it names none: the held task
// of a plan whose other tasks may run on (workflow's heldScope). A decision that names none is of
// the one held task; with two or more held it is refused (TaskRequired), and a named task that is
// not held is refused too (TaskNotAtPhase). Of a run with no plan rows it is the decision on the
// issue's hold as before, and a decision that names a task is refused (TaskOfNoPlan).
type RetryOrEscalate struct {
	Issue      string
	Decision   RetryOrEscalateDecision
	Reason     string
	By         claim.Token
	Generation uint64
	Claim      claim.Token
	Task       string
}

func (f RetryOrEscalate) namedIssue() (string, bool) { return f.Issue, true }

// RestartPhase is the operator's retry of one phase worker, from `legion claims retry` of a claim
// that failed or that an operator stopped (api's retryClaim). The workflow starts Role's phase
// again, so a worker relaunched with no task — a new session above all, which has read none of the
// issue's work — is given the task of the phase it is to work. An issue held for Role is restored
// from its hold first, as the architect's RetryOrEscalate restores it; it is the operator's own
// fact rather than that one because an operator's stop leaves no hold for an architect to decide.
//
// FreshSession is `legion claims retry --fresh-session`: the start this fact queues retries the
// claim in a new session rather than resuming the one it recorded (supervise's RequestRetry). It
// rides the fact so that the session is forgotten inside the retry decision itself, which means a
// restart the workflow refuses leaves the claim's session where the operator still has it.
//
// Claim is the claim the operator retries, its token whether or not it is Role's own, as
// RetryOrEscalate's operator retry carries it: the workflow refuses the restart where another claim
// works Role's step now (workflow's stepMovedRefusal), and a fact that names none, which no writer
// of this one makes, is never refused there.
type RestartPhase struct {
	Issue        string
	Role         claim.Role
	FreshSession bool
	Claim        claim.Token
}

func (f RestartPhase) namedIssue() (string, bool) { return f.Issue, true }

// SignOff records the architect's post-production-check approval: the claim of the architect, and
// the issue's generation and the run of the step it stood in (record.Store.OpenStep, the run of
// accepting) as the route read them (api's signOff), which the workflow judges again under the
// fact lock (ArchitectRequest, EnteredRequest). Task is the task of the issue's plan it accepts,
// "" for none named: a sign-off that names none is of the one task at accepting, refused
// TASK_REQUIRED where two or more stand there, and one that names a task not at accepting is
// refused TASK_NOT_AT_PHASE (workflow's actScope); of a run with no plan rows it is the issue's
// sign-off as before, and one that names a task is refused TASK_NOT_AT_PHASE (TaskOfNoPlan).
type SignOff struct {
	Issue      string
	By         claim.Token
	Generation uint64
	Entry      record.StepEntry
	Task       string
}

func (f SignOff) namedIssue() (string, bool) { return f.Issue, true }

// GateRegistered records a design document and its current version, with what register_gate read
// of Dispatch's approval of it, so a person's review given before the architect registered is
// applied at registration, as ReadApproval records it. ApprovedVersion is the version Dispatch
// showed approved: from a Dispatch that sends no digest_owed only an approval of its latest
// version, and from one that sends it any approval it shows, of whatever version, and 0 otherwise,
// with that approval's place in the issue's Dispatch event log (ApprovedMark).
// ChangesRequestedVersion is the version of a changes request Dispatch showed on its latest
// version, with its reason and the review's place in the issue's Dispatch event log
// (ChangesRequestedMark), and 0 otherwise: the gate closes with the architect told.
// DispatchVersion is the document's latest version as that read found it: Version is the caller's,
// and the gate is registered at the newer of the two. Since is the issue's event sequence read
// before the approval, with no time, so every review the read did not show comes after it
// (record.EventMark.After): a review the gate already applied after Since is newer than the read.
// RequestAsk is the approval request the read found open (dispatch.Approval.AskID, "" when none
// was), and RequestWaitsOnAgent says it waited on the agent (a reply or a newer version since it
// was handed to the person): the registration writes that request's mirror row as the read found
// it, at Since. ReviewedBy is who gave the review either version names (ReadApproval), zero with
// neither: the notice the registration sends names that person, since it goes to the controller
// when nobody in the tree can hear it (the daemon's parkDecision).
//
// Basis is the ancestor's approval the registration rests the step on, or, while its Pending is
// set, the ancestor's open approval request the step waits on (dispatch://INFRA-3320, R1), as
// register_gate checked it against Dispatch: the ancestor and its document for the step, the
// version, where Dispatch recorded the person's approval in the ancestor's event log and who gave
// it (both zero while pending), the ancestor's requirement references the root's checks serve, the
// architect's reason and the architect session that registered it. Its RegisteredAt is zero: the
// daemon's own time of the registration is the engine's to stamp as it applies the fact. Basis is
// nil for a registration with no basis, and for one whose basis a person's approval of the root's
// own document at the version registered made needless.
//
// ViewOf is the view fact of a registration of the spec step (R4): the ancestor whose requirement
// blocks the root's documents read as a view on, the nearest reviewed ancestor that marks
// requirement blocks (api's viewOf), "" where there is none or the root is no view on it. A
// registration of another step reads no view and carries "".
type GateRegistered struct {
	Issue string
	// Step is the design-gate step this registration records, which register_gate resolved
	// against the deployment's list and bound to ArtifactID (api's gateRegister). The zero value
	// is the step spec, as it is in the row the registration writes (record.Store.PutGate).
	Step                    record.DesignStep
	ArtifactID              string
	Version                 int
	ApprovedVersion         int
	ApprovedMark            record.EventMark
	ChangesRequestedVersion int
	ChangesReason           string
	ChangesRequestedMark    record.EventMark
	DispatchVersion         int
	Since                   record.EventMark
	RequestAsk              string
	RequestWaitsOnAgent     bool
	ReviewedBy              dispatch.Actor
	Basis                   *record.GateBasis
	ViewOf                  string
	// DigestOwed, Verdict, VerdictMark and CurrentSHA256 are what the read found of Dispatch's
	// hash-gate verdict (R1 of dispatch://INFRA-6065), as DispatchArtifact's fields of the same
	// names say: each nil or zero where the read found none.
	DigestOwed    *bool
	Verdict       *bool
	VerdictMark   record.EventMark
	CurrentSHA256 string
	// By and Generation are the architect's register_gate (api's gateRegister): its claim and the
	// root's generation its route read, which the workflow judges again under the fact lock
	// (ArchitectRequest). A registration the workflow makes itself carries neither.
	By         claim.Token
	Generation uint64
}

func (f GateRegistered) namedIssue() (string, bool) { return f.Issue, true }

// PlanGiven is the plan the owner of an issue gave Legion with register_plan (api's
// registerPlan): the blocks of one version of its plan document, as the route read them from
// Dispatch at that version and held them to plan.Supported and plan.Validate, so a plan either
// check refuses never reaches the workflow. Generation is the issue's generation the route read,
// and 0 for an issue the daemon has not recorded, whose plan waits at generation 0 until the
// issue's first step takes the newest plan its owner gave, or, where the issue's experiment's
// group runs the project's default steps, passes it over. GivenBy is the claim of the architect
// whose grant gave it, which is how the first step tells its owner's plan from an earlier owner's.
//
// The workflow judges the giver and the generation again in the fact's own transaction, since
// the route read them before the fact lock: a giver that owns the issue no longer is refused
// ISSUE_OUTSIDE_TREE (IssueOutsideTree), and a plan of a run the issue has left
// PLAN_STALE_GENERATION, a plan given at generation 0 among them once the daemon recorded the
// issue and its first step took a plan. It answers a give of the version that runs, or that the
// issue's first step will run, as taken and writes nothing, but where that version names another
// giver, whom it adds (record.Store.AddPlanGiver); it stores the plan (workflow's planGiven) where
// its task has not started, and applies the rules of a later version. It answers PLAN_REFUSED
// (plan.RunningChange; MergeMovedFromRunningTask; or StartedBeforePlans for an issue that ran before
// Legion took plans),
// PLAN_VERSION_OLD, PLAN_DOCUMENT_CHANGED, TASK_DONE (FinishedTask, ChangeOfTask),
// PLAN_STALE_GENERATION, ISSUE_OUTSIDE_TREE, PLAN_NOT_TAKEN (a plan of an issue whose experiment's
// group runs the project's default steps, but a version that changes nothing but the text of its
// running task default) and TREE_LINGERING, and it leaves each of those refusals unspent
// (Result.Unspent) and writes nothing. The route names one registration by the issue, the
// generation, the document and the version, and no id decides whether a give is one already taken
// (ApplyFact runs the handlers for every PlanGiven, factApplies): the workflow decides it against
// the store, so a version refused while its task ran is judged again when the owner gives it after
// stop_task, and so is a version a first step passed over since it was taken. The id is still
// marked, and a refusal still left unspent, for a release before, which decides by the id alone.
type PlanGiven struct {
	Issue      string
	Generation uint64
	Plan       plan.Plan
	GivenBy    claim.Token
}

func (f PlanGiven) namedIssue() (string, bool) { return f.Issue, true }

// TaskStopped is the owner's stop_task of one task of a recorded issue (api's stopTask), by the
// claim of the architect whose grant asked for it, at Generation, the issue's generation the route
// read. The workflow judges the stop again in the fact's own transaction: an architect that owns
// the issue no longer is refused ISSUE_OUTSIDE_TREE (IssueOutsideTree), and a stop of a run the
// issue has left TASK_STALE_GENERATION (TaskStaleGeneration), each left unspent. It then answers
// TaskNotStopped for every task of an issue whose experiment's group runs the project's default
// steps, whatever state the task stands in, and for any other issue stops the task or answers
// TaskNotFound or TaskDone; a stop of a task already stopped changes nothing and is no refusal.
// Each request is its own fact, so a task the owner stops, starts again with a later
// version and stops once more is stopped twice.
type TaskStopped struct {
	Issue, Task string
	By          claim.Token
	Generation  uint64
}

func (f TaskStopped) namedIssue() (string, bool) { return f.Issue, true }

// ArchitectRequest is a fact an architect's request applies to one issue (Request). Its route
// judged the requester and read the issue before the fact lock (api's architectForIssue,
// architectOwns and planOwner), and an adoption, a new run or a re-parent can commit between that
// read and the fact. So the workflow judges the request again on the record as the fact reads it,
// before the fact's own handler reads anything (workflow's Engine.Apply): the owner, by the rule
// its route judged, then the generation. Each refusal there is left unspent.
type ArchitectRequest interface {
	Fact
	// Request is the request the fact carries; ok is false where the fact is no architect's
	// request: a phase worker's backward move, or the operator's retry.
	Request() (request Request, ok bool)
	// StaleGeneration is the refusal of the request where the issue is on generation now, and
	// not on the one its route read.
	StaleGeneration(now uint64) *Refusal
}

// EnteredRequest is an ArchitectRequest about the run of the step its issue stands in, accepting:
// sign_off and request_backward_move. The run its route read (record.Store.OpenStep) is judged
// too, so the request of an architect that read one run of accepting does not act on the next.
type EnteredRequest interface {
	ArchitectRequest
	// ReadEntry is the run of the step its route read.
	ReadEntry() record.StepEntry
	// StaleEntry is the refusal of the request where now is the run that stands.
	StaleEntry(now record.StepEntry) *Refusal
}

// Request is one architect's request on one issue as its route read it: Issue the issue the
// request names, By the claim of the architect that made it, and Generation the issue's
// generation the route read, 0 where it read no record of the issue, which only register_plan
// takes (that plan waits at generation 0 for the issue's first step). Owners is the rule of who
// owns the issue for the request, the one its route judges, and Operation the request's name, which
// a refusal names.
type Request struct {
	Issue      string
	By         claim.Token
	Generation uint64
	Owners     record.OwnerRule
	Operation  string
}

func (f PlanGiven) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.GivenBy, Generation: f.Generation, Owners: record.OwnerOfTree, Operation: "register_plan"}, true
}

func (f PlanGiven) StaleGeneration(now uint64) *Refusal {
	return PlanStaleGeneration(f.Issue, f.Generation, now)
}

func (f TaskStopped) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerOfTree, Operation: "stop_task"}, true
}

func (f TaskStopped) StaleGeneration(now uint64) *Refusal {
	return TaskStaleGeneration(f.Issue, f.Generation, now)
}

func (f SignOff) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerAbove, Operation: "sign_off"}, true
}

func (f SignOff) StaleGeneration(now uint64) *Refusal {
	return staleGeneration("SIGNOFF_STALE_GENERATION", "the sign-off", f.Issue, f.Generation, now, "Read the issue again before you sign it off. This sign-off changed nothing.")
}

func (f SignOff) ReadEntry() record.StepEntry { return f.Entry }

func (f SignOff) StaleEntry(now record.StepEntry) *Refusal {
	return staleEntry("SIGNOFF_STALE_ENTRY", "the sign-off", f.Issue, f.Entry, now, "Read the evidence of the run that stands before you sign it off. This sign-off changed nothing.")
}

// Request is the architect's move from accepting alone (Requester claim.RoleArchitect): a phase
// worker's move is judged by its role (workflow's backwardRefusal).
func (f BackwardMove) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerAbove, Operation: "request_backward_move"},
		f.Requester == claim.RoleArchitect
}

func (f BackwardMove) StaleGeneration(now uint64) *Refusal {
	return staleGeneration("BACKWARD_STALE_GENERATION", "the backward move", f.Issue, f.Generation, now, "Read the issue again before you move it back. This move changed nothing.")
}

func (f BackwardMove) ReadEntry() record.StepEntry { return f.Entry }

func (f BackwardMove) StaleEntry(now record.StepEntry) *Refusal {
	return staleEntry("BACKWARD_STALE_ENTRY", "the backward move", f.Issue, f.Entry, now, "Read the run that stands before you move it back. This move changed nothing.")
}

// Request is the architect's retry_or_escalate; the operator's retry carries no claim (By "").
func (f RetryOrEscalate) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerAbove, Operation: "retry_or_escalate"}, f.By != ""
}

func (f RetryOrEscalate) StaleGeneration(now uint64) *Refusal {
	return staleGeneration("RETRY_STALE_GENERATION", "the retry_or_escalate", f.Issue, f.Generation, now, "Read the issue again before you decide its hold. This decision changed nothing.")
}

// Request is the root architect's close_root (api's closeRoot), which only the root's own
// architect makes (record.ArchitectAbove); a fact that names no claim is none of an architect's
// request.
func (f CloseRoot) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerAbove, Operation: "close_root"}, f.By != ""
}

// Request is the root architect's register_gate (api's gateRegister), which only the root's own
// architect makes (record.ArchitectAbove); a registration the workflow makes itself names no claim
// and is no architect's request.
func (f GateRegistered) Request() (Request, bool) {
	return Request{Issue: f.Issue, By: f.By, Generation: f.Generation, Owners: record.OwnerAbove, Operation: "register_gate"}, f.By != ""
}

func (f CloseRoot) StaleGeneration(now uint64) *Refusal {
	return staleGeneration("CLOSE_STALE_GENERATION", "the close", f.Issue, f.Generation, now, "Read the root again before you close it. This close changed nothing.")
}

func (f GateRegistered) StaleGeneration(now uint64) *Refusal {
	return staleGeneration("GATE_STALE_GENERATION", "the registration", f.Issue, f.Generation, now, "Register the document again for the run that stands. This registration changed nothing.")
}

// CloseRoot is a tree root's architect ending its tree before the tree's first phase starts, with
// the reason it gives: a human decided no change at the design gate, or the issue is moot. By and
// Generation are the architect's claim and the root's generation its route read (api's
// closeRoot), which the workflow judges again under the fact lock (ArchitectRequest).
type CloseRoot struct {
	Issue      string
	Reason     string
	By         claim.Token
	Generation uint64
}

func (f CloseRoot) namedIssue() (string, bool) { return f.Issue, true }

// Message is what the close posts on the issue: that its architect closed it before its first
// phase, and the reason it gave.
func (f CloseRoot) Message() string {
	return "Closed by its architect before its first phase: " + f.Reason
}

// ClaimFailed is the supervision terminal failure observation. Reason is the persisted cause when
// the supervisor has one, so workflow notices can say what failed after a daemon restart. Death is
// why the claim's process was last found gone and StartFailure why its last start did not produce
// a running agent, each as the runtime said it and empty when the claim has none: the two answer
// different questions — a worker that kept dying and a worker that could never start — and the
// failure record a notice of this fact carries, where the fact names a Cause, holds both whole,
// since the architect reading it has no other way to learn either (dispatch://INFRA-714 R6;
// workflow's noticeFailure). A worker-died's reason names neither whole: it names the first line
// of Death only where its notice carries no failure record, Cause is supervise.CauseDied and no
// PodEnd was read, which is the tree architect's notice alone, and StartFailure nowhere
// (workflow's deathReason).
//
// PodEnd is the pod end the claim's process was last observed to have died of, as the runtime
// read it off the pod itself and the claim kept it (supervise.Claim.PodEnd,
// runtime.Observation.PodEnd): `Evicted: The node was low on resource: ephemeral-storage. ...`
// and nothing of the role's own log. It is carried beside Reason and never folded into it,
// because the two say different things — Reason is what the supervisor decided, PodEnd what the
// cluster did — and because it is persisted on the claim, so the boot's replay of a failure no
// daemon applied reports the same end (the daemon's replayTerminal).
type ClaimFailed struct {
	Issue string
	Role  claim.Role
	// Claim is the claim that failed, where it is not Role's own token (NamedClaim). Two claims of
	// one issue can hold one role (record.WorkerClaim), so the role does not name the claim: only the failure of the claim that
	// works the role's step holds the issue, and only the failure of a look's claim ends that look
	// (workflow's claimFailed). A fact that names none stands for Role's own token
	// (record.ClaimOrOwn), as a fact from a daemon before the claim was carried does.
	Claim        claim.Token
	Reason       string
	Death        string
	StartFailure string
	PodEnd       string
	// Cause is the one word for what failed the claim, chosen by the site that failed it and
	// carried beside Reason's sentence (supervise.FailureCause, Claim.FailureCause): one sentence
	// covers several events, and a notice that names the word says which of them this was. It is
	// "" for a claim whose failure the daemon recorded no cause for.
	Cause supervise.FailureCause
	// Budgets are the claim's retry counters as the failure left them, and Limits the
	// deployment's, where each of those counters runs out. Both travel on the fact because the
	// workflow engine holds neither the claim nor the configuration the limits are built from:
	// the daemon takes them from the supervisor it supervises under (workflowRuntime.attach) and
	// fills them in where the fact is built (applyTerminal).
	Budgets supervise.Budgets
	Limits  supervise.Limits
	// OpenedAt names a pending check look if there is one, otherwise the check the claim serves.
	// A fact with no opening keeps the release-before reading.
	OpenedAt time.Time `json:",omitzero"`
}

func (f ClaimFailed) namedIssue() (string, bool) { return f.Issue, true }

// ClaimFailedOf is the failure fact of c as the claim persists its end, with the deployment's
// limits beside its budgets: the sentence the supervisor wrote when it gave up (Claim.Failure),
// what the runtime last said of the death and of the start that never produced an agent
// (Claim.LastDeathCause, Claim.LastStartFailure), and the pod end its process was last observed
// to have died of (Claim.PodEnd), so a notice written after a daemon restart still names the cause
// the role never chose — an eviction above all. It is the one builder of the fact from a claim:
// the daemon's apply of a claim's failure and the boot's replay of it (the daemon's
// applyTerminal).
// A failure can prevent a pending look from starting its own turn. It counts against that
// check, even if ServingCheck still points to a look the claim served before.
func ClaimFailedOf(c supervise.Claim, limits supervise.Limits) ClaimFailed {
	var openedAt time.Time
	if pending := c.Pending; pending != nil && !pending.CheckLook.OpenedAt.IsZero() {
		openedAt = pending.CheckLook.OpenedAt
	} else {
		openedAt = c.ServingCheck().OpenedAt
	}
	return ClaimFailed{Issue: c.Issue, Role: c.Role, Claim: NamedClaim(c), Reason: c.Failure, PodEnd: c.PodEnd,
		Death: c.LastDeathCause, StartFailure: c.LastStartFailure,
		Cause: c.FailureCause, Budgets: c.Budgets, Limits: limits, OpenedAt: openedAt}
}

// NamedClaim is the claim a fact of c names beside its role (ClaimFailed.Claim, ClaimReady.Claim,
// RestartPhase.Claim, RetryOrEscalate.Claim, SessionLost.Claim): c's token where it is not its
// role's own token, and none where it is (record.SuperviseClaimNamed), so with no plan that names
// a key no fact names a claim. A claim whose key claim.IsIssueKey refuses names none, as every row
// of such an issue does; one whose project or role makes no token is named as it is.
func NamedClaim(c supervise.Claim) claim.Token {
	named, err := record.SuperviseClaimNamed(c.Project, c.Issue, c.Role, c.Token)
	if err != nil {
		return c.Token
	}
	return named
}

// SessionLost is a claim that forgot its recorded session: its worker now runs a fresh agent that
// has read none of its own earlier work (supervise's startFresh). Claim is that claim where it is
// not Role's own token (NamedClaim), and Role the role of the step it runs. Detail is why, as the
// supervisor said it. It is told on the issue and to its architect, because a worker that silently
// lost its memory looks like one that is merely slow; the controller gets no copy (#4065).
//
// Cause is why the claim forgot the session; empty reads as gone (supervise.SessionLossGone).
// Session is the session the claim forgot (supervise.AbandonedSession.Session), which the
// workflow names in the words of a cause whose message does not quote Detail.
type SessionLost struct {
	Issue   string
	Role    claim.Role
	Claim   claim.Token
	Detail  string
	Cause   supervise.SessionLoss
	Session string
}

func (f SessionLost) namedIssue() (string, bool) { return f.Issue, true }

// SessionStoreFault is a start that could not reach the session store at all, which is a
// deployment fault rather than the claim's: nothing of the claim is lost and nothing is charged,
// and the start is tried again every minute until the store answers (supervise's
// startWaitsForStore). It is told on the issue and to the controller at the first such start and
// hourly while it lasts, since no worker of the issue runs meanwhile.
type SessionStoreFault struct {
	Issue  string
	Role   claim.Role
	Detail string
}

func (f SessionStoreFault) namedIssue() (string, bool) { return f.Issue, true }

// ClaimWriteRefused is a claim write the store refused for good (supervise's refusedWrite and
// SortClaimWriteFailure): the store, the server or the driver judged the row the daemon's memory
// held, so the daemon put the claim back to the row the store holds and asks the agent for its
// state. It is told to the issue's architect and to the controller once for each claim, generation,
// SQLSTATE and constraint, which the event id names (the daemon's
// workflowRuntime.claimWriteRefused), so a second refusal with the same key tells nobody, also
// after a restart.
//
// Tree is the claim's tree, which says whether the claim is the tree root's own architect
// (claim.IsTreeArchitect). Store is the store call refused, Stored the state the claim's row last
// held, Refused the state memory held at the refusal, and Generation the refused claim's.
// SQLState is the server's code, and empty for a refusal the store made itself: one made in Go
// before it sent a statement, whose rule word (supervise.RowRefusedError.Rule) stands in
// Constraint where a server's refusal names its constraint, and a retirement it refused because
// the claim's row holds another delivery, whose rule word is supervise.RuleOtherDelivery.
type ClaimWriteRefused struct {
	Issue      string
	Role       claim.Role
	Tree       string
	Store      string
	Stored     supervise.ClaimState
	Refused    supervise.ClaimState
	Generation uint64
	SQLState   string
	Constraint string
}

func (f ClaimWriteRefused) namedIssue() (string, bool) { return f.Issue, true }

// MemoryGuardKill is one process an issue pod's memory guard ended with SIGKILL because the pod
// was near its memory limit, or, in a microVM pod, one that the pod's own kernel stopped because
// the pod ran out of memory (the report's Cause, shimwire.MemoryKillCauseKernel, or
// shimwire.MemoryKillCauseKernelProtected for a process that runs the role's session), as the pod's
// launcher reported it on the connection of the role whose process it was
// (shimwire.LauncherMemoryKill). It is never decoded from an event: the launcher's frame reaches
// the runtime, and the daemon's Kubernetes wiring applies one fact per report under the id
// `memory-guard-kill:<guard>:<sequence>`, which names the kill once, so a report the launcher sent
// twice is applied once (INFRA-3557). For the kernel's kill, <guard> is the id of the launcher's
// guest watch (memoryguard.Guest).
//
// Issue, Token and PodUID are the launcher session's own (the issue its pod is of, the claim of
// the role the connection authenticated for, and that pod), never anything the report says.
// The workflow tells that role, on its own role topic, which of its processes was ended and why,
// in the note the report's Cause chooses (workflow's memoryGuardKill).
type MemoryGuardKill struct {
	Issue  string
	Token  claim.Token
	PodUID string
	Report shimwire.LauncherMemoryKill
}

func (f MemoryGuardKill) namedIssue() (string, bool) { return f.Issue, true }

// ControllerMemoryGuardKill is one process the memory guard of a gVisor controller pod ended with
// SIGKILL because the pod was near its memory limit, or one that a microVM controller pod's own
// kernel stopped because the pod ran out of memory (the report's Cause,
// shimwire.MemoryKillCauseKernel, or shimwire.MemoryKillCauseKernelProtected for a process that
// runs the controller's session), as that pod's launcher reported it on the controller's
// connection (shimwire.LauncherMemoryKill). It is never decoded from an event: the launcher's
// frame reaches the runtime, and the daemon's Kubernetes wiring applies one fact per report under
// the id MemoryGuardKill's are applied under, `memory-guard-kill:<guard>:<sequence>`, which names
// the kill once, so a report the launcher sent twice is applied once. For the kernel's kill,
// <guard> is the id of the launcher's guest watch (memoryguard.Guest).
//
// Token and PodUID are the launcher session's own (the claim the connection authenticated for and
// its pod), never anything the report says. The controller's pod is of no issue, so the fact names
// none. The workflow tells the project's controller, in a controller notice of its own for each
// kill, which of its programs was ended and why, in the note the report's Cause chooses
// (workflow's controllerMemoryGuardKill).
type ControllerMemoryGuardKill struct {
	Token  claim.Token
	PodUID string
	Report shimwire.LauncherMemoryKill
}

func (ControllerMemoryGuardKill) namedIssue() (string, bool) { return "", false }

// VolumeNearFull is one sweep of an issue pod's volume as its launcher reported it: the cache
// trimmer in that pod's launcher process swept the cache roots and the volume was still above
// its low mark when it stopped, or the trimmer has switched itself off after three faults. It is
// never decoded from an event — the launcher's frame reaches the runtime, and the daemon's
// Kubernetes wiring applies one fact per report under an id of its own (INFRA-2009).
//
// Issue is the issue whose pod reported, PodUID the pod the launcher is authenticated for, and
// Report everything the sweep said, as the record keeps it. The workflow's handler decides from
// the daemon's bounds whether the issue's architect is told (workflow's volumeNearFull): two
// reports of one sweep are two facts, so the id the caller applies it under must be unique per
// report.
type VolumeNearFull struct {
	Issue  string
	PodUID string
	Report record.VolumeNearFull
}

func (f VolumeNearFull) namedIssue() (string, bool) { return f.Issue, true }

// ClaimReady is a claim ready to be prompted, from either of two sources: the supervision
// observation of a launch's ready, its agent having taken its Envoy role and said it can be
// prompted (workflowRuntime.applyTerminal), and a start the outbox runs that finds an architect
// already running, whose launch has no second ready (the outbox's start). Launch is the claim's
// launch generation the ready belongs to, the running one for the second source.
type ClaimReady struct {
	Issue string
	Role  claim.Role
	// Claim is the claim that became ready, where it is not Role's own token (NamedClaim), which
	// each source takes from the claim itself. Two claims of one issue can hold one role (record.WorkerClaim), so the
	// role does not name the claim: only the ready of the claim that works the role's step asks
	// that step's merge forward again, holds its worker and gives it its phase's task (workflow's
	// claimReady). A fact that names none stands for Role's own token (record.ClaimOrOwn).
	Claim  claim.Token
	Launch uint64
	// Paced is the second source alone saying that the catch-up this ready writes stands in place
	// of a launch, and so is a wake the daemon's pacing holds to its turn like the launch it
	// replaces (workflow.Config.HoldCatchUp). The launch's own ready sets none: that launch took
	// its turn at the machine's gate (supervise's reserveWake) and the catch-up it leads to is part
	// of the same wake. A fact applies once for the row that wrote it (ApplyFact's id), so the row
	// joins the pacing once per start row however often the row runs.
	Paced bool
	// Relaunch is the sentence that tells the claim's new process what the last let-go of its
	// process ended (supervise.RelaunchSentence), while the claim's record of it is untold
	// (supervise.EndedWork.Tells); "" otherwise. A record that still tells is one of the claim's
	// current session's processes, since abandoning a session ends the record of its process
	// (supervise's forgetStored). The first source alone sets it, from the claim its ready wrote
	// (the daemon's applyTerminal): an architect's catch-up opens with it (workflow's
	// QueueCatchUp), because the first turn of a relaunched architect can be that catch-up's
	// rather than its prompt's. The catch-up's copy tells nothing: the record is told by the
	// prompt the claim's machine sends, at that prompt's confirmation.
	Relaunch string
}

func (f ClaimReady) namedIssue() (string, bool) { return f.Issue, true }

// TaskConfirmed is a role's agent taking the work the daemon gave it: a turn of its pending
// delivery started (supervise's confirmCarrying). The workflow changes nothing on it; admission's
// pass rule (admit.Admission.Apply) runs the pass on it whatever it wrote, since it stands for the
// confirmation the supervisor wrote outside the fact, so a root whose wait was held because its
// architect had not yet taken its task is decided here rather than at the next tick (workflow's
// ReconcileAwaiting).
type TaskConfirmed struct {
	Issue      string
	Role       claim.Role
	Generation uint64
}

func (f TaskConfirmed) namedIssue() (string, bool) { return f.Issue, true }

// GateRequestFound is the boot catch-up's read of the approval request Dispatch shows open on a
// root's registered spec document (dispatch.Approval.AskID), for a gate whose document the asks'
// mirror holds no approval request of: a gate a daemon of an earlier release registered before the
// mirror existed, or one whose request the daemon never saw an event of. Since is the issue's
// Dispatch sequence read before the approval, and WaitsOnAgent says the request waited on the
// agent. The workflow writes the request's mirror row as the read found it, at Since, when it holds
// none; when the gate is closed and armed and the request waits on the person, that is the
// architect's hand-back of the spec, declared as a registration declares it.
type GateRequestFound struct {
	Issue        string
	Generation   uint64
	ArtifactID   string
	RequestAsk   string
	WaitsOnAgent bool
	Since        int64
}

func (f GateRequestFound) namedIssue() (string, bool) { return f.Issue, true }

// CatchUpApplied is the boot catch-up of a root finishing: every event of its Dispatch event log
// up to Through (0 when the catch-up applied nothing and moves no cursor) has been applied. The
// workflow raises the root's catch-up cursor to Through; admission, which held the root out of its
// decision while its window was applied, decides it at this fact, once.
type CatchUpApplied struct {
	Issue   string
	Through int64
}

func (f CatchUpApplied) namedIssue() (string, bool) { return f.Issue, true }

// LingerExpired records the generation whose post-close linger elapsed. RetrosEnded, set, is
// instead the hour after the last retro after a close of the tree ended (at RetrosEnded) having
// passed (record.LingerClose.RetrosEnded): while the linger runs, the stop of the root architect a
// retro's wake brought back, and past it, the close of what the linger's end left to those retros.
type LingerExpired struct {
	Issue       string
	Generation  uint64
	RetrosEnded *time.Time
}

func (f LingerExpired) namedIssue() (string, bool) { return f.Issue, true }

// DaemonBooted records a boot of the daemon: every stored claim has its machine again, and the
// boot replayed what its claims' terminal states owe the workflow. Boot is the boot's record id
// (daemon_boot), which makes each boot's fact its own.
type DaemonBooted struct {
	Boot int64
}

func (DaemonBooted) namedIssue() (string, bool) { return "", false }

// CutoverMergerRepair is the one-time boot repair of the mergers the `awaiting_merge` cutover
// left stopped (dispatch://INFRA-3274/spec R2): an earlier build's idle release stopped the
// merger's pod while its issue waited in `awaiting_merge`, which no role worked, so it armed no
// backstop, and the migration that moved the issue to `merging` gave the merger no task. It is
// never decoded from an event. The boot applies it once per Dispatch project, under a fixed
// event id (`cutover-merger-repair:<project>`), before the consumers start, so processed_events
// is its once-only record: a later boot's apply is a duplicate, and no handler runs.
type CutoverMergerRepair struct{}

func (CutoverMergerRepair) namedIssue() (string, bool) { return "", false }

// OwnersAcceptanceRepair is the repair, at each boot after its DaemonBooted, of the owners'
// acceptances that a release before this one left with no owner at work: an acceptance whose open
// run that release started under the architect above the issue, and an owner whose claim failed at
// its acceptance with no start of it queued, since that release told the architect above and
// started nothing (workflow's ownersAcceptanceRepair). It is never decoded from an event. The
// daemon applies it under an id of the boot (`owners-acceptance-repair:<project>:<boot>`) and
// retries it until it lands; a second apply finds nothing more to repair.
type OwnersAcceptanceRepair struct{}

func (OwnersAcceptanceRepair) namedIssue() (string, bool) { return "", false }

// CheckReport is the checking role's report on one look of its issue's production check:
// the `legion` tool's `handoff_complete` on an issue whose check is open (api/handoff.go),
// carrying no commit. Verdict is pass, pending or fail; Summary is what the agent saw. Look is
// the look the route read as the check's current one, so a report of a look its bound or a hold
// already ended is refused rather than recorded against the look after it. WakeAt is when the
// agent asks for its next look, which a pending on a look that is not the check's last carries
// and no other report does (the route holds it to that: CHECK_WAKE_REQUIRED,
// CHECK_WAKE_UNEXPECTED); the engine clamps it and writes the check's one wake row for it.
// OpenedAt names the check the route read, so a report cannot count against another merge's check.
// An older fact with no opening reads as the issue's newest check (workflow's checkNamedOrNewest),
// as a bound's and a claim failure's do.
type CheckReport struct {
	Issue    string
	Claim    claim.Token
	Look     int
	OpenedAt time.Time `json:",omitzero"`
	Verdict  string
	Summary  string
	WakeAt   *time.Time
}

func (f CheckReport) namedIssue() (string, bool) { return f.Issue, true }

// CheckWakeDue is the wake of issue Issue's production check coming due (the check_wake row at
// ProductionCheck.WakeAt): the next look starts, woken by Reason — what the checking agent named
// its own next look for on a pending report, or the retry of a look nobody reported. Look is the
// look the check stood at when the wake was named, so a row of a look the check has since left
// starts nothing. OpenedAt identifies the check the wake belongs to, since each check counts
// its looks from one. A zero opening can identify only the newest check at generation zero.
// WakeAt is the wake the row was queued for, so a row whose wake the
// check no longer records — a failure between looks named the next look later — starts nothing;
// a zero WakeAt, a row a release before the field queued, is not fenced.
type CheckWakeDue struct {
	Issue    string
	Look     int
	OpenedAt time.Time
	WakeAt   time.Time
	Reason   string
}

func (f CheckWakeDue) namedIssue() (string, bool) { return f.Issue, true }

// CheckWakeOf is the fact a check_wake row of issue applies when it comes due (the daemon's
// outbox), made here alone so that every field the row carries reaches the fact.
func CheckWakeOf(issue string, wake record.CheckWakeDue) CheckWakeDue {
	return CheckWakeDue{Issue: issue, Look: wake.Look, OpenedAt: wake.OpenedAt, WakeAt: wake.WakeAt, Reason: wake.Reason}
}

// CheckLookEnded is a look of issue Issue's production check ending with no report: Cause is
// `look bound` (the check_look row due at the look's bound), `operator hold` or `controller hold`
// (a check start the outbox met a suspension of the check's role on, which holds against every
// rule, named by whose it is) or `claim failed` (the implementer's claim
// failed in the look). Look names the look, so a row of a look already ended changes nothing,
// and OpenedAt names the check, since several checks can have the same look number.
// A zero opening can identify only the newest check at generation zero.
type CheckLookEnded struct {
	Issue    string
	Look     int
	Cause    string
	OpenedAt time.Time
}

func (f CheckLookEnded) namedIssue() (string, bool) { return f.Issue, true }

// CheckBound is the whole production check's bound of issue Issue coming due (the check_bound
// row at its bound_at): the check's last look starts, or the bound defers while a look is open.
type CheckBound struct {
	Issue string
	// OpenedAt identifies the check whose bound is due. An old fact with a zero opening
	// reads as the issue's newest check.
	OpenedAt time.Time `json:",omitzero"`
}

func (f CheckBound) namedIssue() (string, bool) { return f.Issue, true }

// RetroReport is the report of the retro Legion runs after issue Issue's close: the `legion`
// tool's `handoff_complete` on a `done` issue, from the claim that serves the retro, carrying a
// plan rating and its reason and no verdict and no commit (api/handoff.go). Generation is the
// run the route read the claim as serving, so a report of a retro that a later run replaced is
// refused rather than recorded against the newer one. The workflow ends the retro's row as passed
// and writes the rating onto the retro's step record, and writes no status (workflow's
// retroReported).
type RetroReport struct {
	Issue      string
	Claim      claim.Token
	Generation uint64
	PlanRating record.PlanRating
}

func (f RetroReport) namedIssue() (string, bool) { return f.Issue, true }

// RetroBoundEnded is the bound of issue Issue's retro after its close coming due (the retro_bound
// row at the run's bound_at): the retro of run Generation, if it is still open, ends as stopped
// with no rating. Generation names the run, so a row of an earlier run ends nothing.
type RetroBoundEnded struct {
	Issue      string
	Generation uint64
}

func (f RetroBoundEnded) namedIssue() (string, bool) { return f.Issue, true }

// ListenerWake is one report the Envoy listener publishes on notifications.legion.wake, the one
// subject whose consumer every daemon runs: the listener alone sees a message published to a
// role topic with no live holder, a message sent to the agent subject of a gone session, or a
// message published on a topic a gone session follows, and each must bring a released pod back.
// The listener does not know which daemon owns a session and must not learn: it reports the role
// token or the session id it saw, every daemon reads the report, and each acts only on a released
// claim of its own project.
//
// Kind is ListenerWakeRole, ListenerWakeAgent, ListenerWakeFollowed or ListenerWakeReady. Role
// is the claim token of the role topic a message was published to. Session is the session a
// message was sent to or the session that follows Topic, the subject the message was published
// on. At is the listener's own clock at the report, because the stream's store time is the NATS
// server's.
// A ListenerWakeReady report names neither a role nor a session: it is the positive liveness
// signal R7's gate reads, published at the listener's start and every five minutes after it.
type ListenerWake struct {
	Kind    string
	Role    string
	Session string
	Topic   string
	At      time.Time
	// Report is the listener's own id for this report, which makes a redelivered report the same
	// wake rather than a second one.
	Report string
}

func (ListenerWake) namedIssue() (string, bool) { return "", false }

// The kinds a ListenerWake report carries, as the listener writes them on the wire.
const (
	ListenerWakeRole     = "role_message"
	ListenerWakeAgent    = "agent_message"
	ListenerWakeFollowed = "followed_topic"
	ListenerWakeReady    = "listener_ready"
)

// PodBackstopDue is one armed backstop of a released pod coming due (the pod_wake_backstops row
// at its due_at): the phase worker it names is woken whatever else did or did not happen since
// the release. It is never decoded from an event — the daemon's own pass reads the due rows and
// applies one fact per row, under the row's id, so a backstop that came due while the daemon was
// down fires once after it starts.
type PodBackstopDue struct {
	ID    int64
	Issue string
	Role  claim.Role
}

func (f PodBackstopDue) namedIssue() (string, bool) { return f.Issue, true }

// WorkerSilent is one claim the daemon's minute sweep read as a silent phase worker: up and
// between turns, in no update round, its last step older than Bound (config.Config.WorkerSilence),
// and its session's report explaining none of that quiet. The sweep applies it from the live
// claims, never from an event, and its handler decides in the fact's own transaction
// (internal/daemon's tellSilentPhaseWorkers says why, workerSilentEventID what its id is). Claim
// is the claim the sweep read, its token whether or not it is Role's own: two claims of one issue
// can hold one role (record.WorkerClaim), and the handler judges only the one that works the role's step, so a fact of
// the other is passed over. The fact is no row, so the token rides it whole, and the role's own
// claim never reads as a fact that names none, which the handler takes as the step's worker's.
//
// Waiting marks the wait notice: a fact the sweep mints for a claim of an issue the daemon
// records as waiting on another issue (record.Issue.ReleasedForWaitAt) once its last step is
// older than workflow.WaitSilenceBound. Its handler writes the architect's one `worker-silent`
// notice of that silence and no start row, and it has an id of its own
// (internal/daemon's workerSilentWaitEventID). A fact without it is the repair, which writes the
// start row and the notice, and which its handler leaves unspent while that record stands.
type WorkerSilent struct {
	Issue      string
	Role       claim.Role
	Claim      claim.Token
	Generation uint64
	LastStep   time.Time
	Bound      time.Duration
	Waiting    bool
}

func (f WorkerSilent) namedIssue() (string, bool) { return f.Issue, true }

// WorkerBackgroundStalled is one claim the daemon's minute sweep read as a phase worker waiting
// on background work of its own (Kinds) whose session's report, at ReportedAt, is older than
// Bound (config.Config.WorkerBackground). The sweep applies it from the live claims, never from
// an event, and its handler tells the architect and sends nothing (internal/daemon's
// workerBackgroundEventID says what its id is). Claim is the claim the sweep read, as
// WorkerSilent's is.
type WorkerBackgroundStalled struct {
	Issue      string
	Role       claim.Role
	Claim      claim.Token
	Generation uint64
	ReportedAt time.Time
	Kinds      []string
	Bound      time.Duration
}

func (f WorkerBackgroundStalled) namedIssue() (string, bool) { return f.Issue, true }

// Handler changes the workflow record inside the caller-owned transaction.
type Handler interface {
	Apply(context.Context, pgx.Tx, Fact) (Result, error)
}

// Result carries a refusal that is durable: handlers finish and the transaction commits. Duplicate
// reports that the fact's id was already marked, so no handler ran and nothing changed but the
// fact's stream position; a PlanGiven is never one (factApplies). A give of the version that runs
// is answered by the workflow with no refusal, and its two writes, each where it has one, are a
// giver the version does not name yet (record.Store.AddPlanGiver) and the mark of an id never seen.
//
// Unspent is a handler leaving the event unmarked, so the same id applies again when it is next
// sent (ApplyFact), where this transaction marked it. A handler sets it for a refusal whose cause
// can clear while the fact's id stays the same, and for the entry fence's refusal of a completion
// under the fact's lock (workflow's handoff, EntryFence): the completion route refuses on the same
// rule before the fact and records nothing under the completion's key, so the workflow records
// nothing either, and a later call under that key is judged by the fence again. A handler writes
// nothing where it sets it. A PlanGiven applies whatever its mark (factApplies), so its Unspent
// changes only what a release before reads, which decides by the mark alone.
//
// Defect is what the workflow answers report_defect and withdraw_defect where it took the call,
// which the route writes as its answer (api's reportDefect, withdrawDefect), and nil for every
// other fact and for a refusal.
type Result struct {
	Refusal   *Refusal
	Duplicate bool
	Unspent   bool
	Defect    *DefectAnswer
}

// Refusal is a committed API response or JetStream log record, never a transaction failure.
// Reasons is set on a refused plan alone (PlanRefused): the reasons of its causes, each naming
// its task where it has one, which the route writes beside the code; every other refusal is its
// code and its sentence, and carries none.
type Refusal struct {
	Status  int
	Code    string
	Message string
	Reasons []plan.Refusal
}

// PlanRefused is the 409 PLAN_REFUSED refusal of a plan the owner gave, with its reasons:
// register_plan answers it for a plan that plan.FromBlocks cannot read, or that plan.Supported or
// plan.Validate refuses, each naming the first plan.MostReasons causes of each kind and counting
// the rest, and the workflow for a version that removes a running task or changes more of it than
// its text (plan.RunningChange), or one that moves the merge away from a running task
// (MergeMovedFromRunningTask). The message holds every reason given, in its order, so a reader of
// the sentence alone reads every reason the list holds.
func PlanRefused(reasons []plan.Refusal) *Refusal {
	texts := make([]string, len(reasons))
	for i, reason := range reasons {
		texts[i] = reason.Reason
	}
	return &Refusal{Status: 409, Code: "PLAN_REFUSED", Message: "Legion refused this plan and recorded nothing: " + strings.Join(texts, " "), Reasons: reasons}
}

// MergeMovedFromRunningTask is the reason a later version of the plan is refused when it moves the
// merge away from task, the task that merges (the one task no task needs), while task runs or is
// held: needers, in id order, are the tasks the version makes need it, so it would merge no more.
// It started as the task that merges, and its line ends at its retro and its merge; its owner stops
// it first, so it starts again on the plan that version gives.
func MergeMovedFromRunningTask(task string, needers []string) plan.Refusal {
	named := "task " + needers[0]
	if len(needers) > 1 {
		named = "tasks " + strings.Join(needers, ", ")
	}
	return plan.Refusal{Task: task, Reason: fmt.Sprintf("task %s is running and is the task that merges, and this version makes %s need it, "+
		"which moves the merge away from it. Stop it with stop_task before you give it a task that needs it.", task, named)}
}

// PlanVersionOld is the 409 PLAN_VERSION_OLD refusal of version given of issue's plan document,
// at or below held, the version in force: Legion takes only a later version.
func PlanVersionOld(issue string, held, given int) *Refusal {
	return &Refusal{Status: 409, Code: "PLAN_VERSION_OLD", Message: fmt.Sprintf(
		"the plan in force of %s is version %d, and Legion takes only a later version: version %d changed nothing.", issue, held, given)}
}

// PlanDocumentChanged is the 409 PLAN_DOCUMENT_CHANGED refusal of a version of another document
// than artifact, the document of issue's plan in force.
func PlanDocumentChanged(issue, artifact string) *Refusal {
	return &Refusal{Status: 409, Code: "PLAN_DOCUMENT_CHANGED", Message: fmt.Sprintf(
		"the plan in force of %s is document %s; give a later version of that document.", issue, artifact)}
}

// GroupClause is the one text of a group: the sentence that names the variant of the experiment
// issue was drawn into (group, the issue's row of the experiment that sets how it is done),
// whose issues run the project's default steps, the one group of this release that sets how an
// issue is done (workflow's takesNoPlan). The refusals of register_plan and stop_task
// (PlanNotTaken, TaskNotStopped) and the plan-not-taken notice of the issue's first step each
// call it, and no other text states a group.
func GroupClause(issue string, group record.Assignment) string {
	return fmt.Sprintf("%s is in the variant %s of the experiment %s, whose issues run the project's default steps.", issue, group.Variant, group.Experiment)
}

// PlanNotTaken is the 409 PLAN_NOT_TAKEN answer to a plan given for issue, whose group (its row
// of the experiment that sets how it is done) names the arm's `plan` `default`: the experiment
// decides how the issue is done, so Legion takes no plan from its owner, and a plan it stored and
// did not carry out would be dropped in silence. The one version it takes is one that changes
// nothing but the text of the issue's running task default (workflow's versionRefusal), which
// keeps the task on the default steps where it stands, and the sentence names it. It is no
// refusal of a plan's content, so it carries no reasons and its code is not PLAN_REFUSED. The same
// registration sent again gets this same answer: the workflow judges every PlanGiven whatever its
// id's mark (factApplies), and the group never changes. The refusal is left unspent
// (Result.Unspent), which only a release before reads.
func PlanNotTaken(issue string, group record.Assignment) *Refusal {
	return &Refusal{Status: 409, Code: "PLAN_NOT_TAKEN", Message: GroupClause(issue, group) +
		" Legion takes no plan from its owner for this issue, only a version that changes nothing but the text of its running task default." +
		" This plan changed nothing."}
}

// TaskNotStopped is the 409 PLAN_NOT_TAKEN refusal of stop_task for a task of issue, whose group
// names the arm's `plan` `default`: the experiment decides how the issue is done, so Legion takes
// no stop of one of its tasks from its owner, and the code is the one register_plan answers for
// the same issue.
func TaskNotStopped(issue string, group record.Assignment) *Refusal {
	return &Refusal{Status: 409, Code: "PLAN_NOT_TAKEN", Message: GroupClause(issue, group) +
		" Legion takes no stop of its tasks from its owner. This stop changed nothing."}
}

// StartedBeforePlans is the reason a plan is refused for issue, which the daemon recorded with no
// plan rows at its generation and whose work has started: it ran before Legion took plans, and it
// walks today's line to its end. It names no task, and it does not end with "This release
// of Legion does not carry it out yet.", since no later release gives such a run a plan.
func StartedBeforePlans(issue string) plan.Refusal {
	return plan.Refusal{Reason: fmt.Sprintf(
		"%s started its work before Legion took plans, so it runs the steps it started with to their end. This plan changed nothing.", issue)}
}

// PlanStaleGeneration is the 409 PLAN_STALE_GENERATION refusal of a plan given at generation given
// of issue, which is on generation now: the route read the issue before its generation moved, or
// read it unrecorded (given 0) before the daemon recorded it and its first step took a plan, so
// the plan was given for a run that is over or that started without it.
func PlanStaleGeneration(issue string, given, now uint64) *Refusal {
	return &Refusal{Status: 409, Code: "PLAN_STALE_GENERATION", Message: fmt.Sprintf(
		"the plan was given for generation %d of %s, and %s is on generation %d now. Give the plan again. This plan changed nothing.", given, issue, issue, now)}
}

// TaskStaleGeneration is the 409 TASK_STALE_GENERATION refusal of a stop of a task of issue asked
// at generation given, where issue is on generation now: the route read the issue before its
// generation moved, so the stop names a task of a run that is over, and a task of the new run has
// the same id where its plan gives it one.
func TaskStaleGeneration(issue string, given, now uint64) *Refusal {
	return staleGeneration("TASK_STALE_GENERATION", "the stop", issue, given, now, "Ask for the stop again if the task of this run must stop. This stop changed nothing.")
}

// staleGeneration is the 409 refusal code of request, an architect's request on issue that its
// route read at generation given, where issue is on generation now (ArchitectRequest's
// StaleGeneration), and then, what the architect does.
func staleGeneration(code, request, issue string, given, now uint64, then string) *Refusal {
	return &Refusal{Status: 409, Code: code, Message: fmt.Sprintf(
		"%s was asked for generation %d of %s, and %s is on generation %d now. %s", request, given, issue, issue, now, then)}
}

// staleEntry is the 409 refusal code of request, an architect's request on issue that its route
// read at the run given of the step the issue stood in, where the run now stands
// (EnteredRequest's StaleEntry), and then, what the architect does.
func staleEntry(code, request, issue string, given, now record.StepEntry, then string) *Refusal {
	return &Refusal{Status: 409, Code: code, Message: fmt.Sprintf(
		"%s was asked of %s of %s, and %s stands at %s now. %s", request, describeEntry(given), issue, issue, describeEntry(now), then)}
}

// describeEntry names a run of a step as a refusal does.
func describeEntry(entry record.StepEntry) string {
	if entry == (record.StepEntry{}) {
		return "no run of a step"
	}
	return fmt.Sprintf("run %d of the %s at place %d of task %s", entry.Starts, entry.Place.Kind, entry.Place.Place, entry.Place.Task)
}

// IssueOutsideTree is the 403 ISSUE_OUTSIDE_TREE refusal of operation, a request that architect
// made as an owner of issue, where architect is no architect of the issue's tree when the workflow
// applies it (record.ArchitectOfTree): an adoption moved the issue to another tree, or the member
// whose architect it is left the issue's tree, after the route judged the request. The code is the
// one the route answers for an issue outside the architect's tree.
func IssueOutsideTree(issue string, architect claim.Token, operation string) *Refusal {
	return &Refusal{Status: 403, Code: "ISSUE_OUTSIDE_TREE", Message: fmt.Sprintf(
		"%s is outside the architect tree now: %s is no architect of its tree, so %s changed nothing.", issue, architect, operation)}
}

// IssueNotOwned is the 403 ISSUE_NOT_OWNED refusal of operation, which only an issue's own
// architect or one above it in its tree makes (record.ArchitectAbove), where architect is neither
// when the workflow applies it: a person moved the issue under another issue of the tree after the
// route judged the request. The code is the one the route answers for that rule (api's
// architectOwns).
func IssueNotOwned(operation, issue string, architect claim.Token) *Refusal {
	return &Refusal{Status: 403, Code: "ISSUE_NOT_OWNED", Message: fmt.Sprintf(
		"%s of %s belongs to its own architect or one above it in the tree, and %s is neither now, so %s changed nothing.", operation, issue, architect, operation)}
}

// TaskNotFound is the 404 TASK_NOT_FOUND refusal of stop_task for task, which the plan Legion
// runs for issue does not hold; tasks are the ids that plan holds, none for an issue with no plan
// rows.
func TaskNotFound(issue, task string, tasks []string) *Refusal {
	message := fmt.Sprintf("%s has no plan of tasks in Legion's record, so it has no task %s. This stop changed nothing.", issue, task)
	if len(tasks) > 0 {
		message = fmt.Sprintf("the plan Legion runs for %s has no task %s; its tasks are %s. This stop changed nothing.", issue, task, strings.Join(tasks, ", "))
	}
	return &Refusal{Status: 404, Code: "TASK_NOT_FOUND", Message: message}
}

// TaskAct is what a call asks of a task, as its TASK_DONE refusal names it (FinishedTask).
type TaskAct int

const (
	// ChangeOfTask is a version of the plan that changes the task (register_plan).
	ChangeOfTask TaskAct = iota
	// StopOfTask is the owner's stop of the task (stop_task).
	StopOfTask
)

// words is what act does to a task, as the refusal says nothing of the task is left to do, and the
// call that changed nothing.
func (act TaskAct) words() (does, call string) {
	if act == StopOfTask {
		return "stop", "stop"
	}
	return "change", "plan"
}

// FinishedTask is the 409 TASK_DONE refusal of act on task of issue, whose state is done or left
// (record.TaskDone, record.TaskLeft), and nil for a task in any other state. A task that is done
// has nothing of it left, and one that left the workflow with its issue before it was done is
// never moved again, so each refuses every act with the one code, the code of a stop of a done
// task. Every refusal of a finished task is made here, so the workflow judges the state once for
// each act: a version of the plan (versionRefusal) and the owner's stop (taskStopped).
func FinishedTask(issue, task string, state record.TaskState, act TaskAct) *Refusal {
	var stands string
	switch state {
	case record.TaskDone:
		stands = "is done"
	case record.TaskLeft:
		stands = "left the workflow with its issue before it was done"
	default:
		return nil
	}
	does, call := act.words()
	return &Refusal{Status: 409, Code: "TASK_DONE", Message: fmt.Sprintf(
		"task %s of %s %s, so nothing of it is left to %s. This %s changed nothing.", task, issue, stands, does, call)}
}

// TaskAwaitsPerson is the 409 TASK_AWAITING_PERSON refusal of stop_task for task of issue, a root
// that waits on a person before its first step (phase.AwaitingPerson): the record holds no hold
// from that phase, so the task cannot stop there (workflow's stopRefusal). A task that has not
// started takes a later version of its plan, and the stop is taken once the person has answered.
func TaskAwaitsPerson(issue, task string) *Refusal {
	return &Refusal{Status: 409, Code: "TASK_AWAITING_PERSON", Message: fmt.Sprintf(
		"%s waits on a person before its first step, and Legion cannot stop task %s there. To change the task, give a later version of the plan with register_plan; to stop it, call stop_task again once the person has answered. This stop changed nothing.", issue, task)}
}

// TaskRequired is the 409 TASK_REQUIRED refusal of an owner's call on issue that names no task
// where tasks, two or more tasks of its plan in id order, each stand at at, the act the call
// answers: the call does not say which of them it is of, so it changed nothing.
func TaskRequired(issue string, tasks []string, at phase.Phase) *Refusal {
	return &Refusal{Status: 409, Code: "TASK_REQUIRED", Message: fmt.Sprintf(
		"tasks %s of %s each stand at %s: name the task with task.", strings.Join(tasks, ", "), issue, at)}
}

// TaskNotAtPhase is the 409 TASK_NOT_AT_PHASE refusal of an owner's call on issue that names task,
// which stands at stands, the phase its own place derives, and not at at, the act the call
// answers; stands is "" for a task the issue's plan does not hold. It changed nothing.
func TaskNotAtPhase(issue, task string, stands, at phase.Phase) *Refusal {
	if stands == "" {
		return &Refusal{Status: 409, Code: "TASK_NOT_AT_PHASE", Message: fmt.Sprintf(
			"the plan of %s holds no task %s, so it stands at no %s.", issue, task, at)}
	}
	return &Refusal{Status: 409, Code: "TASK_NOT_AT_PHASE", Message: fmt.Sprintf(
		"task %s of %s stands at %s, not at %s.", task, issue, stands, at)}
}

// TaskOfNoPlan is the 409 TASK_NOT_AT_PHASE refusal of a call on issue that names task where the
// issue's run has no plan rows: such a run is the issue itself, which holds no task, so the task
// stands at no act (workflow's actScope, backwardScope and heldScope, and api's phase worker move
// back). A call that names no task acts on the issue. It changed nothing.
func TaskOfNoPlan(issue, task string) *Refusal {
	return &Refusal{Status: 409, Code: "TASK_NOT_AT_PHASE", Message: fmt.Sprintf(
		"%s has no plan of tasks in Legion's record, so it has no task %s; a call that names no task acts on %s itself. This call changed nothing.", issue, task, issue)}
}

// RetryOfStoppedTask is the 409 TASK_STOPPED refusal of a release of issue's hold — the
// architect's retry or escalation, the operator's restart — where the issue is held because task
// was stopped for reason, the stop reason the task stores (record.PlanTask.StoppedReason): by its
// owner, or by a failed step with no step before it to take the work back (record.HoldTaskStopped).
// Its first sentence is that reason (stoppedSentence). A later version of the plan starts the task
// again, and so does a person's todo on a root (workflow's releaseHeldRoot), but no retry of the
// hold does.
func RetryOfStoppedTask(issue, task, reason string) *Refusal {
	return &Refusal{Status: 409, Code: "TASK_STOPPED", Message: fmt.Sprintf(
		"%s; a later version of the plan that changes the task starts it again at its first step (register_plan), and a task that never started waits for its gate and its line first. This retry changed nothing.", stoppedSentence(issue, task, reason))}
}

// stoppedSentence is the sentence that says why task of issue was stopped, from reason, the stop
// reason the task stores: the reason itself where it names the task already, as an owner's stop
// does, and otherwise that the task was stopped for it, as a failed step's stop does.
func stoppedSentence(issue, task, reason string) string {
	if strings.HasPrefix(reason, fmt.Sprintf("task %s of %s ", task, issue)) {
		return reason
	}
	return fmt.Sprintf("task %s of %s was stopped: %s", task, issue, reason)
}

// RetryOfHeldParent is the 409 HELD_FOR_CHILDREN refusal of a release of issue's hold where issue,
// a parent whose last step is not the owner's acceptance, waits before its retro, or its merge and
// its retro where from, the phase the hold is from, is merging, while holding, the first of the
// holds on its acceptance that holds it, still holds it (record.HoldForChildren,
// HeldParentWaitsForChildren).
func RetryOfHeldParent(issue string, from phase.Phase, holding string) *Refusal {
	return &Refusal{Status: 409, Code: "HELD_FOR_CHILDREN", Message: HeldParentWaitsForChildren(issue, from, holding) + " This retry changed nothing."}
}

// HeldParentWaitsForChildren says why issue, a parent held before its retro (record.HoldForChildren)
// from the phase from, still waits: what it waits before (HeldParentWaitsBefore), and holding, the
// first of the three holds on its acceptance that holds it, which names each issue of that hold in
// the words of the sign-off's refusal of it — the issues beneath it still in the workflow, the
// roots that rest on its approval still in the workflow, or its open Dispatch children
// (workflow's acceptanceHold.holding) — and then what starts the retro (HeldParentRetroStarts). It
// says what is true of the issue for whoever reads it, a person beside a set-back todo included,
// and carries none of the architect's rules for ending a child, which the architect's own
// retro-held notice gives.
func HeldParentWaitsForChildren(issue string, from phase.Phase, holding string) string {
	return fmt.Sprintf("%s waits before %s while %s. %s", issue, HeldParentWaitsBefore(from), holding, HeldParentRetroStarts)
}

// HeldParentWaitsBefore is what a parent held for its children (record.HoldForChildren) waits
// before, by from, the phase its hold is from (record.Hold.From): its merge and its retro, which
// start together, where that is merging, on the line of the retro beside the merge, and its retro
// otherwise. The refusal of a release of the hold, the reason beside a held root's set-back todo
// (HeldParentWaitsForChildren) and the architect's retro-held notice name it in these words.
func HeldParentWaitsBefore(from phase.Phase) string {
	if from == phase.Merging {
		return "its merge and its retro"
	}
	return "its retro"
}

// HeldParentRetroStarts is what starts the merge and the retro of a parent held before them
// (record.HoldForChildren), or its retro alone on a run whose row of run_retros holds
// retro_beside_merge false (record.RunRetro.RetroBesideMerge), which keeps the retro before the
// merge: none of the three holds on its acceptance holding it any longer, which Legion reads again
// at the settle of each fact and at each admission pass, with nobody acting (workflow's
// StartHeldRetro). The reason beside a held root's set-back todo, the refusal of a release of the
// hold (HeldParentWaitsForChildren) and the architect's retro-held notice say it in these words.
const HeldParentRetroStarts = "Legion starts its merger and its retro together, or its retro alone on a run that started before this release, " +
	"by itself once nothing holds it any longer: no issue beneath it is still in the workflow and not in verifying, " +
	"no root that rests on its approval is still in the workflow, and no Dispatch child of it is open."

// RetryOfHeldParentUntilTreeRuns is the 409 HELD_FOR_CHILDREN refusal of a release of issue's hold
// where issue, a parent held before its retro (record.HoldForChildren), has no issue holding it any
// longer, so its retro waits only for its tree to run (HeldParentWaitsForTree).
func RetryOfHeldParentUntilTreeRuns(issue string, from phase.Phase, tree string, lingers bool) *Refusal {
	return &Refusal{Status: 409, Code: "HELD_FOR_CHILDREN", Message: HeldParentWaitsForTree(issue, from, tree, lingers) + " This retry changed nothing."}
}

// HeldParentWaitsForTree says why issue, a parent held before its retro that no issue holds any
// longer, still waits: what it waits before (HeldParentWaitsBefore, by from, the phase its hold is
// from) waits only for its tree, tree, to run. The tree lingers after its root left the workflow,
// where lingers says so, and otherwise its root waits in the line for the tree to be opened. The
// reopen or the promotion that runs the tree starts what the hold holds.
func HeldParentWaitsForTree(issue string, from phase.Phase, tree string, lingers bool) string {
	before := HeldParentWaitsBefore(from)
	waits := fmt.Sprintf("its tree %s waits in the line to be opened, and Legion starts %s once the tree runs", tree, before)
	if lingers {
		waits = fmt.Sprintf("its tree %s lingers after its root left the workflow, and Legion starts %s once the tree runs again", tree, before)
	}
	return fmt.Sprintf("%s waits before %s, and no issue holds it any longer: %s.", issue, before, waits)
}

// ChildInOtherTree is the 409 CHILD_IN_OTHER_TREE refusal of key, a child recorded in the tree of
// tree, when it is asked to join want: it is that tree's, not want's. A release of children and
// the workflow's adoption both answer it.
func ChildInOtherTree(key, tree, want string) *Refusal {
	return &Refusal{Status: 409, Code: "CHILD_IN_OTHER_TREE", Message: fmt.Sprintf("%s runs in the tree of %s, not %s", key, tree, want)}
}

// ChildNotAdoptable is the 409 CHILD_NOT_ADOPTABLE refusal of key, a recorded root, when it is
// asked to join the tree of tree and cannot, for reason. The workflow's adoption and a release of
// children both answer it.
func ChildNotAdoptable(key, tree, reason string) *Refusal {
	return &Refusal{Status: 409, Code: "CHILD_NOT_ADOPTABLE", Message: fmt.Sprintf("%s cannot join the tree of %s: %s", key, tree, reason)}
}

// NotCurrentPhase is the 409 HANDOFF_NOT_CURRENT_PHASE refusal of a completion from role, which
// does not work p, the phase issue stands in: the code every phase worker's prompt names for a
// completion of a phase it no longer works (prompts/go/worker-common.md). The workflow's handoff
// answers it for such a completion it does not record (its leftItsPhase), and the entry fence
// (EntryFence) for one whose entry differs from the role's phases row, which the completion route
// judges before the fact (api's answerCompletion) and the workflow's handoff again under the
// fact's lock, so a worker reads the same words from either.
func NotCurrentPhase(role claim.Role, p phase.Phase, issue string) *Refusal {
	return &Refusal{Status: 409, Code: "HANDOFF_NOT_CURRENT_PHASE", Message: fmt.Sprintf("the %s does not run phase %s of %s; this completion changed nothing", role, p, issue)}
}

// StepWorkerFence is the 409 HANDOFF_NOT_THE_STEPS_WORKER refusal of a completion from token, a
// claim of role on issue, whose step another claim, worker, works (record.StepWorkerAt; "" where
// the role runs no step), and nil when the completion goes on. Two judges ask it, as they ask
// EntryFence: the completion route, before it records the pull request GitHub shows (api's
// answerCompletion), whose refusal wrote nothing, and the workflow's handoff in the fact's
// transaction, for a step that moved since. A refusal there leaves that pull request recorded,
// which is GitHub's state and nothing of the completion's.
func StepWorkerFence(issue string, role claim.Role, token, worker claim.Token) *Refusal {
	if worker == "" || token == "" || token == worker {
		return nil
	}
	return &Refusal{Status: 409, Code: "HANDOFF_NOT_THE_STEPS_WORKER", Message: fmt.Sprintf(
		"%s is a claim of the %s of %s, and %s works its step: only that claim's completion reports the step; this completion changed nothing",
		token, role, issue, worker)}
}

// NoStepOfPlan is the 409 HANDOFF_NOT_CURRENT_PHASE refusal of a completion from role on issue,
// whose plan holds no task the completion is of: role's agent runs no step of any task of it, and
// neither a phases row naming the claim nor the task that merges gives it one. Two judges answer
// it: the completion route before the fact (api's completingTask), and the workflow's handoff on
// its own read (workflow's completionScope). The completion completes no phase, whatever phase
// issue stands in, so the words say that rather than NotCurrentPhase's, which would name a phase
// the role may well work.
func NoStepOfPlan(role claim.Role, issue string) *Refusal {
	return &Refusal{Status: 409, Code: "HANDOFF_NOT_CURRENT_PHASE", Message: fmt.Sprintf(
		"the %s's agent runs no step of any task of the plan of %s, so the completion completes no phase; this completion changed nothing", role, issue)}
}

// EntryFence is the one rule a phase completion's entry is held to, and the refusal it answers,
// nil when the completion goes on. Two judges ask it, each on its own read of the role's phases
// row: the completion route on its read, before the fact (api's answerCompletion), which is the
// early refusal, and the workflow's handoff on the row the fact's own transaction reads (workflow's
// Engine.handoff), which refuses a completion of an entry raised between the two reads. entry is
// the entry the claim's worker is on (HandoffComplete.Entry), current the entry the role's phases
// row names (record.PhaseRow.Entry), and movedBack whether the move that raised it was a move back
// (record.PhaseRow.EntryMovedBack); issue is the record as the same read holds it, pr the pull
// request it holds, and pending the claim's queued task, which only the route reads.
//
// Like a completion of a run that is over (HANDOFF_STALE_GENERATION), a completion of a phase
// entry the issue's phase has moved past is refused, and for the reason the run alone cannot
// carry: every phase entry of one run carries that run, so a turn that outlived its phase — the
// daemon ends no turn when a phase ends — would otherwise complete the next entry of the same
// phase with the work of the entry before. The two numbers differ exactly while the worker is
// still on the earlier entry, because a second delivery is refused while one is pending, so the
// claim serves the first entry while the row already names the second. Every refusal is written
// before anything is recorded under the completion's key.
//
// Either number zero is nothing to compare, as an empty assignment was before the entry replaced
// it: a daemon upgraded in place has roles no start has stamped, whose row answers 0, and workers
// that confirmed no task carrying an entry, whose claim answers 0 (supervise.Claim.ServingEntry).
// A completion level with its row's entry is not this rule's: the workflow decides it, and records
// one that arrives after the daemon moved the issue on by an event (workflow's leftItsPhase), or,
// for a task its owner or a failed step stopped, refuses it as the report of the step the stop
// ended (workflow's lateReport).
//
// Where the two differ, the rule first asks whether the role works the phase the issue stands in,
// a running step of the role standing there (record.Issue.RunsAt), because the entry it
// compares is the role's own row's, which stays where the role's last phase
// left it. A claim can still serve an earlier entry after the issue has left the role's phase: a
// taken completion always moves the phase on, so a behind completion taken here leaves its claim
// serving the entry it was behind on, and an issue can leave the phase again before a turn that
// outlived an earlier entry reports. A completion from such a claim — the taken one sent again
// after a dropped connection, as pi-shared's retryWhileDaemonRestarts sends it, one naming a newer
// record, or one of an entry before the one the role was handed and left unreported — meets this
// rule in another role's phase, where StaleEntry's words would tell the worker that the task of
// the entry the phase is on is owed to it and comes by itself. That task is queued for the phase
// the issue has left, and is dropped rather than sent (supervise's phaseHolds), so a worker that
// obeyed would wait for a task nobody sends. Such a completion is answered
// HANDOFF_NOT_CURRENT_PHASE instead (NotCurrentPhase), the code every worker's prompt names for a
// completion of a phase it no longer works, and is recorded nowhere: the row keeps the run it
// stands on.
//
// A completion at admitted is answered so too, whichever role sends it: no step runs there
// (record.RunningOf), so no role works it, the architect, whose own phase it is, among them.
//
// An entry above the row's is refused with the entry below it (unraisedEntry), though the record
// should never produce it: the transition raises the row's entry in the transaction that composes
// that entry's task, so no delivery can carry an entry the row does not already name, and a row's
// entry only rises. An entry behind the row's is refused (StaleEntry) unless BehindEntryClause
// takes it.
func EntryFence(issue record.Issue, role claim.Role, entry, current int64, movedBack bool, commit string, pr *record.PullRequest, pending *supervise.Delivery) *Refusal {
	if !record.EntriesDiffer(entry, current) {
		return nil
	}
	p := issue.Phase
	if !issue.RunsAt(p, role) {
		return NotCurrentPhase(role, p, issue.Key)
	}
	if entry > current {
		return &Refusal{Status: 409, Code: StaleEntryCode, Message: unraisedEntry(issue.Key, role, p, current, entry)}
	}
	// The role works p, so the record p ends with, if any, is this role's (phase.Handoff).
	_, _, recordBacked := phase.Handoff(p)
	if clause := BehindEntryClause(recordBacked, commit, pr, movedBack); clause != "" {
		return StaleEntry(issue.Key, role, p, current, entry, pending, clause)
	}
	return nil
}

// unraisedEntry is the refusal of a completion of a phase entry above the one the role's phases
// row names, the other side of StaleEntry: the record should never produce it, since the
// transition raises the row's entry in the transaction that composes that entry's task, so no
// task the daemon hands out carries an entry the row does not already name. It is said rather
// than taken, because a daemon that recorded it would be recording a completion of work no
// transition ever wrote. It names neither a queued task nor an owed one, as StaleEntry does:
// there is no later entry for the worker to wait for, and what the worker does is tell the
// architect.
func unraisedEntry(issue string, role claim.Role, p phase.Phase, current, serving int64) string {
	return fmt.Sprintf("this completion is of entry %d of phase %s of %s, and the %s's phases row is on entry %d: the daemon raises that entry in the transaction that composes the entry's task, so no task it hands out carries an entry above it. Nothing was recorded; end this turn without completing and tell the architect",
		serving, p, issue, role, current)
}

// StaleEntryCode is the code of a completion refused for its phase entry: one of an entry behind
// the one the role's phases row names (StaleEntry), and one of an entry above it (unraisedEntry).
const StaleEntryCode = "HANDOFF_STALE_ENTRY"

// StaleEntryInstruction is what StaleEntry tells the worker to do, after the clause that names the
// entries. It is one text with the sentence the `legion` tool's description gives for
// StaleEntryCode (STALE_ENTRY_INSTRUCTION in `packages/pi-shared/src/legion-phase-ops.ts`), so a
// worker reads the same words in the refusal and in its tool: api's TestStaleEntryInstructionGolden
// writes both values to `packages/contracts/fixtures/daemon-api/stale-entry.json`, and
// pi-shared's own test holds the description to that file.
const StaleEntryInstruction = "End this turn without completing. The task of the entry the phase is on is owed to this claim, and the daemon sends it by itself. That task is work of its own: do what it asks at the head it names and complete it with a handoff of its own, never this completion's record, commit or verdict"

// BehindEntryClause decides a completion of a phase entry the issue has moved past, one found
// behind the role's phases row (EntryFence), and says what decided it: it answers "" where the
// completion is taken, and otherwise the clause StaleEntry carries of what decided the refusal,
// the one place that wording lives.
//
// recordBacked says the phase ends with a Dispatch handoff record this role writes
// (phase.Handoff), which is what makes the completion readable as this phase's own answer: the
// record names the phase it is of, and the refusals below the fence hold the completion to it —
// the record is this issue's, of the phase's word, at the version reported (api's handoffRecord,
// HANDOFF_RECORD_MISMATCH), and is not the one the role named for its previous phase (the
// workflow's HANDOFF_NOT_NEW). Retro and merging end with no record at all, so a completion of
// theirs carries nothing that says which entry's work it is, whatever its commit reads, and it is
// refused. Its clause says that and names no head, because no head such a completion reported
// on could have taken it — a clause naming the two heads would answer a worker refused at the very
// head the record holds with the one reading under which a completion is taken. The move that
// raised the entry is left unsaid there too: the missing record refuses that completion whatever
// the move was.
//
// pr is the pull request the daemon's record holds for the issue, nil when it holds none; its
// head is the record's own and never GitHub's: the rule answers from what the daemon holds, so a
// GitHub that is slow, rate-limited or unreachable decides no completion.
//
// The completion is taken when the commit it names is that head, a verdict on the head the record
// holds. What a worker reports is a fact about a head, not about an entry: when the phase was
// entered again at that same head, the work the current entry's task asks for is the work this
// completion did, and refusing it would have the worker do the same work again at the same head
// for the same answer. A completion naming no commit says nothing about a head, and one at any
// other commit is a verdict on a head the record has left — the head the entry before this one was
// for among them.
//
// Unless the move that entered the phase again moved it back (movedBack). The architect's move
// back and the reviewer's request for changes send the work back at the head that is already
// there, so the two heads read alike and the heads alone would take this completion — over an
// entry that exists to have the work done again, which the verdict of the entry before it is
// exactly what must not stand in for. The record says which it was, written onto the entry by the
// transition that raised it, so the rule reads the move rather than guessing at it from the heads
// (record.PhaseRow.EntryMovedBack, which says why no count can tell it either).
//
// Otherwise the clause is the commit the completion gave, or that it gave none, against the head
// the record holds for the issue, or that it holds no pull request at all; and, where movedBack,
// that the entry the phase stands on was raised by a move back, which is what refuses this
// completion whatever those two heads read.
func BehindEntryClause(recordBacked bool, commit string, pr *record.PullRequest, movedBack bool) string {
	if !recordBacked {
		return "this phase ends with no handoff record this role writes, so nothing this completion names says which entry's work it is"
	}
	head := ""
	if pr != nil {
		head = pr.HeadSHA
	}
	if !movedBack && commit != "" && commit == head {
		return ""
	}
	gave := "this completion names no commit"
	if commit != "" {
		gave = "this completion is at commit " + commit
	}
	holds := "the record holds no pull request for the issue"
	if head != "" {
		holds = "the pull request the record holds is at head " + head
	}
	clause := gave + " while " + holds
	if movedBack {
		clause += ", and the move that handed the phase out again moved the issue back, which asks for this phase's work to be done again, so no verdict on either head answers for it"
	}
	return clause
}

// StaleEntry is the 409 HANDOFF_STALE_ENTRY refusal of a completion of a phase entry the issue's
// phase has moved past: the role was given this phase's work again — the issue left the phase and
// came back, or the phase ended under the worker and another role's round sent it here — and the
// turn reporting this completion is on the earlier entry, current - serving entries behind. It
// names the queued task of the entry the phase hands the role now when the claim already holds it
// (pending, which only the completion route reads; the workflow passes nil), as api's
// staleCompletion does for a run. Either way that entry's task is owed to this claim and comes by
// itself: the claim is behind the entry its phases row names, which is what the admission pass
// sends the row's own work for (record.PhaseRow.EntryTask, workflow's SendOwedEntry), so the
// worker waits for that task rather than asking anyone for it. Both judges write it only for a
// role that works the phase the issue stands in, so a worker reads the same words from either.
//
// Where staleCompletion sends the same completion again — a run's completion is the right work,
// arrived early — this one does not, and that is the whole difference between the two: an entry
// is new only because the phase was entered again, so the task it hands the role is work of its
// own. A move back raises a new entry of the step it returns to, whose work is done again, so a
// verdict reported for the earlier entry would stand as the new entry's. The worker does the new
// task's work and writes a handoff of its own for it, which StaleEntryInstruction says.
//
// clause says what refused this completion (BehindEntryClause).
func StaleEntry(issue string, role claim.Role, p phase.Phase, current, serving int64, pending *supervise.Delivery, clause string) *Refusal {
	stale := fmt.Sprintf("%s handed the %s phase %s again: this completion is of entry %d, which is %d behind the entry %d the phase is on, and %s; nothing was recorded",
		issue, role, p, serving, current-serving, current, clause)
	if pending != nil && pending.Entry == current {
		stale = fmt.Sprintf("%s, and your turn began before the daemon's task for entry %d (%s) reached this session", stale, current, pending.ID)
	}
	return &Refusal{Status: 409, Code: StaleEntryCode, Message: stale + ". " + StaleEntryInstruction}
}

// LateReportOfStoppedTask is the 409 TASK_STOPPED refusal of a report of step, run by role, of task
// of issue, which was stopped at that step for reason, the stop reason the task stores
// (record.PlanTask.StoppedReason): the stop ended the step's run, and the report moves nothing
// (workflow's lateReport). Its first sentence is the stored reason (stoppedSentence). The task's row
// holds no stop time, so the text names none, and it names no result, because the daemon holds no
// record of how that run ended: the step record in Dispatch does (dispatch steps). Where the report
// names a handoff record (named), the workflow keeps it as the role's last one, so the step's next
// run is refused that record (HANDOFF_NOT_NEW), and the text says so.
func LateReportOfStoppedTask(issue, task, reason string, step int, role string, named bool) *Refusal {
	why := stoppedSentence(issue, task, reason)
	end := fmt.Sprintf("This report moved nothing. dispatch steps --issue %s shows how that run ended.", issue)
	if named {
		end += " Its handoff record counts as used, so the next run of this step writes a handoff of its own."
	}
	return &Refusal{Status: 409, Code: "TASK_STOPPED", Message: fmt.Sprintf("%s. Step %d (%s) has ended. %s", why, step, role, end)}
}

// PlanRatingRequired is the 400 PLAN_RATING_REQUIRED refusal of what, the completion that ends the
// retro, which carries no rating of the plan though its caller must rate (HandoffComplete.MustRate).
// The workflow answers it where it ends the retro (its planRatingRefusal), and records nothing.
func PlanRatingRequired(what string) *Refusal {
	return &Refusal{Status: 400, Code: "PLAN_RATING_REQUIRED", Message: fmt.Sprintf(
		"%s carries no rating of the plan, and the completion that ends the retro rates it: rate the plan the issue ran from %d (the plan cost the work) to %d (the plan fit the work) in planRating, say why in planReason, and send it again; nothing was recorded", what, steprecord.RatingLeast, steprecord.RatingMost)}
}

// PlanRatingUnexpected is the 400 PLAN_RATING_UNEXPECTED refusal of what, a completion or a report
// that names planRating or planReason and does not end the retro, which alone rates the plan.
// Dropping them unread would let an agent believe it had rated the plan. The workflow answers it
// for a completion that does not end the retro on the issue it reads (its planRatingRefusal), and
// the completion route for a report on a look of a production check, which ends no phase (api's
// checkReport), so an agent reads the same words from either. Neither records anything.
func PlanRatingUnexpected(what string) *Refusal {
	return &Refusal{Status: 400, Code: "PLAN_RATING_UNEXPECTED", Message: fmt.Sprintf(
		"%s names planRating or planReason, and only the completion that ends the retro rates the plan; send it again without both, and nothing was recorded", what)}
}

// LookIDRule is the rule each refusal of a report's look names: the look id, as the check's opening
// time, comes from the task of the look the report is of, the one text that gives it (workflow's
// checkTask). The completion route's refusals give it (api's checkReport and answerCompletion),
// and so do the engine's refusals of a report whose check closed or whose look a new look overtook
// (workflow's checkReported), so an agent reads the same words from either.
const LookIDRule = "A report gives check_opened_at and look_id from the task of its look."

// AnotherCheckOpen is the sentence a refusal of a report that finds no open check at the opening
// it names (CHECK_NOT_OPEN) adds where another check of the issue is open: that check's current
// look, and the rule its report follows (LookIDRule). The route's refusal (api's checkReport) and
// the engine's (workflow's checkReported) build it here, so an agent reads the same words from
// either.
func AnotherCheckOpen(look int) string {
	return fmt.Sprintf("Another production check is open at look %d. %s", look, LookIDRule)
}

// LookIDLineOpen and LookIDLineClose are the text of a look-id line (LookIDLine) right before and
// right after the look's id. The operator claim view finds each such line by them and withholds
// the id between them (api's withheldTask), whatever look id the task's delivery holds.
const (
	LookIDLineOpen  = "This look has the look id `"
	LookIDLineClose = "`"
)

// LookIDLine is the line of a look's task that gives the look's id, id, and says that the report
// gives check_opened_at and look_id from the task: LookIDLineOpen, the id, LookIDLineClose and
// that sentence. It is the one form of that line, which workflow's checkTask writes on a line of
// its own.
func LookIDLine(id string) string {
	return LookIDLineOpen + id + LookIDLineClose + ". Your report gives check_opened_at and look_id from this task."
}

// ApplyFact is the only transaction path for facts, whether they arrived through JetStream, the
// API, or supervision. It records the event before running handlers, skips duplicates before any
// handler runs, remembers the first refusal while completing every handler, and rolls all writes
// back when any handler returns an error. An Observed issue fact is settled first, under the lock
// (settleObserved): the handlers see its view only while the workflow records no such issue. A
// fact a durable consumer delivered (withStreamPosition) records that consumer's stream position
// in the same transaction (recordStreamPosition), so a consumer found missing is created at the
// last message it applied (openConsumer). A fact a replay applies (withReplayClose) closes the
// give-up it was stored in, in the same transaction too, as applied or, for a duplicate, as
// already applied (closeReplayed). The fact commits through store.Transact, so a fact whose
// commit's reply is lost is reported by what the store says of it.
//
// Facts apply one at a time. Handlers read and rewrite whole records, and admission's slots span
// every tree, so two facts in flight together would each act on what the other is about to change;
// the transaction-scoped advisory lock makes the second wait for the first to commit.
//
// The lock is deliberately one lock for every fact, not one per tree. A per-tree lock does not
// hold: admission's promotion writes the issue record, admission slot and outbox rows of a tree
// other than the fact's — the candidate it promotes off the waiting line — so it would mutate a
// tree whose lock nobody holds, racing that tree's own handler on the same read-modify-write.
// Making per-tree locking correct means promotion taking the candidate tree's lock as well, which
// is cross-tree lock ordering, which is a deadlock a daemon supervising long-lived agents would
// hold until a human noticed. Serial facts are a throughput cost; that is the trade being made.
//
// A fact takes its pool's turn (factTurns, store.Pool.FactTurn) before it asks the pool for a
// connection, and hands it on at its COMMIT, as the first of its commit hooks (store.OnCommit), so
// the turn is held exactly as long as the fact lock plus the wait for a connection, and no later
// hook holds it; a fact that does not commit hands it on when store.Transact returns. The facts of
// one process then wait for each other outside the pool rather than each on a connection of its
// own, so a burst of facts leaves the rest of the pool to every other read. A fact whose ctx ends
// while it waits for the turn leaves the line holding nothing. A fact applied inside a transaction
// already open on ctx joins that transaction (store.TransactWith) and needs no connection, so it
// takes no turn: taking one there could wait on the very fact whose transaction it joins.
//
// Before anything else, source, eventID and every string fact carries are given through the
// store's own rule (storetext.Text, storetext.Strings), so MarkProcessed, settleObserved and every
// handler see the fact as the store keeps it. A handler compares what the fact says with what the
// store holds of it — a title, a check run's name, a head, a changes request's reason — and the
// store keeps each text as the rule makes it: compared as it arrived, a fact holding a text the
// rule changes would differ from its own stored copy every time it was delivered again, and be
// written again, or become another step of a pull request's head run. Every fact of GitHub,
// Dispatch, Envoy, the API and supervision passes here, so the rule is given to facts here once;
// the boot's Dispatch listing, which admission applies outside ApplyFact, takes it in admission's
// Reconcile.
//
// The handlers that read before the fact's transaction (Reader) read next, on the fact as the store
// keeps it. They read before the fact takes its pool's turn, so a read that waits holds no turn,
// no connection and no fact lock. The context they answer carries what they read into the turn
// and the transaction. A fact that joins a transaction already open on ctx is read by none.
func ApplyFact(ctx context.Context, pool store.TxPool, source, eventID string, fact Fact, handlers ...Handler) (Result, error) {
	source, eventID, fact = storetext.Text(source), storetext.Text(eventID), storetext.Strings(fact)
	joins := store.CommitScoped(ctx)
	timing := applyTiming(ctx, joins)
	if !joins {
		ctx = readFact(ctx, pool, fact, handlers)
	}
	timing.mark(preparedStage)
	turn := func() {}
	if turns, ok := pool.(factTurns); ok && !joins {
		release, err := turns.FactTurn(ctx)
		if err != nil {
			return Result{}, fmt.Errorf("wait for the pool's turn to apply fact %s/%s: %w", source, eventID, err)
		}
		turn = release
	}
	timing.mark(turnedStage)
	defer turn()
	var result Result
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		// The turn's release is the fact's first commit hook, so the next fact's turn starts at
		// this one's COMMIT, as its wait on the fact lock does, and no later hook holds it.
		store.OnCommit(ctx, timing.release(turn))
		if err := SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize fact %s/%s: %w", source, eventID, err)
		}
		timing.mark(lockedStage)
		defer timing.mark(handledStage)
		firstSeen, err := record.NewStore().MarkProcessed(ctx, tx, source, eventID)
		if err != nil {
			return err
		}
		// A duplicate records its position too: it is acknowledged as applied, so its consumer is
		// past it either way.
		if err := recordStreamPosition(ctx, tx); err != nil {
			return err
		}
		if !factApplies(fact, firstSeen) {
			result = Result{Duplicate: true}
			return closeReplayed(ctx, tx, record.IntakeAlreadyApplied)
		}

		fact, apply, err := settleObserved(ctx, tx, fact)
		if err != nil {
			return err
		}
		if !apply {
			handlers = nil
		}
		ctx, settle := OpenSettlers(ctx, handlers...)
		applied, err := ApplyHandlers(ctx, tx, fact, handlers)
		if err != nil {
			return err
		}
		result = applied
		if err := settle(ctx, tx); err != nil {
			return err
		}
		// A refused report of a production check leaves its event unmarked, so a report sent
		// again — the same look and verdict, which is the same fact id its route mints (api's
		// checkReport) — applies instead of being answered as one already received. Beside it, a
		// fact is left unmarked only where its handler leaves it unspent (Result.Unspent). An
		// unmarked refusal of any other kind would make a refused handoff apply on its next
		// delivery, which those refusals exist to stop. Only an id this transaction marked is
		// unmarked again: a PlanGiven applies whatever its mark (factApplies), and its mark from a
		// give taken stays, for a release before, which reads the give as one applied.
		_, report := fact.(CheckReport)
		if firstSeen && ((report && result.Refusal != nil) || result.Unspent) {
			if err := record.NewStore().ForgetProcessed(ctx, tx, source, eventID); err != nil {
				return err
			}
		}
		return closeReplayed(ctx, tx, record.IntakeApplied)
	}); err != nil {
		return Result{}, err
	}
	return result, nil
}

// ApplyHandlers runs handlers on fact in order, inside the caller's transaction, and combines what
// they answer: the first refusal any of them gives, every handler run whatever an earlier one
// refused, and whether any left the fact unspent. The first error stops the run and is the whole
// answer. It is ApplyFact's one combination of its handlers, which a handler made of handlers
// (the daemon's test seam that drops a consumed event) answers with as well.
func ApplyHandlers(ctx context.Context, tx pgx.Tx, fact Fact, handlers []Handler) (Result, error) {
	var result Result
	for _, handler := range handlers {
		applied, err := handler.Apply(ctx, tx, fact)
		if err != nil {
			return Result{}, err
		}
		if result.Refusal == nil {
			result.Refusal = applied.Refusal
		}
		if result.Defect == nil {
			result.Defect = applied.Defect
		}
		result.Unspent = result.Unspent || applied.Unspent
	}
	return result, nil
}

// factApplies says whether fact's handlers run: a fact whose id this transaction marked
// (firstSeen) applies, and one whose id was marked already is a duplicate, but a PlanGiven, which
// applies whatever its mark. Whether a give of a plan is one already taken is the workflow's to
// say against the store as the fact's transaction reads it (workflow's planGiven): the version
// that runs, or that the issue's first step will run, is answered taken and written nothing but a
// new giver, and a version a first step passed over since is judged again, under the mark of the
// give that was passed over. The mark is still written, for a release before, which reads the id
// alone.
func factApplies(fact Fact, firstSeen bool) bool {
	if _, plan := fact.(PlanGiven); plan {
		return true
	}
	return firstSeen
}

// factTurns is a pool that gives one fact at a time its turn to apply (store.Pool.FactTurn): a
// release that is safe to call more than once, or ctx's error once ctx ends first. A pool without
// it, such as a test's own pgx pool, gives every fact its turn at once.
type factTurns interface {
	FactTurn(ctx context.Context) (release func(), err error)
}

// Applied is which of eventIDs from source ApplyFact has already applied, read in one read-only
// transaction and outside the fact lock. A fact's processed_events row commits with the fact, and
// only a refused production check report or a fact a handler left unspent removes its own
// (ApplyFact), so an id read here as applied is one ApplyFact would only take the lock to skip,
// but for a PlanGiven, which ApplyFact applies whatever its mark (factApplies); no caller reads
// the ids of plans here. A caller that replays many facts it has most likely applied before (the
// boot's terminal replay) applies only the rest: the duplicates cost one read-only transaction
// between them, not a transaction each queued on the lock behind every live fact.
//
// ApplyFact records each id as the store keeps it (storetext.Text), so the ids are looked up as
// the store keeps them, and each one found is answered under the id the caller gave: a caller that
// looks up its own id finds it, whatever the rule made of it.
func Applied(ctx context.Context, pool store.TxPool, source string, eventIDs []string) (map[string]bool, error) {
	applied := make(map[string]bool, len(eventIDs))
	if len(eventIDs) == 0 {
		return applied, nil
	}
	stored := storetext.Strings(eventIDs)
	var ids []string
	err := store.TransactWith(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select event_id from processed_events where source = $1 and event_id = any($2::text[])`, storetext.Text(source), stored)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read which %s facts are applied: %w", source, err)
	}
	found := make(map[string]bool, len(ids))
	for _, id := range ids {
		found[id] = true
	}
	for i, id := range eventIDs {
		if found[stored[i]] {
			applied[id] = true
		}
	}
	return applied, nil
}

// settleObserved is the fact ApplyFact applies in fact's place, under the fact lock, and whether it
// applies one: an Observed issue fact's view, as a plain observation, while the workflow records no
// issue of its key, and once one is recorded the event it was prepared in place of (Delivered),
// carrying the view's Ancestry and Reread, which the preparation read for the view alone, the
// repository the record held at that preparation (PreparedAgainst), and what that preparation read
// of GitHub for the view's repository (RepositoryRead, RepositoryRefusal and its kind) where the
// event resolves the issue to that same repository, which a recorded issue's correction is written
// from (workflow.Engine.ApplyRepositoryChange): the daemon's own status write resolves the issue as
// the view does, so its correction would otherwise read as unread. A view prepared in place of no
// event applies nothing. Every other fact applies as it is, so no handler sees Observed or
// Delivered.
//
// A view older than an issue fact of the issue the daemon has already applied (the copy's applied
// sequence, record.Store.DispatchIssueApplied, which blockers.Mirror raises for every applied issue
// fact) applies nothing while the issue is unrecorded: Dispatch has said something since, which the
// view does not show — a person's withdrawal after the release's write, say — and that later fact,
// applied, recorded no issue. A reading that decides nothing does not count: the periodic turn's
// re-read and a listing take Dispatch's last sequence of the issue, which a comment, a document
// edit, an ask or a claim raises too, and none of those reaches the handlers as an issue fact.
func settleObserved(ctx context.Context, tx pgx.Tx, fact Fact) (Fact, bool, error) {
	issue, ok := fact.(DispatchIssue)
	if !ok || !issue.Observed {
		return fact, true, nil
	}
	store := record.NewStore()
	recorded, err := store.Issue(ctx, tx, issue.Key)
	if err != nil {
		return nil, false, fmt.Errorf("read the record of %s before applying Dispatch's view of it: %w", issue.Key, err)
	}
	switch {
	case recorded == nil:
		applied, err := store.DispatchIssueApplied(ctx, tx, issue.Key)
		if err != nil {
			return nil, false, err
		}
		if applied > issue.Seq {
			return nil, false, nil
		}
		issue.Observed, issue.Delivered = false, nil
		return issue, true, nil
	case issue.Delivered == nil:
		return nil, false, nil
	default:
		delivered := *issue.Delivered
		delivered.Ancestry, delivered.Reread, delivered.PreparedAgainst = issue.Ancestry, issue.Reread, issue.PreparedAgainst
		if strings.EqualFold(delivered.ResolvedRepo, issue.ResolvedRepo) {
			delivered.RepositoryRead, delivered.RepositoryRefusal, delivered.RepositoryRefusalKind =
				issue.RepositoryRead, issue.RepositoryRefusal, issue.RepositoryRefusalKind
		}
		return delivered, true, nil
	}
}

// SerializeFacts takes, for tx's life, the lock every fact applies under (ApplyFact): until tx
// commits or rolls back, no fact resolves a repository and commits an issue recorded on it. The
// boot's reconcile, which records issues in its own transaction, takes it, as do the daemon's
// read of the live records for its repository caches, across that read and its publication, and
// its backfill of a record's repository columns (internal/daemon's refreshLive and
// backfillLater), so no read of the records is published over an issue an admission recorded
// meanwhile. The subscription update itself is outside this lock and outside any transaction of
// that pool: a stream call made under either left every connection of the pool idle in a
// transaction waiting on JetStream (cybermonklabs/legion#3786, dispatch://INFRA-3169), so the
// daemon's publication of the whole heard set reads the records in a transaction of its own and
// calls JetStream after it, and a recording's own update runs in the commit hook, after the
// transaction returned its connection and Postgres released this lock (internal/daemon's
// hearRecorded).
func SerializeFacts(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('legion.apply_fact'))")
	return err
}
