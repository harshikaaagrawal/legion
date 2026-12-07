package workflow

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// AdoptionRefusal says why issue cannot join tree for what its own record says, nil when it can. A
// recorded root that never ran as a tree of its own (RanAsRoot), whose tree's live root is tree's,
// is a member of that tree: whether tree is live is the caller's to read, once for every issue it
// asks about, and a release of children refuses a tree that is not live by name
// (intake.ChildNotAdoptable). A child already recorded in tree needs nothing; one recorded in any
// other tree is that tree's, not tree's to adopt (intake.ChildInOtherTree), unless that tree is
// closed by the words of C4 (closedTreesMember), which the tree that takes it adopts. Every
// refusal is a 409 whose message names the issue and why.
//
// C4 of dispatch://INFRA-3107 is the one clause that takes a member rather than a root: a member
// of a closed tree that never started a phase joins the tree whose architect releases it
// (AdoptMember), and nothing else about a member is adoptable. A member of a tree that is live is
// another architect's work and keeps its refusal, as does one of a parked tree, one of a tree
// still in its linger and one in any phase past admitted.
//
// Admission's sweep of its queue (adoptQueuedRoots) leaves a refused root queueing as a root of
// its own; a release of children answers the refusal. That sweep asks only about issues that are
// their own tree's root, so no member reaches it and nothing moves because a pass ran: only an
// architect's release adopts a member. Callers check it before Adopt or AdoptMember.
func (e *Engine) AdoptionRefusal(ctx context.Context, tx pgx.Tx, issue record.Issue, tree string) (*intake.Refusal, error) {
	if issue.Tree == tree {
		return nil, nil
	}
	if !claim.IsTreeRoot(issue.Key, issue.Tree) {
		adoptable, err := e.closedTreesMember(ctx, tx, issue)
		if err != nil || adoptable {
			return nil, err
		}
		return intake.ChildInOtherTree(issue.Key, issue.Tree, tree), nil
	}
	ran, err := e.RanAsRoot(ctx, tx, issue)
	if err != nil {
		return nil, err
	}
	if ran != "" {
		return intake.ChildNotAdoptable(issue.Key, tree, ran), nil
	}
	return nil, nil
}

// closedTreesMember says whether member is the member C4 of dispatch://INFRA-3107 lets another
// tree take: it stands at phase.Admitted, so it never started a phase, and its own tree's root is
// recorded, finished (record.DoneStatus) and has no linger left to run (record.Lingering, read
// against the engine's clock). Those are the records the held list reads tree_closed over
// (record.HeldReasonOf), read in the same words, so a release is accepted for an issue the tick
// says is held for a closed tree and never for one it says anything else of. The two lists are
// not the same list: the word covers a root whose linger is still running as well, where no
// release is accepted yet, and a member past admitted, which no release takes. A member that
// holds a slot reads no word at all, since it stands in admission.active. So the members a
// release may take are the members reading tree_closed that stand at admitted, whose root's
// linger has ended and that hold no slot, which the caller reads (below).
//
// The linger is the one still running, never Issue.Lingers, which answers whether a deadline was
// ever armed: every close arms one (beginLinger) and nothing but a re-admission clears it, so
// the broader reading would refuse every member of every tree the daemon has ever closed, which
// is the whole of what C4 opens.
//
// Status is the daemon's own status field, never DispatchStatus: it is what record.OutOfWorkflow
// reads and what the linger's own hand-over of a closed tree's members reads, so the word, the
// hand-over and this agree about one root. The phase is read before the root, because a member in
// a later phase is refused whatever its root says and needs no read of its own.
//
// Whether the member holds an admission slot is the caller's to read, once for every issue it
// asks about, as the liveness of the tree that takes it is: C4 covers a member that holds none,
// and a release of children refuses one that does by name (admit's adoptChildren).
func (e *Engine) closedTreesMember(ctx context.Context, tx pgx.Tx, member record.Issue) (bool, error) {
	if member.Phase != phase.Admitted {
		return false, nil
	}
	// A member whose generation is a next change is work the daemon started after its own merge
	// (record.OnNextChange, D10): another tree's release would clear that change with the whole
	// new record it writes (moveIntoTree), so no release takes it, and it waits at admitted until
	// its own tree runs again.
	if record.OnNextChange(member) {
		return false, nil
	}
	root, err := e.store.Issue(ctx, tx, member.Tree)
	if err != nil || root == nil {
		return false, err
	}
	return root.Status == record.DoneStatus && !record.Lingering(*root, e.now()), nil
}

// RanAsRoot says how issue ran as a tree of its own, "" when it never did: it opened a tree
// lifecycle under its key (only its promotion opens one, or an operator's root spawn), or its
// record carries a run of its own (record.Issue.CarriesRun, or the run's mark
// record.Issue.TakenBack: the record blockers.Exempt reads for work already under way). The
// lifecycle is the fact that the root took a slot and an architect, which a run's record does not
// hold: promotion opens it while the root still stands at phase.Admitted, and the mark is written
// only when a phase begins. The run's record covers a root that carries a run handed over to it: a
// child carries its run only from a phase, whose start wrote the mark, and re-admission keeps the
// mark with that run; one handed over without its run has it cleared, having run nothing as a
// root. The members of a root that never ran cannot have started a phase either: a phase needs its
// gate, the gate needs the root's architect, and the architect needs a slot, whose promotion opens
// the lifecycle. A root that ran is never adopted (AdoptionRefusal) nor held under an unreleased
// child of another tree (Ancestry).
//
// A root that left another tree as a root of its own (record.Issue.HandedOverFrom: a child its
// finished tree handed over, or an orphan admitted, carrying a run or not) is the same: it stays
// its own tree, so neither re-admitting the root it left nor any other tree's release takes it
// back, though it never took a slot. Only a labelled root that never left a tree and never ran
// (one a person made a child of a live tree) is adopted.
func (e *Engine) RanAsRoot(ctx context.Context, tx pgx.Tx, issue record.Issue) (string, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	lifecycle, found, err := e.store.TreeLifecycle(ctx, tx, project, issue.Key)
	if err != nil {
		return "", err
	}
	if found {
		if lifecycle.HeldByOperator() {
			return "the operator runs a tree under its key", nil
		}
		return "it ran as a tree of its own", nil
	}
	if issue.CarriesRun() || issue.TakenBack {
		return "it carries a run handed over to it as a root of its own", nil
	}
	if issue.HandedOverFrom != "" {
		return "it was handed over as a root of its own", nil
	}
	return "", nil
}

// Ancestry is the Dispatch chain issue's record takes when an observation's preparation read chain
// (record.Issue.Ancestry): chain, or nil when issue ran as a tree of its own (RanAsRoot). The
// waiting line holds a root out while a live root is on its chain (the ancestry hold, under an
// unreleased child of that tree) until that root's release adopts it, and a release refuses a root
// that ran, so such a root keeps queueing as its own instead: held, nothing would ever bring it in.
// Every write of an observation's chain to a record goes through this, with the record as it will
// be written: RanAsRoot reads its run's mark.
func (e *Engine) Ancestry(ctx context.Context, tx pgx.Tx, issue record.Issue, chain []string) ([]string, error) {
	if len(chain) == 0 {
		return nil, nil
	}
	ran, err := e.RanAsRoot(ctx, tx, issue)
	if err != nil || ran != "" {
		return nil, err
	}
	return chain, nil
}

// tellReparented tells a root that ran as a tree of its own, and that a person has since made a
// child of a live tree, that it stays its own tree: one message on the issue and one notice to the
// architect of that tree's root. Neither a release of children nor the admission sweep can take
// such a root in (AdoptionRefusal), so without this the person who moved it is told nothing at
// all. The architect of a child that owns the new parent is not told: it learns of the refusal
// only when its release is refused by name.
//
// It is told once per parent value: the parent it was told under is kept on the record
// (record.Issue.ToldParent), so every later event of the issue under that same parent repeats
// nothing — an issue's events are many, and a message per rank or title edit would be noise — and
// a move under another live tree is told anew. Nothing else is told: a root that never ran is
// adopted rather than refused, a parent inside the root's own tree is no move out of it, and a
// parent whose tree is not live has no architect to tell.
//
// The words depend on the parent's Dispatch state: where R1's path is open on the parent
// (dispatch://INFRA-3320, R1 and R2), they name that path. The engine does no I/O, so this queues
// the re-parent seed (record.ReparentSeed), whose read of the parent comes back as a fact
// (intake.ReparentRead) that posts the message and the notice (reparentRead).
func (e *Engine) tellReparented(ctx context.Context, tx pgx.Tx, issue *record.Issue, fact intake.DispatchIssue) error {
	if fact.Parent == "" || fact.Parent == issue.ToldParent || !claim.IsTreeRoot(issue.Key, issue.Tree) {
		return nil
	}
	ran, err := e.RanAsRoot(ctx, tx, *issue)
	if err != nil || ran == "" {
		return err
	}
	parent, err := e.store.Issue(ctx, tx, fact.Parent)
	if err != nil || parent == nil || parent.Tree == issue.Tree {
		return err
	}
	root, err := e.store.Issue(ctx, tx, parent.Tree)
	if err != nil || root == nil {
		return err
	}
	live, err := record.TreeLive(ctx, e.store, tx, *root, e.cfg.Steps)
	if err != nil || !live {
		return err
	}
	issue.ToldParent = fact.Parent
	if err := e.WriteIssue(ctx, tx, *issue); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a root that ran was re-parented under a live tree and stays its own tree; the parent is read before it is told", "issue", issue.Key,
		"parent", fact.Parent, "tree", root.Key, "reason", ran)
	return e.enqueue(ctx, tx, issue.Key, record.ReparentSeed{Parent: fact.Parent, Tree: root.Key, Ran: ran})
}

// reparentRead tells what the re-parent seed read of a re-parented root's new parent
// (intake.ReparentRead): one message on the root and the same words to the architect of the
// parent's tree, as a child-status notice. Only a root still told under that parent is told: a
// move under another parent since queued a seed of its own. The words name R1's path where the
// read found it open on the parent and the record does not show the parent accepted
// (record.Accepted), and are today's words otherwise (reparentedWords).
func (e *Engine) reparentRead(ctx context.Context, tx pgx.Tx, fact intake.ReparentRead) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil || issue.ToldParent != fact.Parent {
		return intake.Result{}, err
	}
	version := fact.BasisVersion
	parent, err := e.store.Issue(ctx, tx, fact.Parent)
	if err != nil {
		return intake.Result{}, err
	}
	if parent != nil && record.Accepted(*parent) {
		version = 0
	}
	told := reparentedWords(fact.Issue, fact.Parent, fact.Tree, fact.Ran, version)
	if err := e.enqueue(ctx, tx, fact.Issue, record.MessagePost{Body: told}); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, "workflow: a re-parented root that ran is told it stays its own tree", "issue", fact.Issue,
		"parent", fact.Parent, "tree", fact.Tree, "basis_version", version)
	return intake.Result{}, e.notice(ctx, tx, fact.Tree, record.Notice{Kind: "child-status", Role: claim.RoleArchitect, Reason: told})
}

// reparentedWords is what a root that ran is told when a person makes it a child of parent, in
// the live tree of tree, and what that tree's architect is told: it stays a tree of its own, for
// the reason ran. Where version is set, R1's path is open on parent at that version of its
// primary document, its latest, which a person's approval stands for (dispatch.Approval.Stands,
// whatever version the person approved, dispatch://INFRA-6065 R5), and the words name that path:
// the root can be written as a view on parent and register its design gate on that approval.
// Otherwise the root's work reaches the tree only through that tree's own issues.
func reparentedWords(issue, parent, tree, ran string, version int) string {
	stays := fmt.Sprintf("%s is now a child of %s in Dispatch, and it stays a tree of its own in Legion: %s, so the tree of %s cannot take it in and no architect of that tree can release it.",
		issue, parent, ran, tree)
	if version == 0 {
		return stays + fmt.Sprintf(" It runs under its own architect, and its work reaches the tree of %s only through that tree's own issues.", tree)
	}
	return stays + fmt.Sprintf(" It runs under its own architect. %s carries the legion label and marks requirement blocks in its primary document. "+
		"A person's approval of that document stands for its version %d, which is its latest version. So the architect of %s can write it as a view on %s. "+
		"Then that architect can register the design gate of %s on that approval, with no approval of its own, "+
		"with register_gate's basis.", parent, version, issue, parent, issue)
}

// Adopt moves issue, a recorded root AdoptionRefusal found adoptable into root's live tree, into
// that tree with every record of its own tree; each member keeps its own parent but the issue
// itself, which is recorded under the Dispatch parent and held on the blockers child names
// (intake.AdoptedChild, the release's own read of Dispatch). Each record is written as every
// adopted record is (moveIntoTree): it takes its next generation, with no linger, hold or Dispatch
// chain (record.Issue.Ancestry: a member waits in no line), no hand-over fence and its generation's
// facts cleared. That generation fences each row of the old tree that compares the issue's
// generation, but for the old tree's suspend and tree-close rows, which still stop a claim standing
// in that tree (the daemon outbox's stopInLeftTree); the old tree's workspace removal is fenced by
// its tree and linger instead (record.WorkspaceRemove). A todo record enters the tree's run
// admitted, as an unrecorded todo child does
// (enterChild), so it starts its first phase at the
// slot the waiting line gives it, unless it waits on an unfinished Dispatch issue: it is held at
// phase.Admitted on the mirror's row, which the release's own read wrote before the adoption ran
// (the mirror's intake.ChildAdoption arm), and StartUnblockedChildren starts it once nothing
// holds it. Only the adopted root itself carries that read: a member of its tree was named by no
// release, and waits on what the mirror says. Any other status keeps it as a parked child at
// done, which a todo runs again (ReenterChild). The architect that owns its parent is told with a
// child-status notice. Everything is written in the caller's transaction.
func (e *Engine) Adopt(ctx context.Context, tx pgx.Tx, issue, root record.Issue, child intake.AdoptedChild) error {
	members, err := e.store.TreeIssues(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	for _, member := range members {
		if err := e.moveIntoTree(ctx, tx, member, root, child); err != nil {
			return err
		}
	}
	if err := e.catchUpOnWhatTheTreeIsOwed(ctx, tx, root); err != nil {
		return err
	}
	if err := e.notice(ctx, tx, issue.Key, joinedTheTree(issue.Key, root.Key, "the admission queue")); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a queued root joined a live tree", "issue", issue.Key, "tree", root.Tree, "generation", issue.Generation+1)
	return nil
}

// moveIntoTree writes one member into root's tree, which is the whole of what either adoption
// route does to a record: the queued root's, for each member of the tree it brings with it
// (Adopt), and the closed tree's member's, for the one issue a release names (AdoptMember). It
// is written once here, so that the two routes cannot come to record one issue differently.
//
// The record takes its next generation, with its hand-over fence deleted and its generation's facts
// cleared. That generation fences each row of the old tree that compares the issue's generation,
// but for the old tree's suspend and tree-close rows, which still stop a claim standing in that tree
// (the daemon outbox's stopInLeftTree); the old tree's workspace removal is fenced by its tree and
// linger instead (record.WorkspaceRemove). Before
// that generation is written, StopLeftTree queues the old tree's suspend for every role. A prior
// old-tree stop can finish without acting, and the new generation can fence an old issue close.
// A todo record enters the tree admitted on the repository it was first recorded with (enterChild,
// RecordedFact, recordedResolution), as an unrecorded todo child does. It starts its first phase at
// the slot the waiting line gives it, or is held at admitted while an unfinished Dispatch issue
// holds it. Any other status is written as a parked
// child at done, which a todo runs again (ReenterChild), with no linger, hold or Dispatch chain
// (record.Issue.Ancestry: a member waits in no line).
//
// child is the release's own read of the issue it names (intake.AdoptedChild). The member it
// names takes that Dispatch parent. The blockers that read found hold it through the mirror,
// which the release's intake.ChildAdoption fact wrote before this ran (blockers' Mirror), and
// not through enterChild, which reads no blocker. Every other member keeps the parent its own
// record carries and the mirror's row alone. Everything is written in the caller's transaction;
// the notice, the catch-up and the log line are each route's own.
func (e *Engine) moveIntoTree(ctx context.Context, tx pgx.Tx, member, root record.Issue, child intake.AdoptedChild) error {
	if member.Generation == ^uint64(0) {
		return fmt.Errorf("adopt %s into %s: generation overflows", member.Key, root.Tree)
	}
	fact := RecordedFact(member)
	if child.Issue == member.Key {
		member.Parent = record.ParentOf(child.Parent)
		fact.Parent, fact.Blockers = child.Parent, child.BlockedBy
	}
	next := member.Generation + 1
	if member.Tree != root.Tree {
		if err := e.StopLeftTree(ctx, tx, member); err != nil {
			return err
		}
	}
	// Each branch below writes the member's next generation with no hold, and moves no task of the
	// run it leaves, so a task held with the member runs again where it stands (ReleaseHeldTasks).
	if err := e.ReleaseHeldTasks(ctx, tx, member); err != nil {
		return err
	}
	if err := e.store.DeleteHandover(ctx, tx, member.Key); err != nil {
		return err
	}
	if err := e.ClearGeneration(ctx, tx, member, e.now()); err != nil {
		return err
	}
	if member.Status == "todo" {
		return e.enterChild(ctx, tx, root, fact, next, false, recordedResolution(member))
	}
	// The member is parked at done at its next run, and no task moves (moveTask): the write takes it
	// out of the workflow without ending a task. The run it leaves keeps its task where it stood,
	// with that run's step ended above, and the run it enters has started none. A todo runs it
	// again at a run of its own (ReenterChild).
	member.Tree, member.Project, member.Generation, member.Phase = root.Tree, root.Project, next, phase.Done
	member.LingerUntil, member.Hold, member.Ancestry = nil, nil, nil
	return e.WriteIssue(ctx, tx, member)
}

// StopLeftTree queues the old tree's suspend of every role left can hold. Every request names
// left's tree and generation, so a run of the tree it enters does not read it. The rows remain
// necessary because the new tree can be held before its first start while a prior old-tree stop
// already finished without acting. The outbox decides whether a claim still stands in the old tree
// when it executes the request.
func (e *Engine) StopLeftTree(ctx context.Context, tx pgx.Tx, left record.Issue) error {
	return e.everyClaim(ctx, tx, left, "suspend", fmt.Sprintf("%s left tree %s", left.Key, left.Tree))
}

// joinedTheTree is the child-status notice an adoption sends about an issue a tree takes: the owner
// walk starts at that issue's parent, so the architect that owns the parent reads that the issue
// joined and where it came from. Both routes send it, each naming its own from: a queued root with
// its own tree's members (Adopt) comes from the admission queue, and the one member of a closed
// tree a release takes (AdoptMember, C4 of dispatch://INFRA-3107) comes from the closed tree of its
// old root.
func joinedTheTree(issue, root, from string) record.Notice {
	return record.Notice{Kind: "child-status", Role: claim.RoleArchitect,
		Reason: fmt.Sprintf("%s joined the tree of %s from %s", issue, root, from)}
}

// catchUpOnWhatTheTreeIsOwed writes root's architect a catch-up when a person's decision is kept
// for the tree and nobody in it has heard it. What a person decided on an adopted issue while it
// waited is kept under that issue, so the tree it now stands in owes it (Store.UnclaimedKept
// reads by the issue's tree now). The tree's architect already runs and no ready is coming, so
// it is written a catch-up now, as a release's hand-over does (CatchUpTheTreesOwed); an
// architect that does not hear yet is written nothing, and its next start or ready names them.
//
// Both adoption routes call it, the queued root's (Adopt) and the closed tree's member's
// (AdoptMember): the issue each takes can carry a decision a person made on it while its own
// tree ran nothing, and a tree that hears it only at its architect's next launch hears it hours
// later or not at all.
func (e *Engine) catchUpOnWhatTheTreeIsOwed(ctx context.Context, tx pgx.Tx, root record.Issue) error {
	decisions, approval, err := e.store.UnclaimedKept(ctx, tx, root.Tree)
	if err != nil {
		return err
	}
	if len(decisions) == 0 && approval.Approved == 0 {
		return nil
	}
	return e.CatchUpTheTreesOwed(ctx, tx, []string{root.Tree}, e.now())
}

// AdoptMember moves member, a member of a closed tree AdoptionRefusal found adoptable
// (closedTreesMember) and holding no admission slot, which its caller read (admit's
// adoptChildren), into root's live tree under the Dispatch parent child names and held on the
// blockers it names (intake.AdoptedChild, the release's own read of Dispatch), as Adopt holds the
// root a release names: C4 of dispatch://INFRA-3107, the route a member of a tree nobody runs
// again takes into the tree whose architect releases it. It is Adopt's own write for the one
// issue the release names (moveIntoTree), and moves no other member of the old tree: the route
// takes the issue the architect released, and each other member stands in admission.held with
// tree_closed until an architect releases it too.
//
// The record is written as moveIntoTree writes every adopted record, a todo one entering the
// tree admitted and any other standing as a parked child at done, which a todo runs again
// (ReenterChild). That branch is what a member a person took out of the workflow needs: a
// release may name a child Dispatch shows in triage, backlog or icebox (api's releasableChild),
// and a record at admitted carrying such a status would be an issue in the live tree that no
// list of the state names and nothing starts. The architect that owns its parent is told with a
// child-status notice (joinedTheTree), and the tree root's architect is written a catch-up where a
// person's decision on the member is kept for it (catchUpOnWhatTheTreeIsOwed). Everything is
// written in the caller's transaction.
func (e *Engine) AdoptMember(ctx context.Context, tx pgx.Tx, member record.Issue, root record.Issue, child intake.AdoptedChild) error {
	if err := e.moveIntoTree(ctx, tx, member, root, child); err != nil {
		return err
	}
	if err := e.catchUpOnWhatTheTreeIsOwed(ctx, tx, root); err != nil {
		return err
	}
	if err := e.notice(ctx, tx, member.Key, joinedTheTree(member.Key, root.Key, "the closed tree of "+member.Tree)); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a closed tree's member joined a live tree", "issue", member.Key,
		"tree", root.Tree, "from", member.Tree, "generation", member.Generation+1)
	return nil
}
