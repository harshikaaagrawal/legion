package runtime

import "slices"

// DriftKind is one facet of a pod's configuration that PodDrift reads, and so one kind of reason a
// running pod no longer matches what a pod made now would be built from. Each kind is declared
// once (DriftDeclarations) as one the pod's roles keep working under, which drains, or one they
// cannot, which breaks. The daemon opens an update round over a pod at once for a kind that breaks,
// and for the one kind a start waits on (DriftKind.StartWaits): a role the pod was built without,
// whose start or claim waits until the pod is replaced, or the task-branch adoption it was built
// without, which a start on a task's own branch waits on the same way. It never opens one for any
// other kind that drains: such a pod keeps working on its old configuration until a release of it
// (the idle release, a close) replaces it, and the next pod is built from the configuration then.
// A kind no declaration names breaks, since nothing shows its roles can keep working under it.
type DriftKind string

// The kinds of drift, one per facet PodDrift reads (the Sandbox runtime's podShapeDrift,
// leakCheckDrift, accountDrift, driftedInPod and rolesDrift), one for a recorded shape that cannot
// be read, one for the floor of the daemon contracts whose pods this daemon can still run roles
// in, one for the repository a pod was built from where the issue's record has left it, and one
// for a pod made below the first contract whose shim and launcher leave a workspace read's merged
// heads out where the issue's record names a merged head, the two reasons the daemon decides
// itself (internal/daemon's repositoryDrift and mergedHeadsDrift). The exchange identity is two
// kinds: the drift under which a launch into the pod is refused until a round replaces it, and
// every other drift of it.
const (
	DriftImage                  DriftKind = "image"
	DriftResources              DriftKind = "resources"
	DriftVolumes                DriftKind = "volumes"
	DriftMounts                 DriftKind = "mounts"
	DriftDisk                   DriftKind = "disk"
	DriftSandbox                DriftKind = "sandbox"
	DriftUnreadableShape        DriftKind = "unreadable_shape"
	DriftRoles                  DriftKind = "roles"
	DriftLeakCheck              DriftKind = "leak_check"
	DriftAccount                DriftKind = "service_account"
	DriftRoleOverlays           DriftKind = "role_overlays"
	DriftEnrollment             DriftKind = "enrollment"
	DriftExchangeIdentity       DriftKind = "exchange_identity"
	DriftExchangeIdentityServed DriftKind = "exchange_identity_served"
	DriftSessionStore           DriftKind = "session_store"
	DriftGhOwner                DriftKind = "gh_owner"
	DriftGhRepositoryDir        DriftKind = "gh_repository_dir"
	DriftGhNoPairs              DriftKind = "gh_no_pairs"
	DriftFloor                  DriftKind = "floor"
	DriftRepository             DriftKind = "repository"
	DriftMergedHeads            DriftKind = "merged_heads"
)

// DriftDeclaration is one kind's answer, whether a pod's roles keep working under it, with the
// reason that answers it. StartWaits is whether a start waits on drift of the kind: the pod cannot
// run the start's role or, for a start on a task's own branch, lacks task-branch adoption, so the
// daemon opens an update round over it at once although its roles keep working (Drains), and the
// round's read of the workspace keeps a pod that holds work.
type DriftDeclaration struct {
	Kind       DriftKind
	Drains     bool
	StartWaits bool
	Reason     string
}

// driftDeclarations is every kind's answer, each with its reason beside it. A kind drains where
// the old pod keeps what it was made with and its roles keep working, pushing and answering under
// it; a kind breaks where a role can lose a credential or a store it writes.
var driftDeclarations = []DriftDeclaration{
	{Kind: DriftImage, Drains: true, Reason: "A pod is built whole from one image, and its launcher, shim, workspace-init, " +
		"gh wrapper and Oh My Pi run that image's release for the pod's life. The stale-plugin lane " +
		"moves an Oh My Pi claim onto the daemon's plugins in the same pod, and a release whose daemon " +
		"can no longer serve an older pod's processes raises the floor (DriftFloor) instead."},
	{Kind: DriftResources, Drains: true, Reason: "The reservation bounds the pod's CPU and memory and nothing a role reads: " +
		"the roles keep the bound they started under, and the memory guard holds them to it."},
	{Kind: DriftVolumes, Drains: true, Reason: "An operator's volumes are the pod's own, fixed when it was made, and the old " +
		"pod keeps the ones it was made with. On 2026-11-23 one added operator volume and mount " +
		"opened 172 rounds over one project's pods, asking 595 claims to push and stop for a file " +
		"none of their work needed."},
	{Kind: DriftMounts, Drains: true, Reason: "An operator's mounts are the pod's own, fixed when it was made, and the old " +
		"pod keeps the ones it was made with, as it keeps its volumes."},
	{Kind: DriftDisk, Drains: true, Reason: "The disk's size bounds how much the workspace holds and nothing a role reads: " +
		"the old disk holds what it held, and the volume trimmer and its notices guard its fill."},
	{Kind: DriftSandbox, Drains: true, Reason: "The sandbox class is where the pod runs, fixed when it was made: the old pod " +
		"keeps the sandbox, the disk class and the metadata endpoint it was made with, and its roles " +
		"keep working in it."},
	{Kind: DriftUnreadableShape, Reason: "A recorded shape this daemon cannot read says nothing it can " +
		"compare, so nothing shows the pod's roles can keep working."},
	{Kind: DriftRoles, Drains: true, StartWaits: true, Reason: "A pod's launcher runs only the roles its template was " +
		"built with, and every one of them keeps working in it. A role the deployment defined since, or an " +
		"agent the issue's plan named since under a name no role has (its slot, PlanSlotsDrift), cannot start " +
		"in it: a start with a row waits on that row (roleWaitsForItsPod), and a launch with no row is refused " +
		"with a wait that names the pod and is charged nothing (AwaitsPodUpdate); neither writes anything. A " +
		"start on a task's own branch waits on its row the same way where the pod records a contract below the " +
		"task-branch adoption entry, or none, since the pod's shim cannot adopt that branch " +
		"(taskBranchWaitsForItsPod). So the drift opens a round only where such a start, or a start or a claim " +
		"of such a role, waits, or where the plan names such an agent, and that round, whose read keeps a pod " +
		"that holds work, asks each role to push first."},
	{Kind: DriftLeakCheck, Drains: true, Reason: "A pod keeps the leak check its install was made under, and a kept pod's " +
		"roles are told that digest (keptPod.checker), so every push stays checked."},
	{Kind: DriftAccount, Reason: "The ServiceAccount is the identity every call of the pod's roles carries, " +
		"so a pod on another account holds a grant the deployment has moved away from."},
	{Kind: DriftRoleOverlays, Drains: true, Reason: "A role's overlays are files its Oh My Pi reads when it starts. No running " +
		"role is stopped for them, and a role started in the kept pod is told only the overlays the " +
		"pod can be shown to hold, so it starts without the rest and can still push and answer."},
	{Kind: DriftEnrollment, Reason: "The secrets broker's enrollment is the token a role's agent-secrets " +
		"calls carry, and the shim refuses to start a role without its token file."},
	{Kind: DriftExchangeIdentity, Reason: "The pod carries no identity the exchange trades while a role " +
		"launched into it would hold no credential without one: for Dispatch where the deployment " +
		"sets dispatch_token_broker and names no dispatch_token_transition_file, or for the Envoy " +
		"listener where the daemon holds no Envoy bearer (no envoy_token_file), whatever transition " +
		"file Dispatch has. So a launch of a role into it is refused until a round replaces it " +
		"(ErrAwaitingPodRound), and a pod kept for work would leave a claim that waits on it with no " +
		"way to run again."},
	{Kind: DriftExchangeIdentityServed, Drains: true, Reason: "Every other drift of the exchange identity leaves each role " +
		"its Dispatch and its listener credential: a token of another lifetime still trades, and where " +
		"the identity is missing and no launch is refused, a role keeps the credential it had, carries " +
		"the Dispatch transition token, or carries the Envoy bearer."},
	{Kind: DriftSessionStore, Reason: "The session store is where each role writes its conversation, so a " +
		"pod on another store writes where the daemon no longer reads."},
	{Kind: DriftGhOwner, Drains: true, Reason: "An owner the daemon newly serves and the pod lacks leaves only the gh calls " +
		"for that owner without a token: every repository the pod already works keeps its token, " +
		"which the kubelet refreshes in place, and a directory the pod holds that the daemon no longer " +
		"serves costs nothing."},
	{Kind: DriftGhRepositoryDir, Reason: "A repository directory in the gh volume is the layout from before " +
		"contract 152 (version.go's entry 152): its token reaches that one repository where an owner's " +
		"directory reaches every repository of the installation, so the pod's pushes to the rest fail."},
	{Kind: DriftGhNoPairs, Reason: "A gh Secret projection with no pairs file is the layout from before " +
		"contract 152 (version.go's entry 152): its wrappers answer a moved repository with the old " +
		"owner's token, a push GitHub refuses, and the deployment repository records pods with no " +
		"renames file whose pushes failed with 403."},
	{Kind: DriftFloor, Reason: "A pod made by a daemon below the floor runs a launcher, a shim, a " +
		"workspace-init, a gh wrapper or an Oh My Pi this daemon can no longer serve."},
	{Kind: DriftRepository, Reason: "A pod clones the repository it was built from into the issue's " +
		"workspace once, and holds that repository's owner's gh directories and token for its whole " +
		"life, so no role can move the work onto the repository the issue's record has moved to in " +
		"it."},
	{Kind: DriftMergedHeads, Reason: "A pod made below the workspace-merged-heads entry runs a shim and a " +
		"launcher that ignore the merged heads of the workspace-work frame for its whole life, so its " +
		"read of the workspace counts a squash-merged pull request's final head as work that origin " +
		"does not hold, a commit no role's push can land, and that read keeps the pod for ever. Only a " +
		"pod made on the current image reads the heads."},
}

// DriftDeclarations is every kind's declaration, in its declared order.
func DriftDeclarations() []DriftDeclaration {
	return append([]DriftDeclaration(nil), driftDeclarations...)
}

// Drains is whether a pod's roles keep working under drift of kind k: true only for a kind
// declared to drain.
func (k DriftKind) Drains() bool {
	return k.declaration().Drains
}

// StartWaits is whether a start of a role waits on drift of kind k, so the daemon opens an update
// round over the pod at once whether or not it breaks: true only for a kind declared so.
func (k DriftKind) StartWaits() bool {
	return k.declaration().StartWaits
}

// declaration is k's declaration, and the zero declaration for a kind no declaration names, which
// so breaks and is waited on by no start.
func (k DriftKind) declaration() DriftDeclaration {
	for _, d := range driftDeclarations {
		if d.Kind == k {
			return d
		}
	}
	return DriftDeclaration{}
}

// DriftReason is one reason a pod has drifted: its kind, and the phrase an operator reads in a task
// and in a log line.
type DriftReason struct {
	Kind DriftKind
	Text string
}

// DriftReasons is every reason one read of a pod's drift gave.
type DriftReasons []DriftReason

// Breaks is whether any reason is of a kind that breaks.
func (rs DriftReasons) Breaks() bool {
	for _, r := range rs {
		if !r.Kind.Drains() {
			return true
		}
	}
	return false
}

// OpensRound is whether the reasons open an update round over the pod at once: a reason is of a
// kind that breaks (Breaks), or of a kind a start waits on (DriftKind.StartWaits). A round that
// only the second opens records no reason with the mark BreakingDrift, so its read of the
// workspace keeps a pod that holds work.
func (rs DriftReasons) OpensRound() bool {
	for _, r := range rs {
		if !r.Kind.Drains() || r.Kind.StartWaits() {
			return true
		}
	}
	return false
}

// Kinds is each reason's kind, in order, once.
func (rs DriftReasons) Kinds() []DriftKind {
	var kinds []DriftKind
	for _, r := range rs {
		if !slices.Contains(kinds, r.Kind) {
			kinds = append(kinds, r.Kind)
		}
	}
	return kinds
}

// Texts is each reason's phrase, in order.
func (rs DriftReasons) Texts() []string {
	texts := make([]string, len(rs))
	for i, r := range rs {
		texts[i] = r.Text
	}
	return texts
}

// Union is rs with each of more that rs does not hold yet, in order. A reason whose phrase rs holds
// already is the same reason: where rs holds it under a kind that drains and more gives it under a
// kind that breaks — the exchange identity read for two roles, one of whose launches is refused —
// it takes the kind that breaks, since the pod breaks for that role.
func (rs DriftReasons) Union(more ...DriftReason) DriftReasons {
	for _, r := range more {
		i := slices.IndexFunc(rs, func(held DriftReason) bool { return held.Text == r.Text })
		switch {
		case i < 0:
			rs = append(rs, r)
		case rs[i].Kind.Drains() && !r.Kind.Drains():
			rs[i] = r
		}
	}
	return rs
}

// Marked is each reason's phrase, in order, a reason of a kind that breaks starting with
// BreakingDrift and a reason of a kind that drains carrying no mark.
func (rs DriftReasons) Marked() []string {
	texts := rs.Texts()
	for i, r := range rs {
		if !r.Kind.Drains() {
			texts[i] = BreakingDrift + texts[i]
		}
	}
	return texts
}

// String is the reasons as a round's terms record them (RoundReasons over Marked): each reason of
// a kind that breaks first, starting with BreakingDrift, then every reason of a kind that drains,
// each group in order. The string so opens on the mark exactly where a reason breaks (Breaks).
func (rs DriftReasons) String() string {
	return RoundReasons(rs.Marked())
}
