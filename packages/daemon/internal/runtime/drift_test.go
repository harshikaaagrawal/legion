package runtime

import (
	"slices"
	"testing"
)

// The kinds whose answer the spec names, each in its own direction. Every other declared kind
// stands where the declarations put it, with the reason beside it.
var (
	drainingKinds = []DriftKind{
		DriftImage, DriftResources, DriftVolumes, DriftMounts, DriftDisk, DriftSandbox, DriftRoleOverlays,
		DriftLeakCheck, DriftGhOwner, DriftExchangeIdentityServed, DriftRoles,
	}
	breakingKinds = []DriftKind{
		DriftAccount, DriftGhRepositoryDir, DriftGhNoPairs, DriftEnrollment, DriftExchangeIdentity,
		DriftSessionStore, DriftUnreadableShape, DriftFloor, DriftRepository, DriftMergedHeads,
	}
	// startWaitKinds are the kinds a start waits on, which open a round at once whether or not
	// they break.
	startWaitKinds = []DriftKind{DriftRoles}
)

// Each kind of drift is declared once, as one a pod's roles keep working under (it drains) or one
// they cannot (it breaks), with the reason beside it. The image, the resources, the volumes, the
// mounts, the disk, the sandbox class, the role overlays, the leak check digest, a GitHub owner
// the pod lacks, an exchange identity its roles are still served a credential under and the roles
// a pod was built without (every role it was built with keeps working in it) drain; the account,
// the two gh layouts from before contract 152, the enrollment, the exchange identity a launch into
// the pod is refused for (R7 of #5285, spec v26), the session store, a recorded shape that cannot
// be read, the floor, a repository the issue's record has left and a pod made below
// the workspace-merged-heads entry whose issue's record names a merged head break. The roles a
// pod was built without are the one kind a start waits on (a role of the deployment defined since
// cannot start in the pod, nor can a start on a task's own branch in a pod that lacks task-branch
// adoption, whose reason is of this kind too), so they open a round at once
// (DriftReasons.OpensRound) though they drain, and that round's read keeps a pod that holds work. A
// kind no declaration names breaks, and no start waits on it, since nothing shows its roles can
// keep working under it.
func TestTheDriftKindDeclarations(t *testing.T) {
	seen := map[DriftKind]bool{}
	for _, d := range DriftDeclarations() {
		if d.Kind == "" {
			t.Errorf("a declaration names no kind: %+v", d)
		}
		if seen[d.Kind] {
			t.Errorf("the kind %q is declared twice", d.Kind)
		}
		seen[d.Kind] = true
		if d.Reason == "" {
			t.Errorf("the kind %q is declared with no reason", d.Kind)
		}
	}
	for _, kind := range drainingKinds {
		if !seen[kind] {
			t.Errorf("the kind %q is not declared", kind)
		}
		if !kind.Drains() {
			t.Errorf("the kind %q breaks, want it to drain: the old pod keeps what it was made with and its roles keep working", kind)
		}
	}
	for _, kind := range breakingKinds {
		if !seen[kind] {
			t.Errorf("the kind %q is not declared", kind)
		}
		if kind.Drains() {
			t.Errorf("the kind %q drains, want it to break: a role can lose a credential or a store it writes", kind)
		}
	}
	if len(seen) != len(drainingKinds)+len(breakingKinds) {
		t.Errorf("%d kinds are declared, want the %d this test names", len(seen), len(drainingKinds)+len(breakingKinds))
	}
	for _, d := range DriftDeclarations() {
		if want := slices.Contains(startWaitKinds, d.Kind); d.Kind.StartWaits() != want {
			t.Errorf("the kind %q is declared with a start waiting on it %t, want %t", d.Kind, d.Kind.StartWaits(), want)
		}
	}
	for _, kind := range startWaitKinds {
		reasons := DriftReasons{{Kind: kind, Text: string(kind) + " held"}}
		if reasons.Breaks() || !reasons.OpensRound() {
			t.Errorf("a reason of the kind %q breaks %t and opens a round %t, want it to open a round with no mark of a drift that breaks",
				kind, reasons.Breaks(), reasons.OpensRound())
		}
	}
	for _, kind := range breakingKinds {
		if reasons := (DriftReasons{{Kind: kind, Text: string(kind) + " held"}}); !reasons.OpensRound() {
			t.Errorf("a reason of the kind %q, which breaks, opens no round", kind)
		}
	}
	for _, kind := range drainingKinds {
		if reasons := (DriftReasons{{Kind: kind, Text: string(kind) + " held"}}); reasons.OpensRound() != slices.Contains(startWaitKinds, kind) {
			t.Errorf("a reason of the kind %q, which drains, opens a round %t, want it to open one only where a start waits on its kind", kind, reasons.OpensRound())
		}
	}
	if undeclared := DriftKind("a-kind-no-declaration-names"); undeclared.Drains() || undeclared.StartWaits() {
		t.Errorf("an undeclared kind drains or is waited on by a start, want it to break and no start to wait on it")
	}
}

// A round's reasons are read by kind and logged by kind: Breaks is whether any reason is of a kind
// that breaks, Kinds names each reason's kind in order, once, and String is the phrases as a
// round's terms record them: each reason of a kind that breaks first, starting with BreakingDrift,
// then each reason of a kind that drains, carrying no mark (RoundReasons), so the terms open on the
// mark exactly where a reason breaks (Breaks).
func TestDriftReasonsAreReadByKind(t *testing.T) {
	draining := DriftReasons{{Kind: DriftImage, Text: "image a, now b"}, {Kind: DriftLeakCheck, Text: "leak check x, now y"}}
	if draining.Breaks() {
		t.Errorf("reasons %v break, want none to: each drains", draining)
	}
	if got, want := draining.String(), "image a, now b, leak check x, now y"; got != want {
		t.Errorf("terms of reasons that only drain = %q, want %q, with no marker", got, want)
	}
	mixed := append(slices.Clone(draining), DriftReason{Kind: DriftAccount, Text: "account a, now b"}, DriftReason{Kind: DriftImage, Text: "image c, now d"})
	if !mixed.Breaks() {
		t.Errorf("reasons %v do not break, want them to: the account breaks", mixed)
	}
	if got, want := mixed.Kinds(), []DriftKind{DriftImage, DriftLeakCheck, DriftAccount}; !slices.Equal(got, want) {
		t.Errorf("kinds = %v, want %v", got, want)
	}
	if got, want := mixed.String(), "[breaks the pod] account a, now b, image a, now b, leak check x, now y, image c, now d"; got != want {
		t.Errorf("terms = %q, want %q", got, want)
	}
	if !Breaks(mixed.String()) || Breaks(draining.String()) {
		t.Errorf("Breaks(%q) = %t and Breaks(%q) = %t, want the terms to open on the mark exactly where a reason breaks",
			mixed.String(), Breaks(mixed.String()), draining.String(), Breaks(draining.String()))
	}
	if BreakingDrift != "[breaks the pod] " {
		t.Errorf("BreakingDrift = %q, want the marker INFRA-3271's R7 reads, %q", BreakingDrift, "[breaks the pod] ")
	}
}

// One phrase is one reason: Union adds each reason whose phrase the reasons do not hold yet, in
// order, and a phrase held under a kind that drains takes the kind that breaks where a later read
// gives it one, since the pod breaks for the role that read gave it (the exchange identity read
// for two roles, one of whose launches is refused). A phrase held under a kind that breaks keeps it.
func TestDriftReasonsUnionKeepsOnePhraseOnce(t *testing.T) {
	const exchange = "agent-secrets-exchange (unset), now audience=a expiry=3600s path=token"
	served := DriftReason{Kind: DriftExchangeIdentityServed, Text: exchange}
	refused := DriftReason{Kind: DriftExchangeIdentity, Text: exchange}
	image := DriftReason{Kind: DriftImage, Text: "image a, now b"}
	got := DriftReasons{image, served}.Union(image, refused)
	if want := (DriftReasons{image, refused}); !slices.Equal(got, want) {
		t.Errorf("union = %+v, want %+v", got, want)
	}
	if again := got.Union(served); !slices.Equal(again, got) {
		t.Errorf("union of a breaking phrase with its draining read = %+v, want it kept breaking, %+v", again, got)
	}
}
