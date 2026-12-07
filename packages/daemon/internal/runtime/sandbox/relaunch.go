package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// Spawn starts a fresh agent for spec's claim, over whatever the claim's Sandbox already holds
// (decision 3a): a relaunch before the agent's first registration — the registration deadline, a
// death before registration, a retried launch, boot finishing a launch a crash interrupted — is a
// Spawn over an existing Sandbox. A spec that names a session to continue, by its file
// (ResumeSessionFile) or by its id (ResumeSession), or that asks the agent's own command to
// resolve one (ResumeByAgent), is refused before anything is touched: continuing a recorded agent
// is Resume's, and a fresh agent continues nothing. spec.Plugins travels with a claim that has
// registered a session (specs.SpawnSpec), which a Spawn's claim never has yet, and is cleared here
// anyway, so Spawn always installs nothing and a fresh pod always loads the image's copies.
func (r *Runtime) Spawn(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	switch {
	case spec.ResumeSessionFile != "":
		return runtime.Locator{}, fmt.Errorf("spawn %s: a ResumeSessionFile is Resume's to set", spec.Claim)
	case spec.ResumeSession != "":
		return runtime.Locator{}, fmt.Errorf("spawn %s: a ResumeSession is Resume's to set", spec.Claim)
	case spec.ResumeByAgent:
		return runtime.Locator{}, fmt.Errorf("spawn %s: ResumeByAgent is Resume's to set, with a ResumeSession", spec.Claim)
	}
	spec.Plugins = nil
	return r.relaunch(ctx, nil, spec)
}

// Resume starts the agent spec's claim recorded, again, from the session spec names by exactly one
// of its file (ResumeSessionFile) and its id (ResumeSession, for a claim that records no file of
// it): a spec naming neither has nothing to continue, and one naming both names two sessions. A
// spec that asks the agent's own command to resolve the id (ResumeByAgent) names that id, or it is
// refused: there is nothing for the agent to resolve. Each refusal comes before anything is
// touched. prev is a hint: the issue's Sandbox is found by name. A suspended Sandbox waits out its
// pod before restarting; an active issue pod starts only this role. The launcher checks the
// session file before starting the child, and looks a session named by its id alone up in the
// session table, so a missing retained session never becomes a fresh agent. A session named by its
// id alone is named only to a launcher whose hello said it can make that lookup: through any other,
// relaunch answers runtime.ErrSessionLookupUnavailable having sent nothing, and the caller's next
// Resume, with ResumeByAgent, names no session to the launcher and has Oh My Pi's own
// `--resume=<id>` resolve it (agentArgv, launcherCommand).
func (r *Runtime) Resume(ctx context.Context, prev *runtime.Locator, spec runtime.SpawnSpec) (runtime.Locator, error) {
	switch {
	case spec.ResumeSessionFile == "" && spec.ResumeSession == "":
		return runtime.Locator{}, fmt.Errorf("resume %s: no session file or session id to resume from", spec.Claim)
	case spec.ResumeSessionFile != "" && spec.ResumeSession != "":
		return runtime.Locator{}, fmt.Errorf("resume %s: the spec names both session file %s and session id %s; a resume continues one session",
			spec.Claim, spec.ResumeSessionFile, spec.ResumeSession)
	case spec.ResumeByAgent && spec.ResumeSession == "":
		return runtime.Locator{}, fmt.Errorf("resume %s: ResumeByAgent asks the agent to resolve a session id the spec does not name", spec.Claim)
	}
	if err := (runtime.Known{Claim: spec.Claim, Locator: prev}).Validate(); err != nil {
		return runtime.Locator{}, fmt.Errorf("sandbox runtime: resume: %w", err)
	}
	return r.relaunch(ctx, prev, spec)
}

// relaunch ensures the claim's pod once, then starts only this role's worker-shim through its
// authenticated launcher. An existing healthy pod is never suspended or reinitialized when another
// role starts or one role recovers. A pod is not healthy when it cannot run the role as a pod
// created now would: it holds, for one of its roles, something fixed for its life that a pod created
// now is not handed and whose worker this daemon cannot ask to push its work first (movedInPod,
// the rule evaluate reads such a role StaleAddress by): it runs the layout before one container,
// one launcher container per role (movedLayout), whose workers predate the update round's
// contract, or its launchers dial a stream other than the one a pod created now is handed, and
// they never redial, so they never reach this daemon at all. The first role relaunched after one
// of these replaces it, and its siblings resume into the new pod.
//
// A live pod a round covers (roundCovers) that has merely drifted from the configuration — a
// container on another image, the kind's reservation, an operator volume or mount, the disk size,
// the ServiceAccount it runs as, the role's overlays, the secrets broker's enrollment,
// its leak check digest or the GitHub owners its gh volume projects a directory for
// (PodDrift) — is kept, whatever its age, and this role is started in it. Such a pod keeps working
// until a release of it where its drift only drains, and is replaced by an update round where the
// drift is of a kind that breaks it; the round first asks every role in it to do the steps of its
// update message (supervise.UpdateTask) and answer, and then ends the pod (ReplacePod): replacing
// it at a launch would end every role's turn in it and delete the issue's disk with everything
// unpushed on it (INFRA-484). A launch into a drifted pod is therefore an ordinary launch, the
// install of a stale-plugin pair (spec.Plugins, LEGION-164) included, which brings this launch's
// agent onto the current plugin without a fresh pod. Its role is started as the kept pod was
// built and not as the configuration now reads: two of those drift facets, the broker's
// enrollment and the role's overlays, are named in the role's own start command, and a process
// started against what its pod cannot carry refuses to run, never registers, and so never answers
// a round. The enrollment is read from the volumes of that pod's own stored template (keptBy,
// keptPod), and the role's PI_CONFIG_FILES is the entries the pod's record says it was made with
// (settingsOverlaysAnnotation; the configuration's, for a pod with no record), then its unit's
// arms' files, each where the pod can be shown to hold it (keptOverlays, overlayHolding). A
// launch that leaves any entry out says so in one line once its start is sent. A pod whose
// template says nothing this daemon can read is replaced at launch, as every drifted pod was
// before the round.
//
// A launch that would keep an issue pod with another session store waits for its update round.
// It names the pod without starting a role there, so a resumed pause can allow a replacement
// when only these launches still need the pod.
//
// A live pod built before this role, a role the deployment defined since, is kept too, and this
// role is not started in it: the launch writes nothing and waits for that pod's update round or
// its release (runtime.AwaitsPodUpdate). Such drift drains (runtime.DriftRoles): every role the pod
// was built with keeps working in it. A start waits on it all the same. A start with a row waits
// on its row (internal/daemon's roleWaitsForItsPod) and never reaches this launch; a launch with
// no row — a resume, a retry, the boot's launch of an unfinished claim — is refused here with a
// wait that names the pod (runtime.AwaitingPodRound), which the supervisor keeps on the claim and
// charges nothing for. Either way the wait ends with the daemon's update
// round over the pod, which replaces it: the round asks each role to push first, and its read of
// the workspace keeps a pod that holds work that origin lacks until that work is pushed.
//
// Such a pod is kept unless the update round over it is over by the daemon's rule for a round with
// no process in its pod (Options.RoundPodEnds, dispatch://INFRA-4109 R7): no role process runs in
// it, and nothing holds it — no suspension that holds (the operator's or the controller's), no
// project pause, and, before the round's bound, no role that holds the round's ask it has not
// answered. The round would replace such a pod a moment later, so a role started
// in it would have its first turn ended and be launched a second time, as INFRA-4455's tester was
// on 2026-11-19. The daemon is asked under the pod's launch
// turn, so the round's bound is read when the launch runs rather than when the role was resumed,
// and a yes has this launch make the round's own replacement: the Suspended patch names the pod
// under the round's mark (displacing, suspendAnnotating, roundReplacement), and the role starts
// in the new pod, as in any replacement. An error of that reading fails the launch as any step
// does.
//
// A live pod no round covers is replaced here for every kind of drift instead, as every launch did
// before the round existed: no round is ever opened over such a pod, so a launch that kept it
// would leave its role in a pod the configuration has left behind for ever (movedInPod,
// roundCovers). Every facet of the pod itself but the account reaches this launch as a moved
// address — the two whose worker cannot be reached at all and the four driftedInPod reads, which
// in a covered pod are a round's — and the shape its template was built from is read here
// (shapeDrift, the one reading PodDrift takes of a covered pod's shape). A launch installing a
// stale-plugin pair (spec.Plugins, LEGION-164) into such a pod, the project controller's, reads one
// key of that shape alone, the image (podImageDrift). A controller pod built on another image is
// replaced: the install puts the release's plugins under the agent and nothing more, so the kept
// pod would go on running another release's legion launcher as its process 1 and another
// release's Oh My Pi, where the fresh pod on the configured image carries the release's own of
// each, and so nothing is installed into it. A controller pod whose other facets alone drifted —
// its reservation, an operator volume or mount, its disk — is kept and the pair installed into it,
// as it always was: the install, not a fresh pod, is what brings that agent onto the current
// plugin, and the next launch that installs nothing replaces the pod for those facets. A pod
// replaced for any other reason in the same sweep still is. An issue pod is kept by an installing
// launch as by every launch, whatever of its shape moved, its image included, and the pair is
// installed into it, unless its update round is over (Options.RoundPodEnds, above): the
// installing launch then makes the round's own replacement, as every launch does, and installs
// nothing into the new pod.
//
// A ServiceAccount other than the configured one (accountDrift) is answered by whoever answers
// the pod's other drift. A launch into a pod a round covers keeps it for the account as for every
// other drift, and leaves it to that pod's round, which has every worker in it do the steps of its
// update message (supervise.UpdateTask) before the pod is ended. A launch into a pod no round
// covers replaces it for the account whatever it is installing, since no round will ever come for
// such a pod: the account is fixed for the pod's life, and until the pod is created afresh its
// agents go on holding the identity the old account grants, so an old account can be deleted only
// once every pod of it has gone.
//
// Replacing a live pod — its Sandbox Running, the pod its own, not ended, its init containers
// passed, and not a pod its node never started (neverStarted) — ends the process of every role
// still running in it, wherever its turn stood, so the Suspended patch that replaces it names it on
// the Sandbox in the same write (displacing, suspendAnnotating): evaluate then reports each of
// those roles ended by the daemon's replacement (Displaced), which the supervisor resumes uncharged
// (LEGION-729). A pod already ended, or never the Sandbox's, is named nothing displaced: its roles
// ended with it. Nor is a pod that never started, where no role ran: the launch that waited the
// pod's start bound on it (startBound) was charged, and the next one replaces it rather than
// waiting on it again. Where the Sandbox still runs and its own pod ended with a reason
// (runtime.PodEnd), the Suspended patch that replaces that pod records the end on the Sandbox
// instead, keyed by the pod's uid (suspendRecordingEnd): an eviction ends every role of the pod,
// and a role whose next check comes after this launch has replaced the pod reads the eviction
// from there (evaluate's endedPod), since the pod's own reason goes with the pod. Before each
// start the Sandbox records the addresses the generation is handed (recordAddresses). A new pod is
// provisioned by its kind (podKind.provision), under nothing but the pod's own launch turn: an
// issue pod has its workspace's provisioning token minted, the controller's pod needs nothing. A
// workflow claim passed its tree's lifecycle check before the call (supervise's checkLaunch), so
// the tree's cleanup, which waits for every claim of the tree to retire, lists whatever Sandbox
// this creates. Every Kubernetes request of the launch is sent again while the API server answers
// it overloaded, up to the launch's own deadline for it (launching, resend), so a server under load
// slows the launch rather than failing it.
// Once the launch holds the pod's turn it reads the plan under the read's own deadline (issueSlots,
// call), then bounds the try that follows on the runtime's own account (tryBound): a try that never
// answers ends at the bound with an error naming it,
// which the supervisor charges as a launch failure and tries again; one the caller's own context
// ends is not the bound's, and the supervisor charges it nothing. The cleanups of a failed try
// (suspendFailedLaunch, stopIssuedChild) run on the caller's context with bounds of their own,
// since the try's bound may be what ended it.
// On an error the caller owns stopping its previous process (runtime.Runtime's Spawn and Resume);
// relaunch stops only the child it may itself have started: a Start the launcher received but did
// not answer in time (stopIssuedChild). A launch installs its plugin pair (launcherCommand) only
// when spec.Plugins is set and the pod was kept rather than replaced: a pod replaced for any
// reason — a suspended Sandbox, a lost launcher binding, a failed init, a pod that never started, a
// moved address, an update round that is over, a controller pod built on another image — comes up
// on the configured image, which the boot gate holds to the daemon's contract, so its copies are
// already right; carrying the install onto a fresh pod would be installing over a pair already
// current. l.spec.Plugins is cleared in that case before launcherCommand builds its argv.
//
// An issue Sandbox whose disk shape is not the one this launch renders (supersededDisk) is
// replaced with the pod. It is one of the release before the pod-owned disk, which owns an
// `issue` claim template with no kept label. Or it owns no template where the launch keeps its
// volume (keptVolume). Or it owns a kept volume where the launch keeps none, or a kept volume of
// another storage class, size or access modes. volumeClaimTemplates is immutable in the CRD, so
// the only way to the launch's shape is to delete the Sandbox and create it again
// (replaceSupersededSandbox). That replacement carries the name the suspension wrote onto the
// Sandbox it creates, and keeps it in the runtime's hands while the issue has no Sandbox at all
// (stranded), so the roles that the replacement ended are read as displaced rather than dead, in
// the gap between the delete and the create too.
//
// The other disk shape alone ends no live pod whose shape record drifts (shapeDrift). Each change
// that moves an issue's disk shape moves that record too: keep_volume, the issue's sandbox, the
// microVM block's storage class and the disk's size. Each of those drains, so the pod keeps
// working on its own disk until a release of it (or a round for a kind that breaks ends it), and
// the launch after that, which finds no live pod, replaces the Sandbox. A live pod whose record
// does not drift is replaced here, with its Sandbox: that is the cutover from the release before
// the pod-owned disk. Every launch that replaces the pod, for any reason, replaces a Sandbox of
// the other shape with it, so the Running patch never writes a pod that mounts a claim its
// Sandbox does not own.
//
// A launch resets a kept volume in the same way (volumeReset): it replaces the Sandbox, and with it
// the claim, before it provisions. It does so where the stored pod shows that an init container
// failed on the volume for a cause local to it (localInitFailure). It does so too where the Sandbox
// carries the reset mark (volumeResetAnnotation), which ReplacePod or the release wrote when they
// took such a pod down. A launch that resets the volume for the pod's fault writes the mark too,
// before it deletes the Sandbox (suspendOver): in the patch that suspends a Running Sandbox
// (suspendRecordingEnd), and in a patch of its own for a Sandbox already Suspended. So
// a launch that stops before its delete leaves the reset to the next launch. A fault on a kept
// volume stays there for each later pod of the issue, and only a new volume cures it. Such a pod is
// not live, so the launch replaces it in any case. The Sandbox that the reset creates carries no
// mark (createSandbox).
//
// A Sandbox that a release kept carries the release's record that it deleted the Secrets of the
// Sandbox (secretsReleasedAnnotation). A launch that keeps such a Sandbox removes that record
// before it writes the first Secret (provision), so the record is never on a Sandbox that owns a
// Secret. A Sandbox that a replacement creates carries no record.
//
// A Resume of a session by its id alone (spec.ResumeSession without ResumeByAgent) whose role's
// launcher has not said in its hello that it can look the id up ends once that launcher has
// connected, with an error wrapping runtime.ErrSessionLookupUnavailable that names the claim, its
// Sandbox and the pod, having stopped, recorded and sent nothing in the pod; the supervisor's next
// Resume, which has the agent's own command resolve the id, ensures the Sandbox, reads the launcher
// bindings and waits for the launcher again.
//
// A launch that replaces a pod a round covers on its own account — a pod that is not live with a
// pod of its own in a Sandbox not suspended, a moved facet (movedInPod), another disk shape
// (supersededDisk), unbound launchers (launcherBound), or a stored template it cannot read
// (keptBy) — takes a disk that may hold work no role pushed (R7 of #5285). Before
// the suspension it has a launcher of the pod read the issue's workspace where the pod is live and
// a connected launcher of it can read, and has the daemon record what the act takes
// (launchTaken, Options.LaunchTakes). Once the pod is gone, and the Sandbox too where the act
// deletes it with its kept volume, it hands the daemon what it took (Options.LaunchTook), which
// tells the issue's architect. A replacement that keeps the issue's kept volume and its Sandbox
// takes no disk and is handed nothing.
func (r *Runtime) relaunch(ctx context.Context, prev *runtime.Locator, spec runtime.SpawnSpec) (runtime.Locator, error) {
	ctx = launching(ctx)
	l, err := r.prepare(spec)
	if err != nil {
		return runtime.Locator{}, err
	}
	r.forget(spec.Claim)
	release, err := r.lockPod(ctx, l.name)
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("launch %s: take its pod's launch turn: %w", spec.Claim, err)
	}
	defer release()
	// Read the plan for the pod's extra slots once the launch holds the turn, so a launch that
	// waited out another's try reads it fresh, and tryBound counts the slots it adds.
	r.issueSlots(ctx, &l)
	tryBound := r.tryBound(l)
	bounded, cancel := context.WithTimeout(ctx, tryBound)
	defer cancel()
	fail := func(step string, err error) (runtime.Locator, error) {
		return runtime.Locator{}, fmt.Errorf("launch %s: %s: %w", spec.Claim, step, boundRanOut(ctx, bounded, tryBound, err))
	}
	s, err := r.ensureSandbox(bounded, l)
	if err != nil {
		return fail("ensure its sandbox", err)
	}
	pod := r.storedPod(s.Name)
	liveness := r.podLiveness(pod, s.UID, s.mode() == modeSuspended, ownsKeptVolume(s))
	live := liveness.live
	// A pod its node never started (neverStarted) is not live either: no launcher connects from it,
	// so a launch that kept it would wait out its start bound on it, be charged a launch failure,
	// and leave it for the next try to find again. It is replaced as a pod whose init failed is,
	// and names nothing displaced, since no role ever ran in it. The warning gives the pod's age,
	// how long its node has had it and the bound it was judged by, which is what says whether that
	// node is the one to look at. A pod with a kept volume gets the longer bound a move of its
	// volume needs (startBound). IssuePodContract reads a pod live by the same reading.
	if live && liveness.stuck {
		r.log.Warn("sandbox runtime: replacing a pod older than its start bound that its node has not made ready to start its containers",
			"pod", pod.Name, "uid", pod.UID, "node", pod.Spec.NodeName, "notStartedFor", liveness.unstarted.Round(time.Second),
			"scheduledFor", liveness.scheduledFor.Round(time.Second), "startBound", liveness.bound, "claim", spec.Claim)
		live = false
	}
	_, accountDrifted := accountDrift(pod, l.kind.serviceAccount(r))
	installing := l.spec.Plugins != nil
	// A kept volume on which an init container failed for a cause local to it is reset: the launch
	// replaces its Sandbox as it replaces one of the other disk shape (volumeReset). A change of
	// the disk shape replaces the Sandbox too, so its reason comes first.
	replacement := r.supersededDisk(s, l)
	if replacement == "" {
		replacement = volumeReset(s, pod)
	}
	covered := roundCovers(l.kind)
	// A live pod no round covers is this launch's to replace for every kind of drift: every facet
	// of the pod itself but the account comes through movedInPod, the account is read here as
	// accountDrifted, and the shape its template was built from is read here too (roundCovers,
	// shapeDrift). A launch installing a stale-plugin pair into such a pod reads the image of that
	// shape alone (podImageDrift): it replaces a controller pod built on another image, whose
	// launcher and Oh My Pi no install reaches, and keeps a controller pod whose other facets alone
	// drifted, installing the pair into it.
	//
	// A pod running as a ServiceAccount other than the configured one is this launch's to
	// replace only where no round covers that pod (accountDrift, roundCovers), and then whatever
	// the launch is installing: no round will ever come for such a pod, the account is fixed for
	// the pod's life, and until the pod is created afresh its agents go on holding the identity
	// the old account grants. A pod a round covers is kept for the account as for its other
	// drift, and that round, which first has every worker in it do the steps of its update
	// message (supervise.UpdateTask), is what replaces it.
	//
	// A Sandbox of the other disk shape (replacement) ends a live pod only where the pod's shape
	// record does not drift, the cutover from the release before the pod-owned disk. A drifted
	// record keeps the pod working on its own disk until a release of it, the kinds a disk shape
	// moves all draining. A pod that this launch replaces for any other reason takes such a Sandbox
	// with it below. A reset comes with a pod that is not live: a pod whose init container failed,
	// or no pod after ReplacePod or the release.
	drifted := len(r.shapeDrift(s, l.shapeKey())) > 0
	// moved is read of a live pod alone, as the expression below read it before: a pod that is not
	// live may be no pod at all, and is replaced for that.
	moved := live && slices.ContainsFunc(l.roles, func(role claim.Role) bool { return len(r.movedInPod(pod, role)) > 0 })
	// forced is why this launch replaces the pod whether a round covers it or not: the pod is not
	// live, the Sandbox has a disk shape this launch does not render and the pod's shape record
	// does not drift, or a facet fixed for the pod's life moved. A pod no round covers is this
	// launch's to replace for every drift below as well.
	var forced string
	switch {
	case !live:
		forced = "the pod was not live"
	case replacement != "" && !drifted:
		forced = "the issue's Sandbox has a disk shape that this launch does not render (" + string(replacement) + ")"
	case moved:
		forced = "a facet of the pod that is fixed for its life moved, so the launching role cannot start in that pod"
	}
	replace := forced != "" ||
		(!covered && (accountDrifted ||
			(!installing && (drifted ||
				len(r.leakCheckDrift(recordedLeakChecker(s.Spec.PodTemplate.Metadata.Annotations, s.Annotations, string(pod.UID)))) > 0)) ||
			(installing && podImageDrift(s, r.podShapes[l.shapeKey()]))))
	// took is why this launch replaces a pod a round covers on its own account, rather than as the
	// round's own replacement (R7 of #5285): forced, read before the pod's bindings and stored
	// template (below), or what those find. The daemon is told what such a replacement took
	// (Options.LaunchTook, launchTaken), which reads no workspace of a pod that is not live. The
	// daemon is told nothing of the replacement of a pod no round covers (took "").
	var took string
	if covered {
		took = forced
	}
	// A pod whose launchers are not bound to it is replaced by this launch on its own account
	// (launcherBound), so the bindings are read before the update round is asked of the pod: a
	// round's reading that keeps the pod, and tells the issue it stays, would be followed at once
	// by this launch's replacement of it (the Legion reviewer's point 10).
	//
	// A pod this launch would keep that was built without the slot the launching claim runs in
	// (claim.Token.Slot, its agent's name, a role's own or a plan agent's such as `implementer-2`)
	// or the role of its step (lacks, runtime.PodLacks over builtRoles of the pod's own spec: a pod
	// this launch would keep is live) has no launcher, Secret or volume of that slot, or none of
	// that role's own resources, so its bindings are not read for a replacement: replacing it would
	// end every role in it and delete the issue's disk with whatever they did not push. An update
	// round that is over still replaces it below, and otherwise the launch waits for the pod's round
	// or its release (runtime.AwaitsPodUpdate).
	slot, _ := spec.Claim.Slot()
	var lacks runtime.PodLack
	if !replace {
		lacks = podLack(pod, slot, spec.Role)
	}
	if !replace && !lacks.Any() {
		unbound, err := r.launcherBound(bounded, s, pod, &l)
		if err != nil {
			return fail("read its pod's launcher bindings", err)
		}
		replace = unbound != ""
		if covered && replace {
			// One launcher bound wrongly says nothing of the others: a launcher of the pod that
			// is connected and authenticated for it can still read the workspace (launchTaken,
			// GPT-6.1 Sol's point 4 on #5285 at 0259f8af), and no read is made only where none
			// can make it. A stored template that names no role's launcher is judged by no role,
			// so the launch cannot tell what the pod carries, as where the template cannot be read
			// (keptBy, below); launcherBound says which.
			took = unbound
		}
	}
	// A live pod a round covers that this launch would keep may be the pod of an update round
	// that is over: no role process runs in it, and nothing holds it, so the round is about to
	// replace it. A role started in it now would have its first turn ended by that replacement
	// and be launched a second time (dispatch://INFRA-4109 R7, INFRA-4455's tester). So the
	// daemon reads the round when the launch runs (Options.RoundPodEnds), and a round that is
	// over has its pod replaced here, as the round's own replacement and not a launch's: the
	// Sandbox is suspended under the round's mark, and the role starts in a new pod. A kept volume
	// stays with the Sandbox as it does at any replacement of a live pod, and a Sandbox of the other
	// disk shape is replaced below, as for any other replacement. The image rule of a launch
	// installing a stale-plugin pair (podImageDrift) reads only a pod no round covers, so it never
	// meets this one: an installing launch into a covered pod asks the daemon as any launch does,
	// and where the round is over it installs nothing into the new pod (below).
	kind := launchReplacement
	if !replace && covered && r.roundPodEnds != nil {
		ends, err := r.roundPodEnds(bounded, spec.Claim, string(pod.UID))
		if err != nil {
			return fail("read the update round over its pod", err)
		}
		if ends {
			r.log.Info("sandbox runtime: this launch replaces the pod of an update round that its bound or its answers ended; the role starts in a new pod",
				"pod", pod.Name, "uid", pod.UID, "claim", spec.Claim)
			replace, kind = true, roundReplacement
		}
	}
	if !replace {
		// A pod it would keep that lacks the slot this claim runs in or the role of its step (lacks,
		// above) is not replaced, so the launch writes nothing and waits for the pod's update round
		// or its release (PodLacks, rolesDrift, slotsDrift). The refusal names the pod as
		// dispatchCredential's does, by the locator this launch's process in it would have had
		// (runtime.AwaitsPodUpdate, an AwaitingPodRound too), and what the pod was built without: the
		// supervisor charges nothing and keeps that pod on the claim, and the daemon's update round
		// reads the pod's drift through it and opens over it. A launch whose slot and role the pod was
		// built with goes on as before.
		if lacks.Any() {
			return runtime.Locator{}, fmt.Errorf("launch %s: %w", spec.Claim,
				runtime.AwaitsPodUpdate(r.locatorFor(spec.Claim, spec.Role, pod.UID, spec.Generation), spec.Issue, lacks.Names(slot, spec.Role)))
		}
		// The pod is kept, so this role is started as that pod was built rather than as the
		// configuration now reads (keptBy): a drifted pod carries neither an enrollment nor an
		// overlay mount the configuration gained after it was created, and a start naming either
		// would refuse to run and never register — never working in a pod kept until its release,
		// nor answering a round over drift that breaks the pod. So the role is told the overlays
		// the pod was made with that it can be shown to hold (keptOverlays). Where the stored
		// template says nothing the daemon can read, it cannot tell what the pod carries, and the
		// launch replaces the pod where it stands, which is what every launch into a drifted pod did
		// before the round existed.
		kept, readable := r.keptBy(s, string(pod.UID), l)
		if !readable {
			replace = true
			if covered {
				took = "the pod's stored template cannot be read, so the launch cannot tell what the pod carries"
			}
		} else {
			l.kept = &kept
		}
	}
	// A reviewer starts only in a pod at or above the contract floor: a pod a daemon below the
	// floor made makes no reviewer's own clone, so a reviewer kept in it would review in the
	// issue's shared workspace. Such a launch is refused, before anything of the pod is touched,
	// until the pod's update round replaces it (reviewerAwaitsFloor).
	if !replace {
		if err := r.reviewerAwaitsFloor(l, s, pod); err != nil {
			return runtime.Locator{}, err
		}
	}
	if !replace && covered {
		if _, moved := r.movedSessionStore(pod); moved {
			return runtime.Locator{}, fmt.Errorf("launch %s: %w", spec.Claim, &runtime.AwaitingPodRound{
				Pod:    r.locatorFor(spec.Claim, spec.Role, pod.UID, spec.Generation),
				Reason: fmt.Sprintf("pod %s uses a different session store; its update round replaces it", pod.Name),
			})
		}
	}
	// Whether this launch keeps its pod is settled now, so under dispatch_token_broker so is its
	// Dispatch credential: none for a pod that carries an exchange identity, the transition token
	// for a kept pod built before it, or a refusal, before anything of the pod is touched, that
	// waits for that pod's update round (dispatchCredential). Its listener credential is settled
	// the same way where the daemon holds no Envoy bearer (listenerCredential).
	if err := r.dispatchCredential(&l, pod); err != nil {
		return runtime.Locator{}, err
	}
	if err := r.listenerCredential(&l, pod); err != nil {
		return runtime.Locator{}, err
	}
	// So is whether its Oh My Pi starts under an id the runtime chose (trades): prepare chose one
	// where the configuration trades, and a launch that keeps a pod that trades nothing drops it
	// here, once, so each reader of l.omp reads it alone (ompInputs), save agentArgv's first case,
	// which owns a resume of a session the claim records with no file (spec.ResumeSession) as the
	// one word `--resume=<id>` and needs no l.omp.resume. A launch that resumes by id, with no id
	// Oh My Pi can read as one, is refused here, before anything of the pod is touched, and a
	// launch that trades nothing resumes by its file as before (ompResumeRefusal).
	if !l.trades(r) {
		l.omp = ompInputs{}
	}
	if err := l.ompResumeRefusal(); err != nil {
		return runtime.Locator{}, fmt.Errorf("launch %s: %w", spec.Claim, err)
	}
	if installing && replace {
		// Replaced, a controller pod built on another image included: the fresh pod comes up on
		// the configured image, whose plugins are already current, so nothing is installed into it.
		l.spec.Plugins = nil
	}
	taken := r.launchTaken(bounded, l, s, pod, kind, replacement, took, live)
	if replace {
		// The daemon records what the replacement is about to take before anything takes it
		// (Options.LaunchTakes), so a launch, or a daemon, that stops once the disk is taken
		// still leaves the daemon its word of it (GPT-6.1 Sol's points 1 and 2 on #5285). A
		// record that cannot be written fails the launch, which then takes nothing.
		if taken != nil && r.launchTakes != nil {
			if err := r.launchTakes(bounded, *taken); err != nil {
				return fail("record what its replacement takes", err)
			}
		}
		switch {
		case live:
			suspended, err := r.suspendDisplacing(bounded, s, pod, kind)
			if err != nil {
				return fail("suspend its sandbox", err)
			}
			// The patch's own copy, which carries the annotation naming the replaced pod: a
			// launch that replaces the Sandbox (replacement) reads it from here onto the Sandbox
			// it creates (replaceSupersededSandbox).
			s = suspended
		case s.mode() != modeSuspended:
			if s, err = r.suspendRecordingEnd(bounded, s, pod); err != nil {
				return fail("suspend its sandbox", err)
			}
		default:
			// A Sandbox already Suspended takes no suspension patch that could carry the reset
			// mark, so a launch that resets its kept volume for the pod's fault writes the mark in
			// a patch of its own (suspendOver), before it waits the pod out and deletes the
			// Sandbox. A launch that stops before that delete thus leaves the reset to the next
			// launch. That patch ends no pod and names nothing beside the mark, and suspendOver
			// records nothing for a Sandbox already Suspended.
			if s, err = r.suspendOver(bounded, s, pod, daemonEnd{}); err != nil {
				return fail("mark its kept volume for the reset", err)
			}
		}
		old, err := r.awaitPodGone(bounded, s, replacement == "")
		if err != nil {
			return fail("wait out its previous pod", err)
		}
		if replacement != "" {
			if s, err = r.replaceSupersededSandbox(bounded, l, s, replacement); err != nil {
				return fail("replace its sandbox ("+string(replacement)+")", err)
			}
		}
		// The daemon is told once the act is made and confirmed: the pod gone, and, where the act
		// takes the kept volume, the Sandbox that owned it gone, which deleteStoredSandbox waits
		// for (GPT-6.1 Sol's point 4 on #5285 at fa9deb04). A launch that stops before then leaves
		// the record the daemon wrote, which a sweep finishes or keeps from what the API server holds
		// of the act's target (ReadAct).
		if taken != nil && r.launchTook != nil {
			r.launchTook(ctx, *taken)
		}
		if s.Annotations[secretsReleasedAnnotation] != "" {
			if s, err = r.annotate(bounded, s, map[string]*string{secretsReleasedAnnotation: nil}); err != nil {
				return fail("remove the release's record that its secrets are deleted", err)
			}
			r.forgetTaken(s.Name)
		}
		if err := l.kind.provision(bounded, r, &l, s); err != nil {
			return runtime.Locator{}, fmt.Errorf("launch %s: %w", spec.Claim, boundRanOut(ctx, bounded, tryBound, err))
		}
		// The role Secret of each slot the old pod's template names that the new pod's roles lack,
		// whatever added it (sandboxRoles), goes before the template that names it does: once the new
		// template is written, no read of the Sandbox names that role again, and a kept volume's
		// Sandbox outlives its pod (deleteRoleSecrets).
		dropped := slices.DeleteFunc(templateRoles(s), func(role claim.Role) bool { return slices.Contains(l.roles, role) })
		if err := r.deleteRoleSecrets(bounded, s, dropped); err != nil {
			return fail("delete the Secrets of the roles its new pod drops", err)
		}
		if err := r.writeLauncherSecrets(bounded, s, &l); err != nil {
			return fail("write its launcher secrets", err)
		}
		template := r.podTemplate(l)
		running, err := r.patch(bounded, s,
			jsonPatchOp{Op: "add", Path: "/spec/podTemplate", Value: template},
			jsonPatchOp{Op: "add", Path: "/spec/operatingMode", Value: modeRunning},
		)
		if err != nil {
			r.suspendFailedLaunch(ctx, spec.Claim, s)
			return fail("set its sandbox running", err)
		}
		pod, err = r.awaitNewPod(bounded, running, old)
		if err != nil {
			r.suspendFailedLaunch(ctx, spec.Claim, s)
			return fail("wait for its new pod", err)
		}
		s = running
		if err := r.bindLauncherSecrets(bounded, s, l.roles, string(pod.UID)); err != nil {
			return fail("bind its role launchers to the new pod", err)
		}
	}
	loc := r.locatorFor(spec.Claim, spec.Role, pod.UID, spec.Generation)
	// The start bound is read from the Sandbox the launch ends on: after a replacement of another
	// disk shape (replaceSupersededSandbox), the new Sandbox whose volume the pod mounts.
	ended, deadline, err := r.awaitRoleLauncher(bounded, loc, r.startBound(s))
	if err != nil {
		return fail("wait for its role launcher", err)
	}
	starting, cancel := r.clock.WithDeadline(bounded, deadline.Add(r.terminationGrace))
	defer cancel()
	if ended {
		// The pod this launch waited on has ended — gone, replaced, terminal, or its init container
		// failed — so no role could start in it. Return its recorded pod: the supervisor's next
		// probe reads that pod's own end, which says what happened, rather than this launch being
		// charged a launcher timeout that end explains.
		r.join(loc)
		return loc, nil
	}
	// A session named by its id alone goes only to a launcher whose hello said it can look the id
	// up (launchers.resumesBySession). Any other would ignore the id and start Oh My Pi on the
	// argv's bare `--resume=<id>`, a launch the supervisor built as a lookup by the launcher and
	// not as the agent's own (ResumeByAgent), whose prompt says the workspace may have been
	// recreated. So the launch ends here, answering runtime.ErrSessionLookupUnavailable, which the
	// supervisor follows in the same try with a Resume that has the agent resolve the id. It ends
	// before anything is done in the pod: no earlier generation is stopped, no address is recorded,
	// no leak check is sent, and no start, so there is no issued child to stop
	// (stopIssuedChild). A spec with ResumeByAgent is held to nothing here: it names no
	// session to the launcher (launcherCommand), so any launcher the pod has can start it.
	if spec.ResumeSession != "" && !spec.ResumeByAgent && !r.launchers.resumesBySession(spec.Claim, loc.Sandbox.PodUID) {
		return fail("resume session "+spec.ResumeSession+" by its id", fmt.Errorf(
			"sandbox %s's pod %s: its launcher has not said in its hello that it can look a session up by its id, so it was sent nothing: %w",
			loc.Sandbox.Name, loc.Sandbox.PodUID, runtime.ErrSessionLookupUnavailable))
	}
	// A launcher still running an earlier generation of this role runs a process the supervisor has
	// already given up on: it is stopped before the new generation starts, so two generations of a
	// role never run side by side.
	if state, connected := r.launchers.state(spec.Claim, string(pod.UID)); connected && state.Child != nil && state.Child.Generation < spec.Generation {
		stale := state.Child.Generation
		if err := r.launchers.stop(starting, spec.Claim, string(pod.UID), r.stopFrame(stale)); err != nil {
			return fail(fmt.Sprintf("stop its earlier generation %d", stale), err)
		}
	}
	// Whether the start carries a Dispatch token is the launch's own decision (prepare's bearer,
	// dispatchCredential's transition token), recorded with the generation's addresses so a
	// restarted daemon counts it too (Runtime.DispatchTokens).
	carried := l.secrets[dispatchTokenKey] != ""
	if err := r.recordAddresses(starting, s, launcherOf(l.slot()), spec.Generation, l.enrolls(r), carried); err != nil {
		return fail("record the addresses its generation is handed", err)
	}
	// The check's digest is decided against the exact launcher's served tarball. For a kept pod
	// whose template records none, record that digest only after the launcher that will receive
	// the push has connected, then tell this generation that same digest. A launcher replacement
	// during that sequence refuses this launch before its Start frame goes out; the retry makes the
	// decision for the replacement session.
	session, err := r.launchers.serveLeakCheck(starting, spec.Claim, string(pod.UID),
		func(_ *launcherSession, served leakguard.Served) (string, error) {
			if l.kept == nil || l.kept.recorded {
				return l.leakChecker(r), nil
			}
			if err := r.recordLeakCheckPushed(starting, s, string(pod.UID), served.ManifestSHA256); err != nil {
				return "", err
			}
			l.kept.checker, l.kept.recorded = served.ManifestSHA256, true
			return l.leakChecker(r), nil
		},
	)
	if err != nil {
		return fail("serve the shared public leak check", err)
	}
	// Write the kept pod's slot credential and hold off the refresher until the start is answered.
	if !replace {
		credential, release, err := r.writeLaunchCredential(starting, pod, l, session.credentialWait, deadline)
		defer release()
		if err != nil {
			return runtime.Locator{}, fmt.Errorf("launch %s: %w", spec.Claim, boundRanOut(ctx, bounded, tryBound, err))
		}
		l.gitHubCredential = credential
	}
	// The start sent carries what this launch learned from the cluster since prepare measured it,
	// so it is measured again here: a frame no launcher reads is refused as the prompt it is, which
	// supervise charges nothing, rather than failing in the writer as a charged launch failure.
	command := launcherCommand(l, r)
	if err := l.checkStartFrame(command); err != nil {
		return fail("measure its start frame", err)
	}
	// A pod of a kept volume is recorded with that volume before the role's start
	// (recordKeptPod). A record the store could not write refuses this launch before its Start
	// frame goes out, as the leak check's refusal does, so no role runs in a pod of a kept volume
	// the issue's update round has no record of; nothing was issued, so nothing is stopped.
	if err := r.launchers.recordKeptPod(starting, session); err != nil {
		return fail("record its pod with its kept volume", err)
	}
	if err := r.launchers.start(starting, spec.Claim, session, command); err != nil {
		return fail("start through its authenticated launcher", errors.Join(err, r.stopIssuedChild(ctx, spec.Claim, string(pod.UID), spec.Generation, err)))
	}
	// A launch that keeps a pod lacking an entry a launch building the pod now would tell its role
	// says so once its start is sent, in one line naming every entry it left out, whatever its
	// source (keptPod.leftOut): the role runs without them until the pod is replaced. A launch
	// that builds its pod, or leaves nothing out, writes no such line, and nor does one that fails
	// before its start.
	if l.kept != nil && len(l.kept.leftOut) > 0 {
		r.log.Warn("sandbox runtime: the pod this launch keeps cannot be shown to hold these settings overlays, so its role starts without them until the pod is replaced",
			"issue", spec.Issue, "role", spec.Role, "generation", spec.Generation, "pod", pod.UID,
			"leftOut", l.kept.leftOut, "notCarried", l.kept.notCarried, "record", l.kept.overlaysRecord)
	}
	r.nameSession(loc, l)
	r.launchedDispatchToken(loc, carried)
	r.join(loc)
	return loc, nil
}

// livePod is whether pod is the live pod of the Sandbox read as s, by the one reading a launch
// keeps a pod by (podLiveness): live, and not stuck past its start bound. A launch keeps no other
// pod, and replaces only a live one by ending the roles in it (suspendOver, displacing).
// PodLacks and PodSlotsDrift answer only for a live pod (livePodOf).
func (r *Runtime) livePod(s *sandbox, pod *corev1.Pod) bool {
	l := r.podLiveness(pod, s.UID, s.mode() == modeSuspended, ownsKeptVolume(s))
	return l.live && !l.stuck
}

// launchTaken is what a launch's own replacement of an issue pod a round covers takes (R7 of
// #5285), for the daemon's record and word of it (Options.LaunchTakes,
// LaunchTook), or nil where the launch takes no disk the daemon is to be told of: took is "" (the
// launch keeps the pod), or kind is a round's own replacement (roundReplacement, which the daemon
// makes and tells of itself). Each replacement has an operation identity of its own
// (runtime.TakenPod.Operation). Which disk it takes is what decides the rest (GPT-6.1 Sol's point 3
// on #5285 at 0259f8af, and its point 4 at fa9deb04):
//
//   - A Sandbox that is suspended, or that runs no pod of its own, has no pod for the launch to
//     take; what it can still hold is a volume it owns, which only a replacement of the Sandbox
//     deletes (replacement, a change of the disk shape or a kept volume's reset). Such a launch
//     takes that volume (runtime.TakesVolume, the Sandbox's uid its target), and no process runs
//     to read it, so it says no read could be made. It names the pod only where the Sandbox still
//     owns one: the pod a Sandbox names as displaced may be a pod of the Sandbox it replaced, which
//     never used this volume (the Legion reviewer's minor point 4). A launch that replaces no
//     Sandbox, or a Sandbox that owns no volume, takes nothing.
//   - A pod of the Sandbox's own takes its disk with it, unless the launch keeps the issue's volume
//     and its Sandbox (keepsVolume, replacement ""): the pod (runtime.TakesPod, the pod's uid its
//     target), or, where the launch replaces a Sandbox that owns a volume, that volume
//     (runtime.TakesVolume, the Sandbox's uid its target) with the pod (runtime.TakenPod.WithPod),
//     so that the finish of the act takes the records of the pod's own acts with it. A launcher of
//     the pod reads the issue's
//     workspace first (launcherWorkspaceWork): any launcher connected and authenticated for that
//     pod that says it reads a workspace, whatever the bindings of the other roles say. The read
//     leaves out the merged heads the launch's spec carries (runtime.SpawnSpec.MergedHeads) and
//     their ancestors, so the daemon is not told it took a merged pull request's final head as
//     work. The read
//     runs under the pod's launch turn, which it does not take: no turn voids it, and the launch
//     waits for nothing else. A read with no such launcher fails, and the daemon is told so. A pod
//     that is not live (live false) has no process in it to read, and no read is made.
func (r *Runtime) launchTaken(ctx context.Context, l launch, s *sandbox, pod *corev1.Pod, kind replacementKind,
	replacement sandboxReplacement, took string, live bool) *runtime.TakenPod {
	if took == "" || kind == roundReplacement {
		return nil
	}
	ownsVolume := len(s.Spec.VolumeClaimTemplates) > 0
	if s.mode() == modeSuspended || !ownedBy(pod, s.UID) {
		if replacement == "" || !ownsVolume {
			return nil
		}
		taken := &runtime.TakenPod{Operation: uuid.NewString(), Claim: l.spec.Claim, Issue: l.spec.Issue,
			Why: "the launch replaces the issue's Sandbox and the volume it keeps (" + string(replacement) + ")",
			Act: runtime.VolumeAct(string(s.UID)),
			Err: errors.New("the issue's Sandbox runs no live pod, so no process can read the workspace on its volume")}
		if ownedBy(pod, s.UID) {
			taken.PodUID = string(pod.UID)
			taken.Repository = fetchRepositoryName(pod)
		}
		return taken
	}
	if l.keepsVolume() && replacement == "" {
		return nil
	}
	taken := &runtime.TakenPod{Operation: uuid.NewString(), Claim: l.spec.Claim, Issue: l.spec.Issue, PodUID: string(pod.UID), Why: took,
		Act: runtime.PodAct(string(pod.UID)), Repository: fetchRepositoryName(pod)}
	if replacement != "" && ownsVolume {
		// The launch deletes the Sandbox, and the volume with it, over the Sandbox's own pod, which
		// goes with them (runtime.TakenPod.WithPod).
		taken.Act, taken.WithPod = runtime.VolumeAct(string(s.UID)), true
	}
	if !live {
		taken.Err = errors.New("the pod is not live, so no process in it can read the workspace")
		return taken
	}
	taken.Work, taken.Err = r.launcherWorkspaceWork(ctx, l.spec.Issue, string(pod.UID), false, l.spec.MergedHeads)
	return taken
}

// keptBy is what the live pod podUID of the Sandbox read as s was built with, for the role l starts
// in it: the enrollment decision for that role in that pod (enrollsIn, which reads the broker's
// volumes the pod carries), the settings overlays its role is told there and the arms it runs in
// (keptOverlays: the entries the pod's record holds, or for a pod with no record the
// configuration's, then the files of its unit's arms, each where the pod can be shown to hold
// it), and the leak check digest the pod records (recordedLeakChecker: its template's, else the
// one this daemon pushed into it, the one its install hashes to). A launch that keeps such a pod
// builds its start command from these rather than adding settings the pod cannot carry
// (launcherCommand, roleOperatorEnv, mainEnvironment). The role
// works without what the pod lacks — until a release of the pod where its drift only drains, or
// its update round where a kind of it breaks, whose update message (supervise.UpdateTask) it can
// do and answer — where a start naming what its pod cannot carry would refuse to run at all
// (keptPod, INFRA-484).
// The same enrollment decision writes the generation's address record (recordAddresses), so the
// record says what the start said.
//
// It reads the Sandbox's stored pod template, the build of the pod the controller made from it,
// and not the pod-shape annotation (podShapeAnnotation), which records the configuration the pod
// was built from rather than what its container holds, and which a pod created before the
// annotation existed does not carry. readable is false when the template
// holds no container for the role — a template of another shape, or one this daemon cannot read:
// the daemon then cannot tell what the pod carries, and relaunch replaces the pod.
//
// The pod's settings overlays record (settingsOverlaysAnnotation) is read here and nowhere else,
// once for the launch, and what the launch tells from it is on the answer for every later reader
// (keptPod.told, launch.overlays). A record that cannot be read for the role never makes readable
// false (keptOverlays): no pod is replaced for its record.
func (r *Runtime) keptBy(s *sandbox, podUID string, l launch) (keptPod, bool) {
	spec := s.Spec.PodTemplate.Spec
	seen, readable := roleMounts(spec, l.spec.Role)
	if !readable {
		return keptPod{}, false
	}
	checker, recorded := recordedLeakChecker(s.Spec.PodTemplate.Metadata.Annotations, s.Annotations, podUID)
	kept := keptPod{enrolled: r.enrollsIn(&spec, l.spec.Role), trades: r.tradesIn(&spec, l.spec.Role),
		checker: checker, recorded: recorded}
	r.keptOverlays(&kept, s, podUID, seen, l)
	return kept, true
}

// overlayEntry is one PI_CONFIG_FILES entry a launch that keeps a pod decides on (keptOverlays):
// file, and source, the key that names it, by which the launch names an entry it leaves out
// (keptPod.leftOut): operatorOverlaysSource, `role_config_files.<role>`, the key an arm's overlays
// stand under (armOverlaysField), or recordedOverlaySource. inRecord is whether the pod's record
// holds the entry, which is what tells one the daemon cannot see (overlayAnswer.told).
type overlayEntry struct {
	source, file string
	inRecord     bool
}

const (
	// operatorOverlaysSource names an entry of the operator's own PI_CONFIG_FILES
	// (runtime.kubernetes.pod env).
	operatorOverlaysSource = "pod.env " + settingsOverlays
	// recordedOverlaySource names an entry of a pod's record that the configuration no longer
	// names for the role, among the operator's entries or the role's own.
	recordedOverlaySource = "recorded"
	// overlayNotRecorded is why a launch that keeps a pod with a record leaves out an entry the
	// configuration names and the record does not: the role is told the entries the pod was made
	// for until the pod is replaced, so the entry is not told even where the pod holds a file at
	// it.
	overlayNotRecorded = "not in the pod's record"
)

// keptOverlays decides, once for the launch l that keeps the pod podUID of the Sandbox read as s,
// which settings overlays l's role is told in that pod, and writes the answer on kept: told,
// carried, leftOut, notCarried and overlaysRecord. seen are the mounts of the stored template's
// container for the role, as the role sees them (roleMounts).
//
// The candidates are the entries the pod was made for. A pod whose template carries a record
// holding the role (recordedOverlays) offers the role's recorded entries, the operator's and then
// its own, in the recorded order, whatever the configuration names now: an entry the
// configuration gained since is no candidate, and one it renamed or dropped still is. A pod with
// no record, made before the record existed, offers the configuration's entries as they read now,
// the operator's (operatorOverlays) and then the role's own (role_config_files), in that order.
// So does a pod whose record does not decode or holds no key for the role, which is logged once,
// naming the Sandbox and the pod. Either list is followed by the files of the arms l's unit was
// drawn into (runtime.SpawnSpec.Variants), each arm's in its own order.
//
// Each candidate is told where the pod can be shown to hold it. The held test reads the stored
// template (overlayHolding), and its answer decides together with whether the pod's record holds
// the entry (overlayAnswer.told), as a recorded entry of the role's or as an arm's file among the
// record's arms: only the record tells an entry under a mount whose content the template does not
// show. An arm is carried only where every one of its files is told.
//
// leftOut is everything the launch does not tell out of two lists, each file once: the
// candidates, each with the held test's reason, and the entries a launch building a pod now would
// tell this role — the configuration's operator entries, the role's own and the files of those
// arms — of which one that is no candidate is left out as overlayNotRecorded. So an entry added
// since a recorded pod was made, a renamed overlay's new path and an arm whose mount the pod lacks
// are each named. A changed order names nothing, and neither does a recorded entry the
// configuration dropped that the role is still told.
func (r *Runtime) keptOverlays(kept *keptPod, s *sandbox, podUID string, seen []corev1.VolumeMount, l launch) {
	role := l.spec.Role
	operator, own := r.operatorOverlays(), r.roleConfigFiles[role]
	configured := make([]overlayEntry, 0, len(operator)+len(own))
	for _, file := range operator {
		configured = append(configured, overlayEntry{source: operatorOverlaysSource, file: file})
	}
	for _, file := range own {
		configured = append(configured, overlayEntry{source: "role_config_files." + string(role), file: file})
	}
	recorded, arms, state, err := recordedOverlays(s.Spec.PodTemplate.Metadata.Annotations, role)
	if err != nil {
		r.log.Warn("sandbox runtime: the settings overlays record of the pod this launch keeps cannot be read for its role; the role is told the configuration's entries that the pod can be shown to hold, as in a pod made before the record",
			"sandbox", s.Name, "pod", podUID, "role", role, "error", err)
	}
	kept.overlaysRecord = state
	candidates := configured
	if state == overlaysRecorded {
		candidates = make([]overlayEntry, 0, len(recorded.Operator)+len(recorded.Own))
		for _, files := range [2][]string{recorded.Operator, recorded.Own} {
			for _, file := range files {
				source := recordedOverlaySource
				if at := slices.IndexFunc(configured, func(named overlayEntry) bool { return named.file == file }); at >= 0 {
					source = configured[at].source
				}
				candidates = append(candidates, overlayEntry{source: source, file: file, inRecord: true})
			}
		}
	}
	volumes := s.Spec.PodTemplate.Spec.Volumes
	// left are the files of leftOut, which names each file once.
	var left []string
	leave := func(entry overlayEntry, why string) {
		if slices.Contains(left, entry.file) {
			return
		}
		left = append(left, entry.file)
		kept.leftOut = append(kept.leftOut, entry.source+" "+entry.file+": "+why)
	}
	tell := func(entry overlayEntry) bool {
		told, why := r.overlayHolding(seen, volumes, entry.file).told(entry.inRecord)
		if !told {
			leave(entry, why)
			return false
		}
		kept.told = append(kept.told, entry.file)
		return true
	}
	for _, entry := range candidates {
		tell(entry)
	}
	for _, variant := range l.spec.Variants {
		field, whole := armOverlaysField(variant), true
		for _, file := range variant.ConfigFiles {
			whole = tell(overlayEntry{source: field, file: file, inRecord: state == overlaysRecorded && slices.Contains(arms, file)}) && whole
		}
		if whole {
			kept.carried = append(kept.carried, variant)
		} else {
			kept.notCarried = append(kept.notCarried, variant.Experiment+"/"+variant.Name)
		}
	}
	for _, entry := range configured {
		if !slices.Contains(kept.told, entry.file) {
			leave(entry, overlayNotRecorded)
		}
	}
}

// armOverlaysField is the key the operator wrote variant's overlays under, as a drift of one of
// them (movedRoleOverlays) and a kept launch that leaves one out (keptOverlays) name it:
// memoryOverlayField for the `memory` block's own arm (runtime.Variant.MemoryBlock), else the
// arm's own ConfigFilesField. Every arm a launch or the runtime is handed carries both, as
// config.Project.ExperimentsDeclared sets them.
func armOverlaysField(variant runtime.Variant) string {
	if variant.MemoryBlock {
		return memoryOverlayField
	}
	return variant.ConfigFilesField
}

// dispatchCredential settles, under dispatch_token_broker, the Dispatch credential l's generation
// carries, once relaunch knows whether l keeps pod, the live pod it found (l.kept), whose name is
// its Sandbox's (l.name). prepare gave no launch a Dispatch token under the setting. A launch whose
// pod carries an exchange identity — every pod a launch builds, since configure takes the setting
// only beside an exchange audience, and a kept pod built with that identity — keeps none, and its
// role trades the identity for a token of its own (launch.brokersDispatch,
// DISPATCH_TOKEN_BROKER). A launch that keeps a pod built before the identity has none to trade
// until the pod's update round replaces the pod (keptPod.trades), so it carries the transition
// token as a launch carries the bearer without the setting, the role reading it through
// DISPATCH_TOKEN_FILE; with no transition token named, the launch is refused
// (dispatchAwaitsPodRound) with runtime.AwaitingPodRound, which is runtime.ErrAwaitingPodRound
// naming the pod, and the supervisor
// waits for that round, charging nothing. The refusal names the pod by the locator this launch's
// process in it would have had (locatorFor). The supervisor keeps that locator on the claim, and
// the round opens over the pod and replaces it through that locator where no claim records a
// process there. A launch never replaces a pod a round covers, and the controller's pod, which no
// round covers, is never kept without the identity: its launch replaces it for that drift
// (movedInPod).
//
// A launch that carries the transition token is counted, and logged naming the claim, the pod and
// both counts, once its start is sent (launchedDispatchToken): those are the launches a deployment
// waits out before it removes dispatch_token_transition_file, and a launch that fails before its
// start never handed its role the token.
//
// pod is read only for a launch that keeps it, which is a launch that found it live: a launch
// that replaces its pod, or finds none, trades the identity the pod it builds carries.
func (r *Runtime) dispatchCredential(l *launch, pod *corev1.Pod) error {
	trades := l.trades(r)
	if r.dispatchAwaitsPodRound(trades) {
		return r.awaitingPodRound(l, pod, "dispatch_token_transition_file is not set")
	}
	if r.dispatch.Broker && !trades {
		l.secrets[dispatchTokenKey] = r.dispatch.Transition
	}
	return nil
}

// awaitsPodRound is whether a launch into a pod that trades as trades says (tradesIn) is refused
// until the pod's update round replaces it: the pod carries no identity the exchange trades, and
// its role would then hold no credential it needs, for Dispatch where the deployment sets
// dispatch_token_broker and names no dispatch_token_transition_file (dispatchAwaitsPodRound), or
// for the listener where the daemon holds no Envoy bearer (listenerAwaitsPodRound). It is the one
// statement of that condition. dispatchCredential and listenerCredential refuse a launch on its
// two parts, and PodDrift marks a drift of the pod's exchange identity as one that breaks the pod
// on it, read of the live pod for the claim's role, so the refusal and the mark cannot come apart.
func (r *Runtime) awaitsPodRound(trades bool) bool {
	return r.dispatchAwaitsPodRound(trades) || r.listenerAwaitsPodRound(trades)
}

// dispatchAwaitsPodRound is awaitsPodRound's Dispatch part: the deployment sets
// dispatch_token_broker, names no dispatch_token_transition_file, and the pod carries no identity
// the exchange trades.
func (r *Runtime) dispatchAwaitsPodRound(trades bool) bool {
	return r.dispatch.Broker && r.dispatch.Transition == "" && !trades
}

// listenerAwaitsPodRound is awaitsPodRound's listener part: the daemon holds no Envoy bearer
// (Options.ListenerBroker), and the pod carries no identity the exchange trades.
func (r *Runtime) listenerAwaitsPodRound(trades bool) bool {
	return r.listenerBroker && !trades
}

// reviewerAwaitsFloor refuses l, a reviewer's launch that keeps pod, the live pod of s, where s's
// template records a daemon below the contract floor as the pod's maker (floorDrift): such a pod
// runs a role-init and a launcher that make no reviewer's own clone (workspace.ProvisionReviewClone),
// so the reviewer starts only in the pod that replaces it. The refusal is runtime.AwaitingPodRound
// naming the pod by the locator this launch's process in it would have had (locatorFor), as
// dispatchCredential's is: the supervisor waits for the pod's update round, charging nothing, and
// the round, which the floor's drift opens over the pod and which the daemon opens at once for a
// reviewer that waits on it (internal/daemon's reviewer_pod.go), replaces the pod through that
// locator where no claim records a process there. Every other role keeps the pod until its round,
// and nil answers every launch of another role and every pod at or above the floor.
func (r *Runtime) reviewerAwaitsFloor(l launch, s *sandbox, pod *corev1.Pod) error {
	if l.spec.Role != claim.RoleReviewer {
		return nil
	}
	reason, below := r.floorDrift(s.Spec.PodTemplate.Metadata.Annotations)
	if !below {
		return nil
	}
	return fmt.Errorf("launch %s: %w", l.spec.Claim, &runtime.AwaitingPodRound{
		Pod: r.locatorFor(l.spec.Claim, l.spec.Role, pod.UID, l.spec.Generation),
		Reason: fmt.Sprintf("a reviewer starts only in a pod at or above the contract floor, and pod %s was made at %s; its update round replaces it",
			l.name, reason.Text),
	})
}

// listenerCredential refuses a launch whose role would have no credential for the Envoy listener.
// Where the daemon holds no Envoy bearer (Options.ListenerBroker), no launch carries ENVOY_TOKEN,
// and each role trades its pod's exchange identity for a broker token of its own; a launch that
// keeps a pod built before that identity (keptPod.trades) has neither, so its role could reach the
// listener for nothing until the pod's update round replaced the pod. It is refused with
// runtime.AwaitingPodRound naming the pod, before anything of the pod is touched, and the
// supervisor waits for that round, charging nothing, as dispatchCredential's refusal is waited out.
// There is no transition token for the listener: a deployment that cannot wait for its rounds
// keeps envoy_token_file until every pod carries the identity. As with dispatchCredential, pod is
// read only for a launch that keeps it, and the controller's pod is never kept without the
// identity.
func (r *Runtime) listenerCredential(l *launch, pod *corev1.Pod) error {
	if !r.listenerAwaitsPodRound(l.trades(r)) {
		return nil
	}
	return r.awaitingPodRound(l, pod, "envoy_token_file is not set, so its role would hold no credential for the Envoy listener")
}

// awaitingPodRound is the refusal of a launch that keeps pod, which carries no exchange identity,
// where its role would hold no credential for want of one: runtime.AwaitingPodRound, naming the pod
// by the locator this launch's process in it would have had (locatorFor), and why the identity is
// missed (missing) (dispatchCredential, listenerCredential).
func (r *Runtime) awaitingPodRound(l *launch, pod *corev1.Pod, missing string) error {
	return fmt.Errorf("launch %s: %w", l.spec.Claim, &runtime.AwaitingPodRound{
		Pod:    r.locatorFor(l.spec.Claim, l.spec.Role, pod.UID, l.spec.Generation),
		Reason: fmt.Sprintf("pod %s carries no exchange identity and %s; its update round replaces it", l.name, missing),
	})
}

// stopIssuedChild stops generation of token's launcher in podUID after its Start returned startErr,
// unless the launcher answered that Start with a refusal (startRefusal), which started nothing. A
// launch whose shared public leak check could not be installed never reaches it: serveLeakCheck
// refuses that launch before its Start is built. Nor does a launch whose pod of a kept volume the
// store could not record: recordKeptPod refuses it before its Start is sent
// (runtime.KeptPodUnrecorded).
// Any other error leaves the Start's outcome unknown: the launcher may have received it and begun
// the generation while its answer was still on its way. The Stop travels after the Start on the
// same connection, so the launcher handles it once it has handled the Start. It runs with its own
// bound, since the start's own deadline may be what ended it.
func (r *Runtime) stopIssuedChild(ctx context.Context, token claim.Token, podUID string, generation uint64, startErr error) error {
	var refused startRefusal
	if errors.As(startErr, &refused) {
		return nil
	}
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.bootTimeout+r.terminationGrace)
	defer cancel()
	if err := r.launchers.stop(stopping, token, podUID, r.stopFrame(generation)); err != nil {
		return fmt.Errorf("stop generation %d, which its unanswered Start may have begun: %w", generation, err)
	}
	return nil
}

// boundRanOut is err with a note that the launch try's bound ran out, when it did: the bounded
// context has ended while the caller's own, parent, is alive, and err is a deadline exceeded. Any
// other err is returned as it is — a step's own deadline (apiTimeout's call, the start frame's
// grace), or the caller's context ending, which the supervisor tells apart by that context's own
// error and charges nothing.
func boundRanOut(parent, bounded context.Context, bound time.Duration, err error) error {
	if bounded.Err() != nil && parent.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w (the launch try's bound of %s ran out)", err, bound)
	}
	return err
}

// relaunchCalls is the most bounded calls one replacing launch try makes between its waits —
// client requests, each bounded by apiTimeout once the limiter lets it go (requestConfig), the
// mints bounded by call, and the store reads and launcher frames bounded by their context alone,
// the try's — counted generously, every retry and rare branch included, since the bound they size
// (launchBound) must never be shorter than a legitimate try. Per try (relaunchPodCalls):
// ensureSandbox's Get, its Create or relabel patch and that relabel's store read, and for a Sandbox
// being deleted the wait's last Get, past its deadline, and the Get and Create after it (6); the
// suspension patch, or for a Sandbox already Suspended the patch of the reset mark, which a try
// sends in its place (1); the Get of the pod the store does not yet hold, which the relabel's or
// the suspension's record of the daemon's end makes before its patch where the pod store lags the
// API (meanToEndPodOf), once a try at most, since the relabel leaves the Sandbox Suspended and the
// patch of a Sandbox already Suspended records nothing (1); awaitPodGone's confirming Get, which
// may begin just before its deadline (1); provision's token mint and its Secret upsert's Get,
// Delete and Create (4), and its repository cache's ensure (cacheEnsureCalls); the Running patch
// (1); awaitNewPod's confirming Get, which may begin just before its deadline too (1); the stop of
// an earlier generation (1); the address record patch (1); the Start frame (1) — 18, the cache's
// ensure apart.
// A try that replaces its Sandbox for another disk shape or a reset of its kept volume
// (replaceSupersededSandbox) still spends two calls more, and so sets the count at 20: its
// deleteStoredSandbox Get; deleteSandbox's Get of the pod before its delete (meanToEndPodOf),
// which it makes every time, since the store holds no pod once awaitPodGone has seen it go; the
// fenced Delete, awaitSandboxDeleted's confirming Get and the Create (5) against the 3 of the 6
// above that ensureSandbox's wait for a Sandbox being deleted spends.
// That try never takes that wait: a Sandbox that ensureSandbox waited out is gone, and the one it
// creates in its place already has the disk shape that the launch renders (sandboxManifest),
// carries no reset mark and has no pod, so the launch does not replace it.
// A try that keeps a Sandbox that a release kept sends one patch more, which removes the
// release's record that the Secrets are deleted (secretsReleasedAnnotation, annotate).
// Only a try that does not replace its Sandbox sends it, because the Sandbox that a replacement
// creates carries no record. And only a try whose Sandbox ensureSandbox found standing sends it,
// for the same reason, so that try never spends the 3 calls of the wait for a Sandbox being
// deleted. It thus spends 16 calls at the most, the cache's ensure apart, under the 20.
// Per launcher role of the pod (relaunchRoleCalls, times roles, the runtime's configured issue
// roles: Legion's six and each role the deployment defines): launcherBound's Secret Get (1);
// writeLauncherSecrets' credential mint and its upsert's Get, Delete and Create (4);
// bindLauncherSecrets' Get and Update, and both again on a conflict (4). The count is of the
// configured roles alone. A pod built with a role the deployment has since dropped spends two
// calls more for each such role, beyond this bound: launcherBound's Get of its Secret, and, where
// the try replaces the pod, deleteRoleSecrets' Delete of it.
func relaunchCalls(roles int) int { return relaunchPodCalls + relaunchRoleCalls*roles }

const (
	relaunchPodCalls  = 20 + cacheEnsureCalls
	relaunchRoleCalls = 9
	// cacheEnsureCalls is one ensure of a repository's cache (ensureRepositoryCache) at its most:
	// ensureCacheSandbox's Get and Create, the Get after a Create that found the name taken, and
	// for a Sandbox being deleted the wait's last Get and the Get and Create after it (6);
	// writeCacheSecret's token mint, its Secret's Get, and its upsert's Get, Delete and Create (5);
	// reconcileCachePod's suspension patch, the Get of the pod the store does not yet hold that
	// suspend's record of the daemon's end makes before it (meanToEndPodOf), awaitPodGone's
	// confirming Get and the Running patch (4).
	cacheEnsureCalls = 15
)

// launchBound is the base of a try's bound (tryBound): the longest one launch try of a pod of its
// roles alone may run once it holds its pod's launch turn, from the
// runtime's boot timeout, the longest start bound any of its pods gets (startBound),
// ProvisionBound and termination grace (LaunchBound): the sum of a replacing try's waits —
// ensureSandbox's wait for a Sandbox being deleted, awaitPodGone and awaitNewPod, the boot timeout
// each; provision's waits on its repository's cache (cacheWaits); awaitRoleLauncher's backstop;
// the termination grace the start frame has past the launcher deadline — and of its relaunchCalls
// calls, for a pod of roles roles, at apiTimeout each.
func launchBound(bootTimeout, startBound, provisionBound, terminationGrace time.Duration, roles int) time.Duration {
	waits := 3*bootTimeout + cacheWaits(bootTimeout) + launcherBackstop(startBound, bootTimeout, provisionBound) + terminationGrace
	return waits + time.Duration(relaunchCalls(roles))*apiTimeout
}

// tryBound is the bound of one launch try of l once it holds its pod's launch turn (relaunch): the
// runtime's launchBound, which counts the calls of every role of its issue pods, and the calls of
// one more slot (relaunchRoleCalls) at apiTimeout for each slot of l's pod that is no role of its
// kind — an agent name of the issue's plan, or l's own claim's slot (issueSlots).
func (r *Runtime) tryBound(l launch) time.Duration {
	roles := l.kind.roles(r.issueRoles)
	extra := 0
	for _, slot := range l.roles {
		if !slices.Contains(roles, slot) {
			extra++
		}
	}
	return r.launchBound + time.Duration(relaunchRoleCalls*extra)*apiTimeout
}

// cacheWaits is the most a launch try's provision waits on its repository's cache: the cache's
// turn (lockPod on its Sandbox), which at most one other ensure holds ahead of it in the worst case
// — a launch of another of the repository's issues, or the sweep — with that ensure's two waits and
// its cacheEnsureCalls calls, since an ensure after it finds the cache made; then this try's own
// ensure's two waits, ensureCacheSandbox's for a cache Sandbox being deleted and
// reconcileCachePod's awaitPodGone; then awaitCacheService. Each wait is the boot timeout.
func cacheWaits(bootTimeout time.Duration) time.Duration {
	return 2*bootTimeout + time.Duration(cacheEnsureCalls)*apiTimeout + 2*bootTimeout + bootTimeout
}

// launcherBackstop is await's own budget for a role launcher's wait (awaitRoleLauncher), given the
// pod's start bound, the boot timeout and ProvisionBound: the wait first sees the pod provisioning
// within the start bound of its start or never, no launcher deadline lies past the boot timeout
// plus ProvisionBound from that first sight (launcherDeadline), and two recheck intervals more let
// the wait's own check end it first.
func launcherBackstop(start, boot, bound time.Duration) time.Duration {
	return start + boot + bound + 2*recheckInterval
}

// startBound is how long a launch gives s's pod to start, where it counts the boot timeout for
// every other pod: neverStarted counts it from the pod's creation, and awaitRoleLauncher from the
// start of its wait until it first sees the pod provisioning. A Sandbox that owns a kept volume
// (ownsKeptVolume) gets the kept-volume bound (keptVolumeBound, keptVolumeAttachWait), or the boot
// timeout where that is longer: its pod may wait on its node until the volume detaches from the
// node that held it and attaches to the pod's. Every other Sandbox, the controller's included,
// gets the boot timeout.
func (r *Runtime) startBound(s *sandbox) time.Duration {
	return r.startBoundFor(ownsKeptVolume(s))
}

// startBoundFor is startBound for a Sandbox that owns a kept volume where keptVolume is set, as the
// stored object says (storedOwnsKeptVolume) where no Sandbox is decoded.
func (r *Runtime) startBoundFor(keptVolume bool) time.Duration {
	if keptVolume {
		return max(r.bootTimeout, r.keptVolumeBound)
	}
	return r.bootTimeout
}

// awaitRoleLauncher waits until loc's role launcher has connected, reporting false, or loc's pod
// has ended, reporting true, and returns the deadline the wait stood at when it stopped. The
// launcher starts only once workspace-init has finished (the controller's pod has none). The steps
// whose duration follows the repository's size run in workspace-init: the fill's stream from the
// repository cache, which no clock ends while it keeps receiving
// (workspace.CacheStreamLowSpeedBytes), its transfers with their retries, the restarts the grace
// covers (initRestartGrace), the fill's jj steps and the issue's checkout. They may take up to
// ProvisionBound from workspace-init's start, a sum that counts no term for the commands which keep
// CommandTimeout (ProvisionBound, manifest.go). So until the wait first sees the pod provisioning
// (workspace-init running, or between those restarts: provisioning) it gives the pod start, the
// pod's start bound (startBound), which covers the image pull and, for a kept volume, the volume's
// move; from then on, the boot timeout from the last moment it saw the pod provisioning, never past
// the boot timeout plus ProvisionBound from the first (launcherDeadline). A pod that never
// provisions waits its start bound alone, and the failure names that bound.
func (r *Runtime) awaitRoleLauncher(ctx context.Context, loc runtime.Locator, start time.Duration) (bool, time.Time, error) {
	what := "role launcher " + string(loc.Claim)
	began := r.clock.Now()
	deadline := began.Add(start)
	var first time.Time
	ended := false
	// await's own budget is only a backstop (launcherBackstop). The check below runs at every
	// informer event and recheckInterval after each check began (await), and it ends the wait
	// before it extends the deadline, so the pod is first seen provisioning within the start bound
	// of the wait's start or never, and no deadline lies past the start bound, the boot timeout and
	// ProvisionBound from the wait's start.
	backstop := launcherBackstop(start, r.bootTimeout, r.ProvisionBound())
	err := r.await(ctx, backstop, what, func(context.Context) (bool, error) {
		view, err := r.view(loc.Sandbox.Name)
		if serverBusy(err) && r.clock.Now().Before(deadline) {
			// A store whose list or watch the API server answers overloaded is waited out within the
			// wait's deadline, as the launch's own requests are (resend): the informer lists and
			// watches again by itself.
			return false, nil
		}
		if err != nil {
			return false, err
		}
		_, initExit := failedInit(view.pod)
		if view.pod == nil || string(view.pod.UID) != loc.Sandbox.PodUID || terminal(view.pod) || initExit != nil {
			ended = true
			return true, nil
		}
		if _, ready := r.launchers.state(loc.Claim, loc.Sandbox.PodUID); ready {
			return true, nil
		}
		now := r.clock.Now()
		if !now.Before(deadline) {
			return false, fmt.Errorf("timed out after %s waiting for %s%s", deadline.Sub(began), what, r.stillFetching(view.pod))
		}
		if provisioning(view.pod) {
			if first.IsZero() {
				first = now
			}
			deadline = launcherDeadline(first, now, r.bootTimeout, r.ProvisionBound())
		}
		return false, nil
	})
	return ended, deadline, err
}

// launcherDeadline is when a wait for a role launcher gives up, having first seen its pod
// provisioning at first and last at last: the boot timeout after last, but no later than the boot
// timeout plus bound after first.
func launcherDeadline(first, last time.Time, boot, bound time.Duration) time.Time {
	deadline := last.Add(boot)
	if limit := first.Add(boot + bound); deadline.After(limit) {
		return limit
	}
	return deadline
}

// stillFetching is what a launch that gives up on pod says of it while workspace-init is still
// running, or coming back from one of the restarts the grace covers (initRestartGrace): with the
// state of the repository cache that fills the clone (fetchCacheState), since workspace-init's own
// failure, which names why it ran so long, has not come. Nothing for a pod past workspace-init.
func (r *Runtime) stillFetching(pod *corev1.Pod) string {
	status := initContainerStatus(pod, initContainer)
	if status == nil {
		return ""
	}
	doing := ""
	switch {
	case status.State.Running != nil:
		doing = " is still running"
	case initEnd(*status) != nil && startingAgain(pod, *status):
		doing = fmt.Sprintf(" is starting again, restarted %d times", status.RestartCount)
	default:
		return ""
	}
	return "; its " + initContainer + doing + r.fetchCacheState(pod)
}

// suspendFailedLaunch sets the Sandbox of a launch that failed once its Running patch was sent
// Suspended again. The patch may have been applied even when its answer was an error, and a pod the
// controller made later would run a valid token for a claim the supervisor counts as failed. It is
// not cancelled with the caller, and it is bounded by apiTimeout: it is part of the launch, so it
// waits out an API server answering it overloaded (resend), but no longer than that, so a daemon
// stop never waits a boot timeout on it. That bound is the suspension patch's alone, since the
// suspension sends no other request: its record of the daemon's end reads the pod store alone
// (daemonEnd.storeOnly, meanToEndStoredPodOf). Both callers reach it, in the usual case, with no
// pod in the store, so the API read the other acts make where the store lags (meanToEndPodOf)
// would come before the patch nearly every time, and a read slow to answer, or answered overloaded
// and sent again, could spend the bound and have the patch fail on it, leaving the Sandbox Running.
// A pod the store has not yet seen is the pod of a launch that failed before its role started,
// which no claim's locator names, so a record of its end would answer for no claim. A suspension
// that still fails is logged; the next relaunch suspends the Sandbox in any case.
//
// The suspension is sent as for a Running Sandbox, whatever s says, since the Running patch may
// have been applied, over the pod the store holds as it stands before the suspension
// (suspendOver). A pod that the patch made and whose init container failed on the kept volume for
// a cause local to it (volumeFault) thus leaves the reset mark (volumeResetAnnotation), as
// ReplacePod and the release leave it: the next launch reads no pod once the suspension has taken
// this one down, and it resets the volume on the mark. Every other failed launch sends the bare
// JSON patch of the mode alone (sendSuspended). Either way the daemon's end of a pod the store
// holds is recorded under daemonSuspendedAct, since this suspension names nothing beside the mode
// (daemonEnd).
func (r *Runtime) suspendFailedLaunch(ctx context.Context, token claim.Token, s *sandbox) {
	suspending, cancel := call(context.WithoutCancel(ctx))
	defer cancel()
	sent := *s
	sent.Spec.OperatingMode = modeRunning
	if _, err := r.suspendOver(suspending, &sent, r.storedPod(s.Name), daemonEnd{storeOnly: true}); err != nil {
		r.log.Error("sandbox runtime: could not suspend the sandbox of a failed launch", "claim", token, "err", err)
	}
}

// ensureSandbox is the claim's Sandbox read from the API, created Suspended when absent, with a
// template the Running patch replaces before any pod exists. One being deleted is waited out
// first, bounded by the boot timeout; one by the claim's name that is not this project's is a
// refusal.
//
// A Sandbox fits a launch when it carries the tree label the launch's pod carries, none for the
// controller's pod. It is made for an issue, whose key, so its Sandbox's name, outlives a move to
// another tree: a child of a closed tree re-admitted as a root of its own finds the Sandbox its old
// tree left, labelled with that tree. Such a Sandbox is relabelled for this launch's tree and
// kept, once no stored claim of the issue in another tree may still run a process there
// (Store.IssueRunsElsewhere); the Running patch rewrites its pod template, labels included, before
// any pod runs. Of the old tree's work, only a kept volume comes with it. An issue pod's own
// ephemeral volume (issuePod.disk) went with that pod, so the relabelled Sandbox's first pod
// brings a disk of its own and provisions the issue's workspace afresh. A kept volume (keptVolume)
// is the Sandbox's own claim, whose template carries no tree label, so it stays with the Sandbox
// and its next pod mounts it. One its old tree left Running — the old tree's close suspended every
// role of it, but the issue's suspension never ran, since the issue had moved — is suspended in the
// same patch, so the relaunch waits its pod out; that pod's end is recorded as the daemon's own
// before the patch (meanToEndPodOf), so its roles are charged as any end of the daemon's is. One a
// claim of the old tree may still run in is a refusal, since replacing it would end that claim. An
// issue Sandbox of another disk shape than the launch renders (supersededDisk) reaches here and is
// returned as it is: one of the release before the pod-owned disk, or one that a change of
// keep_volume, the issue's sandbox or the volume's class, size or access modes left behind. The
// boot census lets it through and names it rather than refusing the daemon (treeVolumeLayout), and
// the relaunch replaces it, Sandbox and claim together, with or after its pod
// (replaceSupersededSandbox). Nothing here deletes a Sandbox. One it creates carries the name of
// the pod a replacement whose own Create failed left stranded (createSandbox), so the roles that
// replacement ended are read as displaced from it.
func (r *Runtime) ensureSandbox(ctx context.Context, l launch) (*sandbox, error) {
	deadline := r.clock.Now().Add(r.bootTimeout)
	// refused is the relabel the API server refused as invalid, and refusedAt the resourceVersion its
	// fence tested: a Sandbox read again still at that resourceVersion has not changed since, so the
	// refusal was the patch's own, and it is the answer.
	var refused error
	var refusedAt string
	tree := r.labels(l)[labelTree]
	for {
		u, err := r.sandboxClient().Get(ctx, l.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			created, err := r.createSandbox(ctx, l)
			if apierrors.IsAlreadyExists(err) && r.clock.Now().Before(deadline) {
				continue
			}
			if err != nil {
				return nil, err
			}
			return created, nil
		}
		if err != nil {
			return nil, err
		}
		s, err := decodeSandbox(u)
		if err != nil {
			return nil, err
		}
		if s.Labels[labelProject] != r.project {
			return nil, fmt.Errorf("sandbox %s exists but is not project %s's (%s=%q)", l.name, r.project, labelProject, s.Labels[labelProject])
		}
		if s.DeletionTimestamp == nil {
			if s.Labels[labelTree] == tree {
				return s, nil
			}
			if refused != nil && s.ResourceVersion == refusedAt {
				return nil, fmt.Errorf("relabel sandbox %s for tree %s: %w", l.name, tree, refused)
			}
			// Fenced to the resourceVersion read, beside the uid patch tests: a relabel, a mode change,
			// or a delete begun since that read fails the test (422), and this launch reads the Sandbox
			// again within its deadline; a delete already completed answers 404 and fails the try.
			ops := []jsonPatchOp{
				{Op: "test", Path: "/metadata/resourceVersion", Value: s.ResourceVersion},
				{Op: "add", Path: labelPatchPath(labelTree), Value: tree},
			}
			if s.mode() != modeSuspended {
				running, err := r.store.IssueRunsElsewhere(ctx, r.project, l.spec.Issue, l.spec.Tree)
				if err != nil {
					return nil, fmt.Errorf("sandbox %s, made for tree %s: %w", l.name, s.Labels[labelTree], err)
				}
				if running != "" {
					return nil, fmt.Errorf("sandbox %s, made for tree %s, does not fit this launch of tree %s and still runs roles (%s); it is relabelled once they stop",
						l.name, s.Labels[labelTree], tree, running)
				}
				// The patch ends the old tree's pod, so its end is recorded as the daemon's first,
				// under the relabel's own act, and the patch sends the mode's operation, the one
				// suspend's bare patch sends (suspendedMode), among the relabel's operations.
				r.meanToEndPodOf(ctx, s, "the daemon suspended the pod's sandbox to relabel it for its issue's new tree")
				ops = append(ops, suspendedMode)
			}
			r.log.Info("sandbox runtime: relabelling a sandbox for its issue's new tree, keeping the Sandbox",
				"sandbox", l.name, "uid", s.UID, "tree", s.Labels[labelTree], "for", tree, "operatingMode", s.mode())
			relabelled, err := r.patch(ctx, s, ops...)
			if apierrors.IsInvalid(err) && r.clock.Now().Before(deadline) {
				// The fence's test failed: the Sandbox changed since the read, or this patch, sent
				// again after an overloaded answer (resend), was already applied. Read it again and
				// decide from what it holds now; one still at the tested resourceVersion refused the
				// patch itself.
				refused, refusedAt = err, s.ResourceVersion
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("relabel sandbox %s for tree %s: %w", l.name, tree, err)
			}
			return relabelled, nil
		}
		r.log.Info("sandbox runtime: waiting out a sandbox being deleted", "sandbox", l.name, "uid", s.UID)
		gone := func(ctx context.Context) (bool, error) {
			current, err := r.sandboxClient().Get(ctx, l.name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return err == nil && current.GetUID() != s.UID, err
		}
		if err := r.await(ctx, deadline.Sub(r.clock.Now()), fmt.Sprintf("sandbox %s (uid %s) to be deleted", l.name, s.UID), gone); err != nil {
			return nil, err
		}
	}
}

// sandboxReplacement is why a launch deletes its issue's Sandbox and creates it again
// (replaceSupersededSandbox), as the line that the replacement logs names it. The empty reason is
// no replacement. Each reason is its own text, so a reason that names a part of the pod, such as
// an init container, is a value built from that name.
type sandboxReplacement string

// The reasons that a Sandbox's disk shape gives (diskShapeChange).
const (
	// replacedFromPreviousRelease is an issue Sandbox of the release before the pod-owned disk: it
	// owns an `issue` claim template that carries no kept label (keptTemplate).
	replacedFromPreviousRelease sandboxReplacement = "a Sandbox of the release before the pod-owned disk"
	// replacedToKeepVolume is a Sandbox that owns no claim template, where the launch keeps its
	// volume (keptVolume).
	replacedToKeepVolume sandboxReplacement = "the launch now keeps a volume"
	// replacedToKeepNone is a Sandbox that owns a kept volume, where the launch keeps none.
	replacedToKeepNone sandboxReplacement = "the launch now keeps no volume"
	// replacedForVolumeChange is a Sandbox that owns a kept volume of another storage class, size
	// or access modes than the launch renders.
	replacedForVolumeChange sandboxReplacement = "the volume's class, size or access modes changed"
)

// volumeReset is why a launch resets the kept volume of the issue Sandbox s, whose stored pod is
// pod, or "" when it does not. It resets a Sandbox that owns a kept volume (ownsKeptVolume) when
// pod shows that an init container failed on that volume for a cause local to it (volumeFault), or
// when s carries the reset mark (volumeResetAnnotation). ReplacePod and the release write that mark
// when they take such a pod down, because the launch after them reads no pod. The reason names the
// init container, its exit code and its pod, in the same words as the mark.
func volumeReset(s *sandbox, pod *corev1.Pod) sandboxReplacement {
	fault := volumeFault(s, pod)
	if fault == "" && ownsKeptVolume(s) {
		fault = s.Annotations[volumeResetAnnotation]
	}
	if fault == "" {
		return ""
	}
	return sandboxReplacement("an init container failed on the kept volume: " + fault)
}

// volumeFault is the reset mark (volumeResetAnnotation) for pod on the issue Sandbox s: the init
// container that failed on the kept volume of s for a cause local to that volume
// (localInitFailure), its exit code and the pod's uid. It is "" for a Sandbox that owns no kept
// volume (ownsKeptVolume), for a pod that is not the Sandbox's own, and for a pod that shows no
// such failure.
func volumeFault(s *sandbox, pod *corev1.Pod) string {
	if !ownsKeptVolume(s) || !ownedBy(pod, s.UID) {
		return ""
	}
	container, ended := localInitFailure(pod)
	if ended == nil {
		return ""
	}
	return fmt.Sprintf("%s exited %d in pod %s", container, ended.ExitCode, pod.UID)
}

// supersededDisk is why the issue Sandbox s does not have the disk shape that the launch l
// renders (podKind.disk), by diskShapeChange, or "" when it has that shape. The launch's kind is
// this Sandbox's: ensureSandbox finds it by the claim's own name, and podKindOf reads an issue
// pod's kind from an issue's labels. The project controller's Sandbox owns its `issue` template by
// design: the working root that its launcher runs in outlives its pods, so the claim that holds it
// must outlive them too. So it is never replaced for this reason.
func (r *Runtime) supersededDisk(s *sandbox, l launch) sandboxReplacement {
	if _, issue := l.kind.(issuePod); !issue {
		return ""
	}
	want, _ := l.kind.disk(r, l)
	return diskShapeChange(s.Spec.VolumeClaimTemplates, want)
}

// diskShapeChange is why an issue Sandbox that owns the claim templates held does not have the
// disk shape of want, the templates that its issue's launch renders (issuePod.disk), or "" when it
// has that shape. It is the one comparison of the two: a launch asks it (supersededDisk), and the
// boot census asks it for each issue Sandbox that it accepts (treeVolumeLayout).
//
// A launch that keeps no volume renders no template, so every template held differs. A launch that
// keeps a volume (keptVolume) renders one `issue` template that carries the kept label
// (keptTemplate), the launch's storage class, its size and its access modes. The comparison reads
// those and nothing else (sameClaimTemplate). It reads no other label: the project and issue labels
// of a template are those of its Sandbox. The vendored CRD sets no default under
// volumeClaimTemplates, so a stored template reads back as it was written.
func diskShapeChange(held, want []volumeClaimTemplate) sandboxReplacement {
	if slices.EqualFunc(held, want, sameClaimTemplate) {
		return ""
	}
	kept := holdsKeptVolume(held)
	switch {
	case len(held) == 0:
		return replacedToKeepVolume
	case !kept:
		return replacedFromPreviousRelease
	case len(want) == 0:
		return replacedToKeepNone
	default:
		return replacedForVolumeChange
	}
}

// sameClaimTemplate is whether the claim templates a and b declare the same disk: the same name,
// the same kept label (labelVolume), the same storage class as text, the same requested size by
// value (resource.Quantity.Cmp, so 20480Mi is 20Gi), and the same access modes as a set.
func sameClaimTemplate(a, b volumeClaimTemplate) bool {
	return a.Metadata.Name == b.Metadata.Name &&
		a.Metadata.Labels[labelVolume] == b.Metadata.Labels[labelVolume] &&
		storageClassOf(a.Spec) == storageClassOf(b.Spec) &&
		a.Spec.Resources.Requests.Storage().Cmp(*b.Spec.Resources.Requests.Storage()) == 0 &&
		sameAccessModes(a.Spec.AccessModes, b.Spec.AccessModes)
}

// storageClassOf is the storage class a claim names, "" for none.
func storageClassOf(spec corev1.PersistentVolumeClaimSpec) string {
	if spec.StorageClassName == nil {
		return ""
	}
	return *spec.StorageClassName
}

// sameAccessModes is whether a and b hold the same access modes, in any order and any number of
// times.
func sameAccessModes(a, b []corev1.PersistentVolumeAccessMode) bool {
	for _, mode := range a {
		if !slices.Contains(b, mode) {
			return false
		}
	}
	for _, mode := range b {
		if !slices.Contains(a, mode) {
			return false
		}
	}
	return true
}

// replaceSupersededSandbox deletes the issue Sandbox s, for reason, and creates in its place one
// of the disk shape that the launch renders (sandboxManifest: Suspended, owning the kept `issue`
// template where the launch keeps its volume and no template otherwise), which it returns for the
// rest of the launch to run against. reason is a change of the disk shape (supersededDisk) or the
// reset of a kept volume (volumeReset). spec.volumeClaimTemplates is immutable in the CRD, so no
// patch changes the templates, and delete-and-create is the only way to another shape or to a new,
// empty volume. The launch holds the pod's launch turn and has already waited the Sandbox's pod
// out, so no process of the issue runs while its Sandbox is away. The delete is the foreground one
// that every Sandbox delete is (deleteSandbox), so garbage collection deletes the claim the old
// Sandbox owned, if any, and the role Secrets it owned, before the Sandbox is gone. That claim
// holds the issue's whole workspace, which the next pod provisions again. That is why this runs
// before provision and writeLauncherSecrets and not after: the provisioning Secret and every role
// Secret of this launch are written against the new Sandbox and owned by it, where ones written
// first would be deleted with the old one. It logs one line that names the issue, the Sandbox, the
// old uid, the claim of the issue's volume (IssueClaimName) and reason.
//
// The one piece of the predecessor's metadata that travels is the pod it names as displaced
// (displacedAnnotation): the other roles of the pod this launch just replaced are read as ended by
// the daemon rather than dead only while their Sandbox names that pod (observe's names), and at
// the cutover from the release before the pod-owned disk every running issue's launch comes
// through here. Once the foreground delete's garbage collection is done and the object is gone,
// no Sandbox of the name exists to name it until the create lands, and the observer, which takes
// no launch turn, reads a sibling role's end in that gap as readily as after
// it — a gap of a confirming read and a create when all goes well, and one a failed Create holds
// open until the issue's next launch makes the Sandbox again. So the name is put in the runtime's
// own keeping (stranded) before the delete is sent — the Sandbox carries it until it is gone, so no
// instant is uncovered — and createSandbox sets it on the Sandbox it creates and drops it once the
// API server holds that one. It is taken from s, not from this launch's suspension alone: a
// launch that suspended the pod and failed before the delete left the name on the Sandbox, and the
// next launch, finding the pod already gone, replaces that Sandbox without suspending anything. A
// round's suspension (ReplacePod) leaves the name on the Sandbox in the same way, and the launch
// after the round finds no pod to suspend.
// A daemon that restarts inside the gap has neither, and reads those roles' ends as deaths. No
// other annotation travels, the reset mark (volumeResetAnnotation) among them, so the Sandbox that
// a reset creates is not reset again for the pod that failed on the volume it replaced.
func (r *Runtime) replaceSupersededSandbox(ctx context.Context, l launch, s *sandbox, reason sandboxReplacement) (*sandbox, error) {
	r.log.Info("sandbox runtime: replacing the issue's Sandbox, with any volume claim it owns",
		"issue", l.spec.Issue, "sandbox", l.name, "uid", s.UID, "claim", IssueClaimName(l.spec.Claim), "reason", string(reason))
	if named := s.Annotations[displacedAnnotation]; named != "" {
		r.strand(l.name, named)
	}
	if err := r.deleteStoredSandbox(ctx, l.name); err != nil {
		return nil, err
	}
	created, err := r.createSandbox(ctx, l)
	if err != nil {
		return nil, fmt.Errorf("create sandbox %s: %w", l.name, err)
	}
	return created, nil
}

// createSandbox creates l's Sandbox as sandboxManifest makes it, naming on it the pod held for its
// name as displaced (stranded), and drops that record once the API server holds a Sandbox of the
// name: from then the object answers, where a restarted daemon reads it too, and the record would
// only outlive the gap it was kept for. A Create answered AlreadyExists drops it as well — a resend
// of one the server applied, under the launch turn nothing else of this daemon creates the name —
// since evaluate never reads the record while a Sandbox exists, and one kept past that would be set
// on whatever Sandbox the name is next created as, after an issue's close and re-admission, naming
// a pod that Sandbox never ran. Any other failure keeps it: the name may still hold no Sandbox, and
// the roles the replacement ended are read as displaced until one exists. sandboxManifest carries
// no annotations of its own, so this sets the one key rather than the manifest threading it. So a
// Sandbox that this creates carries no reset mark (volumeResetAnnotation).
func (r *Runtime) createSandbox(ctx context.Context, l launch) (*sandbox, error) {
	manifest := r.sandboxManifest(l)
	held, _ := r.strandedPod(l.name)
	if held != "" {
		manifest.Annotations = map[string]string{displacedAnnotation: held}
	}
	object, err := encodeSandbox(manifest)
	if err != nil {
		return nil, err
	}
	created, err := r.sandboxClient().Create(ctx, object, metav1.CreateOptions{})
	if held != "" && (err == nil || apierrors.IsAlreadyExists(err)) {
		r.unstrand(l.name)
	}
	if err != nil {
		return nil, err
	}
	return decodeSandbox(created)
}

// strand keeps uid as the pod the Sandbox name names as displaced while that Sandbox is away
// (stranded), moving the record's generation (strandedGen).
func (r *Runtime) strand(name, uid string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stranded[name] = uid
	r.strandedGen++
}

// strandedPod is the pod kept for the Sandbox name as displaced (stranded), "" when none is,
// beside the record's generation as of that read (strandedGen).
func (r *Runtime) strandedPod(name string) (string, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stranded[name], r.strandedGen
}

// unstrand drops what is kept for the Sandbox name (stranded), moving the record's generation
// (strandedGen).
func (r *Runtime) unstrand(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.stranded, name)
	r.strandedGen++
}

// awaitPodGone waits within one boot timeout for the Sandbox's pod to leave the store and
// confirms its absence with a GET. It returns the UIDs of all owned pods it saw at that name.
// Before setting the same Sandbox Running again, pass confirmSuspension and the Sandbox returned
// by the suspension patch (or the current Sandbox if it was already Suspended). An earlier Running
// reconcile can still create a pod after a GET finds none. Agent Sandbox v1.0.3 reconciles each
// Sandbox in order. Suspended=True for the current generation means the controller found no pod
// after those earlier reconciles. The confirming GET then checks that no owned pod remains.
func (r *Runtime) awaitPodGone(ctx context.Context, s *sandbox, confirmSuspension bool) (map[types.UID]bool, error) {
	suffix := " to be gone"
	if confirmSuspension {
		suffix = " to be gone and the controller to confirm its suspension"
	}
	what := "the pod of sandbox " + s.Name + suffix
	old := map[types.UID]bool{}
	gone := func(ctx context.Context) (bool, error) {
		if pod := r.storedPod(s.Name); ownedBy(pod, s.UID) {
			old[pod.UID] = true
			return false, nil
		}
		if confirmSuspension {
			held, err := r.storedObject(s.Name)
			if err != nil || held == nil || held.GetUID() != s.UID || !suspensionObserved(held, s.Generation) {
				return false, err
			}
		}
		pod, err := r.kube.CoreV1().Pods(r.namespace).Get(ctx, s.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if ownedBy(pod, s.UID) {
			old[pod.UID] = true
			return false, nil
		}
		return true, nil
	}
	err := r.await(ctx, r.bootTimeout, what, gone)
	return old, err
}

// suspensionObserved reads only the mode and status; decoding the pod template on each wake
// while the old pod goes is unnecessary.
func suspensionObserved(s *unstructured.Unstructured, generation int64) bool {
	current := s.GetGeneration()
	mode, _, _ := unstructured.NestedString(s.Object, "spec", "operatingMode")
	if current < generation || mode != modeSuspended || s.GetDeletionTimestamp() != nil {
		return false
	}
	value, _, _ := unstructured.NestedFieldNoCopy(s.Object, "status", "conditions")
	conditions, _ := value.([]any)
	for _, entry := range conditions {
		c, _ := entry.(map[string]any)
		if c["type"] == conditionSuspended && c["status"] == string(metav1.ConditionTrue) {
			observed, _ := c["observedGeneration"].(int64)
			return observed == current
		}
	}
	return false
}

// awaitNewPod waits, bounded by the boot timeout, for a pod the Sandbox owns that is none of old
// and is not being deleted: the pod the Running patch made. s is the Sandbox as that patch left
// it, and the wait also holds until the Sandbox store has reached its generation (the API server
// bumps it on every spec write) and shows it Running, so nothing that reads the stores right
// after the launch — a Probe, a Suspend — sees its pod and not its Sandbox, or any copy from before
// the patch: the Suspended one it was created as, or, for a relaunch over a Running Sandbox, the
// Running one from before the relaunch. The store can still hold a pod that the API server has
// deleted or is deleting. So the wait reads the pod from the API server once before it takes it,
// as awaitPodGone does before it says a pod is gone. A pod that the API server does not hold,
// holds under another uid or is deleting joins old, and the wait goes on. After an eviction the
// controller makes the pod again for the Running Sandbox. A relaunch whose store has not yet seen
// that pod finds no live pod and suspends the Sandbox. When the controller deletes the pod before
// awaitPodGone's read, old does not hold its uid, and after the Running patch the store can still
// show it as it was made (TestARelaunchTakesNoPodThatTheAPIServerDeletedAndThePodStoreStillHolds).
func (r *Runtime) awaitNewPod(ctx context.Context, s *sandbox, old map[types.UID]bool) (*corev1.Pod, error) {
	var found *corev1.Pod
	what := fmt.Sprintf("a new pod of sandbox %s and its Running patch in the Sandbox store", s.Name)
	err := r.await(ctx, r.bootTimeout, what, func(ctx context.Context) (bool, error) {
		pod := r.storedPod(s.Name)
		if !ownedBy(pod, s.UID) || old[pod.UID] || pod.DeletionTimestamp != nil {
			return false, nil
		}
		stored, err := r.storedSandbox(s.Name)
		if err != nil || stored == nil || stored.UID != s.UID {
			return false, err
		}
		if stored.Generation < s.Generation || stored.mode() != modeRunning {
			return false, nil
		}
		held, err := r.kube.CoreV1().Pods(r.namespace).Get(ctx, s.Name, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if err != nil || held.UID != pod.UID || held.DeletionTimestamp != nil {
			old[pod.UID] = true
			return false, nil
		}
		found = pod
		return true, nil
	})
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("%w; %s", err, r.waitedOut(ctx, s))
	}
	return found, err
}

// waitedOut is what the daemon's own stores say about a launch that ran out of time: the Sandbox's
// Ready condition, where the controller reports why it made no pod, and the pod's phase where one
// exists and the wait was for something else. A pod still Pending carries its events too, as an
// unschedulable pod's verdict does (observe's evaluate): a pod whose disk the kubelet cannot
// provision — one waiting behind a predecessor's claim the garbage collector has not reaped —
// reports nothing but Pending, and the FailedBinding event is the whole of the reason. A timeout
// that says only how long it waited sends an operator to the cluster for a condition the daemon
// was already holding.
func (r *Runtime) waitedOut(ctx context.Context, s *sandbox) string {
	stored, err := r.storedSandbox(s.Name)
	switch {
	case err != nil:
		return fmt.Sprintf("the Sandbox store could not be read for %s: %v", s.Name, err)
	case stored == nil:
		return fmt.Sprintf("the Sandbox store holds no %s", s.Name)
	}
	detail := fmt.Sprintf("sandbox %s is %s at generation %d", s.Name, stored.mode(), stored.Generation)
	if ready := stored.condition(conditionReady); ready != nil {
		detail += fmt.Sprintf("; Ready=%s %s: %s", ready.Status, ready.Reason, ready.Message)
	}
	pod := r.storedPod(s.Name)
	if !ownedBy(pod, s.UID) {
		return detail + "; it has no pod"
	}
	detail += fmt.Sprintf("; its pod %s is %s", pod.UID, phaseOf(pod))
	if pod.Status.Phase == corev1.PodPending {
		detail += fmt.Sprintf("; events: %s", r.events(ctx, pod))
	}
	return detail
}

// writeLauncherSecrets makes, for each launcher role of the pod (l.roles), a role-private Secret
// holding a fresh launcher token. It runs only before a pod a launch makes starts, so the launchers
// of such a pod authenticate with tokens no pod of an earlier launch held. A pod Agent Sandbox
// makes again outside a launch, after an eviction or a node loss, projects the same Secrets, so
// its launchers hold the tokens of the pod it replaced, which is gone; it is bound to them at its
// launchers' first hello (bindAtHello). A role's launch credentials travel in its launcher's start
// command instead (launcherCommand). The Secret also carries the role's GitHub
// credential, its gh bundle (gitHubBundles): each directory of that role's own bundle as its
// hosts.yml and config.yml (GitHubHostsKey, GitHubConfigKey), the bundle's configured renames
// (GitHubPairsKey, empty where the project has none that resolve) and the default owner
// (GitHubDefaultKey), which its container projects at GHConfigDir.
//
// The Secret holds the role's own directories, where the pod projects only the ones every role
// holds (l.gitHubDirs, gitHubBundles): a key outside that projection is written and never read,
// and the refresher keeps it current with the rest (refreshGitHubCredential), so the role's next
// pod projects it the moment every role's bundle holds it.
// Record the launching slot's role and generation. Every other slot's process ended with
// the old pod, so it has no launch record until it starts.
func (r *Runtime) writeLauncherSecrets(ctx context.Context, s *sandbox, l *launch) error {
	bundles, err := r.gitHubBundles(ctx, l)
	if err != nil {
		return err
	}
	launching := l.slot()
	for _, role := range l.roles {
		token, err := launcherToken()
		if err != nil {
			return err
		}
		bundle := bundles[role]
		data := map[string][]byte{
			LauncherTokenFile: []byte(token),
			GitHubDefaultKey:  []byte(bundle.Default),
			GitHubPairsKey:    []byte(ghconfig.RenderPairs(bundle.Pairs)),
		}
		for _, dir := range bundle.DirNames() {
			rendered := bundle.Dirs[dir]
			data[GitHubHostsKey(dir)], data[GitHubConfigKey(dir)] = []byte(rendered.Hosts), []byte(rendered.Config)
		}
		meta := r.secretMeta(s, *l, roleSecretName(s.Name, role))
		if meta.Annotations == nil {
			meta.Annotations = map[string]string{}
		}
		launched := ""
		if claim.Agent(role) == launching {
			launched = launchedRecord(l.spec.Generation, l.spec.Role)
		}
		meta.Annotations[launchedRoleAnnotation] = launched
		if err := r.upsertSecret(ctx, corev1.Secret{
			ObjectMeta: meta,
			Type:       corev1.SecretTypeOpaque,
			Data:       data,
		}); err != nil {
			return err
		}
		if bundle.Default == "" {
			r.log.Info("sandbox runtime: no GitHub owner to act for; the role's gh acts as nobody", "sandbox", s.Name, "role", role)
			continue
		}
		written := bundle.Dirs[bundle.Default]
		r.log.Info("sandbox runtime: github credential written", "sandbox", s.Name, "role", role, "app", written.App,
			"expiresAt", written.ExpiresAt, "dirs", l.gitHubDirs)
	}
	return nil
}

// gitHubBundles mints each launcher role's gh bundle for the issue's repository
// (Options.GitHubBundles) and records on l the directories the pod projects and the bundles'
// default, which the pod's gh volumes and every agent's GH_CONFIG_DIR are built from. A mint
// that fails, a bundle Validate refuses, and a role whose bundle names another default fail the
// launch, naming the role, since a pod whose gh holds no token would start every role unable to
// reach GitHub. The one exception is the controller of a project with no GitHub owner to mint
// for (runtime.ErrNoGitHubOwner, its App installed on no account): it runs with gh acting as
// nobody, as `legion controller start` does there, its bundle empty — no directory, no default —
// and its gh directory an empty one (volumes).
//
// The pod projects the directories every role's bundle holds, and no more (ghDirsShared): a
// projection item naming a key the role's Secret lacks stops the pod from starting, and the
// roles of an issue pod run as two Apps whose installations answer for themselves, so one App's
// installation not reaching `acme/x` leaves acme out of that App's bundles alone (appauth's
// mintBundle). A role whose bundle holds a directory outside that set simply does not project
// it; its Secret keeps the key, unused (writeLauncherSecrets), and the launch says once which
// role lacked which directory. The launch fails where the set the roles share does not hold the
// bundles' default, an empty set included — GH_CONFIG_DIR would then name a directory the pod
// does not carry — and where a role's own default is not the pod's, which would leave that
// role's Secret recording a directory its container never reads from (refreshGitHubCredential).
// A lease GitHub refuses costs that owner's directory alone (appauth's mintBundle). The bundle
// fails only where the directory left out is the one it was asked for, the default that
// GH_CONFIG_DIR names (appauth's bundleDefault). Every role that reaches here therefore holds
// the directory it works its issue's repository in.
//
// The controller's bundle is asked for by owner (Options.ControllerCredential), the one function
// a controller's bundle is made from here, by this launch and by the refresh of the pod it makes
// (refreshGitHubCredential). The launch asks for no owner, which takes the first DIRECTORY of the
// bundle, sorted (appauth's bundleDefault), and records it as the pod's default. That is usually
// an owner the review App is installed on that the mint answered for, but a configured rename
// also puts the pair's `from` owner in the bundle as an alias directory (bundleDirs), and such a
// name can sort first and be taken; a controller works no repository, so its every directory is
// read-only.
//
// An issue pod's slot's bundle is for the role builtSlotApp gives it. The launch spec supplies the
// role of the starting claim. One memo shares a bundle between slots that use
// the same App and repository.
func (r *Runtime) gitHubBundles(ctx context.Context, l *launch) (map[claim.Role]ghconfig.Bundle, error) {
	l.gitHubDirs, l.gitHubDefault = nil, ""
	bundles := make(map[claim.Role]ghconfig.Bundle, len(l.roles))
	held := make(map[claim.Role][]string, len(l.roles))
	var holders map[slotKey]slotHolder
	var launching claim.Agent
	if slices.ContainsFunc(l.roles, func(role claim.Role) bool { return role != claim.RoleController }) {
		var err error
		holders, err = r.slotHolders(ctx)
		if err != nil {
			r.log.Warn("sandbox runtime: a pod's build cannot read the stored claims; its other slots hold their own names' Apps until their launches",
				"sandbox", l.name, "err", err)
			holders = map[slotKey]slotHolder{}
		}
		launching = l.slot()
		holders[slotKey{sandbox: l.name, slot: launching}] = slotHolder{role: l.spec.Role, generation: l.spec.Generation}
	}
	memo := r.newGitHubBundles()
	for i, role := range l.roles {
		minting, cancel := call(ctx)
		var bundle ghconfig.Bundle
		var err error
		if role == claim.RoleController {
			bundle, err = r.controllerCredential(minting, "")
		} else {
			bundle, err = memo.Bundle(minting, r.builtSlotApp(l, holders, role), l.spec.Repository)
		}
		cancel()
		switch {
		case role == claim.RoleController && errors.Is(err, runtime.ErrNoGitHubOwner):
			bundle, err = ghconfig.Bundle{}, nil
		case err == nil:
			err = bundle.Validate()
		}
		if err != nil {
			return nil, fmt.Errorf("write the github credential for %s: %w", role, err)
		}
		if i == 0 {
			l.gitHubDefault = bundle.Default
		}
		bundles[role], held[role] = bundle, bundle.DirNames()
	}
	shared, lacked := ghDirsShared(held)
	if len(lacked) > 0 {
		r.log.Warn("sandbox runtime: the roles' gh bundles hold different directories; the pod projects the ones they share",
			"sandbox", l.name, "lacked", lacked, "projecting", shared)
	}
	if l.gitHubDefault != "" && !slices.Contains(shared, l.gitHubDefault) {
		return nil, fmt.Errorf("write the github credential: the roles' gh bundles share the directories %v, which do not hold the pod's default owner %s",
			shared, l.gitHubDefault)
	}
	for _, role := range l.roles {
		if bundles[role].Default != l.gitHubDefault {
			return nil, fmt.Errorf("write the github credential for %s: its default owner %s is not the pod's %s",
				role, bundles[role].Default, l.gitHubDefault)
		}
	}
	l.gitHubDirs = shared
	return bundles, nil
}

// builtSlotApp is the role whose App the slot of role's name holds in the pod l builds: the role of
// the stored claim that runs in it where that role names an App, else the App of a plan agent's
// first step (l.agentRoles), else its own name's. A launching claim whose role names no App — a
// claim of a role the deployment does not define — holds no slot built for its role: a plan agent's
// slot it runs in holds its agent's first step's App instead, so the build does not fail for it.
func (r *Runtime) builtSlotApp(l *launch, holders map[slotKey]slotHolder, role claim.Role) claim.Role {
	slot := slotOf(role)
	if h, held := holders[slotKey{sandbox: l.name, slot: slot}]; held && r.namesApp(h.role) {
		return h.role
	}
	if first, planned := l.agentRoles[slot]; planned {
		return first
	}
	return role
}

// ghDirsShared is the directories every role's bundle holds, sorted — what a pod of those roles
// may project (volumes) — and lacked, one phrase for each directory some role's bundle does not
// hold, naming the directory and the roles that lack it, for the launch to say once.
func ghDirsShared(held map[claim.Role][]string) (shared, lacked []string) {
	holders := map[string]int{}
	for _, dirs := range held {
		for _, dir := range dirs {
			holders[dir]++
		}
	}
	roles := slices.Sorted(maps.Keys(held))
	for _, dir := range slices.Sorted(maps.Keys(holders)) {
		if holders[dir] == len(held) {
			shared = append(shared, dir)
			continue
		}
		without := make([]string, 0, len(roles))
		for _, role := range roles {
			if !slices.Contains(held[role], dir) {
				without = append(without, string(role))
			}
		}
		lacked = append(lacked, dir+" ("+strings.Join(without, ", ")+")")
	}
	return shared, lacked
}

// secretMeta is a pod's Secret's metadata: the pod's labels, the Sandbox as owner, and the
// annotations its kind gives every Secret of the pod (podKind.secretAnnotations).
func (r *Runtime) secretMeta(s *sandbox, l launch, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: name, Namespace: r.namespace, Labels: r.labels(l), Annotations: l.kind.secretAnnotations(l),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: sandboxGVR.GroupVersion().String(), Kind: "Sandbox", Name: s.Name, UID: s.UID,
		}},
	}
}

// upsertSecret writes want, creating it, updating the Sandbox's own Secret by its name, or
// replacing one that is not the Sandbox's (writeSecret). A create refused as already done, or an
// update refused as a conflict, is read and written once more: a launch's write the server applied
// and answered overloaded is sent again (resend) and refused that way, so what it left is read
// before the launch goes on from it, as bindLauncherSecrets reads again after a conflict.
func (r *Runtime) upsertSecret(ctx context.Context, want corev1.Secret) error {
	err := r.writeSecret(ctx, want)
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
		err = r.writeSecret(ctx, want)
	}
	return err
}

func (r *Runtime) writeSecret(ctx context.Context, want corev1.Secret) error {
	secrets := r.kube.CoreV1().Secrets(r.namespace)
	existing, err := secrets.Get(ctx, want.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = secrets.Create(ctx, &want, metav1.CreateOptions{})
		return err
	case err != nil:
		return err
	case ownedBySandbox(existing.OwnerReferences, want.OwnerReferences[0].UID):
		existing.Labels, existing.OwnerReferences, existing.Data, existing.StringData = want.Labels, want.OwnerReferences, want.Data, nil
		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}
		for key, value := range want.Annotations {
			existing.Annotations[key] = value
		}
		_, err = secrets.Update(ctx, existing, metav1.UpdateOptions{})
		return err
	default:
		uid := existing.UID
		if err := secrets.Delete(ctx, want.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil &&
			!apierrors.IsNotFound(err) {
			return err
		}
		_, err = secrets.Create(ctx, &want, metav1.CreateOptions{})
		return err
	}
}

func launcherToken() (string, error) {
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("mint launcher token: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}

func ownedBySandbox(refs []metav1.OwnerReference, uid types.UID) bool {
	for _, ref := range refs {
		if ref.UID == uid {
			return true
		}
	}
	return false
}

// lockPod takes a pod's launch turn, keyed by its Sandbox's name, an issue pod's and the project
// controller's alike: one relaunch, issue suspension, release or orphan deletion of a pod, or one
// binding of its launchers at a hello (bindAtHello), at a time holds it. Role starts in a healthy
// pod share it only while they select a launcher command; the pods of one tree's issues take turns
// of their own, never one another's.
func (r *Runtime) lockPod(ctx context.Context, sandbox string) (func(), error) {
	return r.takeTurn(ctx, r.podTurns, sandbox)
}

// tryLockPod takes a pod's launch turn where nothing holds it, and takes nothing and reports false
// where something does (lockPod).
func (r *Runtime) tryLockPod(sandbox string) (func(), bool) {
	turn := r.turnOf(r.podTurns, sandbox)
	select {
	case turn <- struct{}{}:
		return func() { <-turn }, true
	default:
		return nil, false
	}
}

// takeTurn waits for key's turn in turns, a map r.mu guards, until ctx ends; the returned func
// gives the turn back.
func (r *Runtime) takeTurn(ctx context.Context, turns map[string]chan struct{}, key string) (func(), error) {
	turn := r.turnOf(turns, key)
	select {
	case turn <- struct{}{}:
		return func() { <-turn }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// turnOf is key's turn in turns, a map r.mu guards, made where key has none yet: a channel of one
// slot, held while it is full.
func (r *Runtime) turnOf(turns map[string]chan struct{}, key string) chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	turn, ok := turns[key]
	if !ok {
		turn = make(chan struct{}, 1)
		turns[key] = turn
	}
	return turn
}

// jsonPatchOp is one RFC 6902 operation.
type jsonPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value"`
}

// labelPatchEscape escapes a label key as an RFC 6901 JSON pointer token: `~` as `~0`, `/` as `~1`.
var labelPatchEscape = strings.NewReplacer("~", "~0", "/", "~1")

// labelPatchPath is the JSON pointer of one of a Sandbox's labels, its key escaped as RFC 6901
// requires (`~` as `~0`, then `/` as `~1`): an `add` there sets the label, replacing its value.
func labelPatchPath(key string) string {
	return "/metadata/labels/" + labelPatchEscape.Replace(key)
}

// displacedAnnotation names, on a Sandbox, the uid of the last live pod of it the daemon replaced
// (relaunch). A process recorded in that pod ended by the daemon's own act once the pod is going
// (evaluate's displaced). It lives with the Sandbox, so a restarted daemon reads it as well. Both
// acts that replace a live pod write it: the roles of a pod a launch replaced are the daemon's own
// ends as much as the roles of one an update round replaced.
//
// roundDisplacedAnnotation names the pod a Sandbox was suspended to replace for its update round,
// and only the round's own replacements write it: ReplacePod, ReplaceIssuePod, and a launch into
// the pod of a round that is over (relaunch, Options.RoundPodEnds). It is what tells the round's
// own replacement, in flight between its suspension and the pod's end, from a launch's replacement
// of the same pod for a reason of the launch's own, which takes the pod's disk with whatever its
// workers have not pushed: the two are the same suspension naming the same pod under
// displacedAnnotation, and only the round's may be read as a pod that is there and has not drifted
// (PodDrift).
const (
	displacedAnnotation      = "legion.dev/displaced-pod"
	roundDisplacedAnnotation = "legion.dev/round-displaced-pod"
)

// endedPodAnnotation names, on a Sandbox, the uid of the last pod of it a launch replaced after
// that pod had ended with a reason of its own (relaunch's suspendRecordingEnd), and
// endedPodEndAnnotation holds that end as runtime.PodEnd builds it: the pod's reason and the
// kubelet's message, bounded. The two are written in one patch and read together (endedPod). An
// eviction ends every role of the pod, and the roles' checks run one after another, so a sibling's
// launch can replace the evicted pod before a role's check has read it; the pod's own reason goes
// with the pod, and this is where every role recorded in it reads that end afterwards. Keyed by
// uid, a record of an earlier pod says nothing of a role recorded in a later one. It lives with the
// Sandbox, so a restarted daemon reads it as well, as it reads displacedAnnotation. A Sandbox a
// migrating launch deletes and creates again (replaceSupersededSandbox) does not carry it over.
const (
	endedPodAnnotation    = "legion.dev/ended-pod"
	endedPodEndAnnotation = "legion.dev/ended-pod-end"
)

// replacementKind is which of the two acts that replace a live pod a suspension is made for: a
// launch that cannot use the pod it found, or the update round of that pod, once it is over —
// made by ReplacePod or ReplaceIssuePod, or by a launch that found the round over (relaunch).
type replacementKind bool

const (
	launchReplacement replacementKind = false
	roundReplacement  replacementKind = true
)

// suspendDisplacing sets the Sandbox read as s Suspended to replace its live pod for kind, naming
// the pod as the one that suspension replaces and recording first that the daemon means to end it,
// under the act of that replacement (displacement, suspendOver): the annotation this same write
// sets answers for the roles of that pod, and the record answers for the pod's end itself, so both
// read as the daemon's own. The record names the uid the displacement carries, which is the uid
// the annotation names (meanToEndPod), and not the store's pod when the record is written, so the
// two always name one pod. A pod that failed on the Sandbox's kept volume would leave the reset
// mark in the same patch; a live pod shows no failed init container, so a launch's replacement
// writes none. It returns the Sandbox as the patch left it, the one copy that carries the name: a
// migrating launch reads it from there onto the Sandbox it creates in its place
// (replaceSupersededSandbox).
func (r *Runtime) suspendDisplacing(ctx context.Context, s *sandbox, pod *corev1.Pod, kind replacementKind) (*sandbox, error) {
	return r.suspendOver(ctx, s, pod, displacement{uid: pod.UID, kind: kind})
}

// displacing is the annotations of a suspension that replaces the live pod uid for kind: uid as
// the displaced pod (displacedAnnotation), and for a round's replacement as the round's too
// (roundDisplacedAnnotation), which a launch's replacement for a reason of its own never writes.
// Sent in the one merge patch that suspends the Sandbox (suspendAnnotating), they are applied with
// the suspension or not at all, so a refused suspension names no pod. The patch's copy of the
// Sandbox is the one that carries the name: a migrating launch reads it from there onto the
// Sandbox it creates in its place (replaceSupersededSandbox). A launch's replacement, for a reason
// of its own or as the round's, ReplacePod and ReplaceIssuePod send them through suspendDisplacing
// (relaunch, replaceRoundPod) as a displacement, beside which suspendOver adds the reset mark where
// the pod failed on a kept volume (volumeResetAnnotation, volumeFault).
func displacing(uid types.UID, kind replacementKind) map[string]*string {
	displaced := string(uid)
	annotations := map[string]*string{displacedAnnotation: &displaced}
	if kind == roundReplacement {
		annotations[roundDisplacedAnnotation] = &displaced
	}
	return annotations
}

// suspensionNames is what an act that suspends a Sandbox names on it beside the mode: the
// annotations it writes (annotations), and the record of the daemon's end of the pod that it
// writes before the patch that suspends the Sandbox is sent (meanToEnd). There are three. A live
// pod's replacement (displacement) records that pod's end under the act of the replacement, and a
// pod's own end (ownEnd) records nothing, since that pod ended of its own; each writes its
// annotations whatever it holds. The daemon's own end of the pod in no words of its own
// (daemonEnd) writes no annotation and records the end under daemonSuspendedAct. suspendOver
// calls meanToEnd once for each suspension it sends, whichever patch that is. Two suspensions take
// none of them: suspend's, which records under daemonSuspendedAct and sends the bare JSON patch of
// the mode (sendSuspended), and the relabel of a Sandbox its issue's old tree left Running, which
// records the end under an act of its own and sends the mode's operation (suspendedMode) among
// the relabel's operations (ensureSandbox).
type suspensionNames interface {
	// meanToEnd records that the daemon means to end the pod the suspension of the Sandbox s takes
	// down, the one the kind carries or the one s owns, read from the store or else from the API
	// server on ctx (meanToEndPodOf), or records nothing (meanToEndPod).
	meanToEnd(ctx context.Context, r *Runtime, s *sandbox)
	// annotations is the suspension's annotations, in a map of their own, which suspendOver adds
	// the reset mark to.
	annotations() map[string]*string
}

// displacement names, on the Sandbox whose live pod uid a suspension replaces for kind, the
// annotations displacing gives, and records that pod's end under the act of that replacement.
type displacement struct {
	uid  types.UID
	kind replacementKind
}

// meanToEnd records the end of the pod uid, the live pod the suspension replaces and the one its
// annotations name (suspendDisplacing, displacing), under the act of that replacement.
func (d displacement) meanToEnd(_ context.Context, r *Runtime, _ *sandbox) {
	act := "a launch replaced the pod"
	if d.kind == roundReplacement {
		act = "an update round replaced the pod"
	}
	r.meanToEndPod(string(d.uid), act)
}

func (d displacement) annotations() map[string]*string { return displacing(d.uid, d.kind) }

// ownEnd names, on the Sandbox whose pod uid ended of its own before a suspension replaced it, that
// pod (endedPodAnnotation) and its end as runtime.PodEnd builds it (endedPodEndAnnotation). It
// records nothing, since nothing of the daemon's ended that pod.
type ownEnd struct {
	uid types.UID
	end string
}

func (ownEnd) meanToEnd(context.Context, *Runtime, *sandbox) {}

func (e ownEnd) annotations() map[string]*string {
	ended, end := string(e.uid), e.end
	return map[string]*string{endedPodAnnotation: &ended, endedPodEndAnnotation: &end}
}

// daemonEnd names nothing beside the mode: the daemon's own end of the pod in no words of its
// own. It records that end under daemonSuspendedAct, for the pod the Sandbox owns when the record
// is written (meanToEndPodOf), and it writes no annotation, so suspendOver sends the bare JSON
// patch of the mode for it (sendSuspended) unless the pod calls for the reset mark.
type daemonEnd struct {
	// storeOnly records the end of the pod the store holds alone, with no read of the API server
	// (meanToEndStoredPodOf): a failed launch's suspension, whose one bound is its patch's
	// (suspendFailedLaunch).
	storeOnly bool
}

func (e daemonEnd) meanToEnd(ctx context.Context, r *Runtime, s *sandbox) {
	if e.storeOnly {
		r.meanToEndStoredPodOf(s, daemonSuspendedAct)
		return
	}
	r.meanToEndPodOf(ctx, s, daemonSuspendedAct)
}

func (daemonEnd) annotations() map[string]*string { return map[string]*string{} }

// suspendRecordingEnd sets the Sandbox read as s Suspended to replace pod, which is not live: it
// ended, it is not the Sandbox's, or there is none. A pod of the Sandbox's own whose end carries a
// reason (runtime.PodEnd) has that end recorded in the same JSON merge patch (ownEnd), so the API
// server applies the suspension and the record together or neither, and nothing records that end
// as the daemon's, since the pod ended of its own. A pod that failed on the Sandbox's kept volume
// for a cause local to it (volumeFault) has the reset mark (volumeResetAnnotation) written in that
// same patch (suspendOver), as ReplacePod writes it. The launch resets such a volume only after the
// pod is gone (replaceSupersededSandbox). A launch that stops before that delete thus leaves the
// mark, and the next launch, which reads no pod or one that is being deleted, resets the volume on
// it (volumeReset). Any other pod is suspended over naming nothing (daemonEnd), so the daemon's end
// of the pod the Sandbox owns is recorded under daemonSuspendedAct (meanToEndPodOf) whether or not
// the reset mark makes the patch a merge patch: a pod whose init container keeps failing shows no
// reason, and its end, with no record, would read as one from outside the pod (suspend).
func (r *Runtime) suspendRecordingEnd(ctx context.Context, s *sandbox, pod *corev1.Pod) (*sandbox, error) {
	var names suspensionNames = daemonEnd{}
	if ownedBy(pod, s.UID) {
		if end := runtime.PodEnd(pod.Status.Reason, pod.Status.Message); end != "" {
			names = ownEnd{uid: pod.UID, end: end}
		}
	}
	return r.suspendOver(ctx, s, pod, names)
}

// suspendOver sets the Sandbox read as s Suspended to take pod down, and writes on it the
// annotations names gives. pod is the Sandbox's pod as it stands before the suspension, or nil for
// none. Where pod failed on the Sandbox's kept volume for a cause local to it (volumeFault), the
// reset mark (volumeResetAnnotation) is written with them: the launch after the suspension reads
// no pod, or one that is being deleted, and resets the volume on the mark (volumeReset). It is the
// one writer of the mark, for every act that takes a pod of a kept volume down: a launch that
// replaces a pod that is not live (suspendRecordingEnd, relaunch), a launch that failed after its
// Running patch (suspendFailedLaunch), the update round's ReplacePod, and the release
// (endIssuePod).
//
// names is what the act names beside the mode (suspensionNames): a live pod's replacement
// (suspendDisplacing), a pod's own end (suspendRecordingEnd), or nothing (daemonEnd), for the
// daemon's own end of the pod in no words of its own, recorded under daemonSuspendedAct: an
// issue's close and release (endIssuePod), a launch's suspension of a pod whose end carries no
// reason to record (suspendRecordingEnd), a failed launch's suspension (suspendFailedLaunch), and
// a launch that writes the reset mark on a Sandbox already Suspended (relaunch). The end is
// recorded by names alone (meanToEnd), before the patch is sent, and never from the reset mark, so
// the mark, which turns a suspension that names nothing into a merge patch, leaves what is
// recorded as the suspension without it would have recorded.
//
// A Sandbox that is not Suspended has the end recorded once (meanToEnd), and then takes the bare
// JSON patch of the mode, which records nothing, where there is no annotation to write
// (sendSuspended), and otherwise one merge patch of the mode and the annotations (suspendAnnotating).
// A Sandbox already Suspended takes a merge patch of the annotations alone
// (annotate), of those it does not carry with the same value already, and no write where there is
// none; it records nothing, since no such patch ends the pod. It returns the Sandbox as any patch
// left it, or s where it wrote none.
func (r *Runtime) suspendOver(ctx context.Context, s *sandbox, pod *corev1.Pod, names suspensionNames) (*sandbox, error) {
	annotations := names.annotations()
	if fault := volumeFault(s, pod); fault != "" {
		annotations[volumeResetAnnotation] = &fault
	}
	if s.mode() != modeSuspended {
		names.meanToEnd(ctx, r, s)
		if len(annotations) == 0 {
			return r.sendSuspended(ctx, s)
		}
		return r.suspendAnnotating(ctx, s, annotations)
	}
	for key, value := range annotations {
		if held, carried := s.Annotations[key]; carried && value != nil && held == *value {
			delete(annotations, key)
		}
	}
	if len(annotations) == 0 {
		return s, nil
	}
	return r.annotate(ctx, s, annotations)
}

// suspendAnnotating sets the Sandbox read as s Suspended and sets each of annotations on it, in
// one merge patch (mergePatch): the API server applies both or neither.
func (r *Runtime) suspendAnnotating(ctx context.Context, s *sandbox, annotations map[string]*string) (*sandbox, error) {
	return r.mergePatch(ctx, s, modeSuspended, annotations)
}

// annotate sets each of annotations on the Sandbox read as s, and removes each whose value is nil,
// in one merge patch that changes nothing else (mergePatch).
func (r *Runtime) annotate(ctx context.Context, s *sandbox, annotations map[string]*string) (*sandbox, error) {
	return r.mergePatch(ctx, s, "", annotations)
}

// mergePatch is the one JSON merge patch of the Sandbox read as s: it sets each of annotations on
// it and removes each whose value is nil, and sets its mode to mode where mode is not "". A merge
// patch sets those keys whatever other annotations the Sandbox carries, or none, and changes
// nothing else. It carries s's uid, which the API server refuses to change on a live object, so a
// Sandbox deleted and created again in between is never written: the fence recordAddresses keeps.
// It returns the Sandbox as the patch left it.
func (r *Runtime) mergePatch(ctx context.Context, s *sandbox, mode string, annotations map[string]*string) (*sandbox, error) {
	patch := map[string]any{"metadata": map[string]any{"uid": string(s.UID), "annotations": annotations}}
	if mode != "" {
		patch["spec"] = map[string]any{"operatingMode": mode}
	}
	body, err := json.Marshal(patch)
	if err != nil {
		return nil, err
	}
	patched, err := r.sandboxClient().Patch(ctx, s.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return nil, err
	}
	return decodeSandbox(patched)
}

// patch applies ops to the Sandbox read as s, as one JSON patch whose first operation tests s's
// uid, so a Sandbox deleted and recreated in between is never written. A JSON patch, not a merge
// patch: `add` replaces the pod template whole, where a merge patch would keep every key of the
// previous template the new one leaves out.
func (r *Runtime) patch(ctx context.Context, s *sandbox, ops ...jsonPatchOp) (*sandbox, error) {
	body, err := json.Marshal(append([]jsonPatchOp{{Op: "test", Path: "/metadata/uid", Value: string(s.UID)}}, ops...))
	if err != nil {
		return nil, err
	}
	u, err := r.sandboxClient().Patch(ctx, s.Name, types.JSONPatchType, body, metav1.PatchOptions{})
	if err != nil {
		return nil, err
	}
	return decodeSandbox(u)
}
