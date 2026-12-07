package sandbox

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/sjawhar/legion/daemon/internal/runtime"
)

var (
	_ runtime.IssuePodReader    = (*Runtime)(nil)
	_ runtime.IssueVolumeReader = (*Runtime)(nil)
)

// IssuePodImage says which image the pod of issue's Sandbox runs, read from the pod the runtime's
// store holds. The pod must be the Sandbox's own and must not have ended. It answers
// runtime.PodImageConfigured where every container of that pod, a role's or an init container,
// runs the image the daemon's configuration names (r.image), and runtime.PodImageOther where one
// runs another image. That reading is imageDrift's, the one the drift read gives as the image
// kind, so the idle release and the drift read agree about which pods run another image.
//
// The idle release reads this before it releases a pod. A pod on another image keeps working on
// it until its idle release: no relaunch replaces it for its image, and no update round opens
// over it for its image alone. The release takes it as it takes a pod on the configured image,
// and the issue's next pod is made on the configured image. Anything that leaves the image unread
// answers runtime.PodImageUnread: no Sandbox, no pod, a pod the Sandbox does not own, an ended
// pod, an issue key no Sandbox name can be built from, or a store read that fails (storedSandbox,
// which fails where the store cannot answer or the Sandbox it holds cannot be decoded). The
// release holds such a pod rather than guess which pod it would take.
//
// It is the informer's store and never an API call, as IssueSandbox is: the idle pass asks this
// of every pod of the project on every tick.
func (r *Runtime) IssuePodImage(issue string) runtime.PodImage {
	name, err := issueSandboxName(r.project, issue)
	if err != nil {
		return runtime.PodImageUnread
	}
	s, err := r.storedSandbox(name)
	if err != nil || s == nil {
		return runtime.PodImageUnread
	}
	pod := r.storedPod(name)
	if !ownedBy(pod, s.UID) || terminal(pod) {
		return runtime.PodImageUnread
	}
	if _, drifted := imageDrift(pod, r.image); drifted {
		return runtime.PodImageOther
	}
	return runtime.PodImageConfigured
}

// PodLacksTaskBranch satisfies runtime.IssuePodTaskBranches: the uid of the issue's live pod
// (IssuePodContract, the reading the reviewer's floor rule takes) whose record of its maker is below
// the first contract whose shim adopts a task's own branch, or records no maker (an older daemon's
// pod), and true (Contracts.BelowTaskBranch); "" and false where the issue has no Sandbox, no live
// pod, or a pod recorded at or above that contract, whatever image it runs. It reads the informers'
// stores and the runtime's clock alone, and makes no API call, as PodLacks does.
func (r *Runtime) PodLacksTaskBranch(issue string) (string, bool) {
	return r.livePodBelow(issue, Contracts.BelowTaskBranch)
}

// PodLacksMergedHeads satisfies runtime.IssuePodMergedHeads: the uid of the issue's live pod
// (IssuePodContract) whose record of its maker is below the first contract whose shim and launcher
// leave a workspace read's merged heads out of the work they count, or records no maker, and true
// (Contracts.BelowMergedHeads); "" and false where the issue has no Sandbox, no live pod, or a pod
// recorded at or above that contract, whatever image it runs. It reads the informers' stores and
// the runtime's clock alone, and makes no API call: the daemon asks it of each issue's pod at each
// sweep.
func (r *Runtime) PodLacksMergedHeads(issue string) (string, bool) {
	return r.livePodBelow(issue, Contracts.BelowMergedHeads)
}

// livePodBelow is the uid of the issue's live pod and true where below, one of the rules that read
// a pod's record of its maker against an entry (Contracts.BelowTaskBranch,
// Contracts.BelowMergedHeads), holds that pod below the entry under this runtime's contracts, and
// "" and false otherwise: the one reading of PodLacksTaskBranch and PodLacksMergedHeads.
func (r *Runtime) livePodBelow(issue string, below func(Contracts, PodContract) bool) (string, bool) {
	pod, live := r.IssuePodContract(issue)
	if !live || !below(r.contracts, pod) {
		return "", false
	}
	return pod.Pod, true
}

var (
	_ runtime.IssuePodTaskBranches = (*Runtime)(nil)
	_ runtime.IssuePodMergedHeads  = (*Runtime)(nil)
)

// IssuePodContract is the contract the live pod of issue's Sandbox records its maker at
// (contractAnnotation, read from the stored Sandbox's pod template), with that pod's uid, and
// whether a live pod is there to read: the daemon reads it before it hands a reviewer a task, and
// at each sweep, against its own floor (Contracts.Below), since a reviewer works only in a pod at
// or above the floor (internal/daemon's reviewerPods), PodLacksTaskBranch reads it against the
// first contract whose shim adopts a task's own branch (Contracts.BelowTaskBranch), and
// PodLacksMergedHeads against the first whose shim and launcher leave a workspace read's merged
// heads out (Contracts.BelowMergedHeads). live is
// false where the Sandbox holds no pod a launch would keep, by the one reading relaunch keeps a pod
// by (podLiveness): no Sandbox, a suspended one, no pod of its own, a pod that ended, whose init
// container failed, or that its node has not started past its start bound, the longer one of a
// Sandbox that owns a kept volume (startBoundFor). A launch then makes a fresh pod, which records
// this daemon's contract. It is the informer's store and no decode (storedObject), as IssuePod is.
func (r *Runtime) IssuePodContract(issue string) (PodContract, bool) {
	name, err := issueSandboxName(r.project, issue)
	if err != nil {
		return PodContract{}, false
	}
	u, err := r.storedObject(name)
	if err != nil || u == nil {
		return PodContract{}, false
	}
	mode, _, _ := unstructured.NestedString(u.Object, "spec", "operatingMode")
	pod := r.storedPod(name)
	if liveness := r.podLiveness(pod, u.GetUID(), mode == modeSuspended, storedOwnsKeptVolume(u)); !liveness.live || liveness.stuck {
		return PodContract{}, false
	}
	recorded, present, _ := unstructured.NestedString(u.Object, "spec", "podTemplate", "metadata", "annotations", contractAnnotation)
	return PodContract{Pod: string(pod.UID), Recorded: recorded, Present: present}, true
}

// podLiveness is how a launch reads the pod a Sandbox holds, by the Sandbox's uid, whether it is
// suspended and whether it owns a kept volume: live where the Sandbox is not suspended and the pod
// is its own, has not ended and has no failed init container; stuck where its node has not
// started it past its start bound (neverStarted over startBoundFor), with how long it has gone
// unstarted and how long its node has had it. A launch keeps a pod that is live and not stuck
// (relaunch), and IssuePodContract and PodLacks (through livePod) answer live by the same
// reading.
type podLiveness struct {
	live, stuck                    bool
	unstarted, scheduledFor, bound time.Duration
}

func (r *Runtime) podLiveness(pod *corev1.Pod, uid types.UID, suspended, keptVolume bool) podLiveness {
	_, initExit := failedInit(pod)
	l := podLiveness{bound: r.startBoundFor(keptVolume)}
	l.live = !suspended && ownedBy(pod, uid) && !terminal(pod) && initExit == nil
	l.unstarted, l.scheduledFor, l.stuck = neverStarted(pod, r.now(), l.bound)
	return l
}

// IssueSandbox says whether the runtime still holds the Sandbox of issue, and what that Sandbox
// is called: the one name every role claim of the issue shares, which its pod carries too
// (SandboxName, through issueSandboxName), read from the Sandbox the runtime's store holds. The
// name is built from the issue key and never read off the object, and the object is taken as the
// informer holds it (storedObject), never decoded: decoding a whole Sandbox to answer it would
// cost tens of kilobytes and hundreds of allocations, once per pod per tick. A release that takes
// the pod down records the name it took.
//
// A kept Sandbox an earlier release already released answers absent too (releasedKept): Suspended,
// owning the issue's kept volume and carrying the release's record that its Secrets are deleted
// (secretsReleasedAnnotation, with the Sandbox's own uid), read in place. A release keeps such a
// Sandbox for the issue's next pod (ReleaseIssue), and it runs no pod and owns no Secret, so
// nothing of it is the release's to take. The release of a pod no claim owns changes no claim, so
// it reads such an issue again at every pass: answered present, it would be released again at
// every pass. Answered absent, it is held as unowned_sandbox_gone, and no release row is written
// for it. A Suspended kept Sandbox that carries no record may still own its Secrets: a launch that
// failed after it wrote them leaves it so (suspendFailedLaunch). It answers present, so the
// release of a pod no claim owns releases it once. That release deletes its Secrets, keeps it and
// writes the record, and the next pass holds it. The release writes the record only after its
// deletes succeed, so the record is never on a Sandbox that still owns a Secret.
//
// A Sandbox that is going, or that a release of this runtime's has just kept, answers absent as
// well: a stored object that carries a deletionTimestamp, which the API server sets at a delete
// and keeps until the Sandbox's finalizers have run (a foreground delete's among them), and an
// object of which the runtime keeps one of its own writes the store does not show yet (taken) —
// its delete, or its release's record on a kept Sandbox. The API answers a write before the watch
// carries it to the store, and what the runtime keeps of the write answers for the store until it
// does. What is kept names the object by uid: a Sandbox made again under the same name answers
// present. The store and what is kept are read under one hold of mu (storedTaken), which notify
// holds while it drops what the store has caught up with, so no read pairs a store that has moved
// on with an entry about to go.
//
// It is the informer's store and never an API call: the idle pass asks this of every pod of the
// project on every tick, and a read per pod against the API server would cost the apiserver a
// request a pod a minute to answer what the runtime already watches. Anything that leaves the
// Sandbox unread — an issue key no name can be built from, a store that cannot answer, a
// Sandbox the store does not hold — answers present false with no name, which holds the pod
// rather than releasing it: a pod whose Sandbox cannot be read is one this daemon knows nothing
// about, and guessing it gone would release a pod the runtime still runs.
func (r *Runtime) IssueSandbox(issue string) (string, bool) {
	name, err := issueSandboxName(r.project, issue)
	if err != nil {
		return "", false
	}
	u, took, kept, err := r.storedTaken(name)
	if err != nil || u == nil {
		return "", false
	}
	// The deletion mark is read in place, as the object is: GetDeletionTimestamp parses it into a
	// metav1.Time it returns by pointer, and this read runs once per pod per tick.
	deleting, _, _ := unstructured.NestedFieldNoCopy(u.Object, "metadata", "deletionTimestamp")
	if deleting != nil || kept && took.uid == u.GetUID() || releasedKept(u) {
		return "", false
	}
	return name, true
}

// releasedKept is whether u is a kept Sandbox an earlier release already released: Suspended,
// owning the issue's kept volume (storedOwnsKeptVolume) and carrying that release's record with its
// own uid (recordsRelease). It runs no pod and owns no Secret, so nothing of it is a release's to
// take: IssueSandbox answers it absent, and a release finds nothing of it to release (endIssuePod).
// It reads u in place, with no decode.
func releasedKept(u *unstructured.Unstructured) bool {
	mode, _, _ := unstructured.NestedString(u.Object, "spec", "operatingMode")
	return mode == modeSuspended && recordsRelease(u, u.GetUID()) && storedOwnsKeptVolume(u)
}

// IssueKeepsVolume satisfies runtime.IssueVolumeReader: whether the issue's next launch keeps the
// kept volume of the Sandbox of issue that the runtime's store holds, and that volume is older than
// since. The daemon asks it with the time an update round opened, when the round's pod went before
// the round was over, and with the present time in the rename pass's live-pod rules, at each boot
// and each pod end. It is true where the Sandbox owns the issue's kept volume
// (storedOwnsKeptVolume), was made before since, carries no reset mark (volumeResetAnnotation), and
// has the disk shape that the configuration now renders for its issue (diskShapeChange over
// IssueDisks.templates, as the boot census compares it). A Sandbox made at or after since, by a
// reset or a launch into another disk shape (replaceSupersededSandbox), holds a new volume, which
// holds nothing of the round's pod. The next launch deletes a Sandbox that carries the mark
// (volumeReset) or that has another disk shape (supersededDisk), with its volume: a change of
// keep_volume, the issue's sandbox, the microVM block's storage class or issue_volume moves the
// shape, and each of them is also a reason for the round itself. It reads the object as the
// informer holds it, without a decode, as IssueSandbox does, and it decodes only the claim
// templates, at the end, for the shape. The daemon asks it only at those three moments, at the
// release of a pod no claim owns only for a pod that release would otherwise take with a read of its
// disk (internal/daemon's unowned pass, R6 of #5285), and at the fence of a start that waits for a
// pod no claim records only where the decline on record holds that pod because its read failed
// (internal/daemon's podlessDeclineHold), never at every tick of the
// idle pass, so that decode is rare. Anything that leaves the Sandbox unread answers
// false, and the issue of a round is then told what the issue of a pod on an ephemeral disk is
// told: the work its roles did not push is lost.
//
// The API server records a creation time to the second, and since has a finer resolution. So the
// comparison cuts since to the second too, and a Sandbox made in the second the round opened
// answers false, made before or after since in that second. The comparison errs toward a new
// volume: a Sandbox made after since never reads as made before it.
func (r *Runtime) IssueKeepsVolume(issue string, since time.Time) bool {
	name, err := issueSandboxName(r.project, issue)
	if err != nil {
		return false
	}
	u, err := r.storedObject(name)
	if err != nil || u == nil {
		return false
	}
	if !storedOwnsKeptVolume(u) || !u.GetCreationTimestamp().Time.Before(since.Truncate(time.Second)) {
		return false
	}
	if mark, _, _ := unstructured.NestedString(u.Object, "metadata", "annotations", volumeResetAnnotation); mark != "" {
		return false
	}
	held, readable := storedClaimTemplates(u)
	if !readable {
		return false
	}
	label, _, _ := unstructured.NestedString(u.Object, "metadata", "labels", labelIssue)
	want := IssueDisks{Sandbox: r.sandboxConfig, StorageClass: r.storageClass, Volume: r.volumeSize}.templates(r.project, label)
	return diskShapeChange(held, want) == ""
}

// storedClaimTemplates are the claim templates of a Sandbox as the API server or the informer holds
// it, each decoded in place without a copy of the object, and false where one of them cannot be
// read.
func storedClaimTemplates(u *unstructured.Unstructured) ([]volumeClaimTemplate, bool) {
	field, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "volumeClaimTemplates")
	stored, _ := field.([]any)
	templates := make([]volumeClaimTemplate, 0, len(stored))
	for _, item := range stored {
		object, ok := item.(map[string]any)
		if !ok {
			return nil, false
		}
		var template volumeClaimTemplate
		if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(object, &template); err != nil {
			return nil, false
		}
		templates = append(templates, template)
	}
	return templates, true
}

// IssuePod satisfies runtime.IssuePodReader: the uid of the pod issue's Sandbox holds now, ""
// where the runtime holds no Sandbox of issue or that Sandbox holds no pod of its own, read from
// the stores the runtime already watches, as IssueSandbox and PodDrift read them. The daemon's
// sweep asks it of an issue whose update round no claim records a pod for (internal/daemon's
// podlessRound), and the uid is what says whether the pod the round was opened over is the one
// still there.
//
// A pod is the Sandbox's own only where the Sandbox controls it (ownedBy), so a same-named pod of
// a Sandbox deleted and made again is no pod of this one. A pod that has run to its end, or is
// being ended under a suspension, is answered all the same: its disk is still there until the
// pod is deleted, and the round over it waits until it is gone rather than end over a disk that
// may still hold its workers' unpushed work. Where the Sandbox store cannot be read, or no Sandbox
// name can be built from the issue key, nothing is answered (read false), since a round must not
// end on a read that was never made, which is where this parts from IssueSandbox: that read
// holds a pod by answering it absent, and this one would end a round by doing so. The pod store
// is read through storedPod, which answers no pod for a read that fails as for one that finds
// none; the informer's store answers every read without an error, so that case is never met.
func (r *Runtime) IssuePod(issue string) (string, bool) {
	name, err := issueSandboxName(r.project, issue)
	if err != nil {
		return "", false
	}
	u, err := r.storedObject(name)
	if err != nil {
		return "", false
	}
	if u == nil {
		return "", true
	}
	pod := r.storedPod(name)
	if !ownedBy(pod, u.GetUID()) {
		return "", true
	}
	return string(pod.UID), true
}
