package sandbox

import "testing"

// mergedHeadsContracts are the contracts the tests below read a pod's record of its maker against:
// the first contract whose shim and launcher leave a workspace read's merged heads out at 245,
// above the task-branch adoption entry 235 and below this daemon's 250.
var mergedHeadsContracts = Contracts{Daemon: 250, Floor: 230, FirstFloor: 219, TaskBranch: 235, MergedHeads: 245}

// BelowMergedHeads reads a pod's record of its maker as BelowTaskBranch does, against its own
// entry: a record below MergedHeads is below, at or above it is not, a pod that records no maker
// counts as made at the first floor and is below, and a record that cannot be read as a number is
// below. The record between the two entries is below MergedHeads and at or above TaskBranch, so a
// rule that read the task-branch entry in its place fails it. A zero MergedHeads holds no pod
// below it, whatever the pod records.
func TestBelowMergedHeadsReadsThePodsRecordOfItsMaker(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		pod   PodContract
		below bool
	}{
		{name: "recorded below the entry, above the task-branch entry", pod: PodContract{Present: true, Recorded: "240"}, below: true},
		{name: "recorded at the entry", pod: PodContract{Present: true, Recorded: "245"}},
		{name: "recorded above the entry", pod: PodContract{Present: true, Recorded: "246"}},
		{name: "recording no maker", pod: PodContract{}, below: true},
		{name: "an unreadable record", pod: PodContract{Present: true, Recorded: "not-a-number"}, below: true},
		{name: "an empty record", pod: PodContract{Present: true, Recorded: ""}, below: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := mergedHeadsContracts.BelowMergedHeads(tc.pod); got != tc.below {
				t.Errorf("Contracts%+v.BelowMergedHeads(%+v) = %t, want %t", mergedHeadsContracts, tc.pod, got, tc.below)
			}
		})
	}

	zero := mergedHeadsContracts
	zero.MergedHeads = 0
	for _, pod := range []PodContract{
		{Present: true, Recorded: "1"},
		{Present: true, Recorded: "not-a-number"},
		{},
	} {
		if zero.BelowMergedHeads(pod) {
			t.Errorf("Contracts%+v.BelowMergedHeads(%+v) = true, want false: a zero entry holds no pod below it", zero, pod)
		}
	}
}

// The drift read's question of an issue's live pod, whether its shim and launcher ignore a
// workspace read's merged heads (PodLacksMergedHeads, Contracts.BelowMergedHeads over the reading
// IssuePodContract gives): a pod recorded below the entry answers its uid and true, and so does a
// pod that records no maker; a pod recorded at the entry answers "" and false, on the configured
// image and on another image alike, since the image decides nothing. Each row is a fresh rig over
// the tester's pod, read by a daemon restarted under mergedHeadsContracts, with the image of the
// row.
func TestAPodBelowTheWorkspaceMergedHeadsEntryLacksIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, recorded, image string
		lacks                 bool
	}{
		{name: "recorded below the entry", recorded: "244", lacks: true},
		{name: "recording no maker", recorded: "", lacks: true},
		{name: "recorded at the entry", recorded: "245"},
		{name: "recorded at the entry, on another image than the configured one", recorded: "245", image: nextImage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newRig(t, nil)
			loc := g.spawn(workerSpec(t))
			r2 := restartedOver(t, g, loc, func(o *Options) {
				o.Contracts = mergedHeadsContracts
				if tc.image != "" {
					o.Image = tc.image
				}
			})
			holdContract(t, g, r2, loc.Sandbox.Name, tc.recorded)
			if _, drifted := imageDrift(r2.storedPod(loc.Sandbox.Name), r2.image); drifted != (tc.image != "") {
				t.Fatalf("the pod's image drifted %t, want %t, or this row proves nothing of the image", drifted, tc.image != "")
			}
			uid, lacks := r2.PodLacksMergedHeads(testTree)
			if lacks != tc.lacks || (lacks && uid != loc.Sandbox.PodUID) || (!lacks && uid != "") {
				t.Errorf("PodLacksMergedHeads of a pod recorded at %q under %+v = %q, %t; want %t, naming the pod %s where true",
					tc.recorded, mergedHeadsContracts, uid, lacks, tc.lacks, loc.Sandbox.PodUID)
			}
		})
	}
}
