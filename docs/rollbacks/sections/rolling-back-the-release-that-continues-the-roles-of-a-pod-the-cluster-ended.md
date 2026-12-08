# Rolling back the release that continues the roles of a pod the cluster ended

A deployment that lowered an issue request under this release puts that request back to its limit **before** it re-pins the earlier daemon image.
An earlier daemon annotates every issue pod `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` whatever its reservation ([Anatomy of a Sandbox pod](../../kubernetes.md#anatomy-of-a-sandbox-pod)).
So a deployment that re-pins the image first has its `Burstable` issue pods annotated again, and on GKE Autopilot each of them then takes a node of its own at the smaller request:
it would pay for a repack of the fleet and save nothing.
Raising each lowered request back to its limit first makes those pods `Guaranteed` again, which is the shape the earlier daemon's annotation was written for.
Each pod takes the new request at its own update round ([The disk dies with its pod](../../kubernetes.md#the-disk-dies-with-its-pod)), so wait those rounds out before you pin the earlier image.

An earlier daemon counts every pod end again as a stop of each role's process, as it did before this release.
One that reads what ended each watched pod still records that reading and writes its line ("What ended the pod" in [The disk dies with its pod](../../kubernetes.md#the-disk-dies-with-its-pod)); only a daemon from before that reading records none.
The uncharged continue keeps no column of its own in `claims`, so the rollback clears nothing of a claim's row.
