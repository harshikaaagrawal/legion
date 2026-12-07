package main

import (
	"cmp"
	"fmt"
	"io"
	"slices"
	"strings"
)

// quantile is the element at index min(n-1, int(p*n)) of the sorted values.
func quantile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := slices.Clone(values)
	slices.Sort(s)
	return s[min(len(s)-1, int(p*float64(len(s))))]
}

// RanAgainShares returns, for each merge-group build that ran to its end, the share of its test
// seconds it executed although a build ahead had begun the same target and shard with the same
// key.
func (p *PathResult) RanAgainShares() []float64 {
	var out []float64
	for _, r := range p.Runs {
		if r.Run.Event == eventMergeGroup && !r.Run.Cancelled() && r.TestSeconds > 0 {
			out = append(out, r.RanAgain/r.TestSeconds)
		}
	}
	return out
}

// RunnerMinutesPerMerged is the runner-minutes of every replayed run over the merged changes.
func (r *Result) RunnerMinutesPerMerged(p writePath) float64 {
	if r.Merged == 0 {
		return 0
	}
	var total float64
	for _, run := range r.Paths[p].Runs {
		total += run.Runner
	}
	return r.perMergedMinutes(total)
}

// BuildMinutesPerMerged returns executed build-action minutes and the part repeated from completed
// PR actions, over all replayed runs per merged change. Neither includes test seconds.
func (r *Result) BuildMinutesPerMerged(p writePath) (executed, repeated float64) {
	if r.Merged == 0 {
		return 0, 0
	}
	for _, run := range r.Paths[p].Runs {
		executed += run.BuildExecuted
		repeated += run.BuildRepeatedPR
	}
	return r.perMergedMinutes(executed), r.perMergedMinutes(repeated)
}

// perMergedMinutes converts seconds after the caller has established a nonzero merged count.
func (r *Result) perMergedMinutes(seconds float64) float64 {
	return seconds / 60 / float64(r.Merged)
}

// WallMinutes returns the wall minutes of the runs of event that ran to their end under p.
func (r *Result) WallMinutes(p writePath, event string) []float64 {
	var out []float64
	for _, run := range r.Paths[p].Runs {
		if run.Run.Event == event && !run.Run.Cancelled() {
			out = append(out, run.Wall/60)
		}
	}
	return out
}

// recordedMinutes returns the recorded minutes, start to end, of the runs of event that ran to
// their end.
func (r *Result) recordedMinutes(event string) []float64 {
	var out []float64
	for _, run := range r.Paths[pathUpload].Runs {
		if run.Run.Event == event && !run.Run.Cancelled() {
			out = append(out, run.Run.End.Sub(run.Run.Start).Minutes())
		}
	}
	return out
}

// TopExecuted returns the n configured targets with the most executed seconds under p, most
// first.
func (r *Result) TopExecuted(p writePath, n int) []int {
	ex := r.Paths[p].Executed
	idx := make([]int, 0, len(ex))
	for i, s := range ex {
		if s > 0 {
			idx = append(idx, i)
		}
	}
	slices.SortStableFunc(idx, func(a, b int) int {
		if c := cmp.Compare(ex[b], ex[a]); c != 0 {
			return c
		}
		x, y := r.Targets[a].Configured, r.Targets[b].Configured
		return cmp.Or(cmp.Compare(x.Label, y.Label), cmp.Compare(x.Configuration, y.Configuration), cmp.Compare(x.Arch, y.Arch))
	})
	return idx[:min(n, len(idx))]
}

// Print writes the replay's figures.
func (r *Result) Print(w io.Writer, g *Graph) {
	replayed := len(r.Paths[pathCold].Runs)
	fmt.Fprintf(w, "replayed %d runs (%d with no tree skipped); %d merge-group builds merged\n", replayed, r.Skipped, r.Merged)
	labels := map[string]bool{}
	for _, t := range r.Targets {
		labels[t.Label] = true
	}
	status := "complete"
	if len(r.Missing) > 0 {
		status = "incomplete"
	}
	fmt.Fprintf(w, "measurement status: %s (%d missing inputs); predictions exclude unmeasured work and are not complete cost evidence when inputs are missing\n", status, len(r.Missing))
	for _, missing := range r.Missing {
		fmt.Fprintf(w, "  missing: %s\n", missing)
	}
	fmt.Fprintf(w, "configured targets requested: %d, of %d labels; %d in build groups (actions, no tests); %d tests with missing durations\n",
		len(r.Targets), len(labels), r.Builds, r.Untimed)
	fmt.Fprintln(w)

	fmt.Fprintf(w, "runner-minutes per merged change (over %d merged changes):\n", r.Merged)
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		fmt.Fprintf(w, "  %-34s %8.1f\n", pathLabel(p), r.RunnerMinutesPerMerged(p))
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "build-action runner work per merged change in minutes (separate from test seconds):")
	fmt.Fprintf(w, "  %-34s %10s %18s\n", "", "executed", "repeated from PR")
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		executed, repeated := r.BuildMinutesPerMerged(p)
		fmt.Fprintf(w, "  %-34s %10.6f %18.6f\n", pathLabel(p), executed, repeated)
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "merge-group build-action work by run in seconds:")
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		for _, run := range r.Paths[p].Runs {
			if run.Run.Event == eventMergeGroup {
				fmt.Fprintf(w, "  %s run %d: build executed %.6f s, repeated from PR %d %.6f s\n",
					pathLabel(p), run.Run.ID, run.BuildExecuted, run.Run.PR, run.BuildRepeatedPR)
			}
		}
	}
	fmt.Fprintln(w)

	r.printCost(w)
	fmt.Fprintln(w)

	up, pt := r.Paths[pathUpload].RanAgainShares(), r.Paths[pathPerTest].RanAgainShares()
	fmt.Fprintf(w, "share of a merge-group build's test seconds run again although a build ahead ran the same target with the same inputs (%d builds that ran to their end):\n", len(up))
	fmt.Fprintf(w, "  %-34s %6s %6s\n", "", "p50", "p90")
	fmt.Fprintf(w, "  %-34s %6.3f %6.3f\n", pathUpload.String(), quantile(up, .5), quantile(up, .9))
	fmt.Fprintf(w, "  %-34s %6.3f %6.3f\n", pathPerTest.String(), quantile(pt, .5), quantile(pt, .9))
	d50, d90 := 100*(quantile(up, .5)-quantile(pt, .5)), 100*(quantile(up, .9)-quantile(pt, .9))
	fmt.Fprintf(w, "  %-34s %6.1f %6.1f\n", "difference, percentage points", d50, d90)
	if len(r.Missing) > 0 {
		fmt.Fprintln(w, "  incomplete measurements: these differences cannot decide the 10-point threshold")
	} else if d50 >= 10 || d90 >= 10 {
		fmt.Fprintln(w, "  a difference is 10 points or more")
	} else {
		fmt.Fprintln(w, "  both differences are under 10 points")
	}
	fmt.Fprintln(w)

	fmt.Fprintln(w, "predicted wall time in minutes under the upload job (changes, then the longest shard, browser or lint job), runs that ran to their end:")
	fmt.Fprintf(w, "  %-14s %6s %8s %8s %14s %14s\n", "", "runs", "p50", "p90", "recorded p50", "recorded p90")
	for _, ev := range []string{eventMergeGroup, eventPullRequest} {
		walls, rec := r.WallMinutes(pathUpload, ev), r.recordedMinutes(ev)
		name := strings.ReplaceAll(ev, "_", " ")
		fmt.Fprintf(w, "  %-14s %6d %8.1f %8.1f %14.1f %14.1f\n", name, len(walls), quantile(walls, .5), quantile(walls, .9), quantile(rec, .5), quantile(rec, .9))
		if q50, q90 := quantile(walls, .5), quantile(walls, .9); q50 > 10 || q90 > 20 {
			fmt.Fprintf(w, "  %s exceeds 10 minutes at the median or 20 at the 90th percentile\n", name)
		}
	}
	longest := map[string]int{}
	for _, run := range r.Paths[pathUpload].Runs {
		if !run.Run.Cancelled() {
			longest[run.Longest]++
		}
	}
	names := make([]string, 0, len(longest))
	for n := range longest {
		names = append(names, n)
	}
	slices.SortFunc(names, func(a, b string) int {
		if c := cmp.Compare(longest[b], longest[a]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	var parts []string
	for _, n := range names {
		parts = append(parts, fmt.Sprintf("%s %d", n, longest[n]))
	}
	fmt.Fprintf(w, "  the run's longest job, in how many runs: %s\n", strings.Join(parts, ", "))
	fmt.Fprintln(w)

	fmt.Fprintln(w, "the 20 configured test targets with the most executed test minutes, warm, upload job, and the aggregate each holds (the filegroup in its closure with the most files):")
	aggs := g.aggregates()
	for i, t := range r.TopExecuted(pathUpload, 20) {
		agg, n := aggs.of(r.Targets[t].Label)
		holds := "none"
		if agg != "" {
			holds = fmt.Sprintf("%s (%d files)", agg, n)
		}
		fmt.Fprintf(w, "  %2d. %8.1f min  %s  aggregate %s\n", i+1, r.Paths[pathUpload].Executed[t]/60, r.Targets[t].Configured, holds)
	}
}

// pathLabel names a write path as the output's rows do.
func pathLabel(p writePath) string {
	if p == pathCold {
		return "cold"
	}
	return "warm, " + p.String()
}

// printCost writes the cache's own cost per merged change, and the requests and bytes behind it.
func (r *Result) printCost(w io.Writer) {
	paths := []writePath{pathCold, pathUpload, pathPerTest}
	fmt.Fprintf(w, "the cache's own cost per merged change (over %d merged changes): storage in byte-hours, S3 requests by price class and downloaded bytes, each priced:\n", r.Merged)
	rows := make([]costRow, 0, len(paths))
	for _, p := range paths {
		rows = append(rows, costRow{pathLabel(p), r.CostPerMerged(p)})
	}
	printCostRows(w, rows)
	printPrices(w)
	fmt.Fprintln(w, "  storage: each entry's ActionResults (ac/) and blobs (cas/) from the upload's write, tagged as a pass, under the bucket's lifecycle rules; the replay's bucket starts empty")
	for _, p := range paths {
		s := r.Paths[p].Storage
		fmt.Fprintf(w, "  %s: %d objects held, %d of them expired by a rule inside the window\n", pathLabel(p), s.Objects, s.Expired)
	}
	fmt.Fprintln(w, "  cold: no lookup hits, and the upload job writes every executed entry; a merge-group build's upload writes every entry, a pull-request run's its tests' alone; a fork's run has no remote cache and writes nothing")
	fmt.Fprintf(w, "the cache's S3 requests and downloaded bytes over the window (sizes from the compact execution logs, from a manifest where a test has no log; each ActionResult %d bytes):\n", actionResultBytes)
	for _, js := range r.Sizes {
		fmt.Fprintf(w, "  job %s: %d test targets sized from execution logs (%d files from manifests), %d from a manifest alone (no execution log), %d with no size; %d build spawns from the logs\n",
			js.Name, js.FromLogs, js.ManifestFiles, js.Manifest, js.None, js.Builds)
	}
	for _, p := range paths {
		c := r.Paths[p].Cost
		fmt.Fprintf(w, "  %s: the jobs made %d S3 GET requests (%d of them misses, answered 404) and downloaded %d bytes; the upload job made %d S3 PUT requests that wrote and %d more refused (answered 412); the bucket gained %d bytes in %d objects\n",
			pathLabel(p), c.Reads, c.Misses, c.Downloaded, c.Writes, c.Refused, c.StoredBytes, c.StoredObjects)
		for _, js := range r.Sizes {
			j := r.Paths[p].Jobs[js.Name]
			fmt.Fprintf(w, "    job %s: %d S3 GET requests (%d of them misses), %d downloaded bytes\n", js.Name, j.Reads, j.Misses, j.Downloaded)
		}
	}
}
