package main

import (
	"bufio"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

// ran is the drills' reader of a run's invocation directories: for each target an invocation
// requested it prints failed, ran, served or local. Each argument is one invocation's directory, or
// a job's bazel-results-* artifact, whose each directory is one invocation's (invocationDirs). It
// reads each invocation directory through the one reader of an invocation directory
// (bep.ReadInvocation), which refuses a compact log cut short and a pair of two invocations, and
// judges each executed test spawn by the one failure rule (analyze), the
// upload's and the daily comparison's. A test target failed where a test spawn of it failed by that
// rule, a Playwright row that failed and passed on its retry included; it was served when its
// TestResult has cachedRemotely, as a drill reads a served target; it is local when Bazel's
// persistent action cache served it (cachedLocally), which a CI job's caches, empty at its start,
// never should, so the reader names it apart and the comparison counts it as no served target; and
// it ran otherwise. A build-only target ran when a spawn of it in the compact log executed
// (cache_hit false), and was served otherwise. In a run of several invocations each target takes
// the status that ranks highest across them: failed, then ran, then local, then served.

// The statuses ran prints, in the order one invocation's outranks another's.
const (
	statusServed = "served"
	statusLocal  = "local"
	statusRan    = "ran"
	statusFailed = "failed"
)

var rank = map[string]int{statusServed: 0, statusLocal: 1, statusRan: 2, statusFailed: 3}

func newRan(stdout io.Writer) *cobra.Command {
	var compare string
	var baseline []string
	cmd := &cobra.Command{
		Use:   "ran [--compare LIST | --diff BASE_DIR ...] DIR...",
		Short: "Read target statuses or compare the input keys of two runs",
		Long: "Each DIR is one invocation's directory, a results directory or the invocation's bep.json and execution-log.binpb.zst as Bazel left them on the runner, or a job's downloaded bazel-results-* artifact, each of whose directories is one invocation's.\n" +
			"Without --diff, print whether each requested target failed, ran, was served or was a local cache hit.\n" +
			"With --compare, LIST holds one label a line (# starts a comment): each listed target that was served or not requested is printed as missing, each target that was not served (failed, ran or local) and is not listed as unexpected, and either fails.\n" +
			"With repeatable --diff BASE_DIR, each a DIR of the baseline run, compare those baseline invocations with the current DIR invocations. Print each differing argument, environment digest, platform property or typed input with its old/new encoded values. Missing or extra spawns and counts also fail. Unordered sections and invocation order do not affect the comparison.",
		Args: usageArgs(cobra.MinimumNArgs(1)),
		RunE: func(_ *cobra.Command, dirs []string) error {
			if len(baseline) > 0 && compare != "" {
				return usageError{fmt.Errorf("--diff and --compare cannot be used together")}
			}
			var before []string
			var err error
			if len(baseline) > 0 {
				before, err = ranInvocations(baseline)
				if err != nil {
					return err
				}
			}
			invocations, err := ranInvocations(dirs)
			if err != nil {
				return err
			}
			if len(baseline) > 0 {
				return diffRan(stdout, before, invocations)
			}
			status, err := readRan(invocations)
			if err != nil {
				return err
			}
			for _, label := range slices.Sorted(maps.Keys(status)) {
				fmt.Fprintf(stdout, "%s %s\n", plain(label), status[label])
			}
			if compare == "" {
				return nil
			}
			return compareRan(stdout, status, compare)
		},
	}
	cmd.Flags().StringVar(&compare, "compare", "", "a file of the labels that must run, one a line")
	cmd.Flags().StringArrayVar(&baseline, "diff", nil, "a baseline invocation directory or job's bazel-results-* artifact to compare with DIR (repeat for each)")
	return cmd
}

// readRan answers the status of each target the expanded invocation directories requested.
func readRan(dirs []string) (map[string]string, error) {
	status := map[string]string{}
	note := func(label, s string) {
		if have, ok := status[label]; !ok || rank[s] > rank[have] {
			status[label] = s
		}
	}
	for _, dir := range dirs {
		a, err := bep.ReadInvocation(dir)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		failed := map[string]bool{}
		for _, g := range analyze(a).tests {
			failed[g.label] = failed[g.label] || g.failed
		}
		tests := map[string]bool{}
		for _, r := range a.Stream.TestResults {
			tests[r.ID.Label] = true
			switch {
			case failed[r.ID.Label]:
				note(r.ID.Label, statusFailed)
			case r.ExecutionInfo.CachedRemotely:
				note(r.ID.Label, statusServed)
			case r.CachedLocally:
				note(r.ID.Label, statusLocal)
			default:
				note(r.ID.Label, statusRan)
			}
		}
		executed := map[string]bool{}
		for i := range a.Log.Spawns {
			if !a.Log.Spawns[i].CacheHit {
				executed[a.Log.Spawns[i].TargetLabel] = true
			}
		}
		for _, c := range a.Stream.Completed {
			if c.Aspect != "" || tests[c.Label] {
				continue
			}
			if executed[c.Label] {
				note(c.Label, statusRan)
			} else {
				note(c.Label, statusServed)
			}
		}
	}
	return status, nil
}

// ranInvocations answers the invocation directories that dirs stand for, in order: a directory
// that holds no bep.json, a job's results root, stands for each invocation directory in it
// (invocationDirs), and the root's request record is no invocation.
func ranInvocations(dirs []string) ([]string, error) {
	var invocations []string
	for _, dir := range dirs {
		found, err := invocationDirs(dir)
		if err != nil {
			return nil, err
		}
		invocations = append(invocations, found...)
	}
	return invocations, nil
}

// compareRan prints the difference between the targets that were not served and the list, and
// fails on one.
func compareRan(out io.Writer, status map[string]string, list string) error {
	f, err := os.Open(list)
	if err != nil {
		return err
	}
	defer f.Close()
	listed := map[string]bool{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		if line := strings.TrimSpace(s.Text()); line != "" && !strings.HasPrefix(line, "#") {
			listed[line] = true
		}
	}
	if err := s.Err(); err != nil {
		return err
	}
	var missing, unexpected []string
	for label := range listed {
		if s, ok := status[label]; !ok || s == statusServed {
			missing = append(missing, label)
		}
	}
	for label, s := range status {
		if s != statusServed && !listed[label] {
			unexpected = append(unexpected, label)
		}
	}
	slices.Sort(missing)
	slices.Sort(unexpected)
	for _, label := range missing {
		fmt.Fprintf(out, "missing %s\n", plain(label))
	}
	for _, label := range unexpected {
		fmt.Fprintf(out, "unexpected %s\n", plain(label))
	}
	if len(missing)+len(unexpected) > 0 {
		return fmt.Errorf("the targets that ran differ from the list's %d: %d missing, %d unexpected", len(listed), len(missing), len(unexpected))
	}
	fmt.Fprintf(out, "the targets that ran are the list's %d\n", len(listed))
	return nil
}
