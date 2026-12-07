// Command bazel-replay replays the recorded ci.yaml runs of a window through a simulated Bazel
// cache, to read what each way of writing it would save and cost before it is cut over, and
// predicts the runs' wall times under it.
//
// Its model of a change: each change reaches the targets that read its files, and a merge-group
// build's tree holds main, the builds ahead and its own change. It reads:
//
//   - the recorded pull-request runs and merge-group builds of the window (gh api, by event and
//     day, or saved pages of the same shape), each started at its recorded start, a cancelled
//     run cut at its recorded end;
//   - each run's tree from a blobless clone (git.go), so a target's key is the content of the
//     files it reads (sim.go): two runs share a result exactly where those files agree;
//   - the Bazel graph of the required targets (graph.go), which holds the Bun and browser
//     targets, data and aggregates such as //:tree;
//   - the shard plan for the change's own full run (plan.go, planFile), each
//     job's fixed cost and cores, and each configured target's time from that run's build events
//     (times.go, through tools/bazelci/bep).
//
// It simulates every run cold (no lookup hits), warm under the upload job (a run's results
// readable when the run and its upload end), and warm under writes as each test ends, and prints
// the runner-minutes per merged change, the cache's own cost per merged change (cost.go), the
// share of each merge-group build's test seconds that run again although a build ahead ran the
// same target with the same inputs, the predicted wall times, the 20 configured targets with
// the most executed minutes, and a lifetime forecast of GitHub's artifact storage per merged
// change, including retention past the replay window (artifacts.go).
//
// A configured target is a label as one named configuration of the plan runs it on one
// architecture. One label can be several configured targets: in two configurations, or on both
// architectures. Each has its own place in its job, its own time, sizes and spawns, and its own
// cache entry, which it shares with another configured target only where their test spawns have
// the same input keys (execlog.InputKey). Its label alone names it in the graph and in the
// held-back file.
//
// The model. A run starts at its recorded start (run_started_at). Its changes job takes the
// changes job's fixed cost; then each job of the plan with a requested target starts, takes its
// fixed cost once, and runs its groups one after another: each group is
// one Bazel invocation, which starts when the group before it ends. A group runs its targets in
// the plan's order on as many workers as the job's runner has cores, each tagged exclusive alone
// after the group's others. Later groups consume their own invocation-start-to-first-action
// intervals from BEP, including analysis once. A merge-group build requests every target, a
// pull-request run every one but the held-back suites'. Ready build actions use the same cores
// and event queue as tests; consumers wait for their build dependencies. A warm cache starts
// with main's head at the window's start. New entries become readable after run/upload completion,
// or after the action completes under per-action writes. Forks use no remote cache.
// Cancellation charges work until the recorded cut and writes only completed actions.
// Build durations come from executed compact-log SpawnMetrics, never cache-hit lookup times.
// Missing test/build durations, logs and later-invocation setup intervals are listed; numeric
// predictions exclude unmeasured work and are not complete evidence while any input is missing.
// The cache's cost (cost.go, sim.go): each entry lookup is one request of the job's bazel-remote,
// which starts empty. A group first looks up the build spawns its requested targets need and no
// earlier group of its job needed (from the compact execution logs, logs.go), each keyed by the
// files its own target reads; a served test adds one request and its bytes for each blob under
// testlogs, and a spawn that runs on the runner fetches each input a served spawn made
// (--remote_download_minimal). Sizes come from the logs, from a test's manifest.json where its
// log has none. A merge-group build's upload writes every executed entry, a pull-request run's
// its tests' alone; a later write of an entry writes its index row alone. Storage is in
// byte-hours, as S3 meters it (tools/bazelci/bytehours): each entry from its write, under the
// bucket's lifecycle rules.
//
// Inputs of the full replay (each a file the change's own full run gives):
//
//	--graph        bazel query 'deps(<targets listed by the shard plan>)' --output=streamed_jsonproto at its head
//	--shard-plan   the shard-plan JSON envelope (plan.go, planFile), and the label file
//	               of each group, at its labels_file from the plan's directory
//	--artifacts    its downloaded bazel-results-* artifacts: each bep.json, and
//	               the manifest.json and execution-log.binpb.zst beside it
//	--fixed-costs  each job's start to first Bazel action (analysis included), cores and
//	               upload seconds; analysis_seconds is accepted but ignored (plan.go, FixedCosts)
//	--held-back    the held-back slow suites' labels, one a line
//
// and the runs: gh api (or --runs with pages --save-runs wrote), mapped through --git-dir.
// --prototype-run names the change's own full ci.yaml run and is required for a full replay.
// Its artifact list comes from gh api too, or from --prototype-artifacts, a file of the pages
// --save-prototype-artifacts wrote or that
//
//	gh api --paginate 'repos/<owner/name>/actions/runs/<run id>/artifacts?per_page=100'
//
// prints. See artifacts.go for list validation, required producer pairs and the lifetime forecast's
// nominal retention assumptions and one-hour metadata stamp allowance. The forecast changes neither
// measurement status nor --cost-out.
// With --dry-run it reads and maps the runs only, and prints how many it could map. With
// --cost-out it also writes its cost per merged change as JSON, for the cost reading.
//
// A job is named after its matrix and entry: shard-x86-64-1, browser-alone, lint. The plan's
// x86-64 is the fixed costs' x86_64. A stream's configured targets are those of the configuration
// and architecture its invocation's provenance names: its manifest's invocation token
// (<configuration>-<ordinal>) and architecture, or else the name of its directory, which must
// be that token, on the one architecture the plan runs the configuration on. The output names
// each stream that no configuration of the plan takes, and why, and the replay reads nothing of it.
//
// Its subcommand costs reads the cache's window cost and GitHub artifact window accrual beside the
// replay's estimates. See costs.go for the collection procedure, lookback and supported bounds.
//
// Exit codes: 0 complete measured replay (or dry run/cost reading), 1 failure, 2 usage error,
// 3 incomplete measurements (figures and --cost-out are still written).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/github"
	"github.com/sjawhar/legion/tools/bazelci/internal/shell"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	status := execute(ctx, os.Args, os.Stdout, os.Stderr)
	stop()
	os.Exit(status)
}

// usageError is a command line the program cannot run; it exits 2.
type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }

var errIncomplete = errors.New("replay measurements are incomplete")

// noArgs refuses every positional argument, as a usageError.
func noArgs(_ *cobra.Command, args []string) error {
	if len(args) > 0 {
		return usageError{fmt.Errorf("no arguments are taken, and %q was given", args)}
	}
	return nil
}

func execute(ctx context.Context, argv []string, stdout, stderr io.Writer) int {
	line := []string{filepath.Base(argv[0])}
	for _, a := range argv[1:] {
		line = append(line, shell.Quote(a))
	}
	fmt.Fprintln(stdout, strings.Join(line, " "))
	root := newRoot(stdout, stderr)
	root.SetArgs(argv[1:])
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "bazel-replay: %v\n", err)
	var usage usageError
	if errors.As(err, &usage) {
		return 2
	}
	if errors.Is(err, errIncomplete) {
		return 3
	}
	return 1
}

type options struct {
	repo, workflow      string
	since, until        string
	runs                []string
	saveRuns            string
	gitDir              string
	dryRun              bool
	graph, plan         string
	heldBack, artifacts string
	fixedCosts          string
	costOut             string
	prototypeRun        int64
	prototypeArtifacts  string
	savePrototype       string
}

func newRoot(stdout, stderr io.Writer) *cobra.Command {
	o := &options{}
	root := &cobra.Command{
		Use:           "bazel-replay",
		Short:         "Replay the recorded ci.yaml runs of a window through a simulated Bazel cache, and print what each way of writing it saves and costs",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return o.run(cmd.Context(), stdout, stderr)
		},
	}
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	root.CompletionOptions.DisableDefaultCmd = true
	root.AddCommand(newCosts(stdout))
	f := root.Flags()
	f.StringVar(&o.repo, "repo", publicRepository, "the repository, whose visibility also sets the price of its artifact storage")
	f.StringVar(&o.workflow, "workflow", "ci.yaml", "the workflow whose runs are replayed")
	f.StringVar(&o.since, "since", "", "the window's start, RFC 3339 (default: --until less 7 days)")
	f.StringVar(&o.until, "until", "", "the window's end, RFC 3339 (default: now, to the hour)")
	f.StringArrayVar(&o.runs, "runs", nil, "a file of saved `gh api --paginate` pages of the workflow's runs, in place of reading GitHub (repeatable)")
	f.StringVar(&o.saveRuns, "save-runs", "", "write each page gh api reads to this file, which --runs reads back")
	f.StringVar(&o.gitDir, "git-dir", "", "the blobless bare clone to read trees from, made where absent (default: $TMPDIR/bazel-replay/<owner>-<repo>.git)")
	f.BoolVar(&o.dryRun, "dry-run", false, "read and map the runs only, and print how many it could map")
	f.StringVar(&o.graph, "graph", "", "bazel query 'deps(<targets listed by the shard plan>)' --output=streamed_jsonproto at the change's head")
	f.StringVar(&o.plan, "shard-plan", "", "the shard-plan JSON envelope (plan.go, planFile), beside its label files")
	f.StringVar(&o.heldBack, "held-back", "", "the held-back slow suites' labels, one a line: a pull-request run does not request them")
	f.StringVar(&o.artifacts, "artifacts", "", "a directory of downloaded bazel-results-* artifacts; every bep.json under it is read")
	f.StringVar(&o.fixedCosts, "fixed-costs", "", "each job's fixed cost and cores, and the upload's time (JSON; see plan.go's FixedCosts)")
	f.StringVar(&o.costOut, "cost-out", "", "write the cost per merged change under each write path to this JSON file, which costs --estimate reads")
	f.Int64Var(&o.prototypeRun, "prototype-run", 0, "the change's own full ci.yaml run, whose bazel-results-* and bazel-cache-* artifact sizes the forecast of GitHub's artifact storage takes")
	f.StringVar(&o.prototypeArtifacts, "prototype-artifacts", "", "a file of saved `gh api --paginate` pages of --prototype-run's artifact list, in place of reading GitHub")
	f.StringVar(&o.savePrototype, "save-prototype-artifacts", "", "write the pages gh api reads of --prototype-run's artifact list to this file, which --prototype-artifacts reads back")
	return root
}

func (o *options) window() (since, until time.Time, err error) {
	until = time.Now().UTC().Truncate(time.Hour)
	if o.until != "" {
		if until, err = time.Parse(time.RFC3339, o.until); err != nil {
			return since, until, usageError{fmt.Errorf("--until: %w", err)}
		}
	}
	since = until.Add(-7 * 24 * time.Hour)
	if o.since != "" {
		if since, err = time.Parse(time.RFC3339, o.since); err != nil {
			return since, until, usageError{fmt.Errorf("--since: %w", err)}
		}
	}
	if !since.Before(until) {
		return since, until, usageError{fmt.Errorf("the window %s .. %s is empty", since.Format(time.RFC3339), until.Format(time.RFC3339))}
	}
	return since.UTC(), until.UTC(), nil
}

func (o *options) run(ctx context.Context, stdout, stderr io.Writer) error {
	since, until, err := o.window()
	if err != nil {
		return err
	}
	if !o.dryRun {
		for _, f := range []struct{ name, value string }{{"--graph", o.graph}, {"--shard-plan", o.plan}, {"--held-back", o.heldBack}, {"--artifacts", o.artifacts}, {"--fixed-costs", o.fixedCosts}} {
			if f.value == "" {
				return usageError{fmt.Errorf("%s is needed, or --dry-run", f.name)}
			}
		}
		if o.prototypeRun <= 0 {
			return usageError{errors.New("--prototype-run is needed, or --dry-run")}
		}
	}
	if o.prototypeArtifacts != "" && o.savePrototype != "" {
		return usageError{errors.New("--save-prototype-artifacts saves what gh api reads, and --prototype-artifacts reads no GitHub")}
	}
	// The full run's list is read first, so a list of another run fails before GitHub's runs are
	// read; the jobs it must cover come with the shard plan, below.
	var prototypeArtifacts []github.Artifact
	if !o.dryRun {
		if prototypeArtifacts, err = readPrototypeArtifacts(ctx, o.repo, o.prototypeRun, o.prototypeArtifacts, o.savePrototype, stderr); err != nil {
			return err
		}
	}
	var all []Run
	switch {
	case len(o.runs) > 0 && o.saveRuns != "":
		return usageError{errors.New("--save-runs saves what gh api reads, and --runs reads no GitHub")}
	case len(o.runs) > 0:
		all, err = ReadRunFiles(o.runs)
	case o.saveRuns != "":
		var f *os.File
		if f, err = os.Create(o.saveRuns); err != nil {
			return err
		}
		all, err = FetchRuns(ctx, o.repo, o.workflow, since, until, f, stderr)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	default:
		all, err = FetchRuns(ctx, o.repo, o.workflow, since, until, nil, stderr)
	}
	if err != nil {
		return err
	}
	runs, otherEvent, notCompleted, outside := selectRuns(all, since, until)
	fmt.Fprintf(stdout, "window %s .. %s\n", since.Format(time.RFC3339), until.Format(time.RFC3339))
	fmt.Fprintf(stdout, "read %d runs of %s; kept %d, dropped %d of other events, %d not completed, %d that started outside the window\n", len(all), o.workflow, len(runs), otherEvent, notCompleted, outside)

	dir := o.gitDir
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "bazel-replay", strings.ReplaceAll(o.repo, "/", "-")+".git")
	}
	g, err := openClone(ctx, dir, o.repo, stderr)
	if err != nil {
		return err
	}
	m, err := mapRuns(ctx, g, runs, since)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "main at the window's start: %s (reached %s)\n", m.Base, m.BaseAt.Format(time.RFC3339))
	type count struct{ read, mapped, cancelled, fork, merged int }
	counts := map[string]*count{eventPullRequest: {}, eventMergeGroup: {}}
	for _, r := range runs {
		c := counts[r.Event]
		c.read++
		if r.Mapped {
			c.mapped++
		}
		if r.Cancelled() {
			c.cancelled++
		}
		if r.Fork {
			c.fork++
		}
		if r.Merged {
			c.merged++
		}
	}
	pr, mg := counts[eventPullRequest], counts[eventMergeGroup]
	fmt.Fprintf(stdout, "pull-request runs: %d read, %d mapped to changed files (%d cancelled, %d from forks)\n", pr.read, pr.mapped, pr.cancelled, pr.fork)
	fmt.Fprintf(stdout, "merge-group builds: %d read, %d mapped to changed files (%d cancelled, %d merged)\n", mg.read, mg.mapped, mg.cancelled, mg.merged)
	fmt.Fprintf(stdout, "commits that could not be fetched (GitHub serves them no more, or the fetch failed): %d\n", m.Unfetched)
	if o.dryRun {
		fmt.Fprintln(stdout, "dry run: no graph, build events or fixed costs read, so no run is simulated")
		return nil
	}

	graph, err := ReadGraphFile(o.graph)
	if err != nil {
		return err
	}
	plan, err := ReadShardPlan(o.plan)
	if err != nil {
		return err
	}
	jobs := plan.Jobs
	prototype, err := newPrototype(o.prototypeRun, prototypeArtifacts, producers(jobs))
	if err != nil {
		return err
	}
	costs, err := ReadFixedCosts(o.fixedCosts)
	if err != nil {
		return err
	}
	if err := costs.apply(jobs); err != nil {
		return err
	}
	held, err := ReadLabels(o.heldBack)
	if err != nil {
		return err
	}
	times, sizes, logs, read, err := ReadResults(o.artifacts, jobs)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "graph: %d rules, %d source files; shard plan at %s: %d jobs\n", graph.Rules, graph.SourceFiles, plan.Head, len(jobs))
	fmt.Fprintf(stdout, "build events: %d streams, %d of them read; %d configured test targets timed (%d shards executed in more than one stream keep the longest); %d manifests, %d configured test targets with output sizes; %d execution logs, %d spawns (%d with no input key, each an entry of its configuration alone)\n",
		read.Streams, read.Streams-len(read.Unused), len(times), read.Several, read.Manifests, len(sizes), read.Logs, len(logs.spawns), logs.Unkeyed)
	for _, u := range read.Unused {
		fmt.Fprintf(stdout, "build events not read: %s\n", u)
	}
	fmt.Fprintf(stdout, "changes job %.0f s; upload %.0f s after a run's end\n", costs.changes(), costs.Upload)
	for _, j := range jobs {
		var configurations []string
		targets, back := 0, 0
		for _, g := range j.Groups {
			configurations = append(configurations, g.Configuration)
			targets += len(g.Labels)
			for _, t := range g.Labels {
				if held[t] {
					back++
				}
			}
		}
		fmt.Fprintf(stdout, "job %s: %s, %d cores, fixed %.0f s, %d groups (%s), %d targets, %d of them held back on pull requests\n", j.Name, j.Arch, j.Cores, j.Fixed, len(j.Groups), strings.Join(configurations, ", "), targets, back)
	}
	rp := &Replay{Runs: runs, Graph: graph, Jobs: jobs, HeldBack: held, Times: times, Sizes: sizes, Logs: logs, Changes: costs.changes(), Upload: costs.Upload, Since: since, Until: until}
	res, err := rp.Run()
	if err != nil {
		return err
	}
	unknown := 0
	for t := range held {
		if _, _, ok := graph.Rule(t); !ok {
			unknown++
		}
	}
	fmt.Fprintf(stdout, "held back on pull requests: %d labels (%d the graph does not hold)\n", len(held), unknown)
	res.Print(stdout, graph)
	fmt.Fprintln(stdout)
	printArtifactForecast(stdout, o.repo, prototype, runs, res.Merged)
	if o.costOut != "" {
		if err := writeEstimate(o.costOut, res.Estimate(since, until)); err != nil {
			return err
		}
	}
	if len(res.Missing) > 0 {
		return errIncomplete
	}
	return nil
}
