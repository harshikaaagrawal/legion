package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
	"github.com/sjawhar/legion/tools/bazelci/github"
	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

// The upload of one attempt of a run of ci.yaml. It reads the run, the attempt and the artifacts
// from GitHub's API, never from its inputs beyond the run and the attempt. Each job of the attempt
// has two artifacts, bazel-results-<job>-<attempt> and bazel-cache-<job>-<attempt>, each with one
// directory for each invocation of the job, paired by name; the upload reads each artifact once.
// It writes in this order, across every job and invocation of the attempt:
//
//  1. a failure entry (bucket.FailureEntry) at ac/<D>, over any object, for each digest D of a test
//     spawn that failed by the one failure rule (analyze) on any try of any attempt, a timeout, a
//     pass on a later try and a Playwright row that failed on a try included; a failure in the
//     daily audit mode, whose spawn records no digest, takes each D the index holds for its input
//     key;
//  2. attempt 1 only: each blob a pass entry of step 3 names, created where the bucket holds none,
//     after its bytes were checked against its name, and each one the bucket holds copied onto
//     itself, so the lifecycle rules count its days from now;
//  3. attempt 1 only: each pass entry of a spawn the invocation's compact log records as executed
//     with that digest, as a conditional create (a 412 where any entry is: the expected answer);
//     a run of a branch's own code (a pull request's, a dispatch of another branch than main or a
//     scratch/ one, a run named for main whose head commit is no commit of refs/heads/main) takes
//     the entries of test actions alone, and the log names each entry its scope leaves out apart
//     from each entry refused;
//  4. one index row for each executed test spawn with a digest (none of the audit mode);
//  5. the marker uploads/<run>-<attempt>, last, once every write before it succeeded.
//
// What it cannot trust it refuses, names in one ::warning:: line for each refused source, and goes
// on with the rest: an artifact of another run, of another attempt or outside its attempt's window,
// an expired one, a cache artifact with no results partner, a results artifact that does not
// extract or passes its bound, a file at a results artifact's root other than the job's request
// record, an invocation directory of a results artifact that does not validate or whose origin is
// not the run, the attempt, the repository, the job its artifact names and the invocation its
// directory names, an invocation directory of a cache artifact with no results partner or whose
// invocation-id.txt is not its partner's Bazel UUID, and a run's cache artifacts over their bounds.
// A refused results artifact gives nothing, and a refused invocation nothing of it, while its
// neighbors are read; a refused cache artifact or invocation directory gives no blob and no pass,
// and its results' failure records and rows are still written, since a failure is always safe to
// record. No new try changes such a refusal, so none fails the upload. It fails where a
// read of GitHub, a read or a write of the bucket, the sign-in or the runner's disk failed, and
// where its input names a run or an attempt it refuses whole (github.Client.Source: a run GitHub
// does not have, another workflow's run, a fork's run, an attempt the run does not have or that
// has not ended), but for a fork's run under workflow_run, which it skips.
//
// Each pass entry, blob and row of a pass carries the tag legion-expire=yes, which the bucket's
// lifecycle rules match; a failure entry, its row and the marker carry none. A dispatched run of a
// scratch/ branch writes into the scratch/ namespace; every other run into the shared one. A
// fork's run writes nothing. A run named for main whose head commit is no commit of
// refs/heads/main, such as a run of a tag named main, takes what a run of a branch's own code
// takes, and the upload names it in a warning.

// uploadOptions are the upload's flags.
type uploadOptions struct {
	run              int64
	attempt          int
	trigger          string
	bucket           bucketFlags
	deadline         time.Duration
	repository       string
	githubAPI        string
	audience         string
	credentialExpiry string
	retry            bucket.Retry
	writers          int
}

func newUpload(stdout io.Writer) *cobra.Command {
	o := uploadOptions{retry: bucket.UploadRetry}
	cmd := &cobra.Command{
		Use:   "upload",
		Short: "Write one attempt of a ci.yaml run into the remote cache's bucket from its invocation artifacts",
		Long: "Write one attempt of a ci.yaml run into the bucket: its failure records first, then on a first attempt its blobs and pass entries, its index rows and its marker.\n" +
			"GITHUB_TOKEN reads the run, its attempts and its artifacts; AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN, which aws-actions/configure-aws-credentials sets for the writer role, sign the writes, and each request to the bucket is recorded into --request-record.",
		Args: usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch {
			case o.run <= 0 || o.attempt < 1:
				return usageError{fmt.Errorf("--run %d and --attempt %d: both start at 1", o.run, o.attempt)}
			case o.trigger != "workflow_run" && o.trigger != "workflow_dispatch":
				return usageError{fmt.Errorf("--trigger %q is neither workflow_run nor workflow_dispatch", o.trigger)}
			case o.bucket.missing() || o.repository == "":
				return usageError{errors.New("--bucket, --region, --request-record and --repository are required")}
			case o.writers < 1:
				return usageError{fmt.Errorf("--writers %d: at least 1", o.writers)}
			}
			return o.upload(cmd.Context(), stdout)
		},
	}
	f := cmd.Flags()
	f.Int64Var(&o.run, "run", 0, "the ci.yaml run's id")
	f.IntVar(&o.attempt, "attempt", 0, "the run's attempt")
	// --trigger is the upload workflow's own event (github.event_name), not a fact of the run it
	// uploads, which the program reads from GitHub's API alone: it decides only what a fork's run
	// gives, success with no write under workflow_run (every fork pull request's run starts an
	// upload) and a refusal under workflow_dispatch (a dispatch names a run, and the sweep never
	// dispatches a fork's).
	f.StringVar(&o.trigger, "trigger", "", "the upload workflow's event: workflow_run (a fork's run is skipped) or workflow_dispatch (a fork's run is refused)")
	o.bucket.register(cmd, "bazel-cache-upload")
	f.DurationVar(&o.deadline, "deadline", 15*time.Minute, "the upload's own time limit: at it the upload fails and names the run")
	f.StringVar(&o.repository, "repository", os.Getenv("GITHUB_REPOSITORY"), "the repository of the run (owner/name)")
	f.StringVar(&o.githubAPI, "github-api", github.DefaultAPI(), "GitHub's REST API")
	// sts.amazonaws.com is the audience configure-aws-credentials asks for and the one the writer
	// role's trust admits.
	f.StringVar(&o.audience, "id-token-audience", "sts.amazonaws.com", "the audience of the GitHub ID token whose claims the upload prints")
	f.StringVar(&o.credentialExpiry, "credential-expiry", "", "when the AWS credentials expire (configure-aws-credentials' aws-expiration output), which the upload prints")
	f.DurationVar(&o.retry.Initial, "retry-initial", o.retry.Initial, "the wait before a write's second try")
	f.DurationVar(&o.retry.Max, "retry-max", o.retry.Max, "the longest wait between two tries")
	f.DurationVar(&o.retry.TryTimeout, "try-timeout", o.retry.TryTimeout, fmt.Sprintf("the time one try waits for the bucket's answer, beside the time a write's bytes take at its writer's share of %d MB/s", uploadBandwidth/1_000_000))
	// 16 requests at once: a full run brings thousands of entries and more blobs (a blob takes a
	// read, then a create or a copy; an entry its create), and one at a time at tens of
	// milliseconds each would pass the 15-minute deadline; S3 takes thousands a second on a
	// prefix, and the job's runner has 4 cores. The downloads take bounds of their own: at most
	// resultsAtOnce results artifacts at once, fewer where --writers is less, and the cache
	// artifacts one at a time (readPayloads).
	f.IntVar(&o.writers, "writers", 16, fmt.Sprintf("the requests the upload sends the bucket at once; it downloads no more results artifacts at once than this, and never more than %d", resultsAtOnce))
	for _, hidden := range []string{"retry-initial", "retry-max", "try-timeout", "writers"} {
		_ = f.MarkHidden(hidden)
	}
	return cmd
}

// scope is what a run's upload takes, and where it writes it.
type scope struct {
	namespace bucket.Namespace
	// every says it takes every first-attempt entry; otherwise the entries of test actions alone.
	every bool
	what  string
}

// ownCode is the scope of a run of a branch's own code, which what names: the entries of test
// actions alone, in the shared namespace.
func ownCode(what string) scope {
	return scope{namespace: bucket.Shared, what: what}
}

// classify reads a run's scope from GitHub's record of it: a merge group's run and a run on main
// take every entry, a drill's dispatched run of a scratch/ branch every entry under scratch/, and
// any other run, a run of a branch's own code, the entries of test actions alone. GitHub names a
// run of a tag by the tag's name, so a run whose branch reads main is main's only where onMain
// shows its head commit to be one of refs/heads/main; any other such run is a run of a branch's
// own code, which classify names in a warning. It answers onMain's error.
func (u *uploader) classify(ctx context.Context, run *github.Run) (scope, error) {
	switch {
	case run.Event == "merge_group":
		return scope{namespace: bucket.Shared, every: true, what: "a merge group's run"}, nil
	case run.HeadBranch == "main" && (run.Event == "schedule" || run.Event == "workflow_dispatch" || run.Event == "push"):
		why, err := u.onMain(ctx, run)
		switch {
		case err != nil:
			return scope{}, err
		case why == "":
			return scope{namespace: bucket.Shared, every: true, what: "a run on main"}, nil
		}
		u.warn(fmt.Sprintf("run %d is a %s run named for main, and its head commit %s is no commit of refs/heads/main (%s): it takes what a run of a branch's own code takes", run.ID, run.Event, run.HeadSHA, why))
		return ownCode("a run named for main whose head commit is no commit of refs/heads/main"), nil
	case namespaceOf(run.Event, run.HeadBranch) == bucket.Scratch:
		return scope{namespace: bucket.Scratch, every: true, what: "a drill's dispatched run of a scratch/ branch"}, nil
	}
	return ownCode("a run of a branch's own code"), nil
}

// onMain says why the run's head commit is not shown to be one of refs/heads/main, and is "" where
// GitHub compares it with main as identical or behind. Any other status is a reason, and so is a
// compare GitHub answers 404, as for a commit that shares no history with main or that is gone,
// since no new try changes either answer. A compare GitHub does not answer, or answers with another
// error, is an error.
func (u *uploader) onMain(ctx context.Context, run *github.Run) (string, error) {
	status, err := u.gh.Compare(ctx, "refs/heads/main", run.HeadSHA)
	switch {
	case errors.Is(err, github.ErrNotFound):
		return "GitHub's compare of it with main answers 404, as for a commit that shares no history with main or that is gone", nil
	case err != nil:
		return "", err
	case status == "identical" || status == "behind":
		return "", nil
	}
	return "GitHub compares it as " + status + " with main", nil
}

// namespaceOf is the namespace a run of the event on the branch reads and writes: a drill's
// dispatched run of a scratch/ branch has the scratch/ one, every other run the shared one. The
// upload reads the two from GitHub's record of the run, the daily comparison from its own job.
func namespaceOf(event, branch string) bucket.Namespace {
	if event == "workflow_dispatch" && strings.HasPrefix(branch, "scratch/") {
		return bucket.Scratch
	}
	return bucket.Shared
}

// lineLog writes whole lines to out, one writer at a time, each on one line: a control character
// in what it prints, which may be text a run controls, is written as its escape (plain).
type lineLog struct {
	mu  sync.Mutex
	out io.Writer
}

func (l *lineLog) logf(format string, args ...any) {
	line := plain(fmt.Sprintf(format, args...))
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintln(l.out, line)
}

// uploader is one upload's state.
type uploader struct {
	o uploadOptions
	// lineLog's mutex guards problems too.
	lineLog

	gh    *github.Client
	b     bucket.Bucket
	run   *github.Run
	att   *github.Run
	scope scope
	now   time.Time
	work  string

	// problems are the sources the upload refused, each printed as one ::warning:: line at its end;
	// missing are the invocations, <cache artifact>/<invocation>, of an attempt that failed, was
	// cancelled or timed out whose cache payload the attempt does not have.
	problems []string
	missing  []string

	failures, blobsWritten, blobsFound, passes, existed, leftOut, refused, rows atomic.Int64
}

// problem records one refused source and why.
func (u *uploader) problem(format string, args ...any) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.problems = append(u.problems, fmt.Sprintf(format, args...))
}

// bucketError is a write or read the bucket did not answer within the deadline, or refused.
type bucketError struct{ err error }

func (e bucketError) Error() string { return e.err.Error() }

func (e bucketError) Unwrap() error { return e.err }

// bucketFlags say which bucket a command reaches, and where it records each request it sends
// there: the upload's and the daily comparison's flags alike.
type bucketFlags struct {
	name, region, endpoint string
	// record is the directory of the request record, and recordName its file's name there.
	record, recordName string
}

// register adds the flags to cmd; recordName names the command's record file, apart from the
// record of bazel-remote's requests (bazel-s3proxy's) that a job keeps in the same directory.
func (b *bucketFlags) register(cmd *cobra.Command, recordName string) {
	b.recordName = recordName
	f := cmd.Flags()
	f.StringVar(&b.name, "bucket", "", "the bucket")
	f.StringVar(&b.region, "region", os.Getenv("AWS_REGION"), "the bucket's AWS region")
	f.StringVar(&b.endpoint, "endpoint", "", "the base URL of a stand-in of S3 to reach instead of AWS's endpoint of --region")
	f.StringVar(&b.record, "request-record", "", "the directory that keeps the record of every request sent to the bucket, in "+recordName+s3record.FileSuffix+" (tools/bazelci/s3record), made where absent")
	_ = f.MarkHidden("endpoint")
}

// missing says a flag the bucket needs is empty.
func (b *bucketFlags) missing() bool {
	return b.name == "" || b.region == "" || b.record == ""
}

// openBucket is the S3 client of the bucket b names, signed with the credentials
// aws-actions/configure-aws-credentials leaves in the environment for the job's role (the
// writer's for the upload, the reader's for the daily comparison), and the close of its request
// record. The client sends each request through s3record's Transport, which records it where it
// leaves the job, with its method and the bytes of its answer, for the reading of the cache's
// cost (bazel-replay costs). It is the one place that builds the bucket's client: the upload and
// the daily comparison reach the bucket through the bucket.Bucket it answers alone.
func openBucket(b bucketFlags) (bucket.Bucket, func() error, error) {
	creds, err := bucket.EnvironmentCredentials()
	if err != nil {
		return nil, nil, err
	}
	rec, err := s3record.Open(b.record, b.recordName)
	if err != nil {
		return nil, nil, err
	}
	// s3record's own upstream: it uses no proxy, so a request leaves the job here and is recorded
	// once, beside bazel-remote's requests that bazel-s3proxy records, and it asks for no
	// compression, so an answer's bytes are the ones S3 sent.
	client := bucket.NewS3(bucket.S3Options{
		Bucket: b.name, Region: b.region, Endpoint: b.endpoint, Credentials: creds,
		HTTPClient: &http.Client{Transport: s3record.Transport(s3record.DefaultUpstream(), rec)},
	})
	return client, rec.Close, nil
}

func (o uploadOptions) upload(ctx context.Context, out io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, o.deadline)
	defer cancel()
	u := &uploader{o: o, lineLog: lineLog{out: out}, now: time.Now().UTC().Truncate(time.Millisecond)}
	u.gh = github.NewClient(o.githubAPI, o.repository, os.Getenv("GITHUB_TOKEN"))
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("upload of run %d attempt %d: %s; nothing written", o.run, o.attempt, fmt.Sprintf(format, args...))
	}
	run, att, err := u.gh.Source(ctx, o.run, o.attempt)
	var refusal *github.Refusal
	switch {
	case errors.As(err, &refusal) && refusal.Fork && o.trigger == "workflow_run":
		u.logf("%s: nothing to upload", refusal.Why)
		return nil
	case err != nil:
		return refuse("%v", err)
	}
	u.run, u.att = run, att
	if u.scope, err = u.classify(ctx, run); err != nil {
		return refuse("%v", err)
	}
	takes := "takes every first-attempt entry"
	switch {
	case o.attempt > 1:
		takes = fmt.Sprintf("takes failures only, since attempt %d is no first attempt", o.attempt)
	case !u.scope.every:
		takes = "takes test entries only"
	}
	u.logf("upload of run %d attempt %d: %s on %s at %s, ended %s (%s); namespace %s; %s", run.ID, o.attempt, run.Event, run.HeadBranch, run.HeadSHA, att.Conclusion, u.scope.what, u.scope.namespace, takes)

	list, err := u.gh.Artifacts(ctx, o.run)
	if err != nil {
		return refuse("%v", err)
	}
	sel := selectAttempt(list, run.ID, o.attempt, att.RunStartedAt, att.UpdatedAt)
	u.problems = sel.problems
	if len(sel.pairs) == 0 && len(sel.problems) == 0 {
		if sel.any {
			u.logf("no invocation artifacts of attempt %d: nothing written", o.attempt)
		} else {
			u.logf("no invocation artifacts: nothing written")
		}
		return nil
	}
	u.printCredentials(ctx)

	b, closeRecord, err := openBucket(o.bucket)
	if err != nil {
		return refuse("%v", err)
	}
	retry := o.retry
	retry.Log = u.logf
	retry.Rate = uploadBandwidth / int64(o.writers)
	u.b = bucket.WithRetry(b, retry)
	if u.work, err = os.MkdirTemp("", "bazel-cache-upload-"); err != nil {
		return errors.Join(err, closeRecord())
	}
	err = u.write(ctx, sel.pairs)
	err = errors.Join(err, os.RemoveAll(u.work), closeRecord())
	// The artifacts are read several at once, so the refusals come in no set order.
	slices.Sort(u.problems)
	for _, p := range u.problems {
		u.warn(p)
	}
	var unanswered bucketError
	if errors.As(err, &unanswered) {
		return fmt.Errorf("upload of run %d attempt %d did not reach the bucket: %w", o.run, o.attempt, err)
	}
	if err != nil {
		return fmt.Errorf("upload of run %d attempt %d: %w", o.run, o.attempt, err)
	}
	u.logf("upload of run %d attempt %d: %d failure records, %d blobs written and %d found, %d pass entries written, %d entries that existed, %d entries the run's scope leaves out, %d entries refused, %d index rows; %d sources refused",
		o.run, o.attempt, u.failures.Load(), u.blobsWritten.Load(), u.blobsFound.Load(), u.passes.Load(), u.existed.Load(), u.leftOut.Load(), u.refused.Load(), u.rows.Load(), len(u.problems))
	return nil
}

// uploadBandwidth is the least bandwidth to S3, in bytes a second, that the upload takes a runner
// to have for its writers to share: 50 MB/s, a fraction of a GitHub-hosted runner's. Each write's
// try waits its time limit plus its bytes at its writer's share of it (bucket.Retry's Rate), so a
// try that is only slow is not cut and started again from its first byte. With
// bucket.UploadRetry's 2 minutes and 16 writers, a 1 GiB blob's try waits about 7.7 minutes and a
// 2 GiB blob's about 13.5, so a write of a blob over about 1 GiB that S3 does not answer gets no
// second try of its whole limit within the 15-minute deadline, and one near 2 GiB a minute and a
// half at most: the upload then fails, naming the run, and the sweep's new upload writes the blob
// again.
const uploadBandwidth = 50_000_000

// warn prints one refusal as a workflow command, so the run's page shows it: one line, with the
// command's data escaped.
func (u *uploader) warn(what string) {
	u.logf("::warning::upload of run %d attempt %d: %s", u.o.run, u.o.attempt, strings.ReplaceAll(what, "%", "%25"))
}

// job is one job attempt's pair of artifacts and what the upload read of it.
type job struct {
	pair pair
	// invocations are the invocation directories of its results artifact that validated.
	invocations []*invocationFacts
	// named are the names of every invocation directory its results artifact holds, refused ones
	// included, so a cache directory of a refused invocation is not named a second time.
	named map[string]bool
	// dir is its extracted cache artifact; empty where the disk holds none.
	dir string
}

// invocationFacts is one invocation of a job whose results validated.
type invocationFacts struct {
	// name is the invocation token, the name of its directory in both artifacts of its job.
	name  string
	facts *facts
	// payload is its directory of the extracted cache artifact; empty where it has none the upload
	// takes.
	payload payload
}

// write downloads and reads the selected pairs and writes the bucket in the order of the
// package's comment: every job's results first, then every failure record, and only then any
// cache payload.
func (u *uploader) write(ctx context.Context, pairs []pair) error {
	jobs := make([]*job, len(pairs))
	for i, p := range pairs {
		jobs[i] = &job{pair: p}
	}
	if err := parallel(ctx, min(u.o.writers, resultsAtOnce), jobs, u.readResults); err != nil {
		return err
	}
	var invocations []*invocationFacts
	for _, j := range jobs {
		invocations = append(invocations, j.invocations...)
	}
	failed, err := u.writeFailures(ctx, invocations)
	if err != nil {
		return err
	}
	if u.o.attempt == 1 {
		if err := u.readPayloads(ctx, jobs); err != nil {
			return err
		}
		entries, err := u.prepare(ctx, invocations, failed)
		if err != nil {
			return err
		}
		if err := u.writeBlobs(ctx, entries); err != nil {
			return err
		}
		if err := u.writePasses(ctx, entries); err != nil {
			return err
		}
	}
	if err := u.writeRows(ctx, invocations); err != nil {
		return err
	}
	if len(u.missing) > 0 {
		if len(u.missing) == len(invocations) {
			u.logf("failure records complete; source cache payload missing; no pass entries uploaded")
		} else {
			u.logf("failure records complete; source cache payload missing for %s; no pass entries of them uploaded", strings.Join(u.missing, ", "))
		}
	}
	marker, err := json.Marshal(map[string]any{
		"schema_version": 1, "run": u.o.run, "attempt": u.o.attempt, "namespace": u.scope.namespace.String(),
		"failures": u.failures.Load(), "passes": u.passes.Load(), "blobs_written": u.blobsWritten.Load(), "rows": u.rows.Load(),
	})
	if err != nil {
		return err
	}
	return u.bucketCall(u.b.Put(ctx, u.scope.namespace.Marker(u.o.run, u.o.attempt), bucket.Bytes(append(marker, '\n')), u.meta(bucket.KindMarker, false)))
}

// bucketCall marks a bucket's error as one, for the upload's message.
func (u *uploader) bucketCall(err error) error {
	if err == nil {
		return nil
	}
	return bucketError{err}
}

func (u *uploader) meta(kind bucket.Kind, expire bool) bucket.Meta {
	return bucket.Meta{Kind: kind, Run: u.o.run, Attempt: u.o.attempt, Expire: expire}
}

// These disk-read boundaries allow isolated tests of environment failures without damaging the
// filesystem that holds the test's artifacts.
var (
	readArtifact     = bep.ReadArtifact
	readInvocationID = os.ReadFile
)

// readResults downloads and extracts a job's results artifact once, validates and judges each
// invocation directory in it, and removes the artifact from the disk once judged. It refuses the
// whole artifact, as a problem, where its archive or files pass maxResultsBytes, or its members
// or files and directories pass maxResultsFiles. It refuses one invocation, as a problem, and
// reads its neighbors, where it does not validate or names another origin (readInvocation). It
// names each file at the root other than the job's request record, and reads none of them.
func (u *uploader) readResults(ctx context.Context, j *job) error {
	p := j.pair
	if p.results.SizeInBytes > maxResultsBytes {
		u.problem("the results artifact %s (%d) is an archive of %d bytes, over the %d a results artifact may hold: nothing of it is uploaded", p.results.Name, p.results.ID, p.results.SizeInBytes, int64(maxResultsBytes))
		return nil
	}
	dir := filepath.Join(u.work, p.results.Name)
	archive := dir + ".zip"
	if err := u.gh.Download(ctx, p.results.Artifact, archive); err != nil {
		return err
	}
	_, err := extractArchive(archive, dir, maxResultsFiles, extraction{maxBytes: maxResultsBytes, maxFiles: maxResultsFiles})
	if rerr := os.Remove(archive); rerr != nil {
		return errors.Join(err, rerr)
	}
	defer os.RemoveAll(dir)
	if err != nil {
		if isLocal(err) {
			return err
		}
		u.problem("the results artifact %s (%d): %v: nothing of it is uploaded", p.results.Name, p.results.ID, err)
		return nil
	}
	// Extraction makes no directory for an archive with no file, so a missing one holds nothing.
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	j.named = map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		switch {
		case e.IsDir():
			j.named[name] = true
			inv, err := u.readInvocation(p, dir, name)
			if err != nil {
				return err
			}
			if inv != nil {
				j.invocations = append(j.invocations, inv)
			}
		case name != requestRecord:
			u.problem("the results artifact %s (%d) holds %s at its root, which is neither an invocation's directory nor the job's %s: it is not read", p.results.Name, p.results.ID, name, requestRecord)
		}
	}
	if len(j.named) == 0 {
		u.problem("the results artifact %s (%d) holds no invocation's directory: nothing of it is uploaded", p.results.Name, p.results.ID)
	}
	return nil
}

// readInvocation validates and judges the invocation directory name of a job's extracted results
// artifact root. Its origin must be the selected run and attempt as GitHub's API names them, the
// job the artifact's name gives and the invocation the directory's name gives. It answers nil,
// with a problem, for one it cannot trust.
func (u *uploader) readInvocation(p pair, root, name string) (*invocationFacts, error) {
	a, err := readArtifact(filepath.Join(root, name))
	if err != nil {
		if isLocal(err) {
			return nil, err
		}
		u.problem("the results artifact %s (%d): its invocation %s does not validate: %v: nothing of that invocation is uploaded", p.results.Name, p.results.ID, name, err)
		return nil, nil
	}
	if o := a.Manifest.Origin; o.RunID != u.run.ID || o.Attempt != u.o.attempt || o.Repository != u.run.Repository.FullName || o.Job != p.results.Job || o.Invocation != name {
		u.problem("the results artifact %s (%d): its invocation %s names run %d attempt %d of %s, job %s and invocation %s, and GitHub lists it for run %d attempt %d of %s, job %s: nothing of that invocation is uploaded",
			p.results.Name, p.results.ID, name, o.RunID, o.Attempt, o.Repository, o.Job, o.Invocation, u.run.ID, u.o.attempt, u.run.Repository.FullName, p.results.Job)
		return nil, nil
	}
	return &invocationFacts{name: name, facts: analyze(a)}, nil
}

// failure is one digest's failure record and why.
type failure struct {
	exitCode int32
	where    []string
}

// writeFailures writes step 1, and answers the digests it recorded.
func (u *uploader) writeFailures(ctx context.Context, invocations []*invocationFacts) (map[string]*failure, error) {
	ns := u.scope.namespace
	failed := map[string]*failure{}
	add := func(digest string, g *testGroup, how string) {
		f := failed[digest]
		if f == nil {
			f = &failure{exitCode: g.exitCode}
			failed[digest] = f
		}
		f.where = append(f.where, fmt.Sprintf("%s%s: %s", g.describe(), how, strings.Join(g.why, "; ")))
	}
	for _, inv := range invocations {
		for _, g := range inv.facts.tests {
			switch {
			case !g.failed:
			case g.digest != nil:
				add(g.digest.Hash, g, "")
			case g.keyErr != nil:
				u.logf("the audit-mode failure of %s has no input key, so no digest: %v", g.describe(), g.keyErr)
			default:
				list, err := u.b.List(ctx, ns.IndexKey(g.key))
				if err != nil {
					return nil, u.bucketCall(err)
				}
				digests := map[string]bool{}
				for _, a := range list {
					if d, ok := ns.IndexDigest(g.key, a.Name); ok {
						digests[d] = true
					}
				}
				if len(digests) == 0 {
					u.logf("the audit-mode failure of %s matches no index row of its input key %s: no failure recorded", g.describe(), g.key)
				}
				for d := range digests {
					add(d, g, " in the audit mode, by its input key "+g.key)
				}
			}
		}
	}
	err := parallel(ctx, u.o.writers, slices.Sorted(maps.Keys(failed)), func(ctx context.Context, d string) error {
		f := failed[d]
		if err := u.b.Put(ctx, ns.AC(d), bucket.Bytes(bucket.FailureEntry(f.exitCode)), u.meta(bucket.KindFailure, false)); err != nil {
			return u.bucketCall(err)
		}
		u.failures.Add(1)
		u.logf("failure %s: %s", ns.AC(d), strings.Join(f.where, "; "))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return failed, nil
}

// readPayloads downloads, checks and extracts the cache artifact of each job an invocation of
// whose results validated, one job at a time and each archive once, and takes each invocation
// directory in it whose invocation-id.txt is its results partner's Bazel UUID (takeInvocations).
// Each archive is removed once it is extracted, and each invocation directory not taken is
// removed, so the runner's disk holds the payloads taken so far and one archive. It refuses every
// blob and pass of the run where its cache archives, as GitHub lists them, each counted once,
// pass maxRunBlobBytes, before it downloads any, and where the entries and blobs their headers
// give (checkArchive, once for each archive) pass it, as soon as they do. The run's extracted
// files and directories also share maxRunPayloadFiles. It writes and reads no invocation-id.txt
// over maxInvocationIDBytes (payloadSkip).
func (u *uploader) readPayloads(ctx context.Context, jobs []*job) error {
	var cached []*job
	var listed int64
	for _, j := range jobs {
		switch {
		case len(j.invocations) == 0:
			// No invocation of it validated, so nothing of its cache artifact can be taken.
		case j.pair.cache != nil:
			cached = append(cached, j)
			listed += j.pair.cache.SizeInBytes
		default:
			if !u.recordMissing(j, j.invocations...) {
				u.problem("the results artifact %s has no cache artifact %s, and attempt %d ended %s: no pass of it is uploaded", j.pair.results.Name, github.CachePrefix+j.pair.results.Suffix, u.o.attempt, u.att.Conclusion)
			}
		}
	}
	if listed > maxRunBlobBytes {
		u.problem("the run's %d cache artifacts are archives of %d bytes, over the %d a run's blobs may hold: no blob or pass of the run is uploaded", len(cached), listed, int64(maxRunBlobBytes))
		return nil
	}
	var total archiveUsage
	for i, j := range cached {
		c := j.pair.cache
		archive := filepath.Join(u.work, c.Name+".zip")
		if err := u.gh.Download(ctx, c.Artifact, archive); err != nil {
			return err
		}
		dir := filepath.Join(u.work, c.Name)
		inCache := map[string]bool{}
		room := archiveUsage{bytes: maxRunBlobBytes - total.bytes, files: maxRunPayloadFiles - total.files}
		plan, err := extractArchive(archive, dir, maxRunPayloadFiles, payloadExtraction(room, inCache))
		if rerr := os.Remove(archive); rerr != nil {
			return errors.Join(err, rerr)
		}
		var over *boundError
		switch {
		case isLocal(err):
			return err
		case errors.As(err, &over):
			u.problem("the run's cache artifacts exceed their extraction bounds (%d bytes of entries and blobs or %d files and directories), %s passing them: no blob or pass of the run is uploaded", uint64(maxRunBlobBytes), maxRunPayloadFiles, c.Name)
			for _, taken := range cached[:i] {
				if err := os.RemoveAll(taken.dir); err != nil {
					return err
				}
				taken.dir = ""
				for _, inv := range taken.invocations {
					inv.payload = payload{}
				}
			}
			return nil
		case err != nil:
			u.problem("the cache artifact %s (%d): %v: no pass of it is uploaded", c.Name, c.ID, err)
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
			continue
		}
		total.add(plan.usage)
		j.dir = dir
		for _, why := range plan.refusals {
			u.logf("%s in %s", why, c.Name)
		}
		if err := u.takeInvocations(j, inCache, plan.members); err != nil {
			return err
		}
	}
	return nil
}

// recordMissing records each invocation of job j in invs, which has no cache payload, as missing
// where the attempt failed, was cancelled or timed out, and says whether it did: after any other
// end the caller names the lack as a refused source.
func (u *uploader) recordMissing(j *job, invs ...*invocationFacts) bool {
	if c := u.att.Conclusion; c != "failure" && c != "cancelled" && c != "timed_out" {
		return false
	}
	for _, inv := range invs {
		u.missing = append(u.missing, github.CachePrefix+j.pair.results.Suffix+"/"+inv.name)
	}
	return true
}

// takeInvocations pairs the invocation directories of a job's extracted cache artifact with the
// invocations of its results that validated, by name. It takes each one whose invocation-id.txt
// is its partner's Bazel UUID, and removes each other directory the extraction wrote. It names
// invocations absent from the results even where their members were all skipped.
// inCache holds names from the cache archive, including skipped members.
// j.named holds names from the results artifact.
// An invocation of the results with no directory in the cache artifact has no payload, as one of
// a job with no cache artifact.
func (u *uploader) takeInvocations(j *job, inCache map[string]bool, members []archiveMember) error {
	written := map[string]bool{}
	for _, member := range members {
		if name, _, ok := invocationMember(filepath.ToSlash(member.rel)); ok {
			written[name] = true
		}
	}
	c := j.pair.cache
	byName := map[string]*invocationFacts{}
	for _, inv := range j.invocations {
		byName[inv.name] = inv
	}
	for _, name := range slices.Sorted(maps.Keys(inCache)) {
		child := filepath.Join(j.dir, name)
		inv := byName[name]
		switch {
		case inv != nil:
			same, err := u.sameInvocation(j, inv, child)
			if err != nil {
				return err
			}
			if same {
				inv.payload = payload{dir: child}
				continue
			}
		case !j.named[name]:
			u.problem("the cache artifact %s (%d) holds the invocation %s, and its results artifact %s holds none: no entry of it is uploaded", c.Name, c.ID, name, j.pair.results.Name)
		}
		if !written[name] {
			continue
		}
		if err := os.RemoveAll(child); err != nil {
			return err
		}
	}
	for _, inv := range j.invocations {
		if !inCache[inv.name] && !u.recordMissing(j, inv) {
			u.problem("the results artifact %s holds the invocation %s, and its cache artifact %s holds none, and attempt %d ended %s: no pass of that invocation is uploaded", j.pair.results.Name, inv.name, c.Name, u.o.attempt, u.att.Conclusion)
		}
	}
	return nil
}

// sameInvocation says whether the invocation directory child of a job's cache artifact holds an
// invocation-id.txt of its results partner inv's Bazel UUID, and names it as a problem where it
// does not. It answers an error only where the runner's disk failed.
func (u *uploader) sameInvocation(j *job, inv *invocationFacts, child string) (bool, error) {
	id, err := readInvocationID(filepath.Join(child, "invocation-id.txt"))
	if isLocal(err) {
		return false, err
	}
	want := inv.facts.artifact.Manifest.Origin.BazelUUID
	if err == nil && string(id) == want+"\n" {
		return true, nil
	}
	names := "names the Bazel invocation " + strings.TrimSpace(string(id))
	if err != nil {
		names = fmt.Sprintf("holds no invocation-id.txt of at most %d bytes", maxInvocationIDBytes)
	}
	u.problem("the cache artifact %s's invocation %s %s, and its results partner in %s is the Bazel invocation %s: no pass of it is uploaded", j.pair.cache.Name, inv.name, names, j.pair.results.Name, want)
	return false, nil
}

// blob is one blob a pass entry names: its digest and, where the payload holds it with the bytes
// its name says, its file.
type blob struct {
	digest bucket.Digest
	path   string
	// written says the bucket holds it now; why says why not.
	ok  bool
	why string
}

// entry is one pass entry the upload may write.
type entry struct {
	digest   string
	file     string
	label    string
	mnemonic string
	blobs    []*blob
	// dropped says why the upload does not write it: a refusal, or the run's scope.
	dropped string
}

// refuse drops an entry the upload cannot trust, and names it.
func (e *entry) refuse(u *uploader, why string) { e.drop(u, &u.refused, "refused", why) }

// leaveOut drops an entry the run's scope does not take, and names it apart from a refusal.
func (e *entry) leaveOut(u *uploader, why string) { e.drop(u, &u.leftOut, "left out", why) }

func (e *entry) drop(u *uploader, count *atomic.Int64, verb, why string) {
	if e.dropped != "" {
		return
	}
	e.dropped = why
	count.Add(1)
	u.logf("%s %s of %s (%s): %s", verb, u.scope.namespace.AC(e.digest), e.label, e.mnemonic, why)
}

// testEntry says why an entry is no test action's, the only entries a run of a branch's own code
// takes: its spawn must be a TestRunner spawn and each output it names one of that spawn's outputs
// under a testlogs directory (test.xml, the undeclared outputs and their manifest; test.log is the
// entry's standard output).
//
// Why both, where the outputs alone would name a test action's entry: the outputs' shape is what
// Bazel itself checks (it refuses an entry that lacks the action's declared outputs, so a
// test-shaped entry cannot stand in for a link), and the spawn's mnemonic, from the same
// invocation's compact log, also keeps out a test-shaped entry planted under a build action's
// digest, which Bazel would refuse but which the upload need not carry at all.
func testEntry(s *execlog.Spawn, a *bucket.ActionResult) string {
	if s.Mnemonic != execlog.TestRunnerMnemonic {
		return fmt.Sprintf("a run of a branch's own code uploads the entries of test actions alone, and this is a %s action's", s.Mnemonic)
	}
	outputs := map[string]bool{}
	for _, o := range s.Outputs {
		outputs[o] = true
	}
	for _, p := range a.Paths() {
		parts := strings.Split(p, "/")
		if len(parts) < 4 || parts[0] != "bazel-out" || parts[2] != "testlogs" || !outputs[p] {
			return fmt.Sprintf("a run of a branch's own code uploads the entries of test actions alone, and the entry's output %s is no test output of its spawn", p)
		}
	}
	return ""
}

// prepare reads each candidate pass entry of the payloads and the blobs it names, checks each
// blob the payload holds against its name, and answers the entries, refused ones marked.
func (u *uploader) prepare(ctx context.Context, invocations []*invocationFacts, failed map[string]*failure) ([]*entry, error) {
	var entries []*entry
	seen := map[string]bool{}
	checked := map[string]string{}
	for _, inv := range invocations {
		if inv.payload.dir == "" {
			continue
		}
		var spawns []*execlog.Spawn
		for _, g := range inv.facts.tests {
			if !g.failed && g.digest != nil {
				spawns = append(spawns, g.tries[len(g.tries)-1])
			}
		}
		spawns = append(spawns, inv.facts.passes...)
		for _, s := range spawns {
			d := s.Digest.Hash
			if failed[d] != nil || seen[d] {
				continue
			}
			seen[d] = true
			file, err := inv.payload.path("ac", d)
			if err != nil {
				continue
			}
			e := &entry{digest: d, file: file, label: s.TargetLabel, mnemonic: s.Mnemonic}
			data, err := os.ReadFile(file)
			if err != nil {
				return nil, err
			}
			a, err := bucket.ParseActionResult(data)
			if err != nil {
				e.refuse(u, fmt.Sprintf("its entry is no ActionResult: %v", err))
				entries = append(entries, e)
				continue
			}
			if a.ExitCode != 0 {
				continue
			}
			entries = append(entries, e)
			if !u.scope.every {
				if why := testEntry(s, a); why != "" {
					e.leaveOut(u, why)
					continue
				}
			}
			if err := u.blobsOf(ctx, e, a, inv.payload, checked); err != nil {
				return nil, err
			}
		}
	}
	return entries, nil
}

// blobsOf lists the blobs an entry names, each output directory's files among them, and refuses
// the entry for a blob it cannot trust.
func (u *uploader) blobsOf(ctx context.Context, e *entry, a *bucket.ActionResult, p payload, checked map[string]string) error {
	var digests []bucket.Digest
	for _, f := range a.Files {
		if !f.Inline {
			digests = append(digests, f.Digest)
		}
	}
	for _, d := range []*bucket.Digest{a.StdoutDigest, a.StderrDigest} {
		if d != nil {
			digests = append(digests, *d)
		}
	}
	for _, dir := range a.Directories {
		digests = append(digests, dir.TreeDigest)
		if dir.RootDigest != nil {
			digests = append(digests, *dir.RootDigest)
		}
		var tree []byte
		if file, err := p.path("cas", dir.TreeDigest.Hash); err == nil {
			if why := verify(file, dir.TreeDigest, checked); why != "" {
				e.refuse(u, why)
				return nil
			}
			if tree, err = os.ReadFile(file); err != nil {
				return err
			}
		} else {
			tree, err = u.b.Read(ctx, u.scope.namespace.CAS(dir.TreeDigest.Hash))
			if errors.Is(err, bucket.ErrNotExist) {
				e.refuse(u, fmt.Sprintf("it names the tree %s of %s, which neither the cache artifact nor the bucket holds", dir.TreeDigest.Hash, dir.Path))
				return nil
			}
			if err != nil {
				return u.bucketCall(err)
			}
		}
		files, err := bucket.TreeFiles(tree)
		if err != nil {
			e.refuse(u, fmt.Sprintf("its tree %s of %s: %v", dir.TreeDigest.Hash, dir.Path, err))
			return nil
		}
		digests = append(digests, files...)
	}
	for _, d := range digests {
		// The Remote Execution API takes the empty blob to exist in every CAS: an entry may name
		// it, and no store need hold it.
		if d.Hash == execlog.EmptySHA256 && d.SizeBytes == 0 {
			continue
		}
		if d.SizeBytes > maxBlobBytes {
			e.refuse(u, fmt.Sprintf("it names the blob %s of %d bytes, over the %d one blob may hold", d.Hash, d.SizeBytes, maxBlobBytes))
			return nil
		}
		b := &blob{digest: d}
		if file, err := p.path("cas", d.Hash); err == nil {
			if why := verify(file, d, checked); why != "" {
				e.refuse(u, why)
				return nil
			}
			b.path = file
		}
		e.blobs = append(e.blobs, b)
	}
	return nil
}

// verify says why the payload's file is not the blob d: another size, or bytes whose SHA-256 is
// not its name. checked keeps each file's answer.
func verify(file string, d bucket.Digest, checked map[string]string) string {
	if why, ok := checked[file]; ok {
		return why
	}
	why := ""
	switch sum, n, err := bep.FileDigest(file); {
	case err != nil:
		why = fmt.Sprintf("its blob %s cannot be read: %v", d.Hash, err)
	case sum != d.Hash || n != d.SizeBytes:
		why = fmt.Sprintf("the blob %s in the cache artifact holds %d bytes whose SHA-256 is %s, and the entry names %d bytes", d.Hash, n, sum, d.SizeBytes)
	}
	checked[file] = why
	return why
}

// parallel calls fn for each item with at most n calls at once, and answers the first error,
// after which it starts no more.
func parallel[T any](ctx context.Context, n int, items []T, fn func(context.Context, T) error) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(n)
	for _, item := range items {
		if ctx.Err() != nil {
			break
		}
		g.Go(func() error { return fn(ctx, item) })
	}
	return g.Wait()
}

// writeBlobs writes step 2: each blob of an entry not dropped, once.
func (u *uploader) writeBlobs(ctx context.Context, entries []*entry) error {
	byHash := map[string]*blob{}
	var blobs []*blob
	for _, e := range entries {
		if e.dropped != "" {
			continue
		}
		for i, b := range e.blobs {
			if have, ok := byHash[b.digest.Hash]; ok {
				if have.path == "" {
					have.path = b.path
				}
				e.blobs[i] = have
				continue
			}
			byHash[b.digest.Hash] = b
			blobs = append(blobs, b)
		}
	}
	ns := u.scope.namespace
	err := parallel(ctx, u.o.writers, blobs, func(ctx context.Context, b *blob) error {
		name := ns.CAS(b.digest.Hash)
		a, err := u.b.Attrs(ctx, name)
		if err == nil {
			// A blob the lifecycle rules delete between the read and the copy is gone: it is
			// written again from the payload below, as one the bucket never held.
			if err = u.refresh(ctx, a); err == nil {
				b.ok = true
				u.blobsFound.Add(1)
				return nil
			}
		}
		switch {
		case !errors.Is(err, bucket.ErrNotExist):
			return u.bucketCall(err)
		case b.path == "":
			b.why = fmt.Sprintf("it names the blob %s, which neither the cache artifact nor the bucket holds", b.digest.Hash)
			return nil
		}
		err = u.b.Create(ctx, name, bucket.File(b.path), u.meta(bucket.KindBlob, true))
		switch {
		case err == nil:
			b.ok = true
			u.blobsWritten.Add(1)
			return nil
		case errors.Is(err, bucket.ErrExists):
			// Another upload created it after this one's read, so after this upload began: the
			// rules count its days from then, and it needs no copy.
			b.ok = true
			u.blobsFound.Add(1)
			return nil
		}
		return u.bucketCall(err)
	})
	if err != nil {
		return err
	}
	for _, e := range entries {
		for _, b := range e.blobs {
			if !b.ok && e.dropped == "" {
				e.refuse(u, b.why)
			}
		}
	}
	return nil
}

// refresh copies a blob the bucket holds onto itself, whose attributes a are as the upload read
// them, so the lifecycle rules count its days from now: they count from an object's creation, and
// the copy is a new object. In the shared namespace the blob then expires no earlier than the pass
// entry written after it (31 days against 30); under scratch/ both fall under the one 7-day rule,
// which rounds each up to the next midnight UTC, so a blob copied just before a midnight can
// expire a day before an entry written just after it. A blob written since the upload began needs
// no copy.
func (u *uploader) refresh(ctx context.Context, a bucket.Attrs) error {
	if !a.Modified.Before(u.now) {
		return nil
	}
	return u.b.CopyOntoItself(ctx, a)
}

// writePasses writes step 3: each entry not dropped, as a conditional create that the bucket
// refuses (412) where it holds an entry of the digest.
func (u *uploader) writePasses(ctx context.Context, entries []*entry) error {
	var todo []*entry
	for _, e := range entries {
		if e.dropped == "" {
			todo = append(todo, e)
		}
	}
	ns := u.scope.namespace
	return parallel(ctx, u.o.writers, todo, func(ctx context.Context, e *entry) error {
		name := ns.AC(e.digest)
		err := u.b.Create(ctx, name, bucket.File(e.file), u.meta(bucket.KindPass, true))
		if errors.Is(err, bucket.ErrExists) {
			u.existed.Add(1)
			u.logf("entry exists at %s (412 on its create): the pass of %s (%s) is not written", name, e.label, e.mnemonic)
			return nil
		}
		if err != nil {
			return u.bucketCall(err)
		}
		u.passes.Add(1)
		u.logf("pass %s (%s %s)", name, e.mnemonic, e.label)
		return nil
	})
}

// writeRows writes step 4.
func (u *uploader) writeRows(ctx context.Context, invocations []*invocationFacts) error {
	type item struct {
		name string
		row  row
	}
	var items []item
	ns := u.scope.namespace
	for _, inv := range invocations {
		origin := inv.facts.artifact.Manifest.Origin
		for _, g := range inv.facts.tests {
			switch {
			case g.digest == nil:
				continue
			case g.keyErr != nil:
				u.logf("no index row for %s: it has no input key: %v", g.describe(), g.keyErr)
				continue
			}
			r := row{
				InputKey: g.key, Digest: g.digest.Hash, DigestSize: g.digest.SizeBytes, Status: g.status(), Target: g.label,
				Shard: g.shard, BazelRun: g.bazelRun, Run: u.run.ID, Attempt: u.o.attempt, Job: origin.Job,
				Invocation: origin.Invocation, InvocationID: origin.BazelUUID, HeadSHA: u.run.HeadSHA,
			}
			items = append(items, item{name: ns.IndexRow(g.key, g.digest.Hash, u.run.ID, u.o.attempt, origin.BazelUUID, g.shard), row: r})
		}
	}
	return parallel(ctx, u.o.writers, items, func(ctx context.Context, it item) error {
		data, err := it.row.encode()
		if err != nil {
			return err
		}
		if err := u.b.Put(ctx, it.name, bucket.Bytes(data), u.meta(bucket.KindRow, it.row.Status == statusPass)); err != nil {
			return u.bucketCall(err)
		}
		u.rows.Add(1)
		return nil
	})
}
