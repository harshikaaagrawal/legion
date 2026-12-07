package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/daemon"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// unknownCount is what the report prints for a count it could not read. A read that failed and a
// selection of no issue both print it, so neither reads as a population of zeros.
const unknownCount = "UNKNOWN"

// newMergeHistoryReportCommand is `legion merge-history-report`, the operator's census of what the
// record shows of each issue's merge. It reads the database --config's postgres_dsn names, in one
// read-only transaction over one snapshot, through the evidence projection every door reads
// (record.Postgres.MergeHistoryRows), and migrates and writes nothing: it is run against a
// deployment's database, whose schema may be the release before this one. It prints the selection,
// the snapshot's time, the keys it counted, and for each class the issues, the done ones, those a
// request stands on and those whose known merge misses branch metadata.
func newMergeHistoryReportCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "merge-history-report",
		Short: "count a project's recorded issues by what the record shows of each merge (ANSWERED, PARTIAL or NONE), reading the database only",
		Args:  configOnly,
	}
	configPath := cmd.Flags().String("config", defaultConfigPath, "path to legion.yaml, whose postgres_dsn names the database to read")
	project := cmd.Flags().String("project", "", "the project whose recorded issues to count (default: the file's project)")
	repos := cmd.Flags().StringArray("repo", nil, "count only the issues on this repository, compared without case (repeat it for each, or give none for every repository)")
	candidates := mergeCandidateFlags{}
	cmd.Flags().BoolVar(&candidates.read, "read-candidates", false, "also read the merge candidates of each PARTIAL and NONE issue, as the daemon's merge read does, applying nothing")
	cmd.Flags().StringVar(&candidates.progress, "progress", "", "the private file the candidate reads save their progress in, and resume from (required with --read-candidates)")
	cmd.Flags().StringVar(&candidates.githubAPI, "github-api", "", "GitHub's REST root the candidate reads ask (default: https://api.github.com)")
	cmd.Flags().IntVar(&candidates.maxGets, "max-gets", 0, "the most GET attempts this run's candidate reads make, at most one pass's eight (default: eight); a count is one attempt, and a links read against a Dispatch that does not serve the issue row read sends up to three GETs for that one attempt")
	cmd.RunE = runs(func(ctx context.Context, _ []string) int {
		return runMergeHistoryReport(ctx, *configPath, *project, *repos, candidates, stdout, stderr)
	})
	return cmd
}

// mergeCandidateFlags is the census's candidate mode: whether it reads candidates, the private
// file their progress is saved in, GitHub's REST root, and the GET attempts this run may make
// (daemon.MergeReadPassGETs says what one attempt sends).
type mergeCandidateFlags struct {
	read      bool
	progress  string
	githubAPI string
	maxGets   int
}

// runMergeHistoryReport reads the census and prints it. Each way it can fail to count prints the
// report with every count UNKNOWN and the reason's code on its unknown line, and exits 1: config
// (the file was refused), connect (the database was not reached), read (the read failed) and empty
// (the selection holds no issue). The refusal of the first three goes to stderr, through the URL
// rule (printRefusal), since a DSN can carry a credential. With --read-candidates it then reads
// the candidates of each PARTIAL and NONE issue (readMergeCandidates), and a candidate read it
// could not make prints its lines UNKNOWN and exits 1.
func runMergeHistoryReport(ctx context.Context, configPath, project string, repos []string, candidates mergeCandidateFlags, stdout, stderr io.Writer) int {
	const name = "legion merge-history-report"
	report := mergeHistoryReport{Project: project, Repos: repos}
	fail := func(reason string, err error) int {
		if err != nil {
			printRefusal(stderr, name, err)
		}
		report.Unknown = reason
		report.write(stdout)
		return 1
	}
	if candidates.read && candidates.progress == "" {
		return fail("config", errors.New("--read-candidates needs --progress, the private file its reads resume from"))
	}
	if candidates.read && candidates.githubAPI != "" {
		if err := checkGitHubAPIRoot(candidates.githubAPI); err != nil {
			return fail("config", err)
		}
	}
	cfg, err := config.LoadForLookup(configPath, nil)
	if err != nil {
		return fail("config", err)
	}
	if report.Project == "" {
		report.Project = cfg.Project
	}
	st, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return fail("connect", err)
	}
	defer st.Close()
	var (
		at   time.Time
		rows []record.MergeHistoryRow
	)
	// Repeatable read: every statement reads the snapshot of the first, so the counts and the time
	// printed are of one moment of the database.
	if err := store.TransactWith(ctx, st.Pool(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(ctx context.Context, tx pgx.Tx) error {
			if err := tx.QueryRow(ctx, "select now()").Scan(&at); err != nil {
				return fmt.Errorf("read the snapshot's time: %w", err)
			}
			var err error
			rows, err = record.NewStore().MergeHistoryRows(ctx, tx, report.Project, repos)
			return err
		}); err != nil {
		return fail("read", err)
	}
	report.SnapshotAt = at
	if len(rows) == 0 {
		return fail("empty", nil)
	}
	report.Rows = rows
	report.write(stdout)
	if !candidates.read {
		return 0
	}
	read, err := readMergeCandidates(ctx, cfg, report.Project, repos, st.Pool(), rows, candidates)
	if err != nil {
		printRefusal(stderr, name, err)
		read.Unknown = true
	}
	read.write(stdout)
	if read.Unknown {
		return 1
	}
	return 0
}

// readMergeCandidates runs one pass of the candidate reads of each PARTIAL and NONE row
// (daemon.ReadMergeCandidates), with the configuration's Dispatch and GitHub Apps, resuming from
// and saving to the progress file, which it keeps private (0600). The file carries a header of what
// it was read against (censusHeaderOf), and a resume refuses a file of another project, database or
// selection (loadCensusProgress). It judges each merged candidate's base over the row's default
// branch as the daemon's merge read does, with a workflow engine of the configuration's repository
// renames (daemon.CensusRead.Engine) over the project's scope of the record (daemon.ProjectRecords),
// as the daemon reads it, so a branch of another project's issue is no issue's branch. Its reads
// take the record's rows as this release's schema holds them: on a database older than
// 20261203030000_merged_into_issue_base, a merged candidate whose base is not that branch fails its
// judgment, which ends the run with its lines UNKNOWN rather than a guess. It writes nothing to the
// database: the reads take the database's one merge read slot, the judge reads in a read-only
// transaction, and none applies a fact.
func readMergeCandidates(ctx context.Context, cfg config.Config, project string, repos []string, pool *store.Pool, rows []record.MergeHistoryRow, flags mergeCandidateFlags) (mergeCandidateReport, error) {
	report := mergeCandidateReport{}
	for _, row := range rows {
		if row.Class != record.MergeHistoryAnswered {
			report.issues = append(report.issues, daemon.CensusIssue{Key: row.Key, Repo: row.Repo, DefaultBranch: row.DefaultBranch, Class: row.Class,
				Evidence: row.Evidence})
		}
	}
	apps := cfg.GitHubApps
	if apps.Implement.AppID != "" {
		var err error
		apps, err = config.ResolveGitHubApps(apps)
		if err != nil {
			return report, err
		}
	}
	if cfg.DispatchURL == "" || cfg.DispatchTokenFile == "" {
		return report, errors.New("--read-candidates reads Dispatch with dispatch_url and dispatch_token_file, and the file names neither or not both")
	}
	token, err := config.ReadSecretPointer("dispatch_token_file", cfg.DispatchTokenFile)
	if err != nil {
		return report, err
	}
	header, err := censusHeaderOf(cfg.PostgresDSN, project, repos)
	if err != nil {
		return report, err
	}
	progress, err := loadCensusProgress(flags.progress, header)
	if err != nil {
		return report, err
	}
	read := daemon.CensusRead{
		Dispatch:  dispatch.New(cfg.DispatchURL, dispatch.BearerTransport(token, nil)),
		Tokens:    appauth.New(apps, appauth.Options{BaseURL: flags.githubAPI}),
		GitHubAPI: flags.githubAPI,
		Pool:      pool,
		Engine:    workflow.New(daemon.ProjectRecords(project), workflow.Config{Project: project, RepositoryRenames: cfg.RepositoryRenames}, nil),
		Now:       mergeHistoryNow,
		MaxGets:   flags.maxGets,
		Save: func(progress daemon.CensusProgress) error {
			return saveCensusProgress(flags.progress, header, progress)
		},
	}
	progress, outcomes, err := daemon.ReadMergeCandidates(ctx, read, report.issues, progress)
	report.progress, report.outcomes = progress, outcomes
	return report, err
}

// mergeHistoryNow is the clock the candidate reads run on (daemon.CensusRead.Now): the real clock
// in a run, and a clock a test pins so a retry's due time does not turn on the machine's speed.
var mergeHistoryNow = time.Now

// censusHeader names what a progress file was read against, so a resume refuses a file of another
// run (loadCensusProgress). It holds no credential: the database is named by its host, port and
// name alone, never the DSN's user or password.
type censusHeader struct {
	Project string   `json:"project"`
	DBHost  string   `json:"dbHost"`
	DBPort  string   `json:"dbPort"`
	DBName  string   `json:"dbName"`
	Repos   []string `json:"repos"`
}

// censusProgressFile is the private file the candidate reads save and resume from: the header of
// what it was read against, and the census's progress.
type censusProgressFile struct {
	Header   censusHeader          `json:"header"`
	Progress daemon.CensusProgress `json:"progress"`
}

// censusHeaderOf is the header of a run against the database dsn names, for project and the
// repository selection repos. It reads the DSN as pgx does, a URL or key=value pairs alike, and
// takes only the database's host, port and name, so the header the file holds carries no
// credential; a DSN pgx cannot read is refused with no part of the DSN in the error, which could
// quote its password.
func censusHeaderOf(dsn, project string, repos []string) (censusHeader, error) {
	parsed, err := pgx.ParseConfig(dsn)
	if err != nil {
		return censusHeader{}, errors.New("read the database the progress file is read against: the DSN does not parse")
	}
	// The record matches the selection lowercased and unordered (record.Postgres.MergeHistoryRows),
	// so the header holds a copy lowercased and sorted: the same selection in another order or case
	// resumes. repos, the slice the report prints, is left as it is.
	lowered := make([]string, len(repos))
	for i, repo := range repos {
		lowered[i] = strings.ToLower(repo)
	}
	sort.Strings(lowered)
	return censusHeader{Project: project, DBHost: parsed.Host, DBPort: strconv.Itoa(int(parsed.Port)),
		DBName: parsed.Database, Repos: lowered}, nil
}

// diff names each field of h a file's header other spells differently, with both values and no
// credential, or "" where they match: what loadCensusProgress refuses a mismatched file by.
func (h censusHeader) diff(other censusHeader) string {
	var diffs []string
	add := func(name, want, got string) {
		if want != got {
			diffs = append(diffs, fmt.Sprintf("%s is %q, the file's is %q", name, want, got))
		}
	}
	add("project", h.Project, other.Project)
	add("database host", h.DBHost, other.DBHost)
	add("database port", h.DBPort, other.DBPort)
	add("database name", h.DBName, other.DBName)
	add("repositories", strings.Join(h.Repos, ","), strings.Join(other.Repos, ","))
	return strings.Join(diffs, "; ")
}

// loadCensusProgress reads the progress file and answers its saved progress, and an empty progress
// where the file does not exist yet: a census's first run. It refuses a file whose header differs
// from want's, naming each field that differs and both values (diff), so a file of another project,
// database or selection is never resumed; a file with no header differs the same way.
func loadCensusProgress(path string, want censusHeader) (daemon.CensusProgress, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return daemon.CensusProgress{}, nil
	}
	if err != nil {
		return daemon.CensusProgress{}, fmt.Errorf("read the census's progress file %s: %w", path, err)
	}
	var file censusProgressFile
	if err := json.Unmarshal(data, &file); err != nil {
		return daemon.CensusProgress{}, fmt.Errorf("decode the census's progress file %s: %w", path, err)
	}
	if names := want.diff(file.Header); names != "" {
		return daemon.CensusProgress{}, fmt.Errorf("the census's progress file %s belongs to another run: %s; resume it with the run it names, or start a new file", path, names)
	}
	return file.Progress, nil
}

// saveCensusProgress writes header and progress over the progress file whole: to a private file
// beside it, renamed over it, so a run stopped mid-write leaves the last progress it saved.
func saveCensusProgress(path string, header censusHeader, progress daemon.CensusProgress) error {
	data, err := json.Marshal(censusProgressFile{Header: header, Progress: progress})
	if err != nil {
		return err
	}
	next, err := os.CreateTemp(filepath.Dir(path), ".census-progress-*")
	if err != nil {
		return fmt.Errorf("save the census's progress: %w", err)
	}
	if _, err := next.Write(data); err != nil {
		next.Close()
		os.Remove(next.Name())
		return fmt.Errorf("save the census's progress: %w", err)
	}
	if err := next.Close(); err != nil {
		os.Remove(next.Name())
		return fmt.Errorf("save the census's progress: %w", err)
	}
	if err := os.Rename(next.Name(), path); err != nil {
		os.Remove(next.Name())
		return fmt.Errorf("save the census's progress: %w", err)
	}
	return nil
}

// checkGitHubAPIRoot refuses a --github-api root that would send the App's tokens in the clear: one
// whose scheme is not https, unless its host is loopback (localhost, 127.0.0.0/8 or ::1), which a
// test's stand-in uses. The token mint and every read go to this root, so a key-mode App's JWT and
// each installation token would cross it.
func checkGitHubAPIRoot(root string) error {
	parsed, err := url.Parse(root)
	if err != nil {
		return fmt.Errorf("--github-api %q is no URL: %w", root, err)
	}
	if parsed.Scheme == "https" || config.IsLoopbackHost(parsed.Hostname()) {
		return nil
	}
	return fmt.Errorf("--github-api must be an https root, except on a loopback host; its scheme is %q", parsed.Scheme)
}

// mergeCandidateReport is what one run of the candidate reads came to: the candidate issues, the
// progress saved, each issue's outcome, and whether the run could not read (Unknown).
type mergeCandidateReport struct {
	issues   []daemon.CensusIssue
	progress daemon.CensusProgress
	outcomes map[string]daemon.CensusOutcome
	Unknown  bool
}

// write prints the candidate reads, one fact a line: for PARTIAL, NONE and their total, the
// candidates, those answering, those completed and unread, and those unfinished, split into those
// whose automatic retries go on (unfinished_active) and those that stopped (unfinished_wait); and
// what the reads cost: the GET attempts (daemon.MergeReadPassGETs says what one attempt sends),
// the retries, the attempts whose answer was never saved (uncertain), the passes observed and
// their lower bound (ceil(gets/8)), the token requests, and Dispatch's downstream work, which the
// daemon cannot see (UNKNOWN). A run that could not read prints each count UNKNOWN.
func (r mergeCandidateReport) write(w io.Writer) {
	type tally struct{ candidates, answering, unread, active, wait int }
	tallies := map[record.MergeHistoryClass]*tally{record.MergeHistoryPartial: {}, record.MergeHistoryNone: {}}
	var total tally
	for _, issue := range r.issues {
		outcome := r.outcomes[issue.Key]
		for _, t := range []*tally{tallies[issue.Class], &total} {
			t.candidates++
			switch {
			case outcome.Answering:
				t.answering++
			case outcome.Unread:
				t.unread++
			case outcome.Stopped:
				t.wait++
			default:
				t.active++
			}
		}
	}
	count := func(n int) string {
		if r.Unknown {
			return unknownCount
		}
		return strconv.Itoa(n)
	}
	line := func(label string, t tally) {
		fmt.Fprintf(w, "%s candidates %s answering %s unread %s unfinished %s unfinished_active %s unfinished_wait %s\n", label,
			count(t.candidates), count(t.answering), count(t.unread), count(t.active+t.wait), count(t.active), count(t.wait))
	}
	line("read_PARTIAL", *tallies[record.MergeHistoryPartial])
	line("read_NONE", *tallies[record.MergeHistoryNone])
	line("read_total", total)
	uncertain := 0
	for _, progress := range r.progress.Issues {
		uncertain += progress.Uncertain
	}
	gets := r.progress.Gets
	fmt.Fprintf(w, "read_cost gets %s retries %s uncertain %s passes %s passes_lower_bound %s token_requests %s dispatch_downstream UNKNOWN\n",
		count(gets), count(r.progress.Retries), count(uncertain), count(r.progress.Passes),
		count((gets+daemon.MergeReadPassGETs-1)/daemon.MergeReadPassGETs), count(r.progress.TokenRequests))
}

// mergeHistoryReport is what one census read: the selection (Project, Repos), the snapshot's time,
// the rows it counted, and the code of what kept it from counting (Unknown), empty where it counted.
type mergeHistoryReport struct {
	Project    string
	Repos      []string
	SnapshotAt time.Time
	Rows       []record.MergeHistoryRow
	Unknown    string
}

// mergeHistoryTally is one class's counts, or the whole selection's.
type mergeHistoryTally struct {
	issues, done, requested, missingMetadata int
}

// add counts row once in t.
func (t *mergeHistoryTally) add(row record.MergeHistoryRow) {
	t.issues++
	if row.Phase == phase.Done {
		t.done++
	}
	if row.Requested {
		t.requested++
	}
	if row.MissingMetadata {
		t.missingMetadata++
	}
}

// write prints the report, one fact a line, each line its name and its values: project, repos
// (all for every repository), snapshot_at, selected (the count, then each key), one line for each
// class and a total line, each with issues, done, requested and missing_metadata, and, where it
// did not count, unknown and its code. A count it did not read is UNKNOWN.
func (r mergeHistoryReport) write(w io.Writer) {
	repos := "all"
	if len(r.Repos) > 0 {
		repos = strings.Join(r.Repos, " ")
	}
	fmt.Fprintf(w, "project %s\nrepos %s\n", r.Project, repos)
	snapshot := unknownCount
	if !r.SnapshotAt.IsZero() {
		snapshot = r.SnapshotAt.UTC().Format(time.RFC3339Nano)
	}
	fmt.Fprintf(w, "snapshot_at %s\n", snapshot)
	keys := make([]string, 0, len(r.Rows))
	for _, row := range r.Rows {
		keys = append(keys, row.Key)
	}
	selected := strconv.Itoa(len(keys))
	if r.Unknown != "" && r.SnapshotAt.IsZero() {
		selected = unknownCount
	}
	fmt.Fprintln(w, strings.TrimSpace("selected "+selected+" "+strings.Join(keys, " ")))
	classes := map[record.MergeHistoryClass]*mergeHistoryTally{}
	var total mergeHistoryTally
	for _, class := range record.MergeHistoryClasses {
		classes[class] = &mergeHistoryTally{}
	}
	for _, row := range r.Rows {
		classes[row.Class].add(row)
		total.add(row)
	}
	line := func(label string, t mergeHistoryTally) {
		count := func(n int) string {
			if r.Unknown != "" {
				return unknownCount
			}
			return strconv.Itoa(n)
		}
		fmt.Fprintf(w, "%s issues %s done %s requested %s missing_metadata %s\n", label, count(t.issues), count(t.done), count(t.requested),
			count(t.missingMetadata))
	}
	for _, class := range record.MergeHistoryClasses {
		line(string(class), *classes[class])
	}
	line("total", total)
	if r.Unknown != "" {
		fmt.Fprintf(w, "unknown %s\n", r.Unknown)
	}
}
