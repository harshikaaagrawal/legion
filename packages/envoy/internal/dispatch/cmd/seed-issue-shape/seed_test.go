// Package seedissueshape fills a migrated Dispatch database with one issue of a given shape: its
// documents and files with their versions, its children, an issue it blocks, its open asks, and
// the links that point at it from other issues' documents, comments, messages and asks, each kind
// in the count a shape file gives. A shape file holds the counts of one real issue, read on a
// production database, so a measurement of the issue read on a development database reads an issue
// of that shape: the backlink count's arms each read the rows they read there.
//
// It writes the rows as SQL in one transaction, as the count's own tests do, and prints what it
// wrote as JSON. The issue is SHAPE-1 of project SHAPE; the sources that cite it hang under
// SHAPE-2. The seed is a test, TestSeedIssueShape, so the censuses of the writers of the store
// and of its projections, which read the module's non-test files alone, hold none of its
// statements to the server's writers.
//
// To seed a database, name it and the shape file:
//
//	cd packages/envoy && ISSUE_SHAPE_DATABASE_URL=<url> ISSUE_SHAPE_FILE=<shape.json> go test ./internal/dispatch/cmd/seed-issue-shape -run TestSeedIssueShape -count=1 -v
//
// The test migrates that database, seeds it and prints the report. go test runs a test in its
// package's directory, so a relative ISSUE_SHAPE_FILE is read from the module's root,
// packages/envoy, the nearest directory above the package that holds go.mod, where the command
// above starts; an absolute one is read as it is. With neither variable set, the test checks the
// seed instead: it seeds a small shape of its own (checkedShape) into a database of its own on the
// server DISPATCH_TEST_DATABASE_URL names (storetest.Open) and holds each count it reads back to
// what that shape implies, and each rule of refusal to a shape that breaks it. Where
// DISPATCH_TEST_DATABASE_URL is unset too, the database's half is skipped with its reason, as
// storetest.Open skips every Postgres test of Dispatch.
package seedissueshape

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/pgdsn"
)

// databaseURLEnv and shapeFileEnv name the database a person seeds and the shape file it is
// seeded with.
const (
	databaseURLEnv = "ISSUE_SHAPE_DATABASE_URL"
	shapeFileEnv   = "ISSUE_SHAPE_FILE"
)

func TestMain(m *testing.M) { os.Exit(storetest.MainEager(m)) }

// TestSeedIssueShape seeds the database ISSUE_SHAPE_DATABASE_URL names with the shape
// ISSUE_SHAPE_FILE holds where both are set (seedNamedDatabase), and checks the seed where
// neither is (checkTheRefusals, checkTheCounts). One of them set alone is refused: a person who
// meant to seed a database and named half of what it takes would otherwise read the check's pass
// on a database of the test's own as their seed's.
func TestSeedIssueShape(t *testing.T) {
	databaseURL, shapeFile := os.Getenv(databaseURLEnv), os.Getenv(shapeFileEnv)
	named, shaped := strings.TrimSpace(databaseURL) != "", strings.TrimSpace(shapeFile) != ""
	switch {
	case named && shaped:
		seedNamedDatabase(t, databaseURL, shapeFile)
	case named || shaped:
		t.Fatalf("%s and %s are set together, to seed that database with that shape, or neither, to check the seed on a database of the test's own",
			databaseURLEnv, shapeFileEnv)
	default:
		t.Run("refusals", checkTheRefusals)
		t.Run("counts", checkTheCounts)
	}
}

// seedNamedDatabase refuses a database URL it cannot read or parse, without printing it, since it
// can hold a password; finds the shape file and reads it (readShape), refusing what readShape
// refuses before it opens the database; then migrates the database, seeds it and prints the
// report, on stdout and in the test's log.
func seedNamedDatabase(t *testing.T, databaseURL, shapeFile string) {
	if err := pgdsn.Refusal(databaseURLEnv, databaseURL); err != nil {
		t.Fatal(err)
	}
	if _, err := pgxpool.ParseConfig(databaseURL); err != nil {
		t.Fatal(pgdsn.ConnectError(databaseURLEnv, databaseURL, err))
	}
	path, err := shapePath(shapeFile)
	if err != nil {
		t.Fatalf("find the shape: %v", err)
	}
	shape, err := readShape(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	database, err := store.Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open the database: %v", err)
	}
	defer database.Pool.Close()
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("migrate the database: %v", err)
	}
	written, err := seed(ctx, database, shape)
	if err != nil {
		t.Fatal(err)
	}
	report, err := json.MarshalIndent(written, "", "  ")
	if err != nil {
		t.Fatalf("print the report: %v", err)
	}
	fmt.Println(string(report))
	t.Log(string(report))
}

// readShape is the shape the file at path holds. It refuses a file it cannot read, a shape it
// cannot decode or that names a field Shape does not have, a file that holds anything after the
// shape, and a shape the seed cannot write (Shape.refusal): a file of two shapes, or of a shape
// and anything after it, would otherwise seed the first value and read nothing of the rest.
func readShape(path string) (Shape, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Shape{}, fmt.Errorf("read the shape: %w", err)
	}
	var shape Shape
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&shape); err != nil {
		return Shape{}, fmt.Errorf("decode the shape: %w", err)
	}
	var rest json.RawMessage
	switch err := decoder.Decode(&rest); {
	case err == nil:
		return Shape{}, fmt.Errorf("the shape file %s holds a second value after the shape; a shape file holds one JSON object and nothing after it", path)
	case !errors.Is(err, io.EOF):
		return Shape{}, fmt.Errorf("the shape file %s holds more than the shape (%w); a shape file holds one JSON object and nothing after it", path, err)
	}
	if refusal := shape.refusal(); refusal != "" {
		return Shape{}, fmt.Errorf("the shape: %s", refusal)
	}
	return shape, nil
}

// shapePath is where the shape file name names stands: an absolute name as it is, and a relative
// one under the module's root, the nearest directory at or above the test's working directory
// that holds go.mod. go test runs the test in its package's directory, and the command that names
// the file starts at the module's root.
func shapePath(name string) (string, error) {
	if filepath.IsAbs(name) {
		return name, nil
	}
	working, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("read the working directory: %w", err)
	}
	for directory := working; ; {
		if _, err := os.Stat(filepath.Join(directory, "go.mod")); err == nil {
			return filepath.Join(directory, name), nil
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			return "", fmt.Errorf("no directory at or above %s holds go.mod, so %s, a relative name, is read from no module root", working, name)
		}
		directory = parent
	}
}

// Shape is a shape file: the counts of one issue and of what points at it. Every count is a
// number of rows the seed writes; Versions and VersionBytes shape the documents' histories.
type Shape struct {
	// Source says where the counts were read, which the seed prints back.
	Source string `json:"source"`
	// Docs, Files and Images are the issue's own documents, files and pictures.
	Docs   int `json:"docs"`
	Files  int `json:"files"`
	Images int `json:"images"`
	// Versions is how many versions all of them hold together, LargestVersions the versions of
	// the documents that hold the most, largest first, which the seed gives its first documents.
	// Every other document and file holds one, and the rest go round its documents one at a time.
	Versions        int   `json:"versions"`
	LargestVersions []int `json:"largest_versions"`
	// VersionBytes is the size of each document version's text.
	VersionBytes int `json:"version_bytes"`
	// Children are the issue's children, BlockedIssues the issues it blocks, OpenAsks its open
	// asks.
	Children      int `json:"children"`
	BlockedIssues int `json:"blocked_issues"`
	OpenAsks      int `json:"open_asks"`
	// The links of other issues' document blocks, in the store: CitingDocuments documents hold
	// BlockRelations blocks that state a mention of the issue, CurrentRelations of which state it
	// now while the rest retracted it, in TupleRows tuples in all (a relation's older tuples
	// beside its newest). DocumentMentions of the documents mention the issue themselves too,
	// a mention their blocks hold.
	CitingDocuments  int `json:"citing_documents"`
	BlockRelations   int `json:"block_relations"`
	CurrentRelations int `json:"current_relations"`
	TupleRows        int `json:"tuple_rows"`
	DocumentMentions int `json:"document_mentions"`
	// Comments, Messages and Asks are other issues' items that cite the issue from Links current
	// blocks in all, one or two each, and mention it themselves, a mention their blocks hold.
	Comments ItemLinks `json:"comments"`
	Messages ItemLinks `json:"messages"`
	Asks     ItemLinks `json:"asks"`
}

// ItemLinks is how many items of one kind cite the issue and from how many current blocks.
type ItemLinks struct {
	Items int `json:"items"`
	Links int `json:"links"`
}

// refusal is the first count of the shape that the seed cannot write, or "".
func (s Shape) refusal() string {
	for _, field := range []struct {
		name  string
		count int
	}{
		{"docs", s.Docs},
		{"files", s.Files},
		{"images", s.Images},
		{"versions", s.Versions},
		{"version_bytes", s.VersionBytes},
		{"children", s.Children},
		{"blocked_issues", s.BlockedIssues},
		{"open_asks", s.OpenAsks},
		{"citing_documents", s.CitingDocuments},
		{"block_relations", s.BlockRelations},
		{"current_relations", s.CurrentRelations},
		{"tuple_rows", s.TupleRows},
		{"document_mentions", s.DocumentMentions},
	} {
		if field.count < 0 {
			return field.name + " is below 0"
		}
	}
	largest := 0
	for _, versions := range s.LargestVersions {
		if versions < 1 {
			return "largest_versions holds a document of no version"
		}
		largest += versions
	}
	minimumVersions := largest + (s.Docs + s.Files + s.Images - len(s.LargestVersions))
	switch {
	case s.Docs < 1:
		return "docs must be at least 1: the versions go round the issue's documents"
	case len(s.LargestVersions) > s.Docs:
		return "largest_versions names more documents than docs"
	case s.Versions < minimumVersions:
		return "versions is fewer than largest_versions and one for every other document and file"
	case len(s.LargestVersions) == s.Docs && s.Versions > minimumVersions:
		return "versions is more than largest_versions and one for every file, with no document left to take the rest"
	case s.CurrentRelations > s.BlockRelations:
		return "current_relations is more than block_relations"
	case s.TupleRows < s.BlockRelations || s.TupleRows-s.BlockRelations > s.CurrentRelations:
		return "tuple_rows must be at least block_relations, with at most one older tuple for each current relation"
	case s.BlockRelations > 0 && s.CitingDocuments < 1:
		return "block_relations needs at least one citing document"
	case s.DocumentMentions > s.CitingDocuments || (s.DocumentMentions > 0 && s.CurrentRelations < s.CitingDocuments):
		return "document_mentions needs a citing document with a current block for each"
	}
	for _, item := range []struct {
		kind  string
		links ItemLinks
	}{
		{"comments", s.Comments},
		{"messages", s.Messages},
		{"asks", s.Asks},
	} {
		if item.links.Items < 0 || item.links.Links < item.links.Items || item.links.Links > 2*item.links.Items {
			return item.kind + " needs one or two links for each item"
		}
	}
	return ""
}

// checkedShape is the shape the check seeds: a few documents, files and a picture, the first
// documents holding the most versions and the rest going to the last; two children, one blocked
// issue and two open asks; two citing documents whose blocks state five relations, three of them
// current, two with an older tuple, and whose own mentions their current blocks hold; and comments
// with two links for one of them, a message with two, and asks with one each. It is refused
// nothing, and each change of checkTheRefusals breaks one rule of refusal. A fresh value for each
// caller, so a change to it reaches no other.
func checkedShape() Shape {
	return Shape{
		Source:           "TestSeedIssueShape's checked shape",
		Docs:             3,
		Files:            2,
		Images:           1,
		Versions:         14,
		LargestVersions:  []int{5, 3},
		VersionBytes:     64,
		Children:         2,
		BlockedIssues:    1,
		OpenAsks:         2,
		CitingDocuments:  2,
		BlockRelations:   5,
		CurrentRelations: 3,
		TupleRows:        7,
		DocumentMentions: 2,
		Comments:         ItemLinks{Items: 2, Links: 3},
		Messages:         ItemLinks{Items: 1, Links: 2},
		Asks:             ItemLinks{Items: 2, Links: 2},
	}
}

// checkTheRefusals holds refusal to every rule it states: checkedShape is refused nothing, and
// each change below breaks one rule and is refused by that rule's words, so a rule taken out of
// refusal, or one that refuses what it should not, fails here.
func checkTheRefusals(t *testing.T) {
	if refusal := checkedShape().refusal(); refusal != "" {
		t.Fatalf("the checked shape is refused: %s", refusal)
	}
	for _, refused := range []struct {
		change func(*Shape)
		want   string
	}{
		{func(s *Shape) { s.Docs = -1 }, "docs is below 0"},
		{func(s *Shape) { s.Files = -1 }, "files is below 0"},
		{func(s *Shape) { s.Images = -1 }, "images is below 0"},
		{func(s *Shape) { s.Versions = -1 }, "versions is below 0"},
		{func(s *Shape) { s.VersionBytes = -1 }, "version_bytes is below 0"},
		{func(s *Shape) { s.Children = -1 }, "children is below 0"},
		{func(s *Shape) { s.BlockedIssues = -1 }, "blocked_issues is below 0"},
		{func(s *Shape) { s.OpenAsks = -1 }, "open_asks is below 0"},
		{func(s *Shape) { s.CitingDocuments = -1 }, "citing_documents is below 0"},
		{func(s *Shape) { s.BlockRelations = -1 }, "block_relations is below 0"},
		{func(s *Shape) { s.CurrentRelations = -1 }, "current_relations is below 0"},
		{func(s *Shape) { s.TupleRows = -1 }, "tuple_rows is below 0"},
		{func(s *Shape) { s.DocumentMentions = -1 }, "document_mentions is below 0"},
		{func(s *Shape) { s.LargestVersions = []int{5, 0} }, "largest_versions holds a document of no version"},
		{func(s *Shape) { s.Docs, s.LargestVersions = 0, nil }, "docs must be at least 1: the versions go round the issue's documents"},
		{func(s *Shape) { s.LargestVersions = []int{5, 3, 2, 1} }, "largest_versions names more documents than docs"},
		// The fewest versions are the largest documents' eight and one for each of the other
		// document, the two files and the picture: twelve.
		{func(s *Shape) { s.Versions = 11 }, "versions is fewer than largest_versions and one for every other document and file"},
		// Every document in largest_versions: their ten and one for each of the two files and the
		// picture leave one of the fourteen versions to no document.
		{func(s *Shape) { s.LargestVersions = []int{5, 3, 2} }, "versions is more than largest_versions and one for every file, with no document left to take the rest"},
		{func(s *Shape) { s.CurrentRelations = 6 }, "current_relations is more than block_relations"},
		{func(s *Shape) { s.TupleRows = 4 }, "tuple_rows must be at least block_relations, with at most one older tuple for each current relation"},
		{func(s *Shape) { s.TupleRows = 9 }, "tuple_rows must be at least block_relations, with at most one older tuple for each current relation"},
		{func(s *Shape) { s.CitingDocuments, s.DocumentMentions = 0, 0 }, "block_relations needs at least one citing document"},
		{func(s *Shape) { s.DocumentMentions = 3 }, "document_mentions needs a citing document with a current block for each"},
		{func(s *Shape) { s.CurrentRelations, s.TupleRows = 1, 6 }, "document_mentions needs a citing document with a current block for each"},
		{func(s *Shape) { s.Comments = ItemLinks{Items: -1, Links: 0} }, "comments needs one or two links for each item"},
		{func(s *Shape) { s.Messages = ItemLinks{Items: 2, Links: 1} }, "messages needs one or two links for each item"},
		{func(s *Shape) { s.Asks = ItemLinks{Items: 1, Links: 3} }, "asks needs one or two links for each item"},
	} {
		shape := checkedShape()
		refused.change(&shape)
		if got := shape.refusal(); got != refused.want {
			t.Errorf("a shape that breaks the rule %q is refused %q", refused.want, got)
		}
	}
}

// checkTheCounts seeds checkedShape into a database of the test's own and holds each count the
// seed reads back to what the shape implies (wantCounts), or to the reason it is held to no
// number (uncheckedCounts).
func checkTheCounts(t *testing.T) {
	database := storetest.Open(t)
	shape := checkedShape()
	written, err := seed(t.Context(), database, shape)
	if err != nil {
		t.Fatal(err)
	}
	if written.Issue != shapeIssue {
		t.Errorf("the report names the issue %s, want %s", written.Issue, shapeIssue)
	}
	want := wantCounts(shape)
	for name, count := range written.Counts {
		expected, held := want[name]
		if _, unchecked := uncheckedCounts[name]; !held && !unchecked {
			t.Errorf("the seed reads %s back, %d, and this test holds it to nothing: say what the shape implies of it (wantCounts), or why it cannot (uncheckedCounts)",
				name, count)
			continue
		}
		if held && count != expected {
			t.Errorf("the seed reads %s back as %d, and the shape implies %d", name, count, expected)
		}
	}
	for name := range want {
		if _, read := written.Counts[name]; !read {
			t.Errorf("the seed reads no %s back, which the shape implies a count of", name)
		}
	}
	t.Logf("the seed of the checked shape reads back %v", written.Counts)
}

// wantCounts is each count of readBacks that shape implies: the issue's documents, files and
// pictures, and every version of them; its children, the issues it blocks and its open asks;
// every tuple of the citing blocks, and a block_refs row for each current relation alone; the
// mentions of the citing documents that mention the issue and of every citing item; and the
// links of each citing item kind's current blocks.
func wantCounts(shape Shape) map[string]int64 {
	return map[string]int64{
		"issue_artifacts":     int64(shape.Docs + shape.Files + shape.Images),
		"issue_versions":      int64(shape.Versions),
		"children":            int64(shape.Children),
		"blocked_issues":      int64(shape.BlockedIssues),
		"open_asks":           int64(shape.OpenAsks),
		"block_tuple_rows":    int64(shape.TupleRows),
		"block_refs_carried":  int64(shape.CurrentRelations),
		"mentions":            int64(shape.DocumentMentions + shape.Comments.Items + shape.Messages.Items + shape.Asks.Items),
		"comment_block_links": int64(shape.Comments.Links),
		"message_block_links": int64(shape.Messages.Links),
		"ask_block_links":     int64(shape.Asks.Links),
	}
}

// uncheckedCounts are the counts of readBacks no number of a shape states, each with why.
var uncheckedCounts = map[string]string{
	"graph_edges_to_the_issue": "graph_edges is a view of many arms - the mentions, the children, the blocking link, " +
		"the carried block links block_ref_listed lists, each item kind's current block links and more - and which " +
		"of the seed's rows each arm lists is the view's rule, not a count of the shape",
}

// Report is what the seed wrote: the shape it was given, and each count read back from the
// tables, which a measurement records beside its timings.
type Report struct {
	Issue  string           `json:"issue"`
	Shape  Shape            `json:"shape"`
	Counts map[string]int64 `json:"counts"`
}

// seed writes the shape into database, which is migrated, in one transaction and reads each count
// back.
func seed(ctx context.Context, database *store.Store, shape Shape) (Report, error) {
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("begin the seed: %w", err)
	}
	defer tx.Rollback(ctx)
	for _, step := range steps(shape) {
		if _, err := tx.Exec(ctx, step.statement, step.args...); err != nil {
			return Report{}, fmt.Errorf("%s: %w", step.what, err)
		}
	}
	if err := openAsks(ctx, tx, shape.OpenAsks); err != nil {
		return Report{}, err
	}
	// The citing asks itemSteps wrote under the host get their opening events here: a read that
	// lists an ask without its opening fails (applyOpenedEventIDs in api/asks.go), so without them
	// every read of the host's asks would.
	if err := appendAskOpenings(ctx, tx, shapeHost, "open the citing asks",
		`select id::text, question from asks where issue_key = $1 order by id`, shapeHost); err != nil {
		return Report{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Report{}, fmt.Errorf("commit the seed: %w", err)
	}
	if _, err := database.Pool.Exec(ctx, `analyze`); err != nil {
		return Report{}, fmt.Errorf("analyze the seeded database: %w", err)
	}
	report := Report{Issue: shapeIssue, Shape: shape, Counts: map[string]int64{}}
	for name, statement := range readBacks {
		var count int64
		if err := database.Pool.QueryRow(ctx, statement, shapeIssue).Scan(&count); err != nil {
			return Report{}, fmt.Errorf("read back %s: %w", name, err)
		}
		report.Counts[name] = count
	}
	return report, nil
}

// shapeIssue is the issue the seed shapes; shapeHost is the issue every source citing it hangs
// under. Both are of project SHAPE.
const (
	shapeIssue = "SHAPE-1"
	shapeHost  = "SHAPE-2"
	shapeActor = `{"kind":"user","id":"shape-seed"}`
)

// step is one statement of the seed and what it writes, which a failure names.
type step struct {
	what      string
	statement string
	args      []any
}

// steps is every statement of the seed for shape, in order. Each writes one kind of row with
// generate_series, its counts bound as arguments.
func steps(shape Shape) []step {
	// pgx binds a nil slice as null, whose cardinality is null, which would give every document
	// one version and drop the spread: a shape without largest_versions binds an empty array.
	largest := shape.LargestVersions
	if largest == nil {
		largest = []int{}
	}
	others := shape.Docs + shape.Files + shape.Images - len(largest)
	spread := shape.Versions
	for _, versions := range largest {
		spread -= versions
	}
	spread -= others
	all := []step{
		{"create the project", `insert into projects (key, name, default_assignee) values ('SHAPE', 'Issue shape', 'shape-seed')`, nil},
		{"create the issue, the host, the children and the blocked issues", `
			insert into issues (key, project_key, number, title, parent_key, created_by, rank)
			select 'SHAPE-' || n, 'SHAPE', n, 'Issue shape ' || n,
			       case when n between 3 and 2 + $1 then $2 end, $3::jsonb, 'U'
			from generate_series(1, 2 + $1 + $4) n`,
			[]any{shape.Children, shapeIssue, shapeActor, shape.BlockedIssues}},
		{"block the issues the issue blocks", `
			insert into issue_links (issue_key, kind, target_key)
			select 'SHAPE-' || n, 'blocked_by', $2 from generate_series(3 + $1, 2 + $1 + $3) n`,
			[]any{shape.Children, shapeIssue, shape.BlockedIssues}},
		{"create the issue's documents, files and pictures", `
			insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
			select $1, 'SHAPE', kind || '-' || n, kind || '-' || n, kind, $5::jsonb
			from (select 'doc' as kind, n from generate_series(1, $2) n
			      union all select 'file', n from generate_series(1, $3) n
			      union all select 'image', n from generate_series(1, $4) n) a`,
			[]any{shapeIssue, shape.Docs, shape.Files, shape.Images, shapeActor}},
		// Each document's version count: largest_versions for the first ones, then one each, and
		// the spread round the documents after the largest, a document at a time.
		{"write the documents' and files' versions", `
			with listed as (
				select a.id, a.kind, row_number() over (order by a.kind, substr(a.slug, strpos(a.slug, '-') + 1)::int) as place
				from artifacts a where a.issue_key = $1
			), counted as (
				select l.id, l.kind,
				       case when l.kind = 'doc' and l.place <= cardinality($2::int[]) then ($2::int[])[l.place]
				            when l.kind = 'doc' and $4 > cardinality($2::int[])
				            then 1 + $3 / ($4 - cardinality($2::int[]))
				                   + case when l.place - cardinality($2::int[]) <= $3 % ($4 - cardinality($2::int[])) then 1 else 0 end
				            else 1 end as versions
				from listed l
			)
			insert into artifact_versions (artifact_id, number, markdown, content, mime, size, authors, summary, named)
			select c.id, v,
			       case when c.kind = 'doc' then repeat('x', $5) end,
			       case when c.kind <> 'doc' then '\x00'::bytea end,
			       case when c.kind = 'doc' then 'text/markdown' when c.kind = 'image' then 'image/png' else 'application/octet-stream' end,
			       case when c.kind <> 'doc' then 1 end,
			       jsonb_build_array($6::jsonb), 'Version ' || v, v = 1
			from counted c cross join lateral generate_series(1, c.versions) v`,
			[]any{shapeIssue, largest, spread, shape.Docs, shape.VersionBytes, shapeActor}},
		{"create the citing documents", `
			insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
			select $1, 'SHAPE', 'cite-' || n, 'cite-' || n, 'doc', $3::jsonb from generate_series(1, $2) n`,
			[]any{shapeHost, shape.CitingDocuments, shapeActor}},
		// Block b of the citing documents is the (b mod documents)'th document's: the current
		// relations come first, so every document holds a current one where there are enough.
		{"list the citing blocks", `
			create temporary table shape_blocks on commit drop as
			select a.id as artifact_id, a.ref_key || '#b' || b as node_id, 'b' || b as block_id,
			       b <= $3 as current, b <= $4 as twice
			from generate_series(1, $2) b
			join artifacts a on a.issue_key = $5 and a.slug = 'cite-' || ((b - 1) % $1 + 1)`,
			[]any{shape.CitingDocuments, shape.BlockRelations, shape.CurrentRelations, shape.TupleRows - shape.BlockRelations, shapeHost}},
		{"index the citing blocks", `
			insert into document_blocks (artifact_id, block_id, node_id, type, text_sha256, excerpt, changed_version, changed_at)
			select artifact_id, block_id, node_id, 'paragraph', 'sha', 'excerpt', 1, now() from shape_blocks`, nil},
		{"store the citing blocks' nodes", `
			insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
			select 'block', node_id, 'paragraph', 'project', 'live', now(), $1::jsonb, 0 from shape_blocks`,
			[]any{shapeActor}},
		// A current relation's older tuple first where it has one, then each relation's newest:
		// a current relation states the mention, any other has retracted it.
		{"state the blocks' tuples", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			select 'block', node_id, 'mentions', 'issue', $1, now(), $2::jsonb, 0, asserted
			from (select node_id, 1 as turn, true as asserted from shape_blocks where twice
			      union all select node_id, 2, current from shape_blocks) t
			order by turn, node_id`,
			[]any{shapeIssue, shapeActor}},
		{"carry the current relations", `
			insert into block_refs (artifact_id, block_id, from_node, to_kind, to_id, kind, created_version, node_kind, node_address)
			select artifact_id, block_id, node_id, 'issue', $1, 'mentions', 1, 'block', node_id from shape_blocks where current`,
			[]any{shapeIssue}},
		{"mention the issue from the citing documents", `
			insert into refs (from_kind, from_id, to_kind, to_id)
			select 'artifact', a.id::text, 'issue', $1 from artifacts a
			where a.issue_key = $2 and substr(a.slug, 6)::int <= $3`,
			[]any{shapeIssue, shapeHost, shape.DocumentMentions}},
	}
	all = append(all, itemSteps("comment", "body", true, shape.Comments)...)
	all = append(all, itemSteps("message", "body", false, shape.Messages)...)
	all = append(all, itemSteps("ask", "question", true, shape.Asks)...)
	return all
}

// openAsks writes the issue's own open asks, each with the event that opened it, which the issue
// read reads an open ask's identity from.
func openAsks(ctx context.Context, tx pgx.Tx, count int) error {
	return appendAskOpenings(ctx, tx, shapeIssue, "open the issue's asks", `
		insert into asks (issue_key, author, question)
		select $1, $2::jsonb, 'An open question of the issue ' || n || '?' from generate_series(1, $3) n
		returning id::text, question`, shapeIssue, shapeActor, count)
}

// appendAskOpenings runs statement, which answers (id::text, question) of asks under issueKey,
// and appends each ask's opening event through the broker, the one writer of the event log
// (events.Broker.Append), which takes the issue's next sequence under its row lock. A failure
// names what.
func appendAskOpenings(ctx context.Context, tx pgx.Tx, issueKey, what, statement string, args ...any) error {
	rows, err := tx.Query(ctx, statement, args...)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	opened, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct{ ID, Question string }])
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	broker := events.NewBroker()
	issue := issueKey
	actor := model.Actor{Kind: "user", ID: "shape-seed"}
	for _, ask := range opened {
		if _, err := broker.Append(ctx, tx, model.Event{
			IssueKey: &issue, Type: "ask.opened", Actor: actor,
			Payload: model.NewAskEventPayload(model.Ask{
				ID: ask.ID, IssueKey: &issue, Author: actor, Question: ask.Question, State: "open",
			}, model.ReferenceChanges{}, ""),
		}); err != nil {
			return fmt.Errorf("append the opening of ask %s: %w", ask.ID, err)
		}
	}
	return nil
}

// itemCites is the text every item the seed writes to cite the issue holds, by which the seed
// reads its items back: the host holds no other.
const itemCites = "Cites the shaped issue."

// itemSteps writes links.Items items of kind under the host, their text column holding itemCites,
// with each item's own mention of the issue; then one current block of each citing the issue, and
// a second for the first (Links - Items) of them, in its blocks and block-refs tables. revised
// says the blocks table carries the revision a block changed at. The citing asks' opening events
// are seed's to append, after every step.
func itemSteps(kind, text string, revised bool, links ItemLinks) []step {
	table := kind + "s"
	blocks := kind + "_blocks"
	refs := kind + "_block_refs"
	revision, revisionValue := "", ""
	if revised {
		revision, revisionValue = ", changed_revision", ", 1"
	}
	listed := "shape_" + kind + "_blocks"
	return []step{
		{"create the citing " + table, `
			insert into ` + table + ` (issue_key, author, ` + text + `)
			select $1, $2::jsonb, $3 from generate_series(1, $4)`,
			[]any{shapeHost, shapeActor, itemCites, links.Items}},
		{"mention the issue from the citing " + table, `
			insert into refs (from_kind, from_id, to_kind, to_id)
			select '` + kind + `', id::text, 'issue', $1 from ` + table + ` where issue_key = $2 and ` + text + ` = $3`,
			[]any{shapeIssue, shapeHost, itemCites}},
		{"list the citing " + table + "' blocks", `
			create temporary table ` + listed + ` on commit drop as
			select s.id, 'b' || b as block_id, '` + kind + `/' || s.id || '#b' || b as node_id, b - 1 as position
			from (select id, row_number() over (order by id) as place from ` + table + `
			      where issue_key = $2 and ` + text + ` = $3) s
			cross join generate_series(1, 2) b
			where b = 1 or s.place <= $1`,
			[]any{links.Links - links.Items, shapeHost, itemCites}},
		{"index the citing " + table + "' blocks", `
			insert into ` + blocks + ` (` + kind + `_id, block_id, node_id, position, type, text_sha256, excerpt, made_at, changed_at` + revision + `)
			select id, block_id, node_id, position, 'paragraph', 'sha', 'excerpt', now(), now()` + revisionValue + ` from ` + listed, nil},
		{"cite the issue from the citing " + table + "' blocks", `
			insert into ` + refs + ` (` + kind + `_id, block_id, from_node, to_kind, to_id, kind)
			select id, block_id, node_id, 'issue', $1, 'mentions' from ` + listed,
			[]any{shapeIssue}},
	}
}

// readBacks are the counts the seed reads back from the tables, each over the issue's key as $1,
// named as the report prints them.
var readBacks = map[string]string{
	"issue_artifacts":          `select count(*) from artifacts where issue_key = $1`,
	"issue_versions":           `select count(*) from artifact_versions v join artifacts a on a.id = v.artifact_id where a.issue_key = $1`,
	"children":                 `select count(*) from issues where parent_key = $1`,
	"blocked_issues":           `select count(*) from issue_links where target_key = $1 and kind = 'blocked_by'`,
	"open_asks":                `select count(*) from asks where issue_key = $1 and state = 'open'`,
	"block_tuple_rows":         `select count(*) from graph_tuples where to_kind = 'issue' and to_id = $1 and from_kind = 'block'`,
	"block_refs_carried":       `select count(*) from block_refs where to_kind = 'issue' and to_id = $1 and node_kind = 'block'`,
	"mentions":                 `select count(*) from refs where to_kind = 'issue' and to_id = $1`,
	"comment_block_links":      `select count(*) from comment_block_refs where to_kind = 'issue' and to_id = $1`,
	"message_block_links":      `select count(*) from message_block_refs where to_kind = 'issue' and to_id = $1`,
	"ask_block_links":          `select count(*) from ask_block_refs where to_kind = 'issue' and to_id = $1`,
	"graph_edges_to_the_issue": `select count(*) from graph_edges where to_kind = 'issue' and to_id = $1`,
}
