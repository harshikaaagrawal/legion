package textcheck

// internal/daemon/upgrade_phase_entry_way_back_test.go reads no text outside its own package
// any more and has no row: upgrade_way_back_extract.txt and
// upgrade_architect_entry_way_back_extract.txt stand in its own directory, and this row is what
// holds those copies to the guide, in the text-check job (dispatch://INFRA-1413).
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for wayBackBlockOfTheGuide
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for wayBackBlockOfTheGuide
//ci:reads docs/rollbacks/sections/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads section-only pages for wayBackBlockOfTheGuide
//ci:reads packages/daemon/internal/daemon/upgrade_way_back_extract.txt `packages/daemon/internal/textcheck/waiting_line_texts_test.go#readExtract` reads it as ../daemon/upgrade_way_back_extract.txt for assertTheExtractIsTheGuidesBlock, the committed copy it holds the guide's block to (quotedBody)
//ci:reads packages/daemon/internal/daemon/upgrade_architect_entry_way_back_extract.txt `packages/daemon/internal/textcheck/waiting_line_texts_test.go#readExtract` reads it as ../daemon/upgrade_architect_entry_way_back_extract.txt for assertTheExtractIsTheGuidesBlock, the committed copy it holds the guide's contract 146 block to (quotedBody)

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/store/migrations"
)

// The way back of store migration 20261111225552 stands in the migration's header, which ships
// it with the migration, and in a fenced block of docs/kubernetes.md, which is where an operator
// reads it at a rollback; internal/daemon's
// TestTheUpgradesWayBackBlockIsOneTextInTheHeaderAndTheGuide holds the two to one text. That
// comparison is in two halves, because a test that reads the guide puts the guide in its job's
// filter — a declared read applies to every compiled source file of a run — and a
// documentation-only edit would then start the whole daemon Go lane. The product half compares
// the migration's header with internal/daemon/upgrade_way_back_extract.txt, a copy of the guide's
// block committed beside it; this half holds that copy to the block the guide carries, byte for
// byte. Neither half alone is the guarantee: together they are the one the single test used to
// give.
//
// The way back of contract 146 stands the same way, in the headers of its four migrations and in
// a fenced block of the guide of its own, and is held the same way: internal/daemon's
// TestTheArchitectEntryUpgradesWayBackBlockIsOneTextInItsHeadersAndTheGuide compares the four
// headers with internal/daemon/upgrade_architect_entry_way_back_extract.txt, and this file holds
// that copy to the guide's block.
//
// Each block is found under the heading of its section by the one line only that rollback's block
// holds, rather than by its place in the document, which every edit above it moves: the guide
// carries a psql heredoc for several contracts' rollbacks, and the block of any other would pass
// for the one meant if the first fence were taken (wayBackBlockIn). The section stands on the one
// page that holds its heading (sectionPage): the guide, a migration page, or a section-only page.
const (
	// The committed copies, each read from the package it is about, and the guide, read under
	// ../../../.. by shippedText.
	wayBackExtract               = "../daemon/upgrade_way_back_extract.txt"
	architectEntryWayBackExtract = "../daemon/upgrade_architect_entry_way_back_extract.txt"
	wayBackGuide                 = "docs/kubernetes.md"
	// rollbackDir holds one file per migration. Its sections directory holds procedures without a migration.
	rollbackDir         = "docs/rollbacks"
	rollbackReadme      = rollbackDir + "/README.md"
	rollbackSectionsDir = rollbackDir + "/sections"
	// wayBackMark is the line that deletes the migration's version row, which no other rollback's
	// block carries. The version is internal/daemon's phaseEntryMigration, written out because
	// importing internal/daemon would put the daemon, and every file that package's own tests
	// read, back in this job's filter, which is what splitting the check took out; the one product
	// package this file imports, internal/store/migrations, imports no other package of the daemon.
	// A version that moved cannot pass silently either way: the header, the guide and the extract
	// all carry it, so a guide whose block names another version holds no fence this mark finds,
	// which fails loudly.
	wayBackMark = "delete from schema_version where version = 20261111225552;"
	// architectEntryWayBackMark is the line that deletes the version row of
	// 20261114061900_phase_entry_verbatim, the newest of contract 146's four migrations and the
	// first that block reverses, which no other rollback's block carries. It is written out for
	// wayBackMark's reason.
	architectEntryWayBackMark = "delete from schema_version where version = 20261114061900;"
	// phaseEntryWayBackSection is the heading of the section the phase entry's block and contract
	// 146's both stand in.
	phaseEntryWayBackSection = "Pinning a release that drops what a running pod still uses"
)

// markdownHeading is a line that opens a section of the guide: its first group is the run of `#`,
// whose length is the section's level, and its second the heading's words.
var markdownHeading = regexp.MustCompile(`^(#{1,6})(?:[ \t]+(.*?))?[ \t]*$`)

// The committed copy of the guide's way back is the guide's own block, line for line. An edit to
// either side alone fails here: a line changed in the guide and not in the copy would otherwise
// never reach the migration's own check, which reads the copy and not the guide.
func TestTheWayBackExtractIsTheGuidesWayBackBlock(t *testing.T) {
	assertTheExtractIsTheGuidesBlock(t, wayBackExtract, phaseEntryWayBackSection, wayBackMark)
}

// The committed copy of contract 146's way back is the guide's own block, line for line, for the
// same reason: the four migrations' own check reads the copy and not the guide.
func TestTheArchitectEntryWayBackExtractIsTheGuidesWayBackBlock(t *testing.T) {
	assertTheExtractIsTheGuidesBlock(t, architectEntryWayBackExtract, phaseEntryWayBackSection,
		architectEntryWayBackMark)
}

// A way back an operator cannot see is none: the rendered guide shows nothing of a fenced block
// inside an HTML comment, so the reader refuses such a block as hidden even when its lines are
// the ones a check wants, whether the comment closes after the block or, opened on a line of its
// own, is never closed. A block a reader sees is read, the one after a hidden block that holds the
// same mark among them, and so is a block after a fenced block that holds a "<!--", which opens no
// comment there, or after a "<!--" inside a line that its paragraph never closes, which the page
// shows as text. A text with no block holding the mark is refused as such.
func TestAWayBackIsReadOnlyFromAFencedBlockAReaderSees(t *testing.T) {
	const (
		heading = "Rolling back a release"
		section = "#### " + heading + "\n\n"
		mark    = "delete from schema_version where version = 20990101000001;"
	)
	for _, doc := range []struct {
		shape, text, want string
		err               error
	}{
		{"a block a reader sees",
			section + "Run this:\n\n```sql\nselect 1;\n" + mark + "\n```\n",
			"select 1;\n" + mark, nil},
		{"a block inside a comment",
			section + "Run this:\n\n<!--\n```sql\nselect 1;\n" + mark + "\n```\n-->\n",
			"", errHidden},
		{"a block after a comment never closed, opened on a line of its own",
			section + "Run this:\n<!-- a note\n\n```sql\nselect 1;\n" + mark + "\n```\n",
			"", errHidden},
		{"a block after a \"<!--\" inside a line that its paragraph never closes",
			section + "Run this: <!-- a note\n\n```sql\nselect 1;\n" + mark + "\n```\n",
			"select 1;\n" + mark, nil},
		{"a block after a hidden block holding the same mark",
			section + "<!--\n```sql\nselect 2;\n" + mark + "\n```\n-->\nRun this:\n\n```sql\nselect 1;\n" + mark + "\n```\n",
			"select 1;\n" + mark, nil},
		{"a block after a fenced block holding a comment's opening",
			section + "```html\n<!--\n```\n\nRun this:\n\n```sql\nselect 1;\n" + mark + "\n```\n",
			"select 1;\n" + mark, nil},
		{"no block holding the mark",
			section + "Run this:\n\n```sql\nselect 1;\n```\n",
			"", errNoWayBack},
	} {
		block, err := wayBackBlockIn(doc.shape, doc.text, heading, mark)
		if !errors.Is(err, doc.err) || block != doc.want {
			t.Errorf("%s: the way back reads %q and the error %v, want %q and %v: %q", doc.shape, block, err,
				doc.want, doc.err, doc.text)
		}
	}
}

// assertTheExtractIsTheGuidesBlock holds the body of extract, a committed copy, to the fenced
// block of the shipped page holding mark under heading, and names each line the two disagree on.
func assertTheExtractIsTheGuidesBlock(t *testing.T, extract, heading, mark string) {
	t.Helper()
	copied := quotedBody(t, extract)
	if copied == "" {
		t.Fatalf("%s carries nothing under its `#` header: internal/daemon's check of the migration "+
			"headers has no copy of the procedure block to hold them to", extract)
	}
	assertIsTheGuidesBlock(t, heldBlock{Text: copied, Label: "the extract", Name: extract,
		Why: "the extract is the copy internal/daemon checks the migration headers against, so the procedure " +
			"page answers for the migrations only while the two are equal"}, heading, mark)
}

// headersWayBack is the way back the header of the migration version carries, read by the one
// reader of it (migrations.WayBack), which internal/store's tests run over a store, so the text a
// check here holds to the shipped page is the text those tests run. name names the header in a
// failure. A migration that is not embedded, and a header with no way back, stop the test by name:
// a block this cannot find is a block a check would pass while comparing nothing.
func headersWayBack(t *testing.T, version int, name string) string {
	t.Helper()
	block, err := migrations.WayBack(version)
	if err != nil {
		t.Fatalf("read the way back %s gives from %s: %v", wayBackGuide, name, err)
	}
	return block
}

// heldBlock is a way back a check holds to a procedure block: Text is the block; Name names where
// it was read from in a failure, and Label its side of the lines the failure prints; Why says who
// runs it beside the operator who runs the documented procedure, which is why the two stay one
// text. Its fields are named at every use, so no two of its strings can trade places unseen.
type heldBlock struct {
	Text, Name, Label, Why string
}

// assertIsTheGuidesBlock holds held to the fenced block of a shipped guide, migration page, or
// section-only page holding mark under heading, and names each line the two disagree on and the
// page the block stands on.
func assertIsTheGuidesBlock(t *testing.T, held heldBlock, heading, mark string) {
	t.Helper()
	guide, page := wayBackBlockOfTheGuide(t, heading, mark, held.Name)
	if held.Text == guide {
		return
	}
	t.Errorf("%s and %s's way back disagree:\n%s%s; change them in one commit",
		held.Name, page, wayBackBlockDifference(held.Label, held.Text, guide), held.Why)
}

// wayBackBlockOfTheGuide is a way back as the pages the repository ships carry it (shippedPages,
// wayBackBlockAmong): the content of the one fenced block a reader sees holding mark, in the
// section heading opens, on the one page that holds that heading, and that page. name names, in a
// failure, where the text the check holds that block to was read from: a committed extract, or a
// migration's header. Pages with no such block stop the test rather than skipping it: an absence
// here would read exactly like a pass, and what this check guards is the copy an operator runs at a
// rollback.
func wayBackBlockOfTheGuide(t *testing.T, heading, mark, name string) (block, page string) {
	t.Helper()
	block, page, err := wayBackBlockAmong(shippedPages(t), heading, mark)
	if err != nil {
		t.Fatalf("%v; that block is the way back an operator runs, and the check holds it to %s", err, name)
	}
	return block, page
}

// wayBackBlockAmong is the way back that pages, a map of page name to text, carry
// (wayBackBlockIn), read from the one page that holds heading (sectionPage), and that page. A
// heading no page holds, or two pages, and each page wayBackBlockIn refuses are refused, naming
// each page.
func wayBackBlockAmong(pages map[string]string, heading, mark string) (block, page string, err error) {
	if page, err = sectionPage(pages, heading); err != nil {
		return "", "", err
	}
	block, err = wayBackBlockIn(page, pages[page], heading, mark)
	return block, page, err
}

// shippedPages is each page of the repository that an entry of a migration recorded above the
// phase entry, or a rollback section, stands on, by its path from the repository root, each read
// by shippedText: the guide, every `.md` file of rollbackDir but its README, which holds neither,
// and every `.md` file of rollbackSectionsDir, the section-only pages. The README always stands in
// rollbackDir, and the guide links to the section-only pages, so a directory it cannot read,
// missing or not, stops the test.
func shippedPages(t *testing.T) map[string]string {
	t.Helper()
	pages := map[string]string{wayBackGuide: shippedText(t, wayBackGuide)}
	for _, dir := range []string{rollbackDir, rollbackSectionsDir} {
		files, err := os.ReadDir(filepath.Join("..", "..", "..", "..", filepath.FromSlash(dir)))
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		for _, file := range files {
			name := path.Join(dir, file.Name())
			if !file.IsDir() && strings.HasSuffix(name, ".md") && name != rollbackReadme {
				pages[name] = shippedText(t, name)
			}
		}
	}
	return pages
}

// rollbackFile is the page of migration's rollback file, by its path from the repository root.
func rollbackFile(migration string) string { return path.Join(rollbackDir, migration+".md") }

// errNoWayBack is why a check refuses a text with no fenced block holding the mark it looks for.
var errNoWayBack = errors.New("no fenced block holds it")

// wayBackBlockIn is the way back that text, the page called name, carries where a reader sees it
// (visibleMarkdown): the content of the fenced block holding mark, without its fence lines. That
// block must be the only one a reader sees that holds mark, and stand in the section heading
// opens: from that heading's line to the next heading of its level or above, where a line inside
// a fenced block opens no section. Each other text is refused, naming why: one with no such
// heading or with two; one where only an HTML comment holds the block, which the rendered guide
// does not show (errHidden); one where no block holds mark at all (errNoWayBack); one where a
// second block holds it, which an operator could take for the way back; and one whose block
// stands outside the section, which is not the block the section tells them to run.
func wayBackBlockIn(name, text, heading, mark string) (string, error) {
	lines := strings.Split(visibleMarkdown(text), "\n")
	// section is the line of the heading and end the line of the next heading at its level or above,
	// one past the text where there is none; holding is the opening line of each block holding mark.
	section, level, end := 0, 0, len(lines)+1
	var (
		block   []string
		opened  int
		inside  bool
		holding []int
		found   string
	)
	for i, line := range lines {
		switch number := i + 1; {
		case strings.HasPrefix(line, "```") && !inside:
			inside, opened, block = true, number, nil
		case strings.HasPrefix(line, "```"):
			inside = false
			if slices.Contains(block, mark) {
				holding, found = append(holding, opened), strings.Join(block, "\n")
			}
		case inside:
			block = append(block, line)
		default:
			opens := markdownHeading.FindStringSubmatch(line)
			switch {
			case opens == nil:
			case opens[2] == heading && section > 0:
				return "", fmt.Errorf("%s carries the heading %q twice, at lines %d and %d: a link to it reaches "+
					"the first alone", name, heading, section, number)
			case opens[2] == heading:
				section, level = number, len(opens[1])
			case section > 0 && end > len(lines) && len(opens[1]) <= level:
				end = number
			}
		}
	}
	switch {
	case section == 0:
		return "", fmt.Errorf("%s carries no heading %q, whose section shows the way back", name, heading)
	case len(holding) == 0 && fencedBlockHolds(text, mark):
		return "", fmt.Errorf("%s's way back an operator runs, the fenced block holding %q: %w", name, mark, errHidden)
	case len(holding) == 0:
		return "", fmt.Errorf("%s's way back an operator runs, the fenced block holding %q: %w", name, mark, errNoWayBack)
	case len(holding) > 1:
		return "", fmt.Errorf("%s carries %d fenced blocks holding %q, opening at lines %v: an operator cannot "+
			"tell which is the way back, so keep the one under %q alone", name, len(holding), mark, holding, heading)
	case holding[0] < section || holding[0] > end:
		return "", fmt.Errorf("%s carries its fenced block holding %q at line %d, outside the section %q opens "+
			"at line %d: the operator runs the block that section shows", name, mark, holding[0], heading, section)
	}
	return found, nil
}

// fencedBlockHolds is whether a fenced block of text as written, from a line opening "```" to the
// next, holds mark as a line of its own: what tells a block only an HTML comment holds from none.
func fencedBlockHolds(text, mark string) bool {
	var block []string
	inside := false
	for _, line := range strings.Split(text, "\n") {
		switch {
		case !strings.HasPrefix(line, "```"):
			if inside {
				block = append(block, line)
			}
		case !inside:
			inside, block = true, nil
		default:
			if slices.Contains(block, mark) {
				return true
			}
			inside = false
		}
	}
	return false
}

// The reader takes the way back an operator reads under its heading, and nothing else in its
// place. The block in its section is taken, past a shell comment of another block there, which
// opens no section, and past a heading below the section's level, which stands inside it. The
// same block deleted, moved to the next section, moved past a heading above the section's level,
// or given a copy before its section or beside it is refused, as is a guide without that heading
// or with it twice. Each case is a guide as docs/kubernetes.md writes one: the section, the one
// before it and the one after it.
func TestTheWayBackReaderTakesTheOneBlockOfItsSection(t *testing.T) {
	const (
		heading = "Rolling back the release that rates each plan"
		mark    = "delete from outbox where kind = 'plan_record';"
		block   = "-- The writes of the runs' plans onto Dispatch.\n" + mark
		fenced  = "```sql\n" + block + "\n```\n"
		before  = "#### Rolling back the release that records each step\n\nRun its block first.\n\n"
		opening = "#### " + heading + "\n\nRun this with the daemon stopped:\n\n"
		deeper  = "##### The rows of the two kinds\n\nThey are the plans and the ratings.\n\n"
		above   = "### Rolling back a release\n\nA rollback of any release takes these steps.\n\n"
		after   = "\nThe header carries this same block.\n\n" +
			"#### Rolling back the release whose update round ends at its bound\n\nRun its block too.\n"
		shell = "```sh\n# Stop the daemon first.\nkubectl -n legion scale deployment/legion --replicas=0\n```\n\n"
	)
	for _, guide := range []struct{ shape, text, refusal string }{
		{"the block in its section", before + opening + fenced + after, ""},
		{"the block past a shell comment of another block", before + opening + shell + fenced + after, ""},
		{"the block past a heading below the section's level", before + opening + deeper + fenced + after, ""},
		{"the block past a heading above the section's level", before + opening + above + fenced + after,
			"outside the section"},
		{"the block deleted", before + opening + after, "no fenced block"},
		{"the block moved to the next section", before + opening + after + "\n" + fenced, "outside the section"},
		{"a copy of the block before its section", fenced + "\n" + before + opening + fenced + after,
			"2 fenced blocks"},
		{"a copy of the block beside it", before + opening + fenced + "\n" + fenced + after, "2 fenced blocks"},
		{"no heading of that section", before + fenced + after, "no heading"},
		{"the heading twice", before + opening + fenced + after + "\n" + opening + "Nothing here.\n", "twice"},
	} {
		got, err := wayBackBlockIn(guide.shape, guide.text, heading, mark)
		switch {
		case guide.refusal == "" && (err != nil || got != block):
			t.Errorf("%s: the reader answers %q and %v, want %q", guide.shape, got, err, block)
		case guide.refusal != "" && (err == nil || !strings.Contains(err.Error(), guide.refusal)):
			t.Errorf("%s: the reader answers %q and %v, want a refusal saying %q", guide.shape, got, err,
				guide.refusal)
		}
	}
}

// A way back is read from the one page that holds its section's heading, the guide or a rollback
// file (wayBackBlockAmong): a block in the section of a rollback file is that file's, and a block
// in the guide's is the guide's, and the refusal of a page names it. A heading no page holds, and
// one that the guide and a rollback file both hold, are refused, the second naming both.
func TestAWayBackIsReadFromThePageThatHoldsItsSection(t *testing.T) {
	const (
		heading = "Rolling back the release that records each step"
		mark    = "delete from schema_version where version = 20990101000001;"
		block   = "select 1;\n" + mark
		section = "#### " + heading + "\n\nRun this:\n\n```sql\n" + block + "\n```\n"
		other   = "#### Rolling back a release\n\nNothing to run.\n"
		entry   = "20990101000001_recorded touches none of the six, so the block holds over it.\n\n"
	)
	file := rollbackFile("20990101000001_recorded")
	for _, tc := range []struct {
		shape, block, page, refusal string
		pages                       map[string]string
	}{
		{"the section in a rollback file", block, file, "",
			map[string]string{wayBackGuide: other, file: entry + section}},
		{"the section in the guide", block, wayBackGuide, "",
			map[string]string{wayBackGuide: section, file: entry}},
		{"the section in a rollback file without its block", "", "", file + "'s way back",
			map[string]string{wayBackGuide: other, file: entry + "#### " + heading + "\n\nNothing to run.\n"}},
		{"the section in no page", "", "", "none of " + wayBackGuide + ", " + file + " holds it",
			map[string]string{wayBackGuide: other, file: entry}},
		{"the section in the guide and a rollback file", "", "", wayBackGuide + " at lines [1] and " + file,
			map[string]string{wayBackGuide: section, file: entry + section}},
	} {
		got, page, err := wayBackBlockAmong(tc.pages, heading, mark)
		switch {
		case tc.refusal == "" && (err != nil || got != tc.block || page != tc.page):
			t.Errorf("%s: the reader answers %q from %q and %v, want %q from %q", tc.shape, got, page, err, tc.block,
				tc.page)
		case tc.refusal != "" && (err == nil || !strings.Contains(err.Error(), tc.refusal)):
			t.Errorf("%s: the reader answers %q from %q and %v, want a refusal saying %q", tc.shape, got, page, err,
				tc.refusal)
		}
	}
}

// A retained guide heading links to the section-only page, which holds the actual procedure.
// The rollback README is not a procedure or migration entry.
func TestTheShippedPagesAreTheGuideAndEachRollbackFileButTheREADME(t *testing.T) {
	const (
		filed   = "20990101000002_filed"
		heading = "Rolling back the release that records each step"
		mark    = "delete from schema_version where version = 20990101000002;"
		section = "# " + heading + "\n\nRun this:\n\n```sql\n" + mark + "\n```\n"
		page    = rollbackSectionsDir + "/step.md"
	)
	shipPages(t, map[string]string{
		wayBackGuide: phaseEntryListText("", "") + "\n#### " + heading +
			"\n\nThis section is a file of its own: [`" + page + "`](rollbacks/sections/step.md#rolling-back-the-release-that-records-each-step).\n",
		rollbackReadme: "Each rollback file holds the entry of one migration.\n\n" + section,
		page:           section,
		rollbackFile(filed): filed + " adds a table and touches none of the six. Run [" + heading +
			"](sections/step.md#rolling-back-the-release-that-records-each-step) first.\n",
	})
	if block, _ := wayBackBlockOfTheGuide(t, heading, mark, "the case"); block != mark {
		t.Errorf("the way back of the shipped pages reads %q, want %q", block, mark)
	}
	pages := shippedPages(t)
	if err := entryLinkIn(pages, filed, heading); err != nil {
		t.Errorf("the entry of %s in the shipped pages: %v", filed, err)
	}
	if faults := phaseEntryList(t, pages).forwardCheck([]string{filed}); len(faults) > 0 {
		t.Errorf("the list of the shipped pages: %s", strings.Join(faults, "; "))
	}
}

// shipPages writes pages, a map of page name to text, into a repository of its own, each at its
// path from the root, and makes this package's directory in it the test's working directory, so
// that shippedText, and every reader over it, reads those pages in place of the repository's.
func shipPages(t *testing.T, pages map[string]string) {
	t.Helper()
	root := t.TempDir()
	for name, text := range pages {
		file := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	here := filepath.Join(root, "packages", "daemon", "internal", "textcheck")
	if err := os.MkdirAll(here, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(here)
}

// wayBackBlockDifference renders the lines other, the text label names, and the guide's block
// disagree on, each with its number inside the block, so a failing run names the edit to make
// rather than two blocks to compare by eye. internal/daemon keeps a rendering of the same shape
// for the header and the copy; this file may not import that package (see wayBackMark above).
func wayBackBlockDifference(label, other, guide string) string {
	otherLines, guideLines := strings.Split(other, "\n"), strings.Split(guide, "\n")
	width := max(len(label), len("the guide")) + len(":")
	var difference strings.Builder
	for i := range max(len(otherLines), len(guideLines)) {
		otherLine, guideLine := "", ""
		if i < len(otherLines) {
			otherLine = otherLines[i]
		}
		if i < len(guideLines) {
			guideLine = guideLines[i]
		}
		if otherLine == guideLine {
			continue
		}
		fmt.Fprintf(&difference, "line %d:\n\t%-*s %q\n\t%-*s %q\n", i+1, width, label+":", otherLine, width,
			"the guide:", guideLine)
	}
	return difference.String()
}
