package textcheck

// This test reads internal/config's key table as source text rather than importing the
// package, so the table is a read of its own beside the rollback pages.
//ci:reads packages/daemon/internal/config/keytable.go `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestThePlanGuidanceRollbackSectionNamesTheKeyTheTableDeclares (planGuidanceKeyTable)
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestThePlanGuidanceRollbackSectionNamesTheKeyTheTableDeclares (wayBackGuide)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestThePlanGuidanceRollbackSectionNamesTheKeyTheTableDeclares
//ci:reads docs/rollbacks/sections/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads section-only pages for TestThePlanGuidanceRollbackSectionNamesTheKeyTheTableDeclares

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// A top-level key this release adds is refused by the loader of every earlier release, by name, so
// a deployment that sets it cannot boot the earlier image until the key is out of legion.yaml.
// The release's rollback section, on the page the guide's heading points to, is where an operator
// reads that, and this check holds the two together: the key as internal/config's table declares
// it, and the section that tells the operator to take it out. A key renamed in the table and not in
// the section leaves the operator a step that does not match their file, and the section is where
// they look.
//
// The table is read as source text rather than imported, for the reason way_back_doc_test.go
// gives: importing a product package would put that package's files, and every file its own tests
// read, into this job's filter.
const (
	// planGuidanceKey is the key this release adds, as legion.yaml and the rollback section write it.
	planGuidanceKey = "plan_guidance"
	// planGuidanceKeyTable is internal/config's table of the top-level keys, a path from the
	// repository's root, four directories above this package (shippedText).
	planGuidanceKeyTable = "packages/daemon/internal/config/keytable.go"
	// planGuidanceRollbackSection is the heading of the rollback section that gives the way back:
	// the guide keeps the heading and points to the page that holds the section (sectionPage).
	planGuidanceRollbackSection = "Rolling back the release that gives each owner the deployment's plan guidance"
)

// This release's rollback section names the key the daemon's table declares and the
// refusal an earlier loader answers with, so an operator takes the key out of legion.yaml before
// they pin the earlier image.
func TestThePlanGuidanceRollbackSectionNamesTheKeyTheTableDeclares(t *testing.T) {
	table := shippedText(t, planGuidanceKeyTable)
	declared := regexp.MustCompile(`Name:\s*"`+regexp.QuoteMeta(planGuidanceKey)+`"`).FindAllString(table, -1)
	if len(declared) != 1 {
		t.Errorf("%s declares %d rows named %q, want one: a key renamed here is renamed in the rollback section %q too, "+
			"which tells an operator which key to take out of legion.yaml",
			planGuidanceKeyTable, len(declared), planGuidanceKey, planGuidanceRollbackSection)
	}

	pages := shippedPages(t)
	page, err := sectionPage(pages, planGuidanceRollbackSection)
	if err != nil {
		t.Fatalf("%v: the section is where an operator reads the step this release's key owes a rollback", err)
	}
	section, err := sectionTextIn(pages[page], planGuidanceRollbackSection)
	if err != nil {
		t.Fatalf("%s: %v", page, err)
	}
	for _, want := range []string{
		"`" + planGuidanceKey + "` must come out of `legion.yaml` before the earlier image is pinned",
		"unknown key " + planGuidanceKey,
	} {
		if !strings.Contains(section, want) {
			t.Errorf("%s's section %q does not say %q: an operator who pins the earlier image with the key set "+
				"has a daemon that refuses to start", page, planGuidanceRollbackSection, want)
		}
	}
}

// sectionTextIn is the visible text of heading's section in text, a Markdown page: from the line
// after that heading to the next heading of its level or above, or the end of the page. A `#` line
// inside a fenced block, from a line opening "```" to the next, is a shell comment and no heading,
// as headingOf and wayBackBlockIn read it. A page with no such heading is an error rather than an
// empty string, which would read as a section that says nothing.
func sectionTextIn(text, heading string) (string, error) {
	lines := strings.Split(visibleMarkdown(text), "\n")
	section, level, end := -1, 0, len(lines)
	fenced := false
	for i, line := range lines {
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
			continue
		}
		opens := markdownHeading.FindStringSubmatch(line)
		switch {
		case fenced || opens == nil:
		case opens[2] == heading && section < 0:
			section, level = i+1, len(opens[1])
		case section >= 0 && end == len(lines) && len(opens[1]) <= level:
			end = i
		}
	}
	if section < 0 {
		return "", fmt.Errorf("the page carries no heading %q", heading)
	}
	return strings.Join(lines[section:end], "\n"), nil
}
