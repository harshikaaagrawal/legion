package textcheck

// This file reads the migration pages recorded above the phase entry and each rollback section an
// entry names. The guide and rollback files are this file's rows.
//ci:reads docs/kubernetes.md `packages/daemon/internal/textcheck/waiting_line_texts_test.go#shippedText` reads it under ../../../.. for TestEveryRollbackSectionTheMigrationListNamesIsOnItsPage (through phaseEntryList)
//ci:reads docs/rollbacks/*.md `packages/daemon/internal/textcheck/way_back_doc_test.go#shippedPages` reads them under ../../../.. (shippedText) for TestEveryRollbackSectionTheMigrationListNamesIsOnItsPage

import (
	"fmt"
	"regexp"
	"testing"
)

// rollbackSectionNamed finds a section that an entry of the migration list names. A link whose text
// opens "Rolling back " or "Rolling out and rolling back " gives its text, the path of the page it
// links, empty for the page it stands on, and its anchor (groups 1, 2 and 3). Such words in double
// quotes give the words alone (group 4).
var rollbackSectionNamed = regexp.MustCompile(
	`\[(Rolling (?:out and rolling )?back [^\]]+)\]\(([^)#]*)#([^)]*)\)|"(Rolling (?:out and rolling )?back [^"]+)"`)

// Each migration entry sends an operator to its release's rollback section. An entry names it by a
// link, or by its words in double quotes. The migration-page checks hold migration names alone.
// So a heading renamed under an entry, or named wrongly in one, would pass them. This test holds
// each section an entry names to the one heading of its words on the one page that holds it, and
// each link to that page and that heading's anchor.
func TestEveryRollbackSectionTheMigrationListNamesIsOnItsPage(t *testing.T) {
	pages := shippedPages(t)
	sections := phaseEntryList(t, pages).rollbackSections()
	if len(sections) == 0 {
		t.Fatalf("UNKNOWN: migration entries above %s name no rollback section, so this test holds nothing",
			phaseEntryMigration)
	}
	for _, section := range sections {
		if err := rollbackSectionIn(pages, section); err != nil {
			t.Errorf("%s's migration entry for %s names a section: %v. Give the page that heading, or name in "+
				"the entry the heading it has, on its page", section.page, section.entry, err)
		}
	}
}

// The section check reads both forms in which an entry names a section, and holds each to the page.
// A link and quoted words of a heading the page has pass. A heading the page lacks, a link to
// another heading's anchor, and a heading only an HTML comment holds are refused. A link whose text
// opens no "Rolling back " names no rollback section.
func TestTheSectionCheckHoldsEachRollbackSectionAnEntryNames(t *testing.T) {
	const (
		heading = "Rolling back the release that records each step"
		link    = "[" + heading + "](#rolling-back-the-release-that-records-each-step)"
		entry   = "20990101000001_recorded touches none of the six, so the block holds over it"
		page    = "#### " + heading + "\n\nThis release adds one outbox kind.\n\n"
	)
	entryPage := rollbackFile("20990101000001_recorded")
	for _, tc := range []struct {
		shape, page, entry string
		named              int
		refused            bool
	}{
		{"a link to a heading the page has", page, entry + ", and " + link + " comes first.", 1, false},
		{"quoted words of a heading the page has", page, entry + " (\"" + heading + "\" above).", 1, false},
		{"a link to a heading the page lacks", "#### Rolling back the release that rates each plan\n",
			entry + ", and " + link + " comes first.", 1, true},
		{"quoted words of a heading the page lacks", "", entry + " (\"" + heading + "\" above).", 1, true},
		{"a link to another heading's anchor", page,
			entry + ", and [" + heading + "](#rolling-back-the-release-that-rates-each-plan) comes first.", 1, true},
		{"a link to a heading only an HTML comment holds", "<!--\n" + page + "-->\n",
			entry + ", and " + link + " comes first.", 1, true},
		{"a link of other words", page, entry + " ([The memory guard](#the-memory-guard)).", 0, false},
	} {
		sections := phaseEntryListing{page: entryPage, entries: []string{tc.entry}}.rollbackSections()
		if len(sections) != tc.named {
			t.Errorf("%s: the entry names %d rollback sections, want %d", tc.shape, len(sections), tc.named)
			continue
		}
		for _, section := range sections {
			if section.entry != "20990101000001_recorded" {
				t.Errorf("%s: the section is read as named by the entry of %q, want 20990101000001_recorded",
					tc.shape, section.entry)
			}
			if err := rollbackSectionIn(map[string]string{entryPage: tc.page}, section); (err != nil) != tc.refused {
				t.Errorf("%s: rollbackSectionIn = %v, want refused %t", tc.shape, err, tc.refused)
			}
		}
	}
}

// A link resolves against the migration page it stands on: by its anchor alone it names a section
// of that page, and by another rollback file's name a section of that file. A link from a rollback
// file to a section of that file, from a rollback file to a section of another, and quoted words
// of a heading a rollback file holds pass. A link to a file that does not exist, to a file that
// lacks the heading, to another heading's anchor, and words of a heading the guide and a rollback
// file both hold are refused. A heading "Rolling out and rolling back …" is named as one
// "Rolling back …" is.
func TestTheSectionCheckResolvesEachLinkAgainstThePageItStandsOn(t *testing.T) {
	const (
		first   = "20990101000001_first"
		second  = "20990101000002_second"
		heading = "Rolling back the release that records each step"
		anchor  = "#rolling-back-the-release-that-records-each-step"
		says    = " touches none of the six, so the block holds over it; a rollback past it runs "
		section = "\n#### " + heading + "\n\nRun this block first.\n"
		both    = "Rolling out and rolling back the release that records each step"
	)
	firstFile, secondFile := rollbackFile(first), rollbackFile(second)
	linking := func(migration, target string) string {
		return migration + says + "[" + heading + "](" + target + ") first."
	}
	firstPage := linking(first, anchor) + "\n" + section
	for _, tc := range []struct {
		shape, from, entry string
		pages              map[string]string
		refused            bool
	}{
		{"a link from a rollback file to a section of that file", firstFile, linking(first, anchor),
			map[string]string{wayBackGuide: "", firstFile: firstPage}, false},
		{"a link from a rollback file to a section of another", secondFile, linking(second, first+".md"+anchor),
			map[string]string{wayBackGuide: "", firstFile: firstPage, secondFile: ""}, false},
		{"quoted words of a heading a rollback file holds", secondFile,
			second + says + "the block of \"" + heading + "\" first.",
			map[string]string{wayBackGuide: "", firstFile: firstPage, secondFile: ""}, false},
		{"a link to a heading of the other form", firstFile,
			first + says + "[" + both + "](#rolling-out-and-rolling-back-the-release-that-records-each-step) first.",
			map[string]string{wayBackGuide: "", firstFile: "\n## " + both + "\n"}, false},
		{"a link to a rollback file that does not exist", secondFile,
			linking(second, "20990101000003_gone.md"+anchor),
			map[string]string{wayBackGuide: "", firstFile: firstPage, secondFile: ""}, true},
		{"a link to a rollback file that lacks the heading", firstFile, linking(first, second+".md"+anchor),
			map[string]string{wayBackGuide: "", firstFile: firstPage, secondFile: ""}, true},
		{"a link to another heading's anchor", secondFile,
			linking(second, first+".md#rolling-back-the-release-that-rates-each-plan"),
			map[string]string{wayBackGuide: "", firstFile: firstPage, secondFile: ""}, true},
		{"a link to a heading the guide and a rollback file both hold", firstFile, linking(first, anchor),
			map[string]string{wayBackGuide: section, firstFile: firstPage}, true},
	} {
		sections := phaseEntryListing{page: tc.from, entries: []string{tc.entry}}.rollbackSections()
		if len(sections) != 1 {
			t.Errorf("%s: the entry names %d rollback sections, want 1", tc.shape, len(sections))
			continue
		}
		if err := rollbackSectionIn(tc.pages, sections[0]); (err != nil) != tc.refused {
			t.Errorf("%s: rollbackSectionIn = %v, want refused %t", tc.shape, err, tc.refused)
		}
	}
}

// rollbackSection is a section that a migration entry names, by the heading's words. page is the
// page the entry stands on, and entry the first migration name the entry's line carries, which
// together name the entry in a failure. A link also gives the path of the page it links as the
// entry's page writes it, and the anchor it names.
type rollbackSection struct {
	page, entry, heading, link, anchor string
	linked                             bool
}

// rollbackSections is each rollback section an entry of the migration pages names, in migration
// page order.
func (l migrationList) rollbackSections() []rollbackSection {
	var sections []rollbackSection
	for _, page := range l.pageNames() {
		sections = append(sections, l.pages[page].rollbackSections()...)
	}
	return sections
}

// rollbackSections is each rollback section an entry of the list on one page names
// (rollbackSectionNamed), in the list's order.
func (l phaseEntryListing) rollbackSections() []rollbackSection {
	var sections []rollbackSection
	for _, entry := range l.entries {
		for _, match := range rollbackSectionNamed.FindAllStringSubmatch(entry, -1) {
			section := rollbackSection{page: l.page, entry: migrationNameInGuide.FindString(entry), heading: match[4]}
			if match[1] != "" {
				section.heading, section.link, section.anchor, section.linked = match[1], match[2], match[3], true
			}
			sections = append(sections, section)
		}
	}
	return sections
}

// rollbackSectionIn holds pages, a map of page name to text, to a section an entry names. The one
// page that holds a heading of its words (sectionPage) holds it once in both readings. A link names
// that page from the entry's page (linkedPage), a page that exists, and names that heading's anchor
// (sectionAnchor). Each error quotes the heading.
func rollbackSectionIn(pages map[string]string, section rollbackSection) error {
	linked := linkedPage(section.page, section.link)
	if _, ok := pages[linked]; section.linked && !ok {
		return fmt.Errorf("%q: its link names %s, and no page of that name exists", section.heading, linked)
	}
	page, err := sectionPage(pages, section.heading)
	switch {
	case err != nil:
		return err
	case !section.linked:
		return nil
	case linked != page:
		return fmt.Errorf("%q: its link names %s, where the heading stands in %s", section.heading, linked, page)
	case section.anchor != sectionAnchor(section.heading):
		return fmt.Errorf("%q: its link names #%s, where the heading's anchor is #%s", section.heading,
			section.anchor, sectionAnchor(section.heading))
	}
	return nil
}
