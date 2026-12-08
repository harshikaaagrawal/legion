package textcheck

import (
	"errors"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// Each migration entry sends an operator from its migration page to the rollback procedure it
// names. These checks hold that link where a reader follows it, in both readings of each page:
// one page of the shipped guide and rollback files holds the procedure's heading
// (sectionPage, sectionHeadingIn), and the migration entry links that heading's anchor on that
// page (entryLinkIn).

var (
	// errNoEntry is why linkOfTheEntry refuses a reading: no line of it opens on the migration's
	// name.
	errNoEntry = errors.New("no entry opens on it")
	// errEntries is why linkOfTheEntry refuses a reading: more than one line of it opens on the
	// migration's name, where the list gives a migration one entry.
	errEntries = errors.New("more than one entry opens on it, where the list gives a migration one")
	// errNoLink is why linkOfTheEntry refuses a reading: the migration's entry links no section by
	// the section's page and anchor.
	errNoLink = errors.New("its entry links no section")
	// errNotOneSection is why headingOf refuses a reading: no heading of the section's text stands
	// outside a fenced block, or more than one does, so the anchor names no one section.
	errNotOneSection = errors.New("no one heading of it stands outside a fenced block, so its anchor names no one section")
	// errSectionPages is why sectionPage refuses a heading: more than one page holds it.
	errSectionPages = errors.New("more than one page holds it, so its words name no one section")
)

// The entry check holds an entry's link in both readings of its migration page: an entry that
// links its section passes, and one that lost the link or links another rollback's section, one
// written twice and a page with no entry are refused for it. An entry, a link or a second entry
// that only an HTML comment holds, and a comment that splits the link, make the two readings
// disagree, and are refused for the comment. A "<!--" inside a fenced block hides nothing, and
// nor does one inside a line that its paragraph never closes.
func TestTheEntryCheckReadsTheLinkOfTheEntryAReaderSees(t *testing.T) {
	const (
		migration = "20990101000001_recorded"
		heading   = "Rolling back the release that records each step"
		other     = "20990101000002_other touches none of the six, so the block holds over it.\n"
		entry     = migration + " touches none of the six, so the block holds over it, and a rollback to a " +
			"release before it takes the steps of its own section, "
		link   = "[Rolling back the release that records each step](#rolling-back-the-release-that-records-each-step).\n"
		linked = entry + link
		// redirected is the entry linking the role-holders publication's section, which another
		// migration entry links.
		redirected = entry + "[Rolling back the release that publishes each issue's role sessions to Dispatch]" +
			"(#rolling-back-the-release-that-publishes-each-issues-role-sessions-to-dispatch).\n"
		// section is the section the migration entry links.
		section = "\n#### " + heading + "\n\nThis release adds one outbox kind.\n"
	)
	entryPage := rollbackFile(migration)
	for _, list := range []struct {
		shape, text string
		err         error
	}{
		{"the entry linking its section", other + linked + other, nil},
		{"the entry without its link", other + migration + " touches none of the six.\n", errNoLink},
		{"the entry linking another rollback's section", other + redirected, errNoLink},
		{"the entry written twice", linked + other + linked, errEntries},
		{"no entry of the migration", other + other, errNoEntry},
		{"the link inside an HTML comment", other + entry + "<!-- " + strings.TrimSuffix(link, "\n") + " -->\n",
			errCommented},
		{"the entry inside an HTML comment", other + "<!--\n" + linked + "-->\n", errCommented},
		{"a second entry inside an HTML comment", other + linked + "<!--\n" + redirected + "-->\n", errCommented},
		{"an HTML comment splitting the link", other + entry +
			"[Rolling back the release that records each step](#rolling-back-the-release-<!-- each -->that-records-each-step).\n",
			errCommented},
		{"a comment opened inside a fenced block before the list", "```html\n<!--\n```\n" + other + linked, nil},
		{"a \"<!--\" never closed inside a line before the list", "The entries follow. <!-- a note\n\n" + other + linked, nil},
	} {
		err := entryLinkIn(map[string]string{wayBackGuide: "", entryPage: list.text + section}, migration, heading)
		if !errors.Is(err, list.err) {
			t.Errorf("%s: holding the entry's link answers the error %v, want %v: %q", list.shape, err, list.err,
				list.text)
		}
	}
}

// The entry check follows the link from the migration page to the page the section stands on. An
// entry links a section of its own rollback file by its anchor alone, and a section of another
// rollback file by that file's name and the anchor. A link written for the same page where the
// section stands in another, a link to a file that does not exist, a link to the anchor of another
// heading, and a heading two pages hold are refused.
func TestTheEntryCheckFollowsTheLinkToThePageOfItsSection(t *testing.T) {
	const (
		first   = "20990101000001_first"
		second  = "20990101000002_second"
		heading = "Rolling back the release that records each step"
		anchor  = "#rolling-back-the-release-that-records-each-step"
		says    = " touches none of the six, so the block holds over it; a rollback past it runs the block of "
		section = "\n#### " + heading + "\n\nRun this block first.\n"
	)
	firstFile, secondFile := rollbackFile(first), rollbackFile(second)
	linking := func(migration, target string) string {
		return migration + says + "[" + heading + "](" + target + ").\n"
	}
	for _, list := range []struct {
		shape, migration string
		pages            map[string]string
		err              error
	}{
		{"an entry linking the section of its own file", first, map[string]string{
			wayBackGuide: "", firstFile: linking(first, anchor) + section}, nil},
		{"an entry linking the section of another file", second, map[string]string{
			wayBackGuide: "", firstFile: linking(first, anchor) + section,
			secondFile: linking(second, first+".md"+anchor)}, nil},
		{"an entry linking the section of another file as its own", second, map[string]string{
			wayBackGuide: "", firstFile: linking(first, anchor) + section, secondFile: linking(second, anchor)},
			errNoLink},
		{"an entry linking a file that does not exist", second, map[string]string{
			wayBackGuide: "", firstFile: linking(first, anchor) + section,
			secondFile: linking(second, "20990101000003_gone.md"+anchor)}, errNoLink},
		{"an entry linking the anchor of another heading", second, map[string]string{
			wayBackGuide: "", firstFile: linking(first, anchor) + section,
			secondFile: linking(second, first+".md#rolling-back-the-release-that-rates-each-plan")}, errNoLink},
		{"an entry linking a heading two pages hold", first, map[string]string{
			wayBackGuide: section, firstFile: linking(first, anchor) + section}, errSectionPages},
	} {
		err := entryLinkIn(list.pages, list.migration, heading)
		if !errors.Is(err, list.err) {
			t.Errorf("%s: holding the entry's link answers the error %v, want %v", list.shape, err, list.err)
		}
	}
}

// The heading check holds a section's heading in both readings of a page: the one heading of its
// text, at any level, passes; a page without it, with it twice, or with it only as a line of a fenced
// block, a shell comment of a command, is refused for it; and a heading only an HTML comment holds
// makes the two readings disagree, and is refused for the comment.
func TestTheSectionHeadingCheckReadsTheHeadingAReaderSees(t *testing.T) {
	const (
		heading = "Rolling back the release that records each step"
		section = "This release adds one outbox kind.\n"
	)
	for _, page := range []struct {
		shape, text string
		err         error
	}{
		{"the heading", "#### " + heading + "\n\n" + section, nil},
		{"the heading at another level", "## " + heading + "\n\n" + section, nil},
		{"the heading renamed", "#### Rolling back the release that records each run\n\n" + section,
			errNotOneSection},
		{"the heading twice", "#### " + heading + "\n\n" + section + "#### " + heading + "\n\n" + section,
			errNotOneSection},
		{"the heading only as a line of a fenced block", "```sh\n# " + heading + "\n```\n\n" + section,
			errNotOneSection},
		{"the heading inside an HTML comment", "<!--\n#### " + heading + "\n-->\n\n" + section, errCommented},
	} {
		err := sectionHeadingIn(page.text, heading)
		if !errors.Is(err, page.err) {
			t.Errorf("%s: holding the heading answers the error %v, want %v: %q", page.shape, err, page.err, page.text)
		}
	}
}

// The page finder answers the one page that holds a heading, the guide or a rollback file. A
// heading no page holds, one that two pages hold, one that a page holds twice and one that a page
// holds only inside an HTML comment are refused, and the refusal names each page that holds it.
func TestThePageFinderFindsTheOnePageOfASection(t *testing.T) {
	const (
		heading = "Rolling back the release that records each step"
		section = "#### " + heading + "\n\nRun this block first.\n"
		other   = "#### Rolling back the release that rates each plan\n\nRun this one too.\n"
	)
	file := rollbackFile("20990101000001_recorded")
	for _, pages := range []struct {
		shape  string
		pages  map[string]string
		page   string
		err    error
		places []string
	}{
		{"the heading in the guide", map[string]string{wayBackGuide: section, file: other}, wayBackGuide, nil, nil},
		{"the heading in a rollback file", map[string]string{wayBackGuide: other, file: section}, file, nil, nil},
		{"the heading in no page", map[string]string{wayBackGuide: other, file: other}, "", errNotOneSection, nil},
		{"the heading in the guide and a rollback file", map[string]string{wayBackGuide: section, file: section}, "",
			errSectionPages, []string{wayBackGuide, file}},
		{"the heading twice in a rollback file", map[string]string{wayBackGuide: other, file: section + section}, "",
			errNotOneSection, []string{file}},
		{"the heading only inside an HTML comment of a rollback file",
			map[string]string{wayBackGuide: other, file: "<!--\n" + section + "-->\n"}, "", errCommented, []string{file}},
	} {
		page, err := sectionPage(pages.pages, heading)
		if page != pages.page || !errors.Is(err, pages.err) {
			t.Errorf("%s: the finder answers %q and the error %v, want %q and %v", pages.shape, page, err, pages.page,
				pages.err)
			continue
		}
		for _, place := range pages.places {
			if !strings.Contains(err.Error(), place) {
				t.Errorf("%s: the refusal %q names no %s, which holds the heading", pages.shape, err, place)
			}
		}
	}
}

// A guide link stub preserves the old heading anchor but is not the section itself. The named
// section page must exist, and two real pages that carry its heading remain a duplicate.
func TestThePageFinderIgnoresAGuideLinkStubButRejectsMissingAndDuplicateRealSections(t *testing.T) {
	const (
		heading = "Rolling back the release that records each step"
		anchor  = "rolling-back-the-release-that-records-each-step"
	)
	sectionFile := rollbackSectionsDir + "/" + anchor + ".md"
	stub := "#### " + heading + "\n\nThis section is a file of its own: [`" + sectionFile +
		"`](rollbacks/sections/" + anchor + ".md#" + anchor + ").\n"
	section := "# " + heading + "\n\nRun this block first.\n"
	migrationFile := rollbackFile("20990101000001_recorded")
	for _, tc := range []struct {
		shape string
		pages map[string]string
		page  string
		err   error
	}{
		{"the guide stub and its section page", map[string]string{
			wayBackGuide: stub, sectionFile: section,
		}, sectionFile, nil},
		{"a guide stub without its section page", map[string]string{
			wayBackGuide: stub,
		}, "", errNotOneSection},
		{"a guide stub and duplicate real section pages", map[string]string{
			wayBackGuide: stub, migrationFile: section, sectionFile: section,
		}, "", errSectionPages},
	} {
		page, err := sectionPage(tc.pages, heading)
		if page != tc.page || !errors.Is(err, tc.err) {
			t.Errorf("%s: the finder answers %q and the error %v, want %q and %v", tc.shape, page, err, tc.page, tc.err)
		}
	}
}

// entryLinkIn holds the entry of migration among pages, a map of page name to text, to its link to
// the section heading opens: it finds the one page that holds the section (sectionPage) and holds
// the entry's link to it (entryLinkTo).
func entryLinkIn(pages map[string]string, migration, heading string) error {
	section, err := sectionPage(pages, heading)
	if err != nil {
		return err
	}
	return entryLinkTo(pages, section, migration, heading)
}

// entryLinkTo holds the entry of migration among pages, a map of page name to text, to its link to
// the section heading opens on the page section, in both readings of the entry's page
// (bothReadings): as written, and as it renders (visibleMarkdown). The entry always stands in its
// own migration page (rollbackFile). The link names the section as a reader follows it from the
// entry's page (pageLink): by its anchor alone on that same page, and by the path from the entry's
// directory to the section's page and the anchor on another. So an entry or a link that only an
// HTML comment holds, which the rendered page does not show, fails, and so does a second entry
// only the text as written carries, a link a comment splits, and a link to another page than the
// section's or to an anchor that page does not have.
func entryLinkTo(pages map[string]string, section, migration, heading string) error {
	page := rollbackFile(migration)
	link := pageLink(page, section) + "#" + sectionAnchor(heading)
	return bothReadings(linkOfTheEntry(pages[page], migration, heading, link),
		linkOfTheEntry(visibleMarkdown(pages[page]), migration, heading, link))
}

// linkOfTheEntry holds one reading of a migration page: the one line opening on migration's name,
// its entry, links the section heading opens by link, that section's page as the entry's page names
// it and the heading's anchor (sectionAnchor). A reading with no such line (errNoEntry) or with two
// (errEntries), and one whose line carries no such link (errNoLink), is refused.
func linkOfTheEntry(text, migration, heading, link string) error {
	opens := regexp.MustCompile(`^` + regexp.QuoteMeta(migration) + `\b`)
	entries := 0
	linked := false
	for _, line := range strings.Split(text, "\n") {
		if opens.MatchString(line) {
			entries++
			linked = strings.Contains(line, "]("+link+")")
		}
	}
	switch {
	case entries == 0:
		return fmt.Errorf("%s: %w", migration, errNoEntry)
	case entries > 1:
		return fmt.Errorf("%s: %d lines open on it: %w", migration, entries, errEntries)
	case !linked:
		return fmt.Errorf("%s: %w %q by (%s), its page and its anchor", migration, errNoLink, heading, link)
	}
	return nil
}

// sectionPage is the one page of pages, a map of page name to text, that holds the section heading
// opens: the guide or a rollback file. That page holds one heading of its words in both readings
// (sectionHeadingIn). A heading no page holds, one that two pages hold (errSectionPages), and one
// that a page holds twice or only inside an HTML comment are refused, and the refusal names each
// page that holds it and the lines it stands at there.
func sectionPage(pages map[string]string, heading string) (string, error) {
	names := slices.Sorted(maps.Keys(pages))
	var holding, places []string
	var target string
	for _, name := range names {
		if lines := headingLines(pages[name], heading); len(lines) > 0 {
			if name == wayBackGuide && len(lines) == 1 {
				target = guideSectionTarget(pages[name], lines[0], heading)
				if target != "" {
					if err := sectionHeadingIn(pages[name], heading); err != nil {
						return "", fmt.Errorf("%s: %w", name, err)
					}
					continue
				}
			}
			holding = append(holding, name)
			places = append(places, fmt.Sprintf("%s at lines %v", name, lines))
		}
	}
	switch len(holding) {
	case 0:
		return "", fmt.Errorf("%q: none of %s holds it: %w", heading, strings.Join(names, ", "), errNotOneSection)
	case 1:
		if target != "" && holding[0] != target {
			return "", fmt.Errorf("%s links %q to %s, but %s holds it: %w", wayBackGuide, heading, target, holding[0], errNotOneSection)
		}
		if err := sectionHeadingIn(pages[holding[0]], heading); err != nil {
			return "", fmt.Errorf("%s: %w", places[0], err)
		}
		return holding[0], nil
	}
	return "", fmt.Errorf("%q: %s: %w", heading, strings.Join(places, " and "), errSectionPages)
}

// guideSectionTarget reads a retained guide heading whose body is only its one rollback link.
func guideSectionTarget(text string, line int, heading string) string {
	var pointer string
	for _, raw := range strings.Split(text, "\n")[line:] {
		if markdownHeading.MatchString(raw) {
			break
		}
		if raw == "" || strings.HasPrefix(raw, "<a id=") {
			continue
		}
		if pointer != "" {
			return ""
		}
		pointer = raw
	}
	label, link, ok := strings.Cut(pointer, "`](")
	page, okLabel := strings.CutPrefix(label, "This section is a file of its own: [`")
	if !ok || !okLabel || !strings.HasPrefix(page, rollbackDir+"/") ||
		link != pageLink(wayBackGuide, page)+"#"+sectionAnchor(heading)+")." {
		return ""
	}
	return page
}

// sectionHeadingIn holds text, a Markdown page, to the one heading of heading's text that a link to
// its anchor (sectionAnchor) sends a reader to, in both readings of the page (bothReadings): a link
// sends a reader nowhere where the page has no such heading, or shows it only inside an HTML comment.
func sectionHeadingIn(text, heading string) error {
	return bothReadings(headingOf(text, heading), headingOf(visibleMarkdown(text), heading))
}

// headingOf holds one reading of a page: it has one heading line of heading's words (headingLines).
// A reading with none or with more than one is refused (errNotOneSection).
func headingOf(text, heading string) error {
	if headings := len(headingLines(text, heading)); headings != 1 {
		return fmt.Errorf("%q: %d headings of it: %w", heading, headings, errNotOneSection)
	}
	return nil
}

// headingLines is the number of each heading line (markdownHeading) of one reading of a page whose
// words are heading, outside a fenced block, from a line opening "```" to the next, where a `#` line
// is a shell comment and no heading.
func headingLines(text, heading string) []int {
	fenced := false
	var lines []int
	for i, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
			continue
		}
		if match := markdownHeading.FindStringSubmatch(line); !fenced && match != nil && match[2] == heading {
			lines = append(lines, i+1)
		}
	}
	return lines
}

// pageLink is how a link on the page from names the page to, both by their paths from the
// repository root: by nothing on the same page, and else by the path from from's directory, such
// as rollbacks/<migration>.md from the guide and <migration>.md from another rollback file.
// linkedPage resolves that path back to the page.
func pageLink(from, to string) string {
	if from == to {
		return ""
	}
	link, err := filepath.Rel(filepath.FromSlash(path.Dir(from)), filepath.FromSlash(to))
	if err != nil {
		// Both paths are relative to the repository root, and Rel finds a path between any two such.
		panic(err)
	}
	return filepath.ToSlash(link)
}

// linkedPage is the page a link's path, as a link on the page from writes it, names, by its path
// from the repository root: from itself where the path is empty, and else the path from from's
// directory.
func linkedPage(from, link string) string {
	if link == "" {
		return from
	}
	return path.Join(path.Dir(from), link)
}

// sectionAnchor is the anchor a link of the guide names a section by: the heading in lower case,
// each space a hyphen, and every character but a letter, a digit, a hyphen and an underscore
// dropped.
func sectionAnchor(heading string) string {
	var anchor strings.Builder
	for _, r := range strings.ToLower(heading) {
		switch {
		case r == ' ':
			anchor.WriteByte('-')
		case unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_':
			anchor.WriteRune(r)
		}
	}
	return anchor.String()
}
