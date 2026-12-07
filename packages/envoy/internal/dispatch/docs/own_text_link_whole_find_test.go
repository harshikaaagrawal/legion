package docs

import (
	"fmt"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// A link written as its own text - a bare URL, an autolink, a www link or an email address - has
// no markup but that text, so a find over the whole of it spells its markup, and with decides the
// formatting over that text: the edit writes what with writes, and keeps no link to the old address
// under it. An accepted suggestion over the whole of such a link writes its replacement the same
// way. A with that is no address therefore leaves no link at all, rather than a
// link whose text is the new words and whose target is still the old address: under a with that
// looks like an address and is not linked by itself (`a.example/docs/2`), that link shows one
// address and goes to another, the loss the refusal of a find over part of such a link exists to
// stop.
func TestAWholeLinkWrittenAsItsOwnTextReplacedByWordsThatAreNoAddressKeepsNoLinkToTheOldAddress(t *testing.T) {
	t.Parallel()
	const (
		bare  = "See https://a.example/docs/1 for it.\n"
		email = "Mail ada@example.com now.\n"
	)
	for _, test := range []struct {
		name, markdown, find, with, want string
		// accept says the replacement is a suggestion over find that a person accepts, rather than
		// a document edit's replace.
		accept bool
	}{
		{name: "a replace of a bare URL by an address with no scheme", markdown: bare, find: "https://a.example/docs/1", with: "a.example/docs/2", want: "See a.example/docs/2 for it.\n"},
		{name: "a replace of a bare URL by words", markdown: bare, find: "https://a.example/docs/1", with: "the docs", want: "See the docs for it.\n"},
		{name: "a replace of an autolink by words", markdown: "See <https://a.example/docs/1> for it.\n", find: "https://a.example/docs/1", with: "the docs", want: "See the docs for it.\n"},
		{name: "a replace of a www link by an address with no www", markdown: "See www.example.com/docs for it.\n", find: "www.example.com/docs", with: "example.com/docs", want: "See example.com/docs for it.\n"},
		{name: "a replace of an email address by words", markdown: email, find: "ada@example.com", with: "bob at example dot com", want: "Mail bob at example dot com now.\n"},
		{name: "an accepted suggestion over a bare URL of an address with no scheme", markdown: bare, find: "https://a.example/docs/1", with: "a.example/docs/2", want: "See a.example/docs/2 for it.\n", accept: true},
		{name: "an accepted suggestion over an email address of words", markdown: email, find: "ada@example.com", with: "bob at example dot com", want: "Mail bob at example dot com now.\n", accept: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			service, artifactID := newTestService(t)
			seedServiceText(t, service, artifactID, test.markdown)
			what := fmt.Sprintf("replace %q with %q in %q", test.find, test.with, test.markdown)
			if test.accept {
				what = fmt.Sprintf("accept %q over %q in %q", test.with, test.find, test.markdown)
				spec := MarkSpec{Kind: MarkSuggestion, ID: "s1", By: model.Actor{Kind: "session", ID: "s1"}}
				if _, err := joinedMarkQuote(service, artifactID, spec, test.find, nil); err != nil {
					t.Fatalf("suggest over %q: %v", test.find, err)
				}
				if err := joinedAcceptSuggestion(service, artifactID, "s1", test.with, model.Actor{Kind: "user", ID: "alice"}); err != nil {
					t.Fatalf("%s: %v, want it taken", what, err)
				}
			} else {
				ops := []model.EditOp{{Op: "replace", Find: test.find, With: test.with}}
				if _, err := joinedApplyOps(service, artifactID, ops, model.Actor{Kind: "session", ID: "session-0123456789abcdef"}, nil); err != nil {
					t.Fatalf("%s: %v, want it taken", what, err)
				}
			}
			var links []string
			pmdoc.Walk(liveTree(t, service, artifactID), func(node *pmdoc.Node) bool {
				for _, mark := range node.Marks {
					if mark.Type == "link" {
						links = append(links, fmt.Sprintf("%q to %v", node.Text, mark.Attrs["href"]))
					}
				}
				return true
			})
			if len(links) != 0 {
				t.Fatalf("%s leaves the links %v, want none: the with is no address, and the old address is no longer the link's text", what, links)
			}
			requireDocument(t, service, artifactID, test.want, what)
		})
	}
}
