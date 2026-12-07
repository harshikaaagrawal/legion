package docs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

type refusedFindCase struct {
	shape, name, markdown, op, find string
	occurrence                      *int
	// with is what a replace writes: NEW where the row names none, and nothing where empty says so.
	with string
	// empty says the replace's with is empty, which writes no text.
	empty bool
	// takes is the document a find that is taken leaves; refusal is the refusal's whole text
	// after the operation's index, and leaves the document the find it names leaves, "" where
	// it names none.
	takes, refusal, leaves string
}

func refusedFindCases() []refusedFindCase {
	const (
		plain   = "I wrote [one two](https://a.example/1) today.\n"
		titled  = "I wrote [one two](https://a.example/1 \"Spec\") today.\n"
		bare    = "Read https://a.example/1 today.\n"
		list    = "- [one two](https://a.example/1) and more\n- second\n"
		whole   = "[one two](https://a.example/1) and more\n\nAfter.\n"
		spaced  = "I wrote [one ](https://a.example/1) today.\n"
		another = "spells the link \"one two\" with another URL or title than the one it has; "
		crosses = "crosses the edge of the link \"one two\": it covers text inside the link and text outside it, and " +
			"it spells the link with another URL or title than the one it has; "
		replaces = ", which then replaces the markup too, so with decides that formatting"
		// boldUnderLink and italicUnderLink are a bold and an italic span under a link over the
		// same words, as the document writes them: the link's markup outside the span's.
		boldUnderLink   = "See [**Sami said bold**](https://u.example/1) now.\n"
		italicUnderLink = "See [*Sami said bold*](https://u.example/1) now.\n"
	)
	occurrence := func(index int) *int { return &index }
	return []refusedFindCase{
		{
			shape: "the whole link", name: "spelled with another URL", markdown: plain, op: "delete", find: "[one two](https://b.example/2)",
			refusal: `find "[one two](https://b.example/2)" ` + another + `write the link as it is in find ("[one two](https://a.example/1)")`,
			leaves:  "I wrote  today.\n",
		},
		{
			shape: "the whole link", name: "spelled with another URL", markdown: plain, op: "replace", find: "[one two](https://b.example/2)",
			refusal: `find "[one two](https://b.example/2)" ` + another + `write the link as it is in find ("[one two](https://a.example/1)")` + replaces,
			leaves:  "I wrote NEW today.\n",
		},
		{
			shape: "the whole link", name: "spelled with another URL under its own title", markdown: titled, op: "delete", find: `[one two](https://b.example/2 "Spec")`,
			refusal: `find "[one two](https://b.example/2 \"Spec\")" ` + another + `write the link as it is in find ("[one two](https://a.example/1 \"Spec\")")`,
			leaves:  "I wrote  today.\n",
		},
		{
			shape: "the whole link", name: "spelled with another URL under its own title", markdown: titled, op: "replace", find: `[one two](https://b.example/2 "Spec")`,
			refusal: `find "[one two](https://b.example/2 \"Spec\")" ` + another + `write the link as it is in find ("[one two](https://a.example/1 \"Spec\")")` + replaces,
			leaves:  "I wrote NEW today.\n",
		},
		{
			shape: "the whole link", name: "spelled with another title", markdown: titled, op: "delete", find: `[one two](https://a.example/1 "Draft")`,
			refusal: `find "[one two](https://a.example/1 \"Draft\")" ` + another + `write the link as it is in find ("[one two](https://a.example/1 \"Spec\")")`,
			leaves:  "I wrote  today.\n",
		},
		{
			shape: "the whole link", name: "spelled with another title", markdown: titled, op: "replace", find: `[one two](https://a.example/1 "Draft")`,
			refusal: `find "[one two](https://a.example/1 \"Draft\")" ` + another + `write the link as it is in find ("[one two](https://a.example/1 \"Spec\")")` + replaces,
			leaves:  "I wrote NEW today.\n",
		},
		{
			// The find's occurrence counts each place `one two` stands under a link, the first
			// link and then this one; the link as it is, spelling its bold run, matches only this
			// one, so it is named with occurrence 0.
			shape: "the whole link", name: "holding a bold run, after a link with none", markdown: "I wrote [one two](https://a.example/1) and [one **two**](https://a.example/1) today.\n",
			op: "delete", find: "[one two](https://b.example/2)", occurrence: occurrence(1),
			refusal: `find "[one two](https://b.example/2)" ` + another + `write the link as it is in find ("[one **two**](https://a.example/1)") with occurrence 0`,
			leaves:  "I wrote [one two](https://a.example/1) and  today.\n",
		},
		{
			shape: "the whole link", name: "holding a bold run, after a link with none", markdown: "I wrote [one two](https://a.example/1) and [one **two**](https://a.example/1) today.\n",
			op: "replace", find: "[one two](https://b.example/2)", occurrence: occurrence(1),
			refusal: `find "[one two](https://b.example/2)" ` + another +
				`write the link as it is in find ("[one **two**](https://a.example/1)") with occurrence 0` + replaces,
			leaves: "I wrote [one two](https://a.example/1) and NEW today.\n",
		},
		{shape: "part of the link", name: "spelled with another URL", markdown: plain, op: "delete", find: "[one](https://b.example/2)", takes: "I wrote [ two](https://a.example/1) today.\n"},
		{shape: "part of the link", name: "spelled with another URL", markdown: plain, op: "replace", find: "[one](https://b.example/2)", takes: "I wrote NEW[ two](https://a.example/1) today.\n"},
		{
			shape: "part of the link", name: "spelled with another title", markdown: titled, op: "delete", find: `[two](https://a.example/1 "Draft")`,
			takes: "I wrote [one ](https://a.example/1 \"Spec\") today.\n",
		},
		{
			shape: "part of the link", name: "spelled with another title", markdown: titled, op: "replace", find: `[two](https://a.example/1 "Draft")`,
			takes: "I wrote [one ](https://a.example/1 \"Spec\")NEW today.\n",
		},
		{
			shape: "part of the link", name: "whose text stands inside a word before the link", markdown: "Someone wrote [one two](https://a.example/1) today.\n",
			op: "delete", find: "[one](https://b.example/2)", occurrence: occurrence(0), takes: "Someone wrote [ two](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "whose text stands inside a word before the link", markdown: "Someone wrote [one two](https://a.example/1) today.\n",
			op: "replace", find: "[one](https://b.example/2)", occurrence: occurrence(0), takes: "Someone wrote NEW[ two](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "in the second link holding its text", markdown: "I wrote [one](https://a.example/1) and [one two](https://a.example/1) today.\n",
			op: "delete", find: "[one](https://b.example/2)", occurrence: occurrence(1),
			takes: "I wrote [one](https://a.example/1) and [ two](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "in the second link holding its text", markdown: "I wrote [one](https://a.example/1) and [one two](https://a.example/1) today.\n",
			op: "replace", find: "[one](https://b.example/2)", occurrence: occurrence(1),
			takes: "I wrote [one](https://a.example/1) and NEW[ two](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "holding a bold run", markdown: "I wrote [one **two** three](https://a.example/1) today.\n",
			op: "delete", find: "[one **two**](https://b.example/2)", takes: "I wrote [ three](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "holding a bold run", markdown: "I wrote [one **two** three](https://a.example/1) today.\n",
			op: "replace", find: "[one **two**](https://b.example/2)", takes: "I wrote NEW[ three](https://a.example/1) today.\n",
		},
		{
			shape: "part of the link", name: "whose text stands before it under a link with no bold run",
			markdown: "I wrote [one two](https://a.example/1) and [one **two** three](https://a.example/1) today.\n",
			op:       "delete", find: "[one two](https://b.example/2)", occurrence: occurrence(1),
			takes: "I wrote [one two](https://a.example/1) and [ three](https://a.example/1) today.\n",
		},
		{
			shape: "the whole link and text", name: "before and after it, spelled with another URL", markdown: titled, op: "delete", find: `wrote [one two](https://b.example/2 "Spec") today`,
			refusal: `find "wrote [one two](https://b.example/2 \"Spec\") today" ` + crosses +
				`write the whole link as it is in find ("wrote [one two](https://a.example/1 \"Spec\") today")`,
			leaves: "I .\n",
		},
		{
			shape: "the whole link and text", name: "before and after it, spelled with another URL", markdown: titled, op: "replace", find: `wrote [one two](https://b.example/2 "Spec") today`,
			refusal: `find "wrote [one two](https://b.example/2 \"Spec\") today" ` + crosses +
				`write the whole link as it is in find ("wrote [one two](https://a.example/1 \"Spec\") today")` + replaces,
			leaves: "I NEW.\n",
		},
		{
			shape: "the whole link and text", name: "before and after it, spelled with another title", markdown: titled, op: "delete", find: `wrote [one two](https://a.example/1 "Draft") today`,
			refusal: `find "wrote [one two](https://a.example/1 \"Draft\") today" ` + crosses +
				`write the whole link as it is in find ("wrote [one two](https://a.example/1 \"Spec\") today")`,
			leaves: "I .\n",
		},
		{
			shape: "the whole link and text", name: "before and after it, spelled with another title", markdown: titled, op: "replace", find: `wrote [one two](https://a.example/1 "Draft") today`,
			refusal: `find "wrote [one two](https://a.example/1 \"Draft\") today" ` + crosses +
				`write the whole link as it is in find ("wrote [one two](https://a.example/1 \"Spec\") today")` + replaces,
			leaves: "I NEW.\n",
		},
		{
			shape: "the whole link and text", name: "after it", markdown: plain, op: "delete", find: "[one two](https://b.example/2) today",
			refusal: `find "[one two](https://b.example/2) today" ` + crosses + `write the whole link as it is in find ("[one two](https://a.example/1) today")`,
			leaves:  "I wrote .\n",
		},
		{
			shape: "the whole link and text", name: "after it", markdown: plain, op: "replace", find: "[one two](https://b.example/2) today",
			refusal: `find "[one two](https://b.example/2) today" ` + crosses + `write the whole link as it is in find ("[one two](https://a.example/1) today")` + replaces,
			leaves:  "I wrote NEW.\n",
		},
		{shape: "part of the link and text", name: "before it", markdown: plain, op: "delete", find: "wrote [one](https://b.example/2)", takes: "I [ two](https://a.example/1) today.\n"},
		{shape: "part of the link and text", name: "before it", markdown: plain, op: "replace", find: "wrote [one](https://b.example/2)", takes: "I NEW[ two](https://a.example/1) today.\n"},
		{
			shape: "part of the link and text", name: "after it", markdown: titled, op: "delete", find: `[two](https://b.example/2 "Spec") today`,
			takes: "I wrote [one ](https://a.example/1 \"Spec\").\n",
		},
		{
			shape: "part of the link and text", name: "after it", markdown: titled, op: "replace", find: `[two](https://b.example/2 "Spec") today`,
			takes: "I wrote [one ](https://a.example/1 \"Spec\")NEW.\n",
		},
		{
			shape: "part of the link and text", name: "before it, which stands bare before the link too", markdown: "I wrote one, then I wrote [one two](https://a.example/1) today.\n",
			op: "delete", find: "wrote [one](https://b.example/2)", takes: "I wrote one, then I [ two](https://a.example/1) today.\n",
		},
		{
			shape: "a bare link", name: "alone", markdown: bare, op: "delete", find: "[https://a.example/1](https://b.example/2)",
			refusal: `find "[https://a.example/1](https://b.example/2)" spells the link "https://a.example/1" with another URL or title than the one it has; ` +
				`write the link as it is in find ("https://a.example/1")`,
			leaves: "Read  today.\n",
		},
		{
			shape: "a bare link", name: "alone", markdown: bare, op: "replace", find: "[https://a.example/1](https://b.example/2)",
			refusal: `find "[https://a.example/1](https://b.example/2)" spells the link "https://a.example/1" with another URL or title than the one it has; ` +
				`write the link as it is in find ("https://a.example/1")` + replaces,
			leaves: "Read NEW today.\n",
		},
		{
			shape: "a bare link", name: "in a longer find", markdown: bare, op: "delete", find: "Read [https://a.example/1](https://b.example/2) today",
			refusal: `find "Read [https://a.example/1](https://b.example/2) today" crosses the edge of the link "https://a.example/1": ` +
				`it covers text inside the link and text outside it, and it spells the link with another URL or title than the one it has; ` +
				`write the whole link as it is in find ("Read https://a.example/1 today")`,
			leaves: ".\n",
		},
		{
			shape: "a bare link", name: "in a longer find", markdown: bare, op: "replace", find: "Read [https://a.example/1](https://b.example/2) today",
			refusal: `find "Read [https://a.example/1](https://b.example/2) today" crosses the edge of the link "https://a.example/1": ` +
				`it covers text inside the link and text outside it, and it spells the link with another URL or title than the one it has; ` +
				`write the whole link as it is in find ("Read https://a.example/1 today")` + replaces,
			leaves: "NEW.\n",
		},
		{
			// The delete removes the whole item its marker selects, so the link the find spells
			// with another URL over part of its text goes whole: the find named keeps the
			// marker, selects that item and removes it.
			shape: "a list item its marker selects", name: "part of its link spelled with another URL", markdown: list, op: "delete", find: "- [one](https://b.example/2)",
			refusal: `find "- [one](https://b.example/2)" selects a list item, which the delete removes whole with the link "one two", ` +
				`and find spells that link with another URL or title than the one it has; write the link as it is in find ("- [one](https://a.example/1)")`,
			leaves: "- second\n",
		},
		{
			shape: "a list item its marker selects", name: "its whole link spelled with another URL", markdown: list, op: "delete", find: "- [one two](https://b.example/2)",
			refusal: `find "- [one two](https://b.example/2)" ` + another + `write the link as it is in find ("- [one two](https://a.example/1)")`,
			leaves:  "- second\n",
		},
		{
			// A paragraph before the list holds the link too, which a find with no marker
			// matches; the find named, with its marker, counts only the items it selects.
			shape: "a list item its marker selects", name: "its whole link spelled with another URL, after a paragraph holding that link",
			markdown: "I wrote [one two](https://a.example/1).\n\n" + list, op: "delete", find: "- [one two](https://b.example/2)",
			refusal: `find "- [one two](https://b.example/2)" ` + another + `write the link as it is in find ("- [one two](https://a.example/1)")`,
			leaves:  "I wrote [one two](https://a.example/1).\n\n- second\n",
		},
		{
			// Both items hold the link, and the find's occurrence selects the second; the find
			// named, with its marker, counts the items it selects, so it selects that item too.
			shape: "a list item its marker selects", name: "its whole link spelled with another URL, in the second of two items holding that link",
			markdown: "- [one two](https://a.example/1) and more\n- [one two](https://a.example/1) and less\n",
			op:       "delete", find: "- [one two](https://b.example/2)", occurrence: occurrence(1),
			refusal: `find "- [one two](https://b.example/2)" ` + another + `write the link as it is in find ("- [one two](https://a.example/1)") with occurrence 1`,
			leaves:  "- [one two](https://a.example/1) and more\n",
		},
		{
			// A replace writes over what its find matched alone, whatever selected it, so part of
			// the link spelled otherwise is taken as it is with no marker.
			shape: "a list item its marker selects", name: "part of its link spelled with another URL", markdown: list, op: "replace", find: "- [one](https://b.example/2)",
			takes: "- NEW[ two](https://a.example/1) and more\n- second\n",
		},
		{
			shape: "a list item its marker selects", name: "its whole link spelled with another URL", markdown: list, op: "replace", find: "- [one two](https://b.example/2)",
			refusal: `find "- [one two](https://b.example/2)" ` + another + `write the link as it is in find ("- [one two](https://a.example/1)")` + replaces,
			leaves:  "- NEW and more\n- second\n",
		},
		{
			// The delete of a paragraph's whole text removes the paragraph, and no text but what
			// the find matched, so every link of it is one the find covers whole.
			shape: "a paragraph's whole text", name: "part of its link spelled with another URL", markdown: whole, op: "delete", find: "[one](https://b.example/2) two and more",
			refusal: `find "[one](https://b.example/2) two and more" ` + crosses + `write the whole link as it is in find ("[one two](https://a.example/1) and more")`,
			leaves:  "After.\n",
		},
		{
			shape: "a paragraph's whole text", name: "its whole link spelled with another URL", markdown: whole, op: "delete", find: "[one two](https://b.example/2) and more",
			refusal: `find "[one two](https://b.example/2) and more" ` + crosses + `write the whole link as it is in find ("[one two](https://a.example/1) and more")`,
			leaves:  "After.\n",
		},
		{
			// Blocks written over the find split the paragraph and drop the space after it, all
			// the link holds beyond the find, so the replace removes the link whole.
			shape: "a link whose text ends on a space", name: "part of it spelled with another URL, with blocks", markdown: spaced,
			op: "replace", find: "[one](https://b.example/2)", with: "- x\n- y",
			refusal: `find "[one](https://b.example/2)" covers part of the link "one ", whose rest is whitespace beside find that a with of blocks drops, ` +
				`so the replace removes the link whole, and find spells that link with another URL or title than the one it has; ` +
				`write the link as it is in find ("[one](https://a.example/1)")` + replaces,
			leaves: "I wrote\n\n- x\n- y\n\ntoday.\n",
		},
		{
			// The finder matches the find's text without the space it ends on.
			shape: "a link whose text ends on a space", name: "the whole of it spelled with another URL, with blocks", markdown: spaced,
			op: "replace", find: "[one ](https://b.example/2)", with: "- x\n- y",
			refusal: `find "[one ](https://b.example/2)" covers part of the link "one ", whose rest is whitespace beside find that a with of blocks drops, ` +
				`so the replace removes the link whole, and find spells that link with another URL or title than the one it has; ` +
				`write the link as it is in find ("[one](https://a.example/1)")` + replaces,
			leaves: "I wrote\n\n- x\n- y\n\ntoday.\n",
		},
		{
			// A with of one paragraph is written over the find alone, which leaves the link its
			// space.
			shape: "a link whose text ends on a space", name: "part of it spelled with another URL", markdown: spaced, op: "replace", find: "[one](https://b.example/2)",
			takes: "I wrote NEW[ ](https://a.example/1) today.\n",
		},
		{
			// The link's text opens on a space, the end of the run before the find, which blocks
			// written over the find drop too, so the replace removes the link whole.
			shape: "a link whose text starts on a space", name: "part of it spelled with another URL, with blocks", markdown: "I wrote[ one](https://a.example/1) today.\n",
			op: "replace", find: "[one](https://b.example/2)", with: "- x\n- y",
			refusal: `find "[one](https://b.example/2)" covers part of the link " one", whose rest is whitespace beside find that a with of blocks drops, ` +
				`so the replace removes the link whole, and find spells that link with another URL or title than the one it has; ` +
				`write the link as it is in find ("[one](https://a.example/1)")` + replaces,
			leaves: "I wrote\n\n- x\n- y\n\ntoday.\n",
		},
		{
			shape: "a link's edge", name: "the whole link and text before it", markdown: "Sami wrote [this](https://example.com/Sami) today.\n",
			op: "replace", find: "wrote this",
			refusal: `find "wrote this" crosses the edge of the link "this": it covers text inside the link and text outside it, and ` +
				`text written over both would not keep the link whole; to keep the text find names, ` +
				`spell the link's markup over the part of it find covers ("wrote [this](https://example.com/Sami)")` + replaces,
			leaves: "Sami NEW today.\n",
		},
		{
			shape: "a link's edge", name: "part of the link and text before it", markdown: plain, op: "replace", find: "wrote one",
			refusal: `find "wrote one" crosses the edge of the link "one two": it covers text inside the link and text outside it, and ` +
				`text written over both would not keep the link whole; to keep the text find names, ` +
				`spell the link's markup over the part of it find covers ("wrote [one](https://a.example/1)")` + replaces,
			leaves: "I NEW[ two](https://a.example/1) today.\n",
		},
		{
			shape: "a link's edge", name: "a second link, past one spelled", markdown: "I wrote [this](https://a.example/1) and [that](https://b.example/2) today.\n",
			op: "replace", find: "wrote [this](https://a.example/1) and that",
			refusal: `find "wrote [this](https://a.example/1) and that" crosses the edge of the link "that": it covers text inside the link and text outside it, and ` +
				`text written over both would not keep the link whole; to keep the text find names, ` +
				`spell the link's markup over the part of it find covers ("wrote [this](https://a.example/1) and [that](https://b.example/2)")` + replaces,
			leaves: "I NEW today.\n",
		},
		{
			shape: "a code span's end", name: "with text after it", markdown: "Run `make said all` now.\n", op: "replace", find: "all now",
			refusal: `find "all now" crosses the edge of the code span "make said all": it covers text inside the code span and text outside it, and ` +
				"text written over both would not keep the code span whole; to keep the text find names, " +
				"spell the code span's markup over the part of it find covers (\"`all` now\")" + replaces,
			leaves: "Run `make said `NEW.\n",
		},
		{
			// No find spells strikethrough's markup, so two operations keep the text: one inside
			// the struck span, one outside it.
			shape: "a struck span's end", name: "with text after it", markdown: "~~Sami said it~~ now.\n", op: "replace", find: "it now",
			refusal: `find "it now" crosses the edge of the strikethrough span "Sami said it": it covers text inside the strikethrough span and text outside it, and ` +
				`text written over both would not keep the strikethrough span whole; narrow find to the text inside the strikethrough span, ` +
				`and replace the text outside it in an operation of its own, since a find cannot spell strikethrough's markup`,
		},
		{
			shape: "a bold span's end", name: "cut after a space", markdown: "**Sami said bold** now.\n", op: "replace", find: "bold now",
			refusal: `find "bold now" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`text written over both would not keep the bold span whole; no find keeps the text find names, since the part of the bold span it leaves, ` +
				`"Sami said ", would meet the text written over it at a space, where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			shape: "a bold span's end", name: "cut inside a word", markdown: "**Sami said bold** now.\n", op: "replace", find: "old now",
			refusal: `find "old now" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`text written over both would not keep the bold span whole; to keep the text find names, ` +
				`spell the bold span's markup over the part of it find covers ("**old** now")` + replaces,
			leaves: "**Sami said b**NEW.\n",
		},
		{
			shape: "a bold span's start", name: "cut before a space", markdown: "Then **Sami said bold**.\n", op: "replace", find: "Then Sami",
			refusal: `find "Then Sami" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`text written over both would not keep the bold span whole; no find keeps the text find names, since the part of the bold span it leaves, ` +
				`" said bold", would meet the text written over it at a space, where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			shape: "a bold span's start", name: "cut inside a word", markdown: "Then **Sami said bold**.\n", op: "replace", find: "Then Sa",
			refusal: `find "Then Sa" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`text written over both would not keep the bold span whole; to keep the text find names, ` +
				`spell the bold span's markup over the part of it find covers ("Then **Sa**")` + replaces,
			leaves: "NEW**mi said bold**.\n",
		},
		{
			shape: "an italic span's end", name: "cut after a space", markdown: "*Sami said it* now.\n", op: "replace", find: "it now",
			refusal: `find "it now" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; no find keeps the text find names, since the part of the italic span it leaves, ` +
				`"Sami said ", would meet the text written over it at a space, where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			shape: "an italic span's end", name: "cut inside a word", markdown: "*Sami said it* now.\n", op: "replace", find: "t now",
			refusal: `find "t now" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; to keep the text find names, ` +
				`spell the italic span's markup over the part of it find covers ("*t* now")` + replaces,
			leaves: "*Sami said i*NEW.\n",
		},
		{
			shape: "an italic span's start", name: "cut before a space", markdown: "Then *Sami said it*.\n", op: "replace", find: "Then Sami",
			refusal: `find "Then Sami" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; no find keeps the text find names, since the part of the italic span it leaves, ` +
				`" said it", would meet the text written over it at a space, where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			shape: "an italic span's start", name: "cut inside a word", markdown: "Then *Sami said it*.\n", op: "replace", find: "Then Sa",
			refusal: `find "Then Sa" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; to keep the text find names, ` +
				`spell the italic span's markup over the part of it find covers ("Then *Sa*")` + replaces,
			leaves: "NEW*mi said it*.\n",
		},
		{
			// The find spells the bold span's markup over the part of it it covers, which the one
			// rule takes, but the part it leaves would end on a space, which markdown cannot close
			// bold after, and that same spelling is the only find over this text.
			shape: "a bold span's end, spelled", name: "cut after a space", markdown: "**Sami said bold** now.\n", op: "replace", find: "**bold** now",
			refusal: `find "**bold** now" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`the part of the bold span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			// The with writes its first character bold, so the part the find leaves joins it and
			// the bold span stays whole.
			shape: "a bold span's end, spelled", name: "cut after a space, with written bold", markdown: "Intro **Sami said bold** now.\n", op: "replace",
			find: "**bold** now", with: "**X** later", takes: "Intro **Sami said X** later.\n",
		},
		{
			shape: "a bold span's start, spelled", name: "cut before a space", markdown: "Then **Sami said bold**.\n", op: "replace", find: "Then **Sami**",
			refusal: `find "Then **Sami**" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`the part of the bold span it leaves, " said bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			shape: "an italic span's end, spelled", name: "cut after a space", markdown: "*Sami said it* now.\n", op: "replace", find: "*it* now",
			refusal: `find "*it* now" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`the part of the italic span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			shape: "an italic span's start, spelled", name: "cut before a space", markdown: "Then *Sami said it*.\n", op: "replace", find: "Then *Sami*",
			refusal: `find "Then *Sami*" crosses the edge of the italic span "Sami said it": it covers text inside the italic span and text outside it, and ` +
				`the part of the italic span it leaves, " said it", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			// The find lies inside the span and spells its markup, so its with lands outside the
			// span and splits it, which leaves the rest on a space.
			shape: "a bold span, spelled inside it", name: "at its end, after a space", markdown: "See **Sami said bold** now.\n", op: "replace", find: "**bold**", with: "X",
			refusal: `find "**bold**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the part of the bold span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			shape: "a bold span, spelled inside it", name: "between two spaces", markdown: "See **Sami said bold** now.\n", op: "replace", find: "**said**", with: "X",
			refusal: `find "**said**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the parts of the bold span it leaves, "Sami " and " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move those spaces out of the bold span`,
		},
		{
			// The with writes its first character bold and its last one plain, so the part before
			// the find joins it, and the part after it would meet plain text at a space.
			shape: "a bold span, spelled inside it", name: "between two spaces, with written bold on its first word alone", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "**X** y",
			refusal: `find "**said**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the part of the bold span it leaves, " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			// An empty with writes no text for a part to meet, so the two parts the find leaves
			// meet each other inside the one bold span.
			shape: "a bold span, spelled inside it", name: "between two spaces, with an empty with", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", empty: true, takes: "See **Sami  bold** now.\n",
		},
		{
			// Bold and italic written over the find keep the bold span whole: the renderer writes
			// italic inside bold, so it opens no mark outside bold between a part and the with.
			shape: "a bold span, spelled inside it", name: "between two spaces, with written bold and italic", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "***X***", takes: "See **Sami *X* bold** now.\n",
		},
		{
			// The renderer writes a link outside bold, so a with written bold under a link the
			// parts do not carry closes the bold span at each part's space.
			shape: "a bold span, spelled inside it", name: "between two spaces, with written bold under a link", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "[**X**](https://x.example/1)",
			refusal: `find "**said**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the parts of the bold span it leaves, "Sami " and " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move those spaces out of the bold span`,
		},
		{
			// The same text written as a link inside bold carries the same two marks, which the
			// renderer writes in one order whatever order the with spells them in.
			shape: "a bold span, spelled inside it", name: "between two spaces, with written as a link under bold", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "**[X](https://x.example/1)**",
			refusal: `find "**said**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the parts of the bold span it leaves, "Sami " and " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move those spaces out of the bold span`,
		},
		{
			// The renderer writes bold outside italic, so a with written bold and italic closes the
			// italic span at each part's space.
			shape: "an italic span, spelled inside it", name: "between two spaces, with written bold and italic", markdown: "Say *keep this text* now.\n",
			op: "replace", find: "*this*", with: "***that***",
			refusal: `find "*this*" lies inside the italic span "keep this text" and spells its markup, so text written over it lands outside the italic span, and ` +
				`the parts of the italic span it leaves, "keep " and " text", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move those spaces out of the italic span`,
		},
		{
			// Blocks written over the find split the paragraph and drop the spaces beside it, so
			// neither part the find leaves ends or starts on a space.
			shape: "a bold span, spelled inside it", name: "between two spaces, with blocks of paragraphs", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "X\n\nY", takes: "See **Sami**\n\nX\n\nY\n\n**bold** now.\n",
		},
		{
			shape: "a bold span, spelled inside it", name: "between two spaces, with blocks of a list", markdown: "See **Sami said bold** now.\n",
			op: "replace", find: "**said**", with: "- a\n- b", takes: "See **Sami**\n\n- a\n- b\n\n**bold** now.\n",
		},
		{
			shape: "a bold span, spelled inside it", name: "at its start, before a space", markdown: "See **Sami said bold** now.\n", op: "replace", find: "**Sami**", with: "X",
			refusal: `find "**Sami**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the part of the bold span it leaves, " said bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			// Each part the find leaves meets its with inside a word, so the split is written with
			// no character reference.
			shape: "a bold span, spelled inside it", name: "cut inside a word at each end", markdown: "See **Sami said bold** now.\n", op: "replace", find: "**ai**", with: "X",
			takes: "See **Sami s**X**d bold** now.\n",
		},
		{
			// The find spells no bold markup, so its with would land inside the bold span; the find
			// named spells the italic span it crosses and not the bold span, which stays whole.
			shape: "an italic span's end inside a bold span", name: "past the italic span to the bold span's end", markdown: "**a *it* b** now.\n", op: "replace", find: "it b",
			refusal: `find "it b" crosses the edge of the italic span "it": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; to keep the text find names, ` +
				`spell the italic span's markup over the part of it find covers ("*it* b")` + replaces,
			leaves: "**a NEW** now.\n",
		},
		{
			// The renderer writes the link outside bold, so a with written bold off the link closes
			// the bold span at the space the part ends on, to close the link.
			shape: "a bold span under a link, its end spelled", name: "cut after a space, with written bold off the link", markdown: boldUnderLink,
			op: "replace", find: "[**bold**](https://u.example/1) now", with: "**X**",
			refusal: `find "[**bold**](https://u.example/1) now" crosses the edge of the bold span "Sami said bold": it covers text inside the bold span and text outside it, and ` +
				`the part of the bold span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			// The find written from the document's text spells the link and the bold span, and is
			// refused for the bold span as the row above is, so no find is named.
			shape: "a bold span under a link, its end unspelled", name: "cut after a space, with written bold off the link", markdown: boldUnderLink,
			op: "replace", find: "bold now", with: "**X**",
			refusal: `find "bold now" crosses the edge of the link "Sami said bold": it covers text inside the link and text outside it, and ` +
				`text written over both would not keep the link whole; no find keeps the text find names, ` +
				`since it crosses the edge of the bold span "Sami said bold" too, and the part of the bold span it leaves, "Sami said ", ` +
				`would meet the text written over it at a space, where markdown cannot write the bold span's delimiters; move that space out of the bold span`,
		},
		{
			shape: "a bold span under a link, spelled inside it", name: "between two spaces, with written bold off the link", markdown: boldUnderLink,
			op: "replace", find: "**[said](https://u.example/1)**", with: "**X**",
			refusal: `find "**[said](https://u.example/1)**" lies inside the bold span "Sami said bold" and spells its markup, so text written over it lands outside the bold span, and ` +
				`the parts of the bold span it leaves, "Sami " and " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the bold span's delimiters; move those spaces out of the bold span`,
		},
		{
			// A with written bold under the same link joins both parts, so the link and the bold
			// span stay whole.
			shape: "a bold span under a link, spelled inside it", name: "between two spaces, with written bold under the same link", markdown: boldUnderLink,
			op: "replace", find: "**[said](https://u.example/1)**", with: "[**X**](https://u.example/1)", takes: "See [**Sami X bold**](https://u.example/1) now.\n",
		},
		{
			shape: "an italic span under a link, its end spelled", name: "cut after a space, with written italic off the link", markdown: italicUnderLink,
			op: "replace", find: "[*bold*](https://u.example/1) now", with: "*X*",
			refusal: `find "[*bold*](https://u.example/1) now" crosses the edge of the italic span "Sami said bold": it covers text inside the italic span and text outside it, and ` +
				`the part of the italic span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			shape: "an italic span under a link, its end unspelled", name: "cut after a space, with written italic off the link", markdown: italicUnderLink,
			op: "replace", find: "bold now", with: "*X*",
			refusal: `find "bold now" crosses the edge of the italic span "Sami said bold": it covers text inside the italic span and text outside it, and ` +
				`text written over both would not keep the italic span whole; no find keeps the text find names, ` +
				`since the part of the italic span it leaves, "Sami said ", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move that space out of the italic span`,
		},
		{
			shape: "an italic span under a link, spelled inside it", name: "between two spaces, with written italic off the link", markdown: italicUnderLink,
			op: "replace", find: "*[said](https://u.example/1)*", with: "*X*",
			refusal: `find "*[said](https://u.example/1)*" lies inside the italic span "Sami said bold" and spells its markup, so text written over it lands outside the italic span, and ` +
				`the parts of the italic span it leaves, "Sami " and " bold", would meet the text written over it at a space, ` +
				`where markdown cannot write the italic span's delimiters; move those spaces out of the italic span`,
		},
		{
			shape: "an italic span under a link, spelled inside it", name: "between two spaces, with written italic under the same link", markdown: italicUnderLink,
			op: "replace", find: "*[said](https://u.example/1)*", with: "[*X*](https://u.example/1)", takes: "See [*Sami X bold*](https://u.example/1) now.\n",
		},
	}
}

// A refused find's refusal names the find that covers the very text the find named, selects as it
// does and is taken there, which the caller sends in its place, with the occurrence at which it
// matches that text, so the edit removes what the refused one would have. The table is each shape
// of a find that spells a link with another URL or title - the whole link, untitled or titled;
// part of it; the whole link with text before or after it; part of it with text before or after
// it; a bare link, alone and in a longer find - by a delete and a replace (with `NEW`); then each
// shape of an edit that removes more than its find matched, or could: a delete whose find's list
// marker selects an item, which removes the whole item; a replace whose find's marker selects an
// item, which writes over what the find matched alone; a delete of a paragraph's whole text, which
// removes the paragraph and no text besides; and a replace whose with is blocks, which drops the
// whitespace beside its find; then each shape of a replace's find across a span's edge: a link's,
// a code span's, a struck span's, and a bold or an italic span's end and start, cut inside a word
// or at a space, the find spelling the span's markup over the part it covers or none, and that
// find at a bold span's end under a with that writes its first character bold, which the part the
// find leaves joins, so it is taken; then a replace's find inside a bold span that spells its
// markup, whose with lands outside the span and splits it: at the span's end, between two spaces
// and at its start, where a part it leaves meets the with at a space, which is refused with the
// advice to move that space, and cut inside a word at each end, which is taken; between two spaces
// under a with that writes its first character bold and its last one plain, which is refused for
// the part after it alone; under an empty with, which writes no text for a part to meet and is
// taken; under a with written bold and italic, which the renderer writes inside the bold span, so
// it is taken; and under a with written bold and as a link, in either order, which the renderer
// writes outside the bold span, so it is refused for both parts; then the same find inside an
// italic span under a with written bold and italic, which the renderer writes outside the italic
// span, so it is refused for both parts; the same find in the bold span under a with of blocks, of
// paragraphs or of a list, which split the paragraph and drop the spaces beside the find, so it is
// taken; and a find past an italic span's end inside a bold span, whose find named leaves the bold
// span unspelled, so its with lands inside it. Then a bold and an italic span under a link over the
// same words, under a with written in the span's mark off the link: a find across the span's end
// spelling both spans' markup, one spelling neither, whose find written from the document's text
// is the first and is refused as it is, so none is named, and a find inside both spelling both,
// each refused for the part the link closes the span at, at a space; and that last find under a
// with written in the span's mark under the same link, which joins both parts and is taken. A link
// the edit removes whole must be spelled as it is wherever the find spells it, since the edit would
// remove a link another writer may have changed, so a find that spells such a link otherwise is
// refused, even one over part of the link whose edit removes the rest of it. An edit that removes
// only part of a link changes only the text its find named: its row reads the document it leaves,
// where exactly that text is deleted or replaced and the rest of the link keeps the document's URL
// and title. Each refused row reads the refusal's whole text, then sends the operation again with
// the find the refusal names in the find's place (ErrFindCrossesSpan.Own), with the occurrence it
// names, and reads the document that leaves: exactly what the refused edit would have removed is
// deleted or replaced - for a delete whose marker selected an item, that whole item - and the rest
// is as it was. A find is named only where one of its matches is that text, selected as the
// refused find selected it, and it is taken there. Where none is, the refusal names none: to move
// the space out of a bold or italic span where the part the find leaves would meet the written
// text at a space, which markdown cannot write the span's delimiters beside; for a struck span, to
// replace inside it and outside it in two operations
// (TestARefusalNamingNoFindGivesTheAdviceOfTheSpanThatStopsIt holds the spans that stop the find
// written from the document's text). The rows with a document of their own show where the find
// named matches at another occurrence than the refused find did: the text stands inside another
// word before the link, or bare before it, or in a second link, or in a link before it with no bold
// run; the link holds a bold run; or the selected item's link stands in a paragraph before the list
// too, or in the item before it, where the find named counts only the items it selects. One more
// is a link whose text starts on a space, which a with of blocks drops before the find.
func TestARefusedFindNamesTheFindThatKeepsItsRange(t *testing.T) {
	t.Parallel()
	for _, test := range refusedFindCases() {
		t.Run(test.op+" of "+test.shape+", "+test.name, func(t *testing.T) {
			with := test.with
			if with == "" && !test.empty {
				with = "NEW"
			}
			edit := func(find string, occurrence *int) []model.EditOp {
				if test.op == "delete" {
					return []model.EditOp{{Op: "delete", Find: find, Occurrence: occurrence}}
				}
				return []model.EditOp{{Op: "replace", Find: find, With: with, Occurrence: occurrence}}
			}
			actor := model.Actor{Kind: "session", ID: "session-0123456789abcdef"}
			service, artifactID := newTestService(t)
			seedServiceText(t, service, artifactID, test.markdown)
			before, _ := latestVersionOf(t, service.store, artifactID)
			_, err := joinedApplyOps(service, artifactID, edit(test.find, test.occurrence), actor, nil)
			if test.takes != "" {
				if err != nil {
					t.Fatalf("%s %q in %q: %v, want it taken", test.op, test.find, test.markdown, err)
				}
				requireDocument(t, service, artifactID, test.takes, fmt.Sprintf("%s %q in %q", test.op, test.find, test.markdown))
				return
			}
			var crossed *ErrFindCrossesSpan
			if !errors.As(err, &crossed) {
				t.Fatalf("%s %q in %q = %v, want it refused with the refusal\n%s", test.op, test.find, test.markdown, err, test.refusal)
			}
			requireUnchanged(t, service, artifactID, before, test.markdown, fmt.Sprintf("the refused %s %q", test.op, test.find))
			if refusal := strings.TrimPrefix(err.Error(), "operation 0: "); refusal != test.refusal {
				t.Errorf("%s %q in %q: refusal\n%s\nwant\n%s", test.op, test.find, test.markdown, refusal, test.refusal)
			}
			// The find the refusal names (Own) is sent in the find's place, with the occurrence it
			// names, so a find named that does not do what the refused edit would have fails here
			// whatever text the row wants.
			if (crossed.Own.Quote == "") != (test.leaves == "") {
				t.Fatalf("%s %q in %q: the refusal names the find %q, want one exactly where the row says what it leaves (%q)",
					test.op, test.find, test.markdown, crossed.Own.Quote, test.leaves)
			}
			if test.leaves == "" {
				return
			}
			t.Run(crossed.Own.Quote, func(t *testing.T) {
				service, artifactID := newTestService(t)
				seedServiceText(t, service, artifactID, test.markdown)
				if _, err := joinedApplyOps(service, artifactID, edit(crossed.Own.Quote, crossed.Own.Occurrence), actor, nil); err != nil {
					t.Fatalf("%s %q, which the refusal of %q names, in %q: %v, want it taken", test.op, crossed.Own.Quote, test.find, test.markdown, err)
				}
				requireDocument(t, service, artifactID, test.leaves, fmt.Sprintf("%s %q, which the refusal of %q names, in %q", test.op, crossed.Own.Quote, test.find, test.markdown))
			})
		})
	}
}

// Where the find written from the document's text over the text a refused find named would be
// refused itself, for a span that find crosses too, the refusal names no find and gives that
// span's advice, naming it, and following the advice leaves what the refused find meant. A
// replace's find from a link it spells with another URL into a struck span: the link as it is
// crosses the struck span too, whose markup no find spells, so the refusal says to replace the
// text inside the struck span and the text outside it in two operations, which are taken. A
// replace's find from a bold span into an italic span (`b c d` over `**ab** c *d e*`): the find
// spelling both spans leaves the italic span's ` e`, which would meet the written text at a space,
// so the refusal says to move that space out of the italic span; in the document with that space
// moved out (`**ab** c *d* *e*`), the same find is refused naming the find that spells both spans,
// which is taken there. A replace's find past an italic span's end that spells the bold span it
// lies inside (`**it b**` over `**a *it* b**`): every find that spells that bold markup too writes
// its with outside the bold span, which leaves `a ` on a space, so the refusal says the find lies
// inside that span and spells its markup, and to move that space; with the space moved out
// (`**a** ***it* b**`), the refusal names the find that spells both spans, which is taken.
func TestARefusalNamingNoFindGivesTheAdviceOfTheSpanThatStopsIt(t *testing.T) {
	t.Parallel()
	actor := model.Actor{Kind: "session", ID: "session-0123456789abcdef"}
	// refused is the refusal of a replace of find with NEW in a document seeded with markdown,
	// which it leaves as it was.
	refused := func(t *testing.T, markdown, find string) *ErrFindCrossesSpan {
		t.Helper()
		service, artifactID := newTestService(t)
		seedServiceText(t, service, artifactID, markdown)
		before, _ := latestVersionOf(t, service.store, artifactID)
		_, err := joinedApplyOps(service, artifactID, []model.EditOp{{Op: "replace", Find: find, With: "NEW"}}, actor, nil)
		var crossed *ErrFindCrossesSpan
		if !errors.As(err, &crossed) {
			t.Fatalf("replace %q in %q = %v, want it refused for crossing a span", find, markdown, err)
		}
		requireUnchanged(t, service, artifactID, before, markdown, fmt.Sprintf("the refused replace %q", find))
		return crossed
	}
	// taken requires ops, sent in one batch on a document seeded with markdown, to leave want.
	taken := func(t *testing.T, markdown string, ops []model.EditOp, want string) {
		t.Helper()
		service, artifactID := newTestService(t)
		seedServiceText(t, service, artifactID, markdown)
		if _, err := joinedApplyOps(service, artifactID, ops, actor, nil); err != nil {
			t.Fatalf("%+v in %q: %v, want it taken", ops, markdown, err)
		}
		requireDocument(t, service, artifactID, want, fmt.Sprintf("%+v in %q", ops, markdown))
	}
	t.Run("a find from a link it spells with another URL into a struck span", func(t *testing.T) {
		const markdown = "I wrote [one two](https://a.example/1) ~~three four~~ today.\n"
		crossed := refused(t, markdown, "[one two](https://b.example/2) three")
		want := `operation 0: find "[one two](https://b.example/2) three" crosses the edge of the link "one two": ` +
			`it covers text inside the link and text outside it, and it spells the link with another URL or title than the one it has; ` +
			`no find keeps the text find names, since it crosses the edge of the strikethrough span "three four" too: ` +
			`narrow find to the text inside the strikethrough span, and replace the text outside it in an operation of its own, ` +
			`since a find cannot spell strikethrough's markup`
		if crossed.Error() != want || crossed.Own.Quote != "" {
			t.Fatalf("refusal =\n%s\nnaming %q, want\n%s\nnaming none", crossed, crossed.Own.Quote, want)
		}
		taken(t, markdown, []model.EditOp{
			{Op: "replace", Find: "three", With: "3"},
			{Op: "replace", Find: "[one two](https://a.example/1)", With: "NEW"},
		}, "I wrote NEW ~~3 four~~ today.\n")
	})
	t.Run("a find from a bold span into an italic span it leaves on a space", func(t *testing.T) {
		crossed := refused(t, "**ab** c *d e*\n", "b c d")
		want := `operation 0: find "b c d" crosses the edge of the bold span "ab": it covers text inside the bold span and text outside it, and ` +
			`text written over both would not keep the bold span whole; no find keeps the text find names, ` +
			`since it crosses the edge of the italic span "d e" too, and the part of the italic span it leaves, " e", ` +
			`would meet the text written over it at a space, where markdown cannot write the italic span's delimiters; move that space out of the italic span`
		if crossed.Error() != want || crossed.Own.Quote != "" {
			t.Fatalf("refusal =\n%s\nnaming %q, want\n%s\nnaming none", crossed, crossed.Own.Quote, want)
		}
		const moved = "**ab** c *d* *e*\n"
		if named := refused(t, moved, "b c d").Own; named.Quote != "**b** c *d*" || named.Occurrence != nil {
			t.Fatalf("with the space moved out of the italic span, the refusal of %q names %+v, want %q", "b c d", named, "**b** c *d*")
		}
		taken(t, moved, []model.EditOp{{Op: "replace", Find: "**b** c *d*", With: "NEW"}}, "**a**NEW *e*\n")
	})
	t.Run("a find past an italic span's end that spells the bold span it lies inside", func(t *testing.T) {
		crossed := refused(t, "**a *it* b** now.\n", "**it b**")
		want := `operation 0: find "**it b**" crosses the edge of the italic span "it": it covers text inside the italic span and text outside it, and ` +
			`text written over both would not keep the italic span whole; no find keeps the text find names, ` +
			`since it lies inside the bold span "a it b" too and spells its markup, and the part of the bold span it leaves, "a ", ` +
			`would meet the text written over it at a space, where markdown cannot write the bold span's delimiters; move that space out of the bold span`
		if crossed.Error() != want || crossed.Own.Quote != "" {
			t.Fatalf("refusal =\n%s\nnaming %q, want\n%s\nnaming none", crossed, crossed.Own.Quote, want)
		}
		const moved = "**a** ***it* b** now.\n"
		if named := refused(t, moved, "**it b**").Own; named.Quote != "***it* b**" || named.Occurrence != nil {
			t.Fatalf("with the space moved out of the bold span, the refusal of %q names %+v, want %q", "**it b**", named, "***it* b**")
		}
		taken(t, moved, []model.EditOp{{Op: "replace", Find: "***it* b**", With: "NEW"}}, "**a** NEW now.\n")
	})
}

type cutLinkWrittenAsItsTextCase struct {
	name, markdown, op, find string
	// with is what the refused replace writes. link is the text of the link the find cuts, and
	// named the find its refusal names, which the row sends, a replace's with whole, leaving
	// the document leaves. takes is the document a find that is taken leaves.
	with, link, named, whole, leaves, takes string
	// refusal is the refusal's whole text where the find named spells another span's markup,
	// the find cuts two links or spells another link with another URL, and "" where it is the
	// one of a find that cuts one link.
	refusal string
}

func cutLinkWrittenAsItsTextCases() []cutLinkWrittenAsItsTextCase {
	const (
		bare          = "See https://a.example/docs/1 for it.\n"
		autolink      = "See <https://a.example/docs/1> for it.\n"
		www           = "See www.example.com/docs for it.\n"
		email         = "Mail ada@example.com now.\n"
		italic        = "See *https://a.example/docs/1* now.\n"
		bold          = "See **bold** https://a.example/docs/1 now.\n"
		two           = "See https://a.example/1 and https://a.example/2 now.\n"
		boldInItalic  = "See *a **https://a.example/docs/1** b* now.\n"
		linkThenBare  = "See [one](https://a.example/x) and https://b.example/docs/1 now.\n"
		bareThenLink  = "See https://b.example/docs/1 and [one](https://a.example/x) now.\n"
		spellsAnother = ", and find spells the link \"one\" with another URL or title than the one it has, which the "
	)
	return []cutLinkWrittenAsItsTextCase{
		{
			name: "inside a bare URL", markdown: bare, op: "replace", find: "docs/1", with: "docs/2", link: "https://a.example/docs/1",
			named: "https://a.example/docs/1", whole: "https://a.example/docs/2", leaves: "See https://a.example/docs/2 for it.\n",
		},
		{
			name: "inside a bare URL", markdown: bare, op: "delete", find: "docs/1", link: "https://a.example/docs/1",
			named: "https://a.example/docs/1", leaves: "See  for it.\n",
		},
		{
			name: "inside an autolink", markdown: autolink, op: "replace", find: "a.example", with: "b.example", link: "https://a.example/docs/1",
			named: "https://a.example/docs/1", whole: "https://b.example/docs/1", leaves: "See https://b.example/docs/1 for it.\n",
		},
		{
			name: "inside an autolink", markdown: autolink, op: "delete", find: "a.example", link: "https://a.example/docs/1",
			named: "https://a.example/docs/1", leaves: "See  for it.\n",
		},
		{
			name: "inside a www link", markdown: www, op: "replace", find: "example", with: "sample", link: "www.example.com/docs",
			named: "www.example.com/docs", whole: "www.sample.com/docs", leaves: "See www.sample.com/docs for it.\n",
		},
		{
			name: "inside a www link", markdown: www, op: "delete", find: "example", link: "www.example.com/docs",
			named: "www.example.com/docs", leaves: "See  for it.\n",
		},
		{
			name: "inside an email address", markdown: email, op: "replace", find: "ada", with: "bob", link: "ada@example.com",
			named: "ada@example.com", whole: "bob@example.com", leaves: "Mail [bob@example.com](mailto:bob@example.com) now.\n",
		},
		{
			name: "inside an email address", markdown: email, op: "delete", find: "ada", link: "ada@example.com",
			named: "ada@example.com", leaves: "Mail  now.\n",
		},
		{
			name: "across a bare URL's start", markdown: bare, op: "replace", find: "See https://a.example/docs", with: "Read https://a.example/docs",
			link: "https://a.example/docs/1", named: "See https://a.example/docs/1", whole: "Read https://a.example/docs/2", leaves: "Read https://a.example/docs/2 for it.\n",
		},
		{
			name: "across a bare URL's end", markdown: bare, op: "delete", find: "docs/1 for", link: "https://a.example/docs/1",
			named: "https://a.example/docs/1 for", leaves: "See  it.\n",
		},
		{
			name: "across an email address's start", markdown: email, op: "replace", find: "Mail ada", with: "Write bob", link: "ada@example.com",
			named: "Mail ada@example.com", whole: "Write bob@example.com", leaves: "Write [bob@example.com](mailto:bob@example.com) now.\n",
		},
		{
			name: "across an email address's end", markdown: email, op: "delete", find: "example.com now", link: "ada@example.com",
			named: "ada@example.com now", leaves: "Mail .\n",
		},
		{
			// A replace writes over what its find matched alone, whatever selected it, so the
			// find named keeps the marker and selects the same item.
			name: "inside a bare URL in a list item its marker selects", markdown: "- https://a.example/docs/1 and more\n- second\n",
			op: "replace", find: "- https://a.example/docs", with: "https://a.example/docs/2", link: "https://a.example/docs/1",
			named: "- https://a.example/docs/1", whole: "https://a.example/docs/2", leaves: "- https://a.example/docs/2 and more\n- second\n",
		},
		{
			name: "in a list item its marker selects", markdown: "- See https://a.example/docs/1 now\n- second\n",
			op: "delete", find: "- See https://a.example", takes: "- second\n",
		},
		{
			// The italic span is the first span the find crosses; the find written as the text it
			// names would cross it too, so the replace's find named spells it.
			name: "inside a bare URL under an italic span, and past both their ends", markdown: italic, op: "replace", find: "docs/1 now", with: "X",
			link: "https://a.example/docs/1", named: "*https://a.example/docs/1* now", whole: "X", leaves: "See X.\n",
			refusal: `find "docs/1 now" covers part of the link "https://a.example/docs/1", which is written as its own text, so the replace would leave a link ` +
				`that shows one address and goes to another; write the whole link in find ("*https://a.example/docs/1* now")` +
				`, which then replaces the markup too, so with decides that formatting, and the whole new address in with`,
		},
		{
			name: "inside a bare URL under an italic span, and past both their ends", markdown: italic, op: "delete", find: "docs/1 now",
			link: "https://a.example/docs/1", named: "https://a.example/docs/1 now", leaves: "See .\n",
		},
		{
			// The bold span before the link is the first span the find crosses.
			name: "from a bold span before a bare URL into it", markdown: bold, op: "replace", find: "bold https://a.example/docs", with: "X",
			link: "https://a.example/docs/1", named: "**bold** https://a.example/docs/1", whole: "X", leaves: "See X now.\n",
			refusal: `find "bold https://a.example/docs" covers part of the link "https://a.example/docs/1", which is written as its own text, so the replace would leave a link ` +
				`that shows one address and goes to another; write the whole link in find ("**bold** https://a.example/docs/1")` +
				`, which then replaces the markup too, so with decides that formatting, and the whole new address in with`,
		},
		{
			name: "from a bold span before a bare URL into it", markdown: bold, op: "delete", find: "bold https://a.example/docs",
			link: "https://a.example/docs/1", named: "bold https://a.example/docs/1", leaves: "See  now.\n",
		},
		{
			name: "from inside one bare URL into another", markdown: two, op: "replace", find: "1 and https://a.example", with: "X",
			link: "https://a.example/1", named: "https://a.example/1 and https://a.example/2", whole: "X", leaves: "See X now.\n",
			refusal: `find "1 and https://a.example" covers part of the links "https://a.example/1" and "https://a.example/2", which are written as their own text, ` +
				`so the replace would leave links that show one address and go to another; ` +
				`write the whole links in find ("https://a.example/1 and https://a.example/2"), and the whole new addresses in with`,
		},
		{
			name: "from inside one bare URL into another", markdown: two, op: "delete", find: "1 and https://a.example",
			link: "https://a.example/1", named: "https://a.example/1 and https://a.example/2", leaves: "See  now.\n",
			refusal: `find "1 and https://a.example" covers part of the links "https://a.example/1" and "https://a.example/2", which are written as their own text, ` +
				`so the delete would leave links that show one address and go to another; ` +
				`write the whole links in find ("https://a.example/1 and https://a.example/2")`,
		},
		{
			name: "from inside a bare URL under a bold span to the end of an italic span over both", markdown: boldInItalic, op: "replace", find: "docs/1 b", with: "X",
			link: "https://a.example/docs/1", named: "**https://a.example/docs/1** b", whole: "X", leaves: "See *a X* now.\n",
			refusal: `find "docs/1 b" covers part of the link "https://a.example/docs/1", which is written as its own text, so the replace would leave a link ` +
				`that shows one address and goes to another; write the whole link in find ("**https://a.example/docs/1** b")` +
				`, which then replaces the markup too, so with decides that formatting, and the whole new address in with`,
		},
		{
			name: "from a link spelled with another URL into a bare URL", markdown: linkThenBare, op: "delete", find: "[one](https://wrong.example/9) and https://b.example/docs",
			link: "https://b.example/docs/1", named: "[one](https://a.example/x) and https://b.example/docs/1", leaves: "See  now.\n",
			refusal: `find "[one](https://wrong.example/9) and https://b.example/docs" covers part of the link "https://b.example/docs/1", which is written as its own text, ` +
				`so the delete would leave a link that shows one address and goes to another` + spellsAnother + `delete removes whole; ` +
				`write the whole link in find, and the link "one" as it is ("[one](https://a.example/x) and https://b.example/docs/1")`,
		},
		{
			name: "from a link spelled with another URL into a bare URL", markdown: linkThenBare, op: "replace", find: "[one](https://wrong.example/9) and https://b.example/docs", with: "X",
			link: "https://b.example/docs/1", named: "[one](https://a.example/x) and https://b.example/docs/1", whole: "X", leaves: "See X now.\n",
			refusal: `find "[one](https://wrong.example/9) and https://b.example/docs" covers part of the link "https://b.example/docs/1", which is written as its own text, ` +
				`so the replace would leave a link that shows one address and goes to another` + spellsAnother + `replace removes whole; ` +
				`write the whole link in find, and the link "one" as it is ("[one](https://a.example/x) and https://b.example/docs/1")` +
				`, which then replaces the markup too, so with decides that formatting, and the whole new address in with`,
		},
		{
			name: "from inside a bare URL into a link spelled with another URL", markdown: bareThenLink, op: "delete", find: "docs/1 and [one](https://wrong.example/9)",
			link: "https://b.example/docs/1", named: "https://b.example/docs/1 and [one](https://a.example/x)", leaves: "See  now.\n",
			refusal: `find "docs/1 and [one](https://wrong.example/9)" covers part of the link "https://b.example/docs/1", which is written as its own text, ` +
				`so the delete would leave a link that shows one address and goes to another` + spellsAnother + `delete removes whole; ` +
				`write the whole link in find, and the link "one" as it is ("https://b.example/docs/1 and [one](https://a.example/x)")`,
		},
		{
			name: "from inside a bare URL into a link spelled with another URL", markdown: bareThenLink, op: "replace", find: "docs/1 and [one](https://wrong.example/9)", with: "X",
			link: "https://b.example/docs/1", named: "https://b.example/docs/1 and [one](https://a.example/x)", whole: "X", leaves: "See X now.\n",
			refusal: `find "docs/1 and [one](https://wrong.example/9)" covers part of the link "https://b.example/docs/1", which is written as its own text, ` +
				`so the replace would leave a link that shows one address and goes to another` + spellsAnother + `replace removes whole; ` +
				`write the whole link in find, and the link "one" as it is ("https://b.example/docs/1 and [one](https://a.example/x)")` +
				`, which then replaces the markup too, so with decides that formatting, and the whole new address in with`,
		},
	}
}

// A replace's or a delete's find that covers part of a link written as its own text - a bare URL,
// an autolink, a www link or an email address - is refused, whatever else it covers, and the
// document is left as it was: the rest of the link would keep the address its text no longer
// shows, so `docs/2` over `docs/1` in `https://a.example/docs/1` would write
// `[https://a.example/docs/2](https://a.example/docs/1)`, and `bob` over `ada` in
// `ada@example.com` would write `[bob@example.com](mailto:ada@example.com)`. The rows cut each kind
// of link inside it, then a bare URL and an email address across their start and their end, then
// a bare URL in a list item a replace's list marker selects. The refusal names the whole link text
// as the find to send, with the text outside the link the refused find covered and the list marker
// that selected its item; each refused row reads the refusal's whole text, then sends the find it
// names - a replace's with the whole new address - and reads the document that leaves. A delete
// whose list marker selects the item holding such a link removes the link whole, and is taken.
// Then the find crosses another span besides the link, which is the first span it crosses: an
// italic span over the bare URL, a bold span before it, and a second bare URL, the find cutting
// both. The refusal is for the links all the same, and names the find over the whole of each, a
// replace's spelling the markup of the span its text would cross, which then replaces that markup
// too; the row sends it with `X`. A bare URL under a bold span inside an italic span that the find
// ends with: the find named spells the bold span and not the italic span, whose markup the find
// does not spell, so `X` lands inside the italic span, written with no character reference. Then
// the find spells a link before the bare URL, or after it, with another URL, which the edit
// removes whole: the refusal says so beside the cut, and names the find that writes that link as
// it is over the whole bare URL, never the text alone, which would remove a link the caller took
// for another; the row sends it, a replace's with `X`, and reads the document that leaves.
func TestAFindOverPartOfALinkWrittenAsItsOwnTextIsRefused(t *testing.T) {
	t.Parallel()
	actor := model.Actor{Kind: "session", ID: "session-0123456789abcdef"}
	for _, test := range cutLinkWrittenAsItsTextCases() {
		t.Run(test.op+" "+test.name, func(t *testing.T) {
			edit := func(find, with string) []model.EditOp {
				if test.op == "delete" {
					return []model.EditOp{{Op: "delete", Find: find}}
				}
				return []model.EditOp{{Op: "replace", Find: find, With: with}}
			}
			service, artifactID := newTestService(t)
			seedServiceText(t, service, artifactID, test.markdown)
			// The document reads the markdown as the renderer writes it, an autolink bare and an
			// email address as a link to its mailto: URL.
			read, err := service.Text(context.Background(), artifactID)
			if err != nil {
				t.Fatalf("read the document: %v", err)
			}
			before, _ := latestVersionOf(t, service.store, artifactID)
			_, err = joinedApplyOps(service, artifactID, edit(test.find, test.with), actor, nil)
			if test.takes != "" {
				if err != nil {
					t.Fatalf("%s %q in %q: %v, want it taken", test.op, test.find, test.markdown, err)
				}
				requireDocument(t, service, artifactID, test.takes, fmt.Sprintf("%s %q in %q", test.op, test.find, test.markdown))
				return
			}
			var crossed *ErrFindCrossesSpan
			if !errors.As(err, &crossed) || crossed.Crossing != pmdoc.CutsLinkWrittenAsItsText {
				t.Fatalf("%s %q in %q = %v, want it refused for cutting the link %q", test.op, test.find, test.markdown, err, test.link)
			}
			requireUnchanged(t, service, artifactID, before, read, fmt.Sprintf("the refused %s %q", test.op, test.find))
			want := test.refusal
			if want == "" {
				want = fmt.Sprintf("find %q covers part of the link %q, which is written as its own text, so the %s would leave a link "+
					"that shows one address and goes to another; write the whole link in find (%q)", test.find, test.link, test.op, test.named)
				if test.op == "replace" {
					want += ", and the whole new address in with"
				}
			}
			if refusal := strings.TrimPrefix(err.Error(), "operation 0: "); refusal != want || crossed.Own.Quote != test.named || crossed.Own.Occurrence != nil {
				t.Fatalf("%s %q in %q: refusal\n%s\nnaming %+v, want\n%s", test.op, test.find, test.markdown, refusal, crossed.Own, want)
			}
			t.Run(test.named, func(t *testing.T) {
				service, artifactID := newTestService(t)
				seedServiceText(t, service, artifactID, test.markdown)
				if _, err := joinedApplyOps(service, artifactID, edit(test.named, test.whole), actor, nil); err != nil {
					t.Fatalf("%s %q, which the refusal of %q names, in %q: %v, want it taken", test.op, test.named, test.find, test.markdown, err)
				}
				requireDocument(t, service, artifactID, test.leaves, fmt.Sprintf("%s %q, which the refusal of %q names, in %q", test.op, test.named, test.find, test.markdown))
			})
		})
	}
}

// A find over the whole text of a link written as its own text is taken, and a with that is the
// whole new address writes the new link: the text it shows and the address it goes to are both
// the new address, for a bare URL, an autolink, a www link and an email address, whose new link
// goes to the new address's mailto: URL and to no other. So does a find over the whole link and
// text beside it (`Mail ada@example.com`), whose with writes that text and the new link. Each row
// reads the document back, then the one link the live paragraph holds: its text and its href.
func TestAFindOverTheWholeTextOfALinkWrittenAsItsOwnTextWritesTheNewLink(t *testing.T) {
	t.Parallel()
	actor := model.Actor{Kind: "session", ID: "session-0123456789abcdef"}
	for _, test := range []struct {
		name, markdown, find, with, want string
		// link is the text of the one link the document then holds, and href where it goes.
		link, href string
	}{
		{
			name: "a bare URL", markdown: "See https://a.example/docs/1 for it.\n", find: "https://a.example/docs/1", with: "https://a.example/docs/2",
			want: "See https://a.example/docs/2 for it.\n", link: "https://a.example/docs/2", href: "https://a.example/docs/2",
		},
		{
			name: "an autolink", markdown: "See <https://a.example/docs/1> for it.\n", find: "https://a.example/docs/1", with: "https://b.example/docs/1",
			want: "See https://b.example/docs/1 for it.\n", link: "https://b.example/docs/1", href: "https://b.example/docs/1",
		},
		{
			name: "a www link", markdown: "See www.example.com/docs for it.\n", find: "www.example.com/docs", with: "www.sample.com/docs",
			want: "See www.sample.com/docs for it.\n", link: "www.sample.com/docs", href: "http://www.sample.com/docs",
		},
		{
			name: "an email address", markdown: "Mail ada@example.com now.\n", find: "ada@example.com", with: "bob@example.com",
			want: "Mail [bob@example.com](mailto:bob@example.com) now.\n", link: "bob@example.com", href: "mailto:bob@example.com",
		},
		{
			name: "an email address and the text before it", markdown: "Mail ada@example.com now.\n", find: "Mail ada@example.com", with: "Write bob@example.com",
			want: "Write [bob@example.com](mailto:bob@example.com) now.\n", link: "bob@example.com", href: "mailto:bob@example.com",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			service, artifactID := newTestService(t)
			seedServiceText(t, service, artifactID, test.markdown)
			if _, err := joinedApplyOps(service, artifactID, []model.EditOp{{Op: "replace", Find: test.find, With: test.with}}, actor, nil); err != nil {
				t.Fatalf("replace %q with %q in %q: %v, want it taken", test.find, test.with, test.markdown, err)
			}
			requireDocument(t, service, artifactID, test.want, fmt.Sprintf("replace %q with %q in %q", test.find, test.with, test.markdown))
			var links []string
			pmdoc.Walk(liveTree(t, service, artifactID), func(node *pmdoc.Node) bool {
				for _, mark := range node.Marks {
					if mark.Type == "link" {
						links = append(links, fmt.Sprintf("%q to %v", node.Text, mark.Attrs["href"]))
					}
				}
				return true
			})
			if want := fmt.Sprintf("%q to %s", test.link, test.href); len(links) != 1 || links[0] != want {
				t.Fatalf("replace %q with %q in %q leaves the links %v, want one, %s", test.find, test.with, test.markdown, links, want)
			}
		})
	}
}

type documentLink struct {
	text, href, title string
	span              pmdoc.Range
}

type linkIdentity struct {
	text, href, title string
}

// documentLinks collects every link span in tree with its rendered text, URL, title and
// ProseMirror range, grouping adjacent runs under the same link mark as one link.
func documentLinks(tree *pmdoc.Node) []documentLink {
	var links []documentLink
	var walk func(node *pmdoc.Node, pos int)
	walk = func(node *pmdoc.Node, pos int) {
		if node == nil || node.Type == "text" {
			return
		}
		childPos := pos + 1
		if node.Type == "doc" {
			childPos = pos
		}
		if node.Type == "paragraph" || node.Type == "heading" {
			children := node.Children
			for index := 0; index < len(children); {
				first, from := index, childPos
				var href, title string
				hasLink := false
				for _, mark := range children[index].Marks {
					if mark.Type == "link" {
						href, _ = mark.Attrs["href"].(string)
						title, _ = mark.Attrs["title"].(string)
						hasLink = true
						break
					}
				}
				childPos += pmdoc.Size(children[index])
				index++
				if !hasLink {
					continue
				}
				for index < len(children) {
					same := false
					for _, mark := range children[index].Marks {
						if mark.Type == "link" {
							nextHref, _ := mark.Attrs["href"].(string)
							nextTitle, _ := mark.Attrs["title"].(string)
							same = nextHref == href && nextTitle == title
							break
						}
					}
					if !same {
						break
					}
					childPos += pmdoc.Size(children[index])
					index++
				}
				links = append(links, documentLink{
					text:  pmdoc.TextContent(&pmdoc.Node{Type: "paragraph", Children: children[first:index]}),
					href:  href,
					title: title,
					span:  pmdoc.Range{From: from, To: childPos},
				})
			}
			return
		}
		for _, child := range node.Children {
			walk(child, childPos)
			childPos += pmdoc.Size(child)
		}
	}
	walk(tree, 0)
	return links
}

// Every find a FIND_CROSSES_SPAN refusal names across the tables of this file is taken when sent
// back with the same operation, writes no character reference where the document before held none,
// spells as it is any link the refused find spelled with another URL or title that the edit removes
// whole, and keeps every link lying wholly outside the named find's match with its own text, URL
// and title.
func TestEveryFindARefusalNamesIsTakenWithNoCharacterReferenceAndKeepsUnnamedLinks(t *testing.T) {
	t.Parallel()
	type row struct {
		name, markdown, op, find, with string
		occurrence                     *int
	}
	var rows []row
	for _, tc := range refusedFindCases() {
		if tc.takes != "" {
			continue
		}
		with := tc.with
		if with == "" && tc.op == "replace" && !tc.empty {
			with = "NEW"
		}
		rows = append(rows, row{
			name:       "refusedFind/" + tc.op + " of " + tc.shape + ", " + tc.name,
			markdown:   tc.markdown,
			op:         tc.op,
			find:       tc.find,
			with:       with,
			occurrence: tc.occurrence,
		})
	}
	for _, tc := range cutLinkWrittenAsItsTextCases() {
		if tc.takes != "" {
			continue
		}
		rows = append(rows, row{
			name:     "cutLink/" + tc.op + " " + tc.name,
			markdown: tc.markdown,
			op:       tc.op,
			find:     tc.find,
			with:     tc.with,
		})
	}

	actor := model.Actor{Kind: "session", ID: "session-0123456789abcdef"}
	checked, skipped, ran := 0, 0, 0
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			edit := func(find string, occurrence *int) []model.EditOp {
				if tc.op == "delete" {
					return []model.EditOp{{Op: "delete", Find: find, Occurrence: occurrence}}
				}
				return []model.EditOp{{Op: "replace", Find: find, With: tc.with, Occurrence: occurrence}}
			}
			service, artifactID := newTestService(t)
			ran++
			seedServiceText(t, service, artifactID, tc.markdown)
			beforeText, err := service.Text(context.Background(), artifactID)
			if err != nil {
				t.Fatalf("read document before: %v", err)
			}
			beforeTree := liveTree(t, service, artifactID)
			_, err = joinedApplyOps(service, artifactID, edit(tc.find, tc.occurrence), actor, nil)
			var crossed *ErrFindCrossesSpan
			if !errors.As(err, &crossed) {
				t.Fatalf("%s %q in %q = %v, want *ErrFindCrossesSpan", tc.op, tc.find, tc.markdown, err)
			}
			if crossed.Own.Quote == "" {
				skipped++
				return
			}
			checked++

			beforeBatch := newBatchTree(beforeTree)
			origRange, origSpelled, origByMarker, err := resolveEditQuote(beforeBatch, "find", tc.find, tc.occurrence)
			if err != nil {
				t.Fatalf("resolve refused find %q in %q: %v", tc.find, tc.markdown, err)
			}
			origAt, _ := pmdoc.ContainingTextblock(beforeTree, origRange.From)
			origRemoved := removedText(origAt, origRange, tc.op == "replace", origByMarker)
			if tc.op == "replace" {
				if read, err := readReplacementWith(beforeBatch, origAt, origRange, edit(tc.find, tc.occurrence)[0], origByMarker); err == nil && read.blocks {
					if beside, err := blockReplacementRemoves(origAt, origRange); err == nil {
						origRemoved = beside
					}
				}
			}
			matchRange, ownSpelled, ownByMarker, err := resolveEditQuote(beforeBatch, "find", crossed.Own.Quote, crossed.Own.Occurrence)
			if err != nil {
				t.Fatalf("resolve named find %+v in %q: %v", crossed.Own, tc.markdown, err)
			}
			if another, found := origAt.AnotherLink(origRange, origRemoved, origSpelled); found {
				matchRemoved := removedText(origAt, matchRange, tc.op == "replace", ownByMarker)
				if tc.op == "replace" {
					if read, err := readReplacementWith(beforeBatch, origAt, matchRange, edit(crossed.Own.Quote, crossed.Own.Occurrence)[0], ownByMarker); err == nil && read.blocks {
						if beside, err := blockReplacementRemoves(origAt, matchRange); err == nil {
							matchRemoved = beside
						}
					}
				}
				if _, stillAnother := origAt.AnotherLink(matchRange, matchRemoved, ownSpelled); stillAnother {
					t.Errorf("%s named find %+v (from %q) in %q still spells link %q with another URL or title", tc.op, crossed.Own, tc.find, tc.markdown, another.Text)
				} else if another.Range.From <= matchRange.From && matchRange.To <= another.Range.To {
					if remaining := pmdoc.WithoutWholeLinkWrittenAsItsText(beforeTree, pmdoc.WithoutQuotedMarkup([]pmdoc.Mark{another.Mark}, ownSpelled), matchRange); len(remaining) > 0 {
						t.Errorf("%s named find %+v (from %q) in %q does not spell link %q as it is", tc.op, crossed.Own, tc.find, tc.markdown, another.Text)
					}
				} else if span, crossing := origAt.CrossedSpan(matchRange, matchRemoved, ownSpelled, &pmdoc.Written{}); crossing != pmdoc.CrossesNoSpan && span.Range == another.Range {
					t.Errorf("%s named find %+v (from %q) in %q does not spell link %q as it is (%v)", tc.op, crossed.Own, tc.find, tc.markdown, another.Text, crossing)
				}
			}
			outsideBefore := make(map[linkIdentity]int)
			for _, link := range documentLinks(beforeTree) {
				if link.span.To <= matchRange.From || link.span.From >= matchRange.To {
					outsideBefore[linkIdentity{text: link.text, href: link.href, title: link.title}]++
				}
			}

			if _, err := joinedApplyOps(service, artifactID, edit(crossed.Own.Quote, crossed.Own.Occurrence), actor, nil); err != nil {
				t.Fatalf("%s named find %+v (from %q) in %q: %v, want it taken", tc.op, crossed.Own, tc.find, tc.markdown, err)
			}
			afterText, err := service.Text(context.Background(), artifactID)
			if err != nil {
				t.Fatalf("read document after: %v", err)
			}
			if !strings.Contains(beforeText, "&#") && strings.Contains(afterText, "&#") {
				t.Errorf("%s named find %+v (from %q) in %q wrote character reference:\n%s", tc.op, crossed.Own, tc.find, tc.markdown, afterText)
			}
			afterCounts := make(map[linkIdentity]int)
			for _, link := range documentLinks(liveTree(t, service, artifactID)) {
				afterCounts[linkIdentity{text: link.text, href: link.href, title: link.title}]++
			}
			for key, want := range outsideBefore {
				if got := afterCounts[key]; got < want {
					t.Errorf("%s named find %+v (from %q) in %q lost unnamed link %+v: have %d, want at least %d\nafter:\n%s",
						tc.op, crossed.Own, tc.find, tc.markdown, key, got, want, afterText)
				}
			}
		})
	}
	// A row whose service needs the database skips without it, and then checks nothing.
	if ran > 0 && checked == 0 {
		t.Fatalf("checked 0 named finds of %d rows run (%d skipped)", ran, skipped)
	}
	t.Logf("checked %d named finds, skipped %d refusals naming no find", checked, skipped)
}
