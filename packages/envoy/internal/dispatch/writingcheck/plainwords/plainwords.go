// Package plainwords is the text of the plain-words rules agents write by:
// ce-noslop's tests, its pattern catalog and its terminology, and the six phrases it tells agents
// to stop. Rewrite's and Define's prompts (internal/dispatch/reviewer) hold these rules.
//
// The text is embedded from skill/, since a Go embed cannot read a file outside its module:
// ce-noslop's SKILL.md (EveryInc/compound-engineering-plugin, skills/ce-noslop at ee46dde75a40)
// with the six phrases below it, its two references and its MIT license (skill/LICENSE), which
// the image's third-party notices carry.
package plainwords

import (
	_ "embed"
	"strings"
)

// skillFile is the skill's SKILL.md whole, its frontmatter included.
//
//go:embed skill/SKILL.md
var skillFile string

// Patterns is the skill's references/patterns.md: ce-noslop's catalog of the patterns that mark
// a text as an agent's, each with its fix.
//
//go:embed skill/references/patterns.md
var Patterns string

// Terminology is the skill's references/terminology.md: how to choose the words of a sentence.
//
//go:embed skill/references/terminology.md
var Terminology string

// Skill is SKILL.md after its frontmatter: ce-noslop's modes, register and tests, then the six
// phrases it tells agents to stop.
var Skill = withoutFrontmatter(skillFile)

// withoutFrontmatter is text after its leading `---` frontmatter block and the blank lines that
// follow it; text with no such block is answered whole.
func withoutFrontmatter(text string) string {
	rest, found := strings.CutPrefix(text, "---\n")
	if !found {
		return text
	}
	_, body, found := strings.Cut(rest, "\n---\n")
	if !found {
		return text
	}
	return strings.TrimLeft(body, "\n")
}
