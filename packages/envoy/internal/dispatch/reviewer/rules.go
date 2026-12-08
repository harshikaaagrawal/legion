package reviewer

import (
	"cmp"
	"embed"
	"fmt"
	"slices"
	"strings"
	"text/template"
	"unicode/utf8"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/writingcheck/plainwords"
)

// RuleSet is one set of rules a call applies (DISPATCH_REVIEWER_RULES).
type RuleSet string

// The rule sets.
const (
	// RuleNoslop is ce-noslop's tests, its pattern catalog and its terminology: skills/plain-words
	// without the six phrases (plainwords).
	RuleNoslop RuleSet = "noslop"
	// RulePhrases is the six phrase shapes skills/plain-words tells agents to stop: the last
	// section of that skill.
	RulePhrases RuleSet = "phrases"
	// RuleReaderWords is each use of a word the reader asked about before, unless the text
	// defines it (Record.ReaderWords).
	RuleReaderWords RuleSet = "reader_words"
	// RuleAskParts is an ask's five parts: the decision, why it is needed now, the facts, a
	// recommendation, and what each option causes. It applies to an ask and a decision block.
	RuleAskParts RuleSet = "ask_parts"
)

// AllRuleSets is every rule set, in the order DISPATCH_REVIEWER_RULES's description names them.
var AllRuleSets = []RuleSet{RuleNoslop, RulePhrases, RuleReaderWords, RuleAskParts}

// DefaultRules are the rule sets DISPATCH_REVIEWER_RULES names unset: cmd/dispatch's default.
var DefaultRules = []RuleSet{RuleNoslop, RulePhrases, RuleReaderWords, RuleAskParts}

// phrasesHeading is the heading of skills/plain-words' section of the six phrases.
const phrasesHeading = "## The phrases to stop"

// noslopText and phrasesText are skills/plain-words split into the two rule sets: ce-noslop's
// SKILL.md body with its pattern catalog and its terminology, and the table of the six phrases.
var noslopText, phrasesText = splitSkill(plainwords.Skill)

// splitSkill is skill, SKILL.md after its frontmatter, as the noslop rule set's text, with
// plainwords' two references after it, and the text of the six phrases' section. A skill with
// no such section is noslop's whole.
func splitSkill(skill string) (noslop, phrases string) {
	before, rest, found := strings.Cut(skill, "\n"+phrasesHeading+"\n")
	if !found {
		return strings.TrimSpace(skill) + "\n\n" + plainwords.Patterns + "\n" + plainwords.Terminology, ""
	}
	section, after, more := strings.Cut(rest, "\n## ")
	noslop = strings.TrimSpace(before)
	if more {
		noslop += "\n\n## " + strings.TrimSpace(after)
	}
	return noslop + "\n\n" + strings.TrimSpace(plainwords.Patterns) + "\n\n" + strings.TrimSpace(plainwords.Terminology), strings.TrimSpace(section)
}

// prompts are the templates of every prompt this package sends.
//
//go:embed prompts/*.md
var promptFiles embed.FS

var prompts = template.Must(template.New("prompts").ParseFS(promptFiles, "prompts/*.md"))

// render is the template name filled from data.
func render(name string, data any) (string, error) {
	var b strings.Builder
	if err := prompts.ExecuteTemplate(&b, name, data); err != nil {
		return "", fmt.Errorf("reviewer: fill the %s prompt: %w", name, err)
	}
	return strings.TrimSpace(b.String()) + "\n", nil
}

// promptData is what a system prompt is filled from.
type promptData struct {
	// Kind is the text's kind as a reader says it.
	Kind string
	// On holds each rule set the call applies, by name.
	On map[string]bool
	// Ask, Block, Comment and Issue say what the text is, for the rules a rewrite keeps:
	// an ask or a decision block, a decision block, a comment, an issue.
	Ask, Block, Comment, Issue bool
	// Answer says the call reads the writer's answer, and Define that it defines words.
	Answer, Define bool
	// Noslop and Phrases are the texts of those two rule sets.
	Noslop, Phrases string
}

// kindNames are the kinds as a reader says them.
var kindNames = map[Kind]string{KindDecisionBlock: "decision block"}

// spoken is kind as a reader says it.
func (k Kind) spoken() string { return cmp.Or(kindNames[k], string(k)) }

// applies is the rule sets of rules that apply to a text of kind, each once, in AllRuleSets'
// order: ask_parts only to an ask or a decision block, and only to a call that writes one.
func applies(rules []RuleSet, kind Kind, define bool) []RuleSet {
	var on []RuleSet
	for _, set := range AllRuleSets {
		if !slices.Contains(rules, set) || (set == RuleAskParts && (!kind.asks() || define)) {
			continue
		}
		on = append(on, set)
	}
	return on
}

// prepared is a call's system prompt and its user message.
type prepared struct {
	system, input string
}

// systemPrompt is the data of the system prompt for a text of kind by rules, with the rule sets
// of rules that apply to it on: answer says the call reads the writer's answer, and define that
// it defines words.
func systemPrompt(rules []RuleSet, kind Kind, answer, define bool) promptData {
	data := promptData{
		Kind: kind.spoken(), On: map[string]bool{},
		Ask: kind.asks(), Block: kind == KindDecisionBlock, Comment: kind == KindComment, Issue: kind == KindIssue,
		Answer: answer, Define: define,
		Noslop: noslopText, Phrases: phrasesText,
	}
	for _, set := range applies(rules, kind, define) {
		data.On[string(set)] = true
	}
	return data
}

// prepare builds the call named prompt about record: its system prompt by the rule sets of rules
// that apply, and the user message with the parts of x the call reads.
func prepare(prompt string, rules []RuleSet, record Record, x extra) (prepared, error) {
	data := systemPrompt(rules, record.Text.Kind, x.answer != "", x.words != nil)
	x.readerWords = data.On[string(RuleReaderWords)]
	system, err := render(prompt, data)
	if err != nil {
		return prepared{}, err
	}
	return prepared{system: system, input: record.input(x)}, nil
}

// LeastSystemPromptRunes is how many characters the shortest system prompt has that a call of one
// of purposes (PurposeRewrite, PurposeDefine, each the name of its prompt) sends by rules, for any
// kind of text (Kinds) and with no answer of the writer's, and 0 where purposes names none. Every
// such call is charged at least modelpace.Charge of it and the call's reply bound, so
// cmd/dispatch refuses a model group's minute's quota that is not more than that charge of the
// calls the group makes.
func LeastSystemPromptRunes(rules []RuleSet, purposes ...string) (int, error) {
	least := -1
	for _, kind := range Kinds {
		for _, purpose := range purposes {
			system, err := render(purpose, systemPrompt(rules, kind, false, purpose == PurposeDefine))
			if err != nil {
				return 0, err
			}
			if n := utf8.RuneCountInString(system); least < 0 || n < least {
				least = n
			}
		}
	}
	return max(least, 0), nil
}

// OptionWords is options as a model call reads and writes them: each option's label and
// description, with no id, and an empty list where there are none, so JSON shows [] and never
// null. An option's id is the server's, not the text's: the ask's row holds none, the part index
// gives each option one on a read (refs.AskPartIDs), and an edit that rewords an option in its
// place keeps it (itemblocks.Align). So a rewrite keeps an ask's options by their labels, their
// number and their order (Preserve), and no model reads or writes an id.
func OptionWords(options []model.AskOption) []model.AskOption {
	words := make([]model.AskOption, len(options))
	for i, option := range options {
		words[i] = model.AskOption{Label: option.Label, Description: option.Description}
	}
	return words
}
