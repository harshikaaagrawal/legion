package plainwords

import (
	"strings"
	"testing"
)

func TestTheRulesAreTheSkillsBodyAndItsReferences(t *testing.T) {
	if !strings.HasPrefix(Skill, "# Write without slop\n") {
		t.Fatalf("Skill starts %q, want SKILL.md's first heading after its frontmatter", Skill[:min(len(Skill), 60)])
	}
	if strings.Contains(Skill, "name: plain-words") {
		t.Fatal("Skill holds the frontmatter")
	}
	for _, want := range []string{
		"## The tests",
		"## The phrases to stop",
		"| land the change, land the PR |",
	} {
		if !strings.Contains(Skill, want) {
			t.Errorf("Skill does not hold %q", want)
		}
	}
	if !strings.HasPrefix(Patterns, "# Pattern catalog\n") || !strings.HasPrefix(Terminology, "# Terminology\n") {
		t.Fatalf("the references start %q and %q", Patterns[:min(len(Patterns), 30)], Terminology[:min(len(Terminology), 30)])
	}
}

func TestWithoutFrontmatter(t *testing.T) {
	for text, want := range map[string]string{
		"---\nname: x\n---\n\n# Body\n": "# Body\n",
		"# Body\n":                      "# Body\n",
		"---\nname: x\n# Body\n":        "---\nname: x\n# Body\n",
	} {
		if got := withoutFrontmatter(text); got != want {
			t.Errorf("withoutFrontmatter(%q) = %q, want %q", text, got, want)
		}
	}
}
