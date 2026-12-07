package tables

import (
	"strings"
	"testing"
	"testing/fstest"
)

func moduleFixture() fstest.MapFS {
	return fstest.MapFS{
		ArchitectureDir + "/dispatch-server.md": {Data: []byte("---\ntitle: Dispatch\n---\nDispatch.\n")},
	}
}

func putNote(repo fstest.MapFS, name, parent string, claims ...string) {
	body := "---\nparent: " + parent + "\npaths:\n"
	for _, name := range claims {
		body += "  - '" + name + "'\n"
	}
	repo[ArchitectureDir+"/"+name+".md"] = &fstest.MapFile{Data: []byte(body + "---\nA note.\n")}
}

func TestTheMostSpecificClaimWins(t *testing.T) {
	const literal = "code/route_api_v2_issues_{key}_claim+put.go"
	const brackets = `code/route_[key]?*.go`
	repo := moduleFixture()
	putNote(repo, "dispatch-alpha", "dispatch-server", "code")
	putNote(repo, "alpha-child", "dispatch-alpha")
	putNote(repo, "alpha-grandchild", "alpha-child", "distant")
	putNote(repo, "dispatch-beta", "dispatch-server", "code/deep", "code/glob*.go", literal, brackets, "code/cistore/read.go")
	for _, name := range []string{literal, brackets, "distant/pkg/main.go", "code/deep/main.go", "code/cistore/read.go", "code/cistore/write.go", "code/route_kx.go", "code/globbed.go"} {
		repo[name] = &fstest.MapFile{}
	}
	set, err := ReadModules(repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, module string }{
		{"distant/pkg", "alpha"},
		{"code/deep", "beta"},
		{"code/globbed.go", "beta"},
		{literal, "beta"},
		{brackets, "beta"},
		{"code/route_kx.go", "alpha"},
		{"code/cistore/read.go", "beta"},
		{"code/cistore/write.go", "alpha"},
		{"code/any.go", "alpha"},
		{"code-other/any.go", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := set.ModuleOf(tc.name)
			if err != nil || got != tc.module {
				t.Errorf("ModuleOf(%q) = %q, %v, want %q", tc.name, got, err, tc.module)
			}
		})
	}

	t.Run("overlapping file globs", func(t *testing.T) {
		putNote(repo, "dispatch-gamma", "dispatch-server", "code/*bed.go")
		set, err := ReadModules(repo)
		if err != nil {
			t.Fatal(err)
		}
		_, err = set.ModuleOf("code/globbed.go")
		if err == nil || !strings.Contains(err.Error(), "dispatch-beta.md") || !strings.Contains(err.Error(), "dispatch-gamma.md") {
			t.Errorf("ModuleOf: got %v, want both conflicting notes", err)
		}
	})

	t.Run("same claim in two notes", func(t *testing.T) {
		putNote(repo, "dispatch-gamma", "dispatch-server", "code/deep")
		_, err := ReadModules(repo)
		if err == nil || !strings.Contains(err.Error(), "dispatch-beta.md") || !strings.Contains(err.Error(), "dispatch-gamma.md") {
			t.Errorf("ReadModules: got %v, want both conflicting notes", err)
		}
	})

	claimRulesOfTheOrder(t)
}
