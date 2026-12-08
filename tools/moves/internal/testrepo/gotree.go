package testrepo

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CheckoutTree writes every file of tree, read through git in dir, into a new temporary directory
// through an index of its own, and returns the directory: a tree the carry computed, checked out
// for a build without touching any checkout's index or work tree.
func CheckoutTree(t testing.TB, dir, tree string) string {
	t.Helper()
	out := t.TempDir()
	index := filepath.Join(t.TempDir(), "index")
	for _, args := range [][]string{{"read-tree", tree}, {"checkout-index", "-a", "--prefix=" + out + "/"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_INDEX_FILE="+index)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
	}
	return out
}

// GoBuildVet runs go build ./... and then go vet ./... in the module at dir, with the local
// toolchain and no network, as legion-carry's own runs are pinned, and fails the test where
// either fails, naming the command and its output.
func GoBuildVet(t testing.TB, dir string) {
	t.Helper()
	for _, verb := range []string{"build", "vet"} {
		cmd := exec.Command("go", verb, "./...")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local", "GOPROXY=off", "GOSUMDB=off", "GOFLAGS=-mod=mod", "GOWORK=off")
		var output bytes.Buffer
		cmd.Stdout = &output
		cmd.Stderr = &output
		if err := cmd.Run(); err != nil {
			t.Fatalf("go %s ./...: %v\n%s", verb, err, output.String())
		}
	}
}

// Contains fails the test where content, named name in the failure, lacks any of wants.
func Contains(t testing.TB, name, content string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(content, want) {
			t.Fatalf("%s has no %q:\n%s", name, want, content)
		}
	}
}

// SameLines fails the test where got differs from want, naming each line of file that differs:
// its number, what it holds and what it should hold.
func SameLines(t testing.TB, file, got, want string) {
	t.Helper()
	gotLines, wantLines := strings.Split(got, "\n"), strings.Split(want, "\n")
	differs := false
	for i := range max(len(gotLines), len(wantLines)) {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			t.Errorf("line %d of %s is %q, want %q", i+1, file, g, w)
			differs = true
		}
	}
	if differs {
		t.Fatalf("%s reads\n%s", file, got)
	}
}
