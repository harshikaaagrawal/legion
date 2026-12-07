package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

func TestRolePromptFilesResolveAgainstTheConfiguration(t *testing.T) {
	path := writeConfigFile(t, minimalFile+"role_prompt_files: {planner: planner.md, reviewer: reviewer.md}\n")
	for _, role := range []claim.Role{claim.RolePlanner, claim.RoleReviewer} {
		file := filepath.Join(filepath.Dir(path), string(role)+".md")
		if role == claim.RoleReviewer {
			if err := os.Symlink("reviewer-source.md", file); err != nil {
				t.Fatal(err)
			}
			file = filepath.Join(filepath.Dir(path), "reviewer-source.md")
		}
		if err := os.WriteFile(file, []byte("  Job text for the "+string(role)+".\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(t.TempDir())
	for _, load := range []func(string, func(string) string) (Config, error){Load, LoadForValidation} {
		cfg, err := load(path, noEnv)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.RolePromptFiles) != 2 {
			t.Fatalf("RolePromptFiles holds %d entries, want two", len(cfg.RolePromptFiles))
		}
		for _, role := range []claim.Role{claim.RolePlanner, claim.RoleReviewer} {
			file := cfg.RolePromptFiles[role]
			if got, want := file.PathShown(role), filepath.Join(filepath.Dir(path), string(role)+".md"); got != want {
				t.Errorf("the %s path is %q, want %q", role, got, want)
			}
			if got, err := file.Read(role); err != nil || string(got) != "Job text for the "+string(role)+"." {
				t.Errorf("read %s: %q, %v", role, got, err)
			}
		}
	}
}

func TestRolePromptFilePreservesAnAbsolutePathThroughASymlink(t *testing.T) {
	dir := t.TempDir()
	child := filepath.Join(dir, "target", "child")
	if err := os.MkdirAll(child, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(child, link); err != nil {
		t.Fatal(err)
	}
	absolute := link + "/../planner.md"
	const want = "Prompt beside the symlink target."
	for path, words := range map[string]string{
		filepath.Join(dir, "target", "planner.md"): want,
		filepath.Clean(absolute):                   "Different prompt at the lexically cleaned path.",
	} {
		if err := os.WriteFile(path, []byte(words), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	path := writeConfigFile(t, minimalFile+"role_prompt_files: {planner: "+strconv.Quote(absolute)+"}\n")
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	file := cfg.RolePromptFiles[claim.RolePlanner]
	if file.path != absolute {
		t.Fatalf("resolved path = %q, want the unchanged absolute path %q", file.path, absolute)
	}
	if words, err := file.Read(claim.RolePlanner); err != nil || string(words) != want {
		t.Fatalf("read = %q, %v, want %q", words, err, want)
	}
}

func TestRolePromptFileValidationRefusesFIFOWithoutAWriter(t *testing.T) {
	path := writeConfigFile(t, minimalFile+"role_prompt_files: {planner: planner.md}\n")
	if err := syscall.Mkfifo(filepath.Join(filepath.Dir(path), "planner.md"), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := LoadForValidation(path, noEnv)
		done <- err
	}()
	err := testwait.Receive(t, "refusal of a role prompt FIFO without a writer", done)
	if err == nil || !strings.Contains(err.Error(), "role_prompt_files.planner") ||
		!strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("LoadForValidation: %v, want a refusal naming the role and file type", err)
	}
}

func TestRolePromptFileRefusals(t *testing.T) {
	const token = "sk-ant" + "-api03-" + "madeUp0123456789"
	const allowed = "allowed roles: planner, implementer, tester, reviewer"
	for _, tc := range []struct {
		name, setting, want, reason string
	}{
		{"architect", "{architect: good.md}", "role_prompt_files.architect", "good.md does not name an allowed role"},
		{"merger", "{merger: good.md}", "role_prompt_files.merger", "good.md does not name an allowed role"},
		{"controller", "{controller: good.md}", "role_prompt_files.controller", "good.md does not name an allowed role"},
		{"unknown", "{ghost: good.md}", "role_prompt_files.ghost", "good.md does not name an allowed role"},
		{"token as role", "{" + token + ": good.md}", "under role_prompt_files", "does not name an allowed role"},
		{"token as path for unknown role", "{ghost: " + token + "}", "role_prompt_files.ghost", "does not name an allowed role"},
		{"empty", `{planner: ""}`, "role_prompt_files.planner", "must not name an empty path"},
		{"null", "{planner: null}", "role_prompt_files.planner", "must not name an empty path"},
		{"whitespace", `{planner: "  "}`, "role_prompt_files.planner", "must not name an empty path"},
		{"missing", "{reviewer: missing.md}", "role_prompt_files.reviewer", "missing.md could not be read"},
		{"token as missing path", "{reviewer: " + token + "}", "role_prompt_files.reviewer", "could not be read: it does not exist"},
		{"not a regular file", "{implementer: directory.md}", "role_prompt_files.implementer", "directory.md could not be read: not a regular file"},
		{"blank", "{tester: blank.md}", "role_prompt_files.tester", "blank.md is empty"},
		{"duplicate", "{planner: good.md, planner: missing.md}", "role_prompt_files", "names planner twice"},
		{"not a map", "[planner, good.md]", "role_prompt_files", "must be a mapping"},
		{"not one path", "{planner: [good.md]}", "role_prompt_files.planner", "must be a single file path string"},
		{"not a string", "{planner: true}", "role_prompt_files.planner", "must be a single file path string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfigFile(t, minimalFile+"role_prompt_files: "+tc.setting+"\n")
			dir := filepath.Dir(path)
			if err := os.WriteFile(filepath.Join(dir, "good.md"), []byte("Job text.\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "blank.md"), []byte(" \t\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			// A directory is not a regular file, even when the tests run as root.
			if err := os.Mkdir(filepath.Join(dir, "directory.md"), 0o700); err != nil {
				t.Fatal(err)
			}
			for _, load := range []struct {
				name string
				run  func(string, func(string) string) (Config, error)
			}{{"Load", Load}, {"LoadForValidation", LoadForValidation}} {
				_, err := load.run(path, noEnv)
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), tc.reason) ||
					!strings.Contains(err.Error(), allowed) || strings.Contains(err.Error(), token) {
					t.Errorf("%s: got %v, want %q, %q and %q with no credential-shaped input", load.name, err, tc.want, tc.reason, allowed)
				}
			}
		})
	}
}
