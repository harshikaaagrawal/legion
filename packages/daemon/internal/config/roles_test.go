package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/plan"
)

// rolesFile writes body after minimalFile as a legion.yaml and answers its path: a role's
// prompt_file resolves against that directory, and the loader reads no file it names.
func rolesFile(t *testing.T, body string) string {
	t.Helper()
	return writeConfigFile(t, minimalFile+body)
}

// `roles` defines a role of the deployment's own with its type, its prompt file (resolved against
// the file's directory), its model and its GitHub App, the review App where the file names none;
// the deployment holds it beside Legion's own roles. `owner`, the key of a task's owner, names no
// role of Legion's, and a type of `role_types` is a type a role may have.
func TestTheDeploymentsRolesAreReadAndRefused(t *testing.T) {
	path := rolesFile(t, "roles: {checker: {type: testing, prompt_file: checker.md, model: checker-model}}\n")
	cfg, err := Load(path, noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	checker := Role{Name: "checker", Type: plan.TypeTesting, PromptFile: filepath.Join(filepath.Dir(path), "checker.md"), Model: "checker-model", GitHubApp: "review"}
	if want := []Role{checker}; !reflect.DeepEqual(cfg.Roles, want) {
		t.Errorf("Roles = %+v, want %+v", cfg.Roles, want)
	}
	if got, ok := cfg.RoleOf("checker"); !ok || got != checker {
		t.Errorf("RoleOf(checker) = %+v, %v; want %+v, true", got, ok, checker)
	}
	if got, ok := cfg.RoleOf("ghost"); ok {
		t.Errorf("RoleOf(ghost) = %+v, true; want no role", got)
	}
	deployment := cfg.Deployment()
	if got, want := deployment.Roles["checker"], (plan.RoleDef{Name: "checker", Type: "testing"}); got != want {
		t.Errorf("Deployment().Roles[checker] = %+v, want %+v", got, want)
	}
	for name, builtin := range plan.BuiltinRoles() {
		if got := deployment.Roles[name]; got != builtin {
			t.Errorf("Deployment().Roles[%s] = %+v, want Legion's own %+v", name, got, builtin)
		}
	}
	if got, want := len(deployment.Roles), len(plan.BuiltinRoles())+1; got != want {
		t.Errorf("Deployment() holds %d roles, want %d", got, want)
	}

	cfg, err = Load(writeConfigFile(t, minimalFile), noEnv)
	if err != nil {
		t.Fatalf("Load without roles: %v", err)
	}
	if cfg.Roles != nil || cfg.RoleTypes != nil {
		t.Errorf("a file with no roles reads Roles %v and RoleTypes %v, want both nil", cfg.Roles, cfg.RoleTypes)
	}
	if got, want := cfg.Deployment(), (plan.Deployment{Roles: plan.BuiltinRoles()}); !reflect.DeepEqual(got, want) {
		t.Errorf("Deployment() of a file with no roles = %+v, want Legion's own roles %+v", got, want)
	}

	for _, tc := range []struct {
		name, body string
		want       []Role
		types      []plan.Type
	}{
		{name: "owner names no role of Legion's",
			body: "roles: {owner: {type: testing, prompt_file: owner.md}}\n",
			want: []Role{{Name: "owner", Type: plan.TypeTesting, PromptFile: "owner.md", GitHubApp: "review"}}},
		{name: "a type of role_types named after the role",
			body:  "roles: {audit: {type: security, prompt_file: audit.md, github_app: implement}}\nrole_types: [security]\n",
			want:  []Role{{Name: "audit", Type: "security", PromptFile: "audit.md", GitHubApp: "implement"}},
			types: []plan.Type{"security"}},
		{name: "a name of 32 characters",
			body: "roles: {a-role-name-of-thirty-two-letter: {type: review, prompt_file: long.md}}\n",
			want: []Role{{Name: "a-role-name-of-thirty-two-letter", Type: plan.TypeReview, PromptFile: "long.md", GitHubApp: "review"}}},
		{name: "a name of two words of 8 and 9 letters",
			body: "roles: {security-reviewers: {type: testing, prompt_file: reviewers.md}}\n",
			want: []Role{{Name: "security-reviewers", Type: plan.TypeTesting, PromptFile: "reviewers.md", GitHubApp: "review"}}},
		{name: "a type of role_types of two words of 8 and 9 letters",
			body: "role_types: [security-reviewers]\n", types: []plan.Type{"security-reviewers"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := rolesFile(t, tc.body)
			cfg, err := Load(path, noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			for i := range tc.want {
				tc.want[i].PromptFile = filepath.Join(filepath.Dir(path), tc.want[i].PromptFile)
			}
			if !reflect.DeepEqual(cfg.Roles, tc.want) {
				t.Errorf("Roles = %+v, want %+v", cfg.Roles, tc.want)
			}
			if !reflect.DeepEqual(cfg.RoleTypes, tc.types) {
				t.Errorf("RoleTypes = %v, want %v", cfg.RoleTypes, tc.types)
			}
		})
	}

	// The two words above written as one are a run of 17 letters, which holds no digit: the role
	// grammar refuses it for its run of 16 alone. It is joined at run time, so no line here holds it.
	letterRun := "security" + "reviewers"
	refusals := []struct{ name, body, want string }{
		{"not a mapping", "roles: [checker]\n",
			"roles must be a mapping of a role's name to its block, e.g. {checker: {type: testing, prompt_file: checker.md}}"},
		{"a block that is not a mapping", "roles: {checker: testing}\n",
			"roles.checker must be a mapping"},
		{"a name outside the grammar", "roles: {Checker: {type: testing, prompt_file: checker.md}}\n",
			"roles names a role at line 18 whose name is outside the role grammar: a role's name is " + roleGrammarWords},
		{"a name that starts with a digit", "roles: {2nd-check: {type: testing, prompt_file: checker.md}}\n",
			"roles names a role at line 18 whose name is outside the role grammar: a role's name is " + roleGrammarWords},
		{"a name of 33 characters", "roles: {a-role-name-of-thirty-three-chars: {type: testing, prompt_file: checker.md}}\n",
			"roles names a role at line 18 whose name is outside the role grammar: a role's name is " + roleGrammarWords},
		{"a name holding a token's run", "roles: {checker2025: {type: testing, prompt_file: checker.md}}\n",
			"roles names a role at line 18 whose name is outside the role grammar: a role's name is " + roleGrammarWords},
		{"a name holding a run of 16 letters", "roles: {" + letterRun + ": {type: testing, prompt_file: checker.md}}\n",
			"roles names a role at line 18 whose name is outside the role grammar: a role's name is " + roleGrammarWords},
		{"a role named twice", "roles: {checker: {type: testing, prompt_file: checker.md}, checker: {type: review, prompt_file: checker.md}}\n",
			"roles names checker twice"},
		{"a key the block does not take", "roles: {checker: {type: testing, prompt_file: checker.md, phase: step}}\n",
			"unknown key roles.checker.phase"},
		{"no type", "roles: {checker: {prompt_file: checker.md}}\n",
			"roles.checker.type is required: a role of the deployment has the type of its steps"},
		{"a type that is none of the five", "roles: {checker: {type: security, prompt_file: checker.md}}\n",
			"roles.checker.type is security, which is none of design, planning, implementation, testing, review and role_types"},
		{"a type outside the grammar", "roles: {checker: {type: Testing, prompt_file: checker.md}}\n",
			"roles.checker.type is outside the role grammar: a type is " + roleGrammarWords},
		{"no prompt_file", "roles: {checker: {type: testing, model: checker-model}}\n",
			"roles.checker.prompt_file is required: a role of the deployment starts with its own prompt"},
		{"an empty model", "roles: {checker: {type: testing, prompt_file: checker.md, model: \"\"}}\n",
			"roles.checker.model must not be empty"},
		{"a github_app of neither App", "roles: {checker: {type: testing, prompt_file: checker.md, github_app: merge}}\n",
			"roles.checker.github_app is merge, which is neither implement nor review"},
		{"role_types that is not a list", "role_types: security\n",
			"role_types must be an array of non-empty strings"},
		{"a type of role_types outside the grammar", "role_types: [Security]\n",
			"role_types entry 1 is outside the role grammar: a type is " + roleGrammarWords},
		{"a type of role_types that is one of the five", "role_types: [testing]\n",
			"role_types names testing, which is one of Legion's five types"},
		{"a type of role_types of 33 characters", "role_types: [security, a-type-name-of-thirty-three-chars]\n",
			"role_types entry 2 is outside the role grammar: a type is " + roleGrammarWords},
		{"a type of role_types holding a token's run", "role_types: [checker2025]\n",
			"role_types entry 1 is outside the role grammar: a type is " + roleGrammarWords},
		{"a type of role_types holding a run of 16 letters", "role_types: [security, " + letterRun + "]\n",
			"role_types entry 2 is outside the role grammar: a type is " + roleGrammarWords},
		{"a type named twice", "role_types: [security, security]\n",
			"role_types names security twice"},
	}
	for _, name := range []string{"architect", "planner", "implementer", "tester", "reviewer", "merger", "controller", "sub-owner", "acceptance"} {
		refusals = append(refusals, struct{ name, body, want string }{"the Legion name " + name,
			"roles: {" + name + ": {type: testing, prompt_file: checker.md}}\n",
			"roles." + name + " names a role of Legion's own: a deployment defines roles of its own names"})
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(rolesFile(t, tc.body), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load = %v, want %q", err, tc.want)
			}
		})
	}

	// The loader reads no role's prompt file, as it reads no hook's: boot does (ReadRolePrompt), so
	// a role whose file is missing loads, with the path resolved beside the file.
	t.Run("a prompt_file no one wrote", func(t *testing.T) {
		path := rolesFile(t, "roles: {checker: {type: testing, prompt_file: missing.md}}\n")
		cfg, err := Load(path, noEnv)
		if err != nil {
			t.Fatalf("Load: %v, want the file loaded: the loader reads no prompt file", err)
		}
		if got, want := cfg.Roles[0].PromptFile, filepath.Join(filepath.Dir(path), "missing.md"); got != want {
			t.Errorf("prompt_file = %q, want %q", got, want)
		}
	})
}

// A role's name is never the name Legion gives a second or later agent of another role
// (claim.NumberedAgentName), whether that role is Legion's or the deployment's, defined before it
// or after it in the file, and in the form whose role is cut so that the name holds 32 bytes: an
// agent of each role would hold one claim token, and so one slot and one session. The control is a
// file of names that only look numbered or hold another role's name, each taken beside the role it
// resembles.
func TestARoleNamedAsAnotherRolesNumberedAgentIsRefused(t *testing.T) {
	t.Parallel()
	role := func(name string) string { return name + ": {type: testing, prompt_file: checker.md}" }
	refused := func(name, of string) string {
		return "roles." + name + " is the name Legion gives a second or later agent of the role " + of +
			", so an agent of each role would hold one claim: give the role another name"
	}
	long := "a-role-name-of-thirty-two-letter"
	for _, tc := range []struct{ name, roles, want string }{
		{"a second agent of Legion's planner", role("planner-2"), refused("planner-2", "planner")},
		{"a twelfth agent of Legion's implementer", role("implementer-12"), refused("implementer-12", "implementer")},
		{"a second agent of a role defined before it", role("checker") + ", " + role("checker-2"), refused("checker-2", "checker")},
		{"a third agent of a role defined after it", role("checker-3") + ", " + role("checker"), refused("checker-3", "checker")},
		{"a second agent of a role of 32 characters, the role cut", role(long) + ", " + role(long[:30]+"-2"), refused(long[:30]+"-2", long)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(rolesFile(t, "roles: {"+tc.roles+"}\n"), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load = %v, want %q", err, tc.want)
			}
		})
	}

	names := []string{"checker", "security-reviewer", "planner2", "code-checker", "checker-1", "planner-02", "reviewer-two"}
	blocks := make([]string, len(names))
	for i, name := range names {
		blocks[i] = role(name)
	}
	cfg, err := Load(rolesFile(t, "roles: {"+strings.Join(blocks, ", ")+"}\n"), noEnv)
	if err != nil {
		t.Fatalf("Load of names no agent of another role takes: %v", err)
	}
	got := make([]string, len(cfg.Roles))
	for i, r := range cfg.Roles {
		got[i] = string(r.Name)
	}
	if !reflect.DeepEqual(got, names) {
		t.Errorf("Roles = %v, want %v", got, names)
	}
}

// Boot reads a role's prompt_file (ReadRolePrompt) with the reader of a hook's (readPromptFile)
// and refuses one that is missing or blank as it refuses a hook's, naming the key
// `roles.<name>.prompt_file`, with the path and the read's error where the file writes
// prompt_file in a path's shape (`prompts/missing.md`), and the key and why alone otherwise
// (`Prompts/Missing.md`); a file that holds words is read without the whitespace around them.
func TestReadRolePromptReadsAndRefusesAsAHooksIsRead(t *testing.T) {
	for _, tc := range []struct {
		name, promptFile, contents string
		write                      bool
		want                       func(path string) string
	}{
		{name: "words", promptFile: "prompts/checker.md", contents: "\nYou check the change.\n\n", write: true},
		{name: "a missing file named in a path's shape", promptFile: "prompts/missing.md",
			want: func(path string) string {
				return "roles.checker.prompt_file " + path + " could not be read: open " + path + ": no such file or directory"
			}},
		{name: "a missing file named in no path's shape", promptFile: "Prompts/Missing.md",
			want: func(string) string {
				return "roles.checker.prompt_file names a file that could not be read: it does not exist"
			}},
		{name: "a blank file named in a path's shape", promptFile: "prompts/blank.md", contents: " \n", write: true,
			want: func(path string) string { return "roles.checker.prompt_file " + path + " is empty" }},
		{name: "a blank file named in no path's shape", promptFile: "Prompts/Blank.md", contents: " \n", write: true,
			want: func(string) string { return "roles.checker.prompt_file names a file that is empty" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := rolesFile(t, "roles: {checker: {type: testing, prompt_file: "+tc.promptFile+"}}\n")
			path := filepath.Join(filepath.Dir(config), tc.promptFile)
			if tc.write {
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(tc.contents), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := Load(config, noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			words, err := ReadRolePrompt(cfg.Roles[0])
			if tc.want == nil {
				if err != nil || string(words) != "You check the change." {
					t.Fatalf("ReadRolePrompt = %q, %v; want the words without the whitespace around them", words, err)
				}
				return
			}
			if want := tc.want(path); err == nil || err.Error() != want {
				t.Fatalf("ReadRolePrompt = %v, want %q", err, want)
			}
		})
	}
}

// A role of the type review acts as the review App: the account that reviews a change is never
// the one that wrote it, a review step's fail counts a review round, and GitHub refuses an
// approval from a pull request's author. So the loader refuses a review role that names the
// implement App, naming the role, the key and both Apps, and loads one that names the review App
// or none. A role of every other type, one of role_types among them, may act as either App.
func TestAReviewRoleActsAsTheReviewApp(t *testing.T) {
	_, err := Load(rolesFile(t, "roles: {critic: {type: review, prompt_file: critic.md, github_app: implement}}\n"), noEnv)
	if err == nil {
		t.Fatal("Load took a role of the type review acting as the implement App")
	}
	for _, word := range []string{"roles.critic", "github_app", RoleAppImplement, RoleAppReview} {
		if !strings.Contains(err.Error(), word) {
			t.Errorf("the refusal %q does not name %s", err, word)
		}
	}

	for _, tc := range []struct {
		name, block, rest, roleType, app string
	}{
		{"a review role that names no App", "{type: review, prompt_file: critic.md}", "", "review", RoleAppReview},
		{"a review role that names the review App", "{type: review, prompt_file: critic.md, github_app: review}", "", "review", RoleAppReview},
		{"a design role on the implement App", "{type: design, prompt_file: critic.md, github_app: implement}", "", "design", RoleAppImplement},
		{"a planning role on the implement App", "{type: planning, prompt_file: critic.md, github_app: implement}", "", "planning", RoleAppImplement},
		{"an implementation role on the implement App", "{type: implementation, prompt_file: critic.md, github_app: implement}", "", "implementation", RoleAppImplement},
		{"a testing role on the implement App", "{type: testing, prompt_file: critic.md, github_app: implement}", "", "testing", RoleAppImplement},
		{"a role of role_types on the implement App", "{type: security, prompt_file: critic.md, github_app: implement}", "role_types: [security]\n", "security", RoleAppImplement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(rolesFile(t, "roles: {critic: "+tc.block+"}\n"+tc.rest), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(cfg.Roles) != 1 || cfg.Roles[0].Type != plan.Type(tc.roleType) || cfg.Roles[0].GitHubApp != tc.app {
				t.Errorf("Roles = %+v, want the critic of the type %s on the %s App", cfg.Roles, tc.roleType, tc.app)
			}
		})
	}
}

// A role's model is one argument of the agent's command line, which the loader takes whatever
// token's run it holds (TestARolesModelIsOneArgumentOfTheAgentsCommandLine), so a token pasted
// where the model goes loads, and what prints it (`legion config check`'s line, the state's
// settings) prints ModelShown: the key
// `roles.<name>.model` in place of a model that holds a token's run in any case, and the model as
// written otherwise (`checker-model`). The rule is the token rule of the daemon's printing
// (tokenShaped), so of fakeTokens, each that holds a run (holdsFakeRun, read in lower case) is
// withheld, and the base64 one, whose runs are too short and hold no digit, is shown, as every
// reader of that rule shows it; a dated model's id (`claude-sonnet-4-5-20250929`) holds a run of 8
// digits and is withheld too.
func TestARolesModelHoldingATokenIsShownByItsKey(t *testing.T) {
	model := func(t *testing.T, model string) Role {
		t.Helper()
		cfg, err := Load(rolesFile(t, "roles: {checker: {type: testing, prompt_file: checker.md, model: "+model+"}}\n"), noEnv)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		return cfg.Roles[0]
	}
	for _, token := range fakeTokens() {
		t.Run(token.shape, func(t *testing.T) {
			role := model(t, token.text)
			if role.Model != token.text {
				t.Fatalf("Model = %q, want the model as the file writes it", role.Model)
			}
			want := token.text
			if holdsFakeRun(strings.ToLower(token.text)) {
				want = "roles.checker.model"
			}
			if got := role.ModelShown(); got != want {
				t.Errorf("ModelShown() = %q, want %q", got, want)
			}
		})
	}
	for written, want := range map[string]string{"checker-model": "checker-model", "claude-sonnet-4-5-20250929": "roles.checker.model"} {
		if got := model(t, written).ModelShown(); got != want {
			t.Errorf("ModelShown() of %s = %q, want %q", written, got, want)
		}
	}
}

// A role's model is one argument of the agent's command line, so the loader refuses one that
// begins with `-`, which the command would read as an option of its own (`--resume=x`), or holds
// white space, a control character, NUL among them, or a format character (U+202E, U+200B),
// naming the key alone and printing nothing of the value. A model that holds a token's run is no
// such fault: a dated model's id (`claude-sonnet-4-5-20250929`, 8 digits) loads, as `gpt-4o` does.
func TestARolesModelIsOneArgumentOfTheAgentsCommandLine(t *testing.T) {
	const want = "roles.checker.model begins with a hyphen or holds white space, a control character or a format character: a model is one argument of the agent's command line and is printed as written: a leading hyphen would make it an option, white space would split it, and a control or a format character would not print as written"
	for written, value := range map[string]string{
		"--resume=x": "--resume=x",
		"-x":         "-x",
		"a b":        "a b",
		`"a\tb"`:     "a\tb",
		`"a\0b"`:     "a\x00b",
		`"a\nb"`:     "a\nb",
		`"a\u202eb"`: "a\u202eb",
		`"a\u200bb"`: "a\u200bb",
	} {
		t.Run(written, func(t *testing.T) {
			_, err := Load(rolesFile(t, "roles: {checker: {type: testing, prompt_file: checker.md, model: "+written+"}}\n"), noEnv)
			if err == nil || err.Error() != want {
				t.Fatalf("Load = %v, want %q", err, want)
			}
			if strings.Contains(err.Error(), value) {
				t.Fatalf("the refusal %q prints the model as written", err)
			}
		})
	}
	for _, model := range []string{"claude-sonnet-4-5-20250929", "gpt-4o"} {
		cfg, err := Load(rolesFile(t, "roles: {checker: {type: testing, prompt_file: checker.md, model: "+model+"}}\n"), noEnv)
		if err != nil {
			t.Fatalf("Load of the model %s: %v", model, err)
		}
		if got := cfg.Roles[0].Model; got != model {
			t.Errorf("Model = %q, want %q", got, model)
		}
	}
}
