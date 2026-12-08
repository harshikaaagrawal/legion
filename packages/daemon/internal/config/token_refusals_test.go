package config

import (
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
)

// fakeToken is a made-up token of a real shape, none of them a credential: shape names it, and
// mixed is whether it holds an upper-case letter, a "_", a "/" or a "+", which no lower-case
// grammar (the role grammar, a DNS name's, a bucket's) takes.
type fakeToken struct {
	shape, text string
	mixed       bool
}

// fakeTokens are the tokens the tests of a refusal's text paste where a word, a name or a path
// goes: a 32-hex API key that starts with a letter, a short lower-case base36 token and a 40-hex
// token, each of lower case, and a `ghp_` token of 36 base62 characters, a 40-character base64
// token, an `sk-ant-api03-` token and a `glpat-` token of 20 characters, each of mixed case. The
// `glpat-` token, 26 characters of [A-Za-z0-9-], is the one of mixed case an owner takes
// (repositoryShape, 39 characters at most), and its run of letters and digits shows only in lower
// case, which tokenShaped reads too. Each prefix is joined at run time, as cmd/legion's
// ghFakeToken is, so the source holds no literal of a credential's shape for a leak check to stop.
func fakeTokens() []fakeToken {
	return []fakeToken{
		{shape: "32-hex", text: "deadbeefcafe0123456789abcdef0123"},
		{shape: "base36", text: "kq7zm2xw9rt4pvn8ys3lgj5"},
		{shape: "40-hex", text: "deadbeefcafe0123456789abcdef0123456789ab"},
		{shape: "ghp", text: "ghp" + "_" + "FAKE0tokenONLY1forTHE2configTESTS3xZ", mixed: true},
		{shape: "base64", text: "FAKEsecretKEY/forTHE+configTESTS/onlyAB1", mixed: true},
		{shape: "sk-ant", text: "sk-ant" + "-api03-" + strings.Repeat("Fake0Key_For0Config-Tests0Only-", 3) + "AA", mixed: true},
		{shape: "glpat", text: "glpat" + "-" + "FAKE0token1ONLYxTEST", mixed: true},
	}
}

// fakeHexRun and fakeAlphanumericRun are a token's two runs as the tests check their own fake
// tokens: a run of 8 or more hex digits, and a run of 10 or more letters and digits that holds a
// digit. They are written here, not read from the code under test, so a check of a fake token's
// shape holds whatever tokenShaped answers, and a test whose guard stops finding a run fails on
// its rows, never on its fixture.
var (
	fakeHexRun          = regexp.MustCompile(`[0-9a-f]{8,}`)
	fakeAlphanumericRun = regexp.MustCompile(`[a-z0-9]{10,}`)
)

// holdsFakeRun reports whether text, as written, holds fakeHexRun or a fakeAlphanumericRun that
// holds a digit; a caller reads a token of mixed case in lower case by passing strings.ToLower of
// it.
func holdsFakeRun(text string) bool {
	if fakeHexRun.MatchString(text) {
		return true
	}
	return slices.ContainsFunc(fakeAlphanumericRun.FindAllString(text, -1), func(run string) bool {
		return strings.ContainsAny(run, "0123456789")
	})
}

// holdsNoPiece fails t when err's text holds any 8-character piece of token.
func holdsNoPiece(t *testing.T, err error, token string) {
	t.Helper()
	for i := 0; i+8 <= len(token); i++ {
		if strings.Contains(err.Error(), token[i:i+8]) {
			t.Fatalf("the refusal %q holds %q of the token", err, token[i:i+8])
		}
	}
}

// A token pasted where a role's name or a type goes is named by its line, its place or its field,
// never as written. Two shapes fit the role grammar (claim.IsRoleName, `^[a-z][a-z0-9-]{0,31}$`): a
// 32-hex API key that starts with a letter, and a short lower-case base36 token; each reader
// refuses them for holding a token's run (tokenShaped). The others fall outside the grammar and
// hold no such run, so the grammar check is the only guard against them: a `ghp_` token of 36
// base62 characters, a 40-character base64 token, an `sk-ant-api03-` token and a `glpat-` token,
// each of mixed case, and a 40-hex token, which is longer than the grammar's 32 characters. Every
// reader of a role's name or a type is tried: the three role-keyed settings, a role `roles`
// defines, a role's type, `role_types`, a hook's `roles`, a project's `default_steps`, an
// experiment's `roles`, and a project's `production_check`, which takes the tester's name or `off`
// and names another word only when it has a key's shape (keyShape). A `default_steps` entry is
// judged before it is parsed as a step, so an entry no step's grammar takes (a 32-hex key that
// starts with a digit, or a role and a token in one entry) is named by its number too. The control
// is a role of the grammar that no token is (`ghost`), named as written by the check across keys.
//
// It reads the refusal's text for each 8-character piece of the token, not whether a guard ran or
// which error was returned. The leak this test exists for was a guard that ran, on a path the
// printer had already passed: a check that a guard was called would have passed then too. Keep it
// on the text whatever the readers become.
func TestATokenThatFitsTheRoleGrammarIsNeverPrinted(t *testing.T) {
	for _, token := range fakeTokens() {
		if token.mixed && holdsFakeRun(token.text) {
			t.Fatalf("the token %.7s… holds a token's run, so it does not show that the grammar refuses a token tokenShaped misses", token.text)
		}
	}
	hookOf := func(role string) string {
		return "hooks: [{name: nudge, on: work_back, every: 1, roles: [" + role + "], prompt: Look again.}]\n"
	}
	stepsOf := func(role string) string {
		return strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO: {default_steps: [implementer, "+role+"]}\n", 1)
	}
	for _, token := range fakeTokens() {
		// The first line after minimalFile is line 18; the line of the DEMO project is line 7.
		for name, reader := range map[string]struct{ body, place string }{
			"worker_backends":             {minimalFile + "worker_backends: {" + token.text + ": omp}\n", " at line 18 "},
			"role_config_files":           {minimalFile + "role_config_files: {" + token.text + ": [/etc/a.yml]}\n", " at line 18 "},
			"worker_stall_backstop_hours": {minimalFile + "worker_stall_backstop_hours: {" + token.text + ": 6}\n", " at line 18 "},
			"roles":                       {minimalFile + "roles: {" + token.text + ": {type: testing, prompt_file: checker.md}}\n", " at line 18 "},
			"a role's type":               {minimalFile + "roles: {checker: {type: " + token.text + ", prompt_file: checker.md}}\n", "roles.checker.type "},
			"role_types":                  {minimalFile + "role_types: [security, " + token.text + "]\n", "role_types entry 2 "},
			"a hook's roles":              {minimalFile + hookOf(token.text), "hooks[0].roles entry 1 "},
			"default_steps":               {stepsOf(token.text), "projects.DEMO.default_steps entry 2 "},
			"an experiment's roles": {experimentsFile("{alpha: {roles: [implementer, "+token.text+"], variants: [{name: only}]}}", ""),
				"projects.DEMO.experiments.alpha.roles entry 2 "},
			"production_check": {productionCheckFile(token.text), "projects.DEMO.production_check at line 7 "},
		} {
			t.Run(name+"/"+token.shape, func(t *testing.T) {
				_, err := Load(writeConfigFile(t, reader.body), noEnv)
				if err == nil {
					t.Fatalf("Load took the token as a role's name or a type, want it refused")
				}
				if !strings.Contains(err.Error(), reader.place) {
					t.Fatalf("the refusal %q does not name %q", err, reader.place)
				}
				holdsNoPiece(t, err, token.text)
			})
		}
	}
	const digitToken = "0123456789abcdef0123456789abcdef"
	for name, entry := range map[string]string{
		"a 32-hex token that starts with a digit": digitToken,
		"a role and a token in one entry":         "implementer " + digitToken,
	} {
		t.Run("default_steps/"+name, func(t *testing.T) {
			_, err := Load(writeConfigFile(t, stepsOf(entry)), noEnv)
			if err == nil {
				t.Fatalf("Load took the entry %q, want it refused", entry)
			}
			if !strings.Contains(err.Error(), "default_steps entry 2 ") {
				t.Fatalf("the refusal %q names no entry 2", err)
			}
			holdsNoPiece(t, err, digitToken)
		})
	}
	want := `worker_backends names "ghost", which is not an issue role (architect, planner, implementer, tester, reviewer, merger)`
	if _, err := Load(rolesFile(t, "worker_backends: {ghost: omp}\n"), noEnv); err == nil || err.Error() != want {
		t.Fatalf("Load of a role of the grammar = %v, want it named as written: %q", err, want)
	}
}

// A token pasted where any other word, name or path goes is named by its line, its place or its
// field, never as written, as TestATokenThatFitsTheRoleGrammarIsNeverPrinted holds for a role's
// name: a word of a few a key takes (a hook's `on`, a backend, an experiment's `mode`, `unit` and a
// variant's `plan`, a role's `github_app`, `controller`, `runtime.tmux.take_over`, dispatch_url's
// scheme, a watched workflow's event), named as written only where it has a key's shape
// (shapelessWord); a word the reader holds to a pattern a token misses or fits (`project`, a Slack
// channel, a canary issue, a repository, the leak check's digest, a variant's name, a bucket, a
// ServiceAccount, a claim, a metadata member), named only where it has a key's shape; a
// repository, written where the reader takes one or as a name it already took (a list's entry
// twice, a rename's pair, two renames that cannot stand together), and an owner of a rename, each
// named only where it holds no token's run in any case; a watched workflow, named only where it
// has an entry's shape, whichever of its refusals the token meets, the token beside a repository
// or a file the reader refuses or beside an event it refuses for another fault; an
// exchange_audience that is the audience itself, named only where it has an audience's shape, a
// Workload Identity pool's among them only where the project before `.svc.id.goog` is a project
// id's, and a session database writer audience's only where its pool id and provider id hold no
// token's run, as a writer audience that a broker's token carries too is, and a broker audience
// that is the metadata's workload_pool, named only where the pool has an audience's shape; a word
// that is no move of a hook's `moves`, a name two hooks or two volumes carry, a mount's volume and
// a label named twice, each by its place; and a path that fits no grammar of its key (an overlay,
// an `instructions`, an NFS export, a mount path), never named. A key whose
// grammar takes a lower-case token as a name (a variant's name, a bucket, a ServiceAccount, a
// claim) is tried with the tokens of mixed case alone, which that
// grammar refuses; a row whose token stands where the reader takes a repository's name, an owner,
// a watched workflow's file, a writer audience's id or a Workload Identity pool's project is tried
// with the tokens that place takes (takes), of mixed case among them where it takes capitals,
// since any other is refused as no such value first, as the rows of parseRepository, of a watched
// workflow's form and of a metadata workload pool show. A repository's name, an owner and a
// workflow's file each take a token of mixed case whose token's run shows only in lower case (for
// an owner, the `glpat-` token alone), so each such row tries the case tokenShaped reads in lower
// case; the test fails where none does.
//
// It reads the refusal's text for each 8-character piece of the token, as its sibling does.
func TestATokenWhereAWordANameOrAPathGoesIsNeverPrinted(t *testing.T) {
	project := func(entry string) string {
		return strings.Replace(minimalFile, "  DEMO: {}\n", "  DEMO: {"+entry+"}\n", 1)
	}
	hooks := func(hooks string) string { return minimalFile + "hooks: [" + hooks + "]\n" }
	pod := func(lines string) string { return kubernetesFile + "    pod:\n" + lines }
	// asName, asOwner and asFile are the tokens GitHub serves as a repository's name and as an
	// owner, and a watched workflow takes as its file; asWriterID the tokens a writer audience
	// takes as its pool id and its provider id (ompsessions.ValidWriterAudience); asPool the
	// tokens metadata.workload_pool takes before `.svc.id.goog` (workloadPool).
	asName := ghrepo.IsName
	asOwner := func(token string) bool { return repositoryShape.MatchString(token + "/a") }
	asFile := func(token string) bool { return workflowFilePattern.MatchString(token + ".yaml") }
	asPool := func(token string) bool { return workloadPool.MatchString(token + ".svc.id.goog") }
	// Some token of mixed case whose token's run shows only in lower case fits each place below,
	// so its rows try what tokenShaped reads in any case. The check reads the token's runs with the
	// test's own patterns (holdsFakeRun), so a tokenShaped that stopped reading the lower case, or
	// that found no run, fails those rows, not this check.
	for place, takes := range map[string]func(string) bool{"a repository's name": asName, "an owner": asOwner, "a workflow's file": asFile} {
		if !slices.ContainsFunc(fakeTokens(), func(token fakeToken) bool {
			return token.mixed && takes(token.text) && !holdsFakeRun(token.text) && holdsFakeRun(strings.ToLower(token.text))
		}) {
			t.Fatalf("no token of mixed case whose token's run shows only in lower case fits %s, so no row tries one there", place)
		}
	}
	writerAudience := func(pool, provider string) string {
		return "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/" + pool + "/providers/" + provider
	}
	asWriterID := func(token string) bool { return ompsessions.ValidWriterAudience(writerAudience(token, token)) }
	// writerAudienceBeside is a session database whose writer_audience is writer and a broker whose
	// audience is brokerAudience.
	writerAudienceBeside := func(writer, brokerAudience string) string {
		return withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
			" impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com, writer_audience: \"" + writer + "\"}\n" +
			"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
			"      audience: \"" + brokerAudience + "\"\n")
	}
	// asExperimentName is the tokens an experiment's or a variant's name takes; asDNSName those a
	// ServiceAccount's or a claim's name takes; asLogin those a service account's email takes before
	// its "@"; asScheme those url.Parse takes as a URL's scheme. asVariable, asChannel and asIssue
	// are the tokens whose upper case (upper) a provider_keys variable, a Slack channel id after a
	// "C" and an issue key before "-7" take, each a grammar of capitals.
	asExperimentName := experimentNamePattern.MatchString
	asDNSName := func(token string) bool { return serviceAccountName("", token) == nil }
	asLogin := func(token string) bool {
		_, ok := ompsessions.ServiceAccountLogin(token + "@example-project.iam.gserviceaccount.com")
		return ok
	}
	asScheme := func(token string) bool {
		parsed, err := url.Parse(token + "://127.0.0.1:13370")
		return err == nil && parsed.Scheme == strings.ToLower(token)
	}
	upper := strings.ToUpper
	asVariable := func(token string) bool { return providerVarName.MatchString("AGENT_SECRETS_" + upper(token)) }
	asChannel := func(token string) bool { return slackChannelPattern.MatchString("C" + upper(token)) }
	asIssue := func(token string) bool { return claim.IsIssueKey(upper(token) + "-7") }
	// sessionLogin is a cloudsql-iam session database whose impersonate_service_account's name is
	// account and whose user is another login.
	sessionLogin := func(account string) string {
		return withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
			" impersonate_service_account: " + account + "@example-project.iam.gserviceaccount.com}\n")
	}
	// routeVolume is a pod volume named name, a ConfigMap projecting one item at path, mounted at
	// /etc/legion-route.
	routeVolume := func(name, path string) string {
		return pod("      volumes: [{name: " + name + ", config_map: {name: overlays, items: [{key: a, path: " + path + "}]}}]\n" +
			"      volume_mounts: [{volume: " + name + ", mount_path: /etc/legion-route}]\n")
	}
	for _, token := range fakeTokens() {
		// The first line after minimalFile is line 18; the line of the DEMO project is line 7.
		for name, reader := range map[string]struct {
			body, place string
			// kubernetes rows load as `legion config check` does: kubernetesFile's App keys are
			// commands that fail.
			kubernetes bool
			// mixedOnly rows are tried with the tokens of mixed case alone: the key's grammar
			// takes a lower-case token.
			mixedOnly bool
			// takes, where set, holds the tokens the row is tried with: the row's token stands
			// where the reader takes a repository's name, an owner, a file, a writer audience's id
			// or a Workload Identity pool's project (asName, asOwner, asFile, asWriterID, asPool).
			takes func(token string) bool
		}{
			"a hook's moves": {body: hooks("{name: nudge, on: work_back, every: 1, roles: [implementer], moves: [" + token.text + "], prompt: Look again.}"),
				place: "hooks[0].moves entry 1 "},
			"a role's github_app": {body: minimalFile + "roles: {checker: {type: testing, prompt_file: checker.md, github_app: " + token.text + "}}\n",
				place: "roles.checker.github_app at line 18 "},
			"a role's model": {body: minimalFile + "roles: {checker: {type: testing, prompt_file: checker.md, model: -" + token.text + "}}\n",
				place: "roles.checker.model begins with a hyphen or holds white space, a control character or a format character"},
			"a hook's name twice": {body: hooks("{name: " + token.text + ", on: work_back, every: 1, roles: [implementer], prompt: A.}, {name: " + token.text + ", on: work_back, every: 1, roles: [tester], prompt: B.}"),
				place: "hooks[1].name is the name hooks[0] already carries"},
			"a hook's on": {body: hooks("{name: nudge, on: " + token.text + ", every: 1, roles: [implementer], prompt: A.}"),
				place: "hooks[0].on at line 18 "},
			"worker_backends' backend": {body: minimalFile + "worker_backends: {implementer: " + token.text + "}\n",
				place: "worker_backends.implementer at line 18 "},
			"an experiment's mode": {body: experimentsFile("{alpha: {mode: "+token.text+", variants: [{name: only}, {name: other}]}}", ""),
				place: "projects.DEMO.experiments.alpha.mode at line 7 "},
			"an experiment's unit": {body: experimentsFile("{alpha: {unit: "+token.text+", variants: [{name: only}]}}", ""),
				place: "projects.DEMO.experiments.alpha.unit at line 7 "},
			"an experiment's on_variant": {body: experimentsFile("{alpha: {mode: on, on_variant: "+token.text+", variants: [{name: only}, {name: other}]}}", ""),
				place: "projects.DEMO.experiments.alpha.on_variant at line 7 "},
			"a variant's plan": {body: experimentsFile("{alpha: {mode: random, unit: issue, variants: [{name: a, plan: "+token.text+"}, {name: b, plan: default}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants.a.plan at line 7 "},
			"a variant's name": {body: experimentsFile("{alpha: {variants: [{name: "+token.text+"}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants[0] name must match ", mixedOnly: true},
			"a variant's instructions": {body: experimentsFile("{alpha: {variants: [{name: only, instructions: "+token.text+"}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants.only.instructions must be "},
			"a variant's config_files": {body: experimentsFile("{alpha: {variants: [{name: only, config_files: ["+token.text+"]}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants.only.config_files entry 1 "},
			"role_config_files' overlay": {body: minimalFile + "role_config_files: {implementer: [" + token.text + "]}\n",
				place: "role_config_files.implementer entry 1 "},
			"controller": {body: minimalFile + "controller: " + token.text + "\n",
				place: "controller has no key's shape"},
			"project": {body: strings.Replace(minimalFile, "project: DEMO\n", "project: "+token.text+"\n", 1),
				place: "project is no Dispatch project key"},
			"a project's slack_channels": {body: project("slack_channels: [" + token.text + "]"),
				place: "projects.DEMO.slack_channels entry 1 "},
			"a project's commit_issue_trailer_repos": {body: project("commit_issue_trailer_repos: [" + token.text + "]"),
				place: "projects.DEMO.commit_issue_trailer_repos[0] must be "},
			"a project's commit_issue_trailer_repos, ending in .git": {body: project("commit_issue_trailer_repos: [acme/" + token.text + ".git]"),
				place: "projects.DEMO.commit_issue_trailer_repos[0] must be "},
			"one commit_issue_trailer_repos repository twice": {body: project("commit_issue_trailer_repos: [acme/" + token.text + ", ACME/" + token.text + "]"),
				place: "projects.DEMO.commit_issue_trailer_repos[1] names the repository projects.DEMO.commit_issue_trailer_repos[0] names", takes: asName},
			"two commit_issue_trailer_repos repositories a rename makes one": {body: project("commit_issue_trailer_repos: [acme/"+token.text+", acme/gadgets]") +
				"repository_renames: [{from: acme/" + token.text + ", to: acme/gadgets}]\n",
				place: "projects.DEMO.commit_issue_trailer_repos[0] and projects.DEMO.commit_issue_trailer_repos[1] (acme/gadgets) name one repository", takes: asName},
			"watched_workflows that is no list": {body: project("watched_workflows: " + token.text),
				place: "projects.DEMO.watched_workflows is a string, not a list of entries"},
			"a watched workflow that is no string": {body: project("watched_workflows: [!x " + token.text + "]"),
				place: "projects.DEMO.watched_workflows[0] is a scalar of another tag, not a string"},
			"a watched workflow": {body: project("watched_workflows: [" + token.text + "]"),
				place: "projects.DEMO.watched_workflows[0]"},
			"a watched workflow's form": {body: project("watched_workflows: [acme/" + token.text + "]"),
				place: "projects.DEMO.watched_workflows[0] is not "},
			"a watched workflow's repository": {body: project("watched_workflows: [acme/" + token.text + ".git/x.yaml]"),
				place: "projects.DEMO.watched_workflows[0]: the repository must be ", takes: asName},
			"a watched workflow's repository, the token in its events": {body: project("watched_workflows: ['acme/wid gets/x.yaml@" + token.text + "']"),
				place: "projects.DEMO.watched_workflows[0]: the repository must be "},
			"a watched workflow's file, the token in its events": {body: project("watched_workflows: ['acme/widgets/x y.yaml@" + token.text + "']"),
				place: "projects.DEMO.watched_workflows[0]: the workflow file is not "},
			"a watched workflow's event": {body: project("watched_workflows: ['acme/widgets/x.yaml@" + token.text + "']"),
				place: "projects.DEMO.watched_workflows[0] event 1 has no key's shape "},
			"an empty watched event beside the token": {body: project("watched_workflows: ['acme/widgets/x.yaml@," + token.text + "']"),
				place: `projects.DEMO.watched_workflows[0]: "@" must be followed `},
			"one watched event twice beside the token": {body: project("watched_workflows: ['acme/widgets/x.yaml@push,push," + token.text + "']"),
				place: `projects.DEMO.watched_workflows[0] names the event "push" twice`},
			"one watched workflow twice": {body: project("watched_workflows: [acme/" + token.text + "/x.yaml, acme/" + token.text + "/x.yaml]"),
				place: "projects.DEMO.watched_workflows[0] and projects.DEMO.watched_workflows[1] name one workflow", takes: asName},
			"one watched workflow twice, the token as its file": {body: project("watched_workflows: [acme/widgets/" + token.text + ".yaml, acme/widgets/" + token.text + ".yaml]"),
				place: "projects.DEMO.watched_workflows[0] and projects.DEMO.watched_workflows[1] name one workflow", takes: asFile},
			"repository_renames": {body: minimalFile + "repository_renames: [{from: " + token.text + ", to: acme/widgets}]\n",
				place: "repository_renames[0].from must be "},
			"repository_renames' to": {body: minimalFile + "repository_renames: [{from: acme/widgets, to: " + token.text + "}]\n",
				place: "repository_renames[0].to must be "},
			"repository_renames' from, ending in .git": {body: minimalFile + "repository_renames: [{from: acme/" + token.text + ".git, to: acme/widgets}]\n",
				place: "repository_renames[0].from must be "},
			"repository_renames' to, ending in .git": {body: minimalFile + "repository_renames: [{from: acme/widgets, to: acme/" + token.text + ".git}]\n",
				place: "repository_renames[0].to must be "},
			"a repository renamed to itself": {body: minimalFile + "repository_renames: [{from: acme/" + token.text + ", to: Acme/" + token.text + "}]\n",
				place: "repository_renames: rename 0 (repository_renames[0].from -> repository_renames[0].to) renames a repository to itself", takes: asName},
			"one owner's repositories renamed to two owners": {body: minimalFile + "repository_renames: [{from: " + token.text + "/b, to: c/d}, {from: " + token.text + "/e, to: f/g}]\n",
				place: "move repositories of the owner of repository_renames[1].from to two owners, f and c", takes: asOwner},
			"leak_check.repository": {body: minimalFile + "leak_check: {repository: " + token.text + ", manifest_sha256: " + theManifestSHA256 + "}\n",
				place: "leak_check.repository must be "},
			"leak_check.repository, ending in .git": {body: minimalFile + "leak_check: {repository: acme/" + token.text + ".git, manifest_sha256: " + theManifestSHA256 + "}\n",
				place: "leak_check.repository must be "},
			"leak_check.manifest_sha256": {body: minimalFile + "leak_check: {repository: " + theLeakCheckRepository + ", manifest_sha256: " + token.text + "}\n",
				place: "leak_check.manifest_sha256 must be "},
			"dispatch_url's scheme": {body: strings.Replace(minimalFile, "dispatch_url: http://127.0.0.1:8080", "dispatch_url: "+token.text+"://127.0.0.1:8080", 1),
				place: "dispatch_url"},
			"runtime.tmux.take_over": {body: minimalFile + "runtime: {tmux: {take_over: " + token.text + "}}\n",
				place: "runtime.tmux.take_over at line 18 "},
			"the repository cache's bucket": {body: kubernetesFile + "    repository_cache: {bucket: " + token.text + ", service_account: legion-cache}\n",
				place: "runtime.kubernetes.repository_cache.bucket must be ", kubernetes: true, mixedOnly: true},
			"a pod's service_account": {body: kubernetesFile + "    pod: {service_account: " + token.text + "}\n",
				place: "runtime.kubernetes.pod.service_account is no ", kubernetes: true, mixedOnly: true},
			"a claim's name": {body: pod("      volumes: [{name: share, persistent_volume_claim: {name: " + token.text + "}}]\n"),
				place: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name is no ", kubernetes: true, mixedOnly: true},
			"a canary issue": {body: kubernetesFile + "    sandbox: {canary_issues: [" + token.text + "], microvm: {compute_class: example-microvm}}\n",
				place: "runtime.kubernetes.sandbox.canary_issues entry 1 ", kubernetes: true},
			"a metadata workload pool": {body: kubernetesFile + "    sandbox:\n      microvm:\n" + metadataLines(token.text, testIdentityProvider),
				place: "runtime.kubernetes.sandbox.microvm.metadata.workload_pool must be ", kubernetes: true},
			"a broker audience that is the metadata's workload pool": {body: kubernetesFile + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: " + token.text + ".svc.id.goog\n    sandbox:\n      type: microvm\n      microvm:\n        compute_class: example-microvm\n" +
				metadataLines(token.text+".svc.id.goog", testIdentityProvider),
				place: "runtime.kubernetes.agent_secrets.audience must differ from runtime.kubernetes.sandbox.microvm.metadata.workload_pool (the two are one value)", kubernetes: true, takes: asPool},
			"agent_secrets.url": {body: kubernetesFile + "    agent_secrets:\n      url: http://" + token.text + "\n" + agentSecretsTokenFile,
				place: "runtime.kubernetes.agent_secrets.url must ", kubernetes: true},
			"agent_secrets' audience twice": {body: kubernetesFile + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: " + token.text + "\n      exchange_audience: " + token.text + "\n",
				place: "runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)", kubernetes: true},
			"agent_secrets' audience twice, of a Workload Identity pool's form": {body: kubernetesFile + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: " + token.text + ".svc.id.goog\n      exchange_audience: " + token.text + ".svc.id.goog\n",
				place: "runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)", kubernetes: true},
			"agent_secrets' audience twice, a writer audience whose pool id is the token": {body: kubernetesFile + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"" + writerAudience(token.text, "example-cluster") + "\"\n      exchange_audience: \"" + writerAudience(token.text, "example-cluster") + "\"\n",
				place: "runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)", kubernetes: true, takes: asWriterID},
			"agent_secrets' audience twice, a writer audience whose provider id is the token": {body: kubernetesFile + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"" + writerAudience("legion-session-writer", token.text) + "\"\n      exchange_audience: \"" + writerAudience("legion-session-writer", token.text) + "\"\n",
				place: "runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)", kubernetes: true, takes: asWriterID},
			"a writer audience the broker's audience carries too": {body: writerAudienceBeside(writerAudience(token.text, token.text), writerAudience(token.text, token.text)),
				place: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)", kubernetes: true, takes: asWriterID},
			"a writer audience whose https: form the broker's audience carries": {body: writerAudienceBeside(writerAudience(token.text, token.text), "https:"+writerAudience(token.text, token.text)),
				place: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets.audience (its https: form)", kubernetes: true, takes: asWriterID},
			"an NFS export's path": {body: pod("      volumes: [{name: nas, nfs: {server: 10.0.0.2, path: " + token.text + "}}]\n"),
				place: "runtime.kubernetes.pod.volumes[0].nfs.path must be ", kubernetes: true},
			"a mount's path": {body: pod("      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds, mount_path: " + token.text + "}]\n"),
				place: "runtime.kubernetes.pod.volume_mounts[0].mount_path must be ", kubernetes: true},
			"a mount's volume": {body: pod("      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: " + token.text + ", mount_path: /etc/x}]\n"),
				place: "runtime.kubernetes.pod.volume_mounts[0].volume names no volume ", kubernetes: true},
			"a volume's name twice": {body: pod("      volumes: [{name: " + token.text + ", secret: {name: a}}, {name: " + token.text + ", secret: {name: b}}]\n"),
				place: "runtime.kubernetes.pod.volumes[1].name is the name runtime.kubernetes.pod.volumes[0] carries too", kubernetes: true},
			"a volume's default_mode": {body: pod("      volumes: [{name: creds, secret: {name: a, default_mode: " + token.text + "}}]\n"),
				place: "runtime.kubernetes.pod.volumes[0].secret.default_mode must be ", kubernetes: true},
			"a node selector's label twice": {body: kubernetesFile + "    scheduling: {node_selector: {" + token.text + ": a, " + token.text + ": b}}\n",
				place: "runtime.kubernetes.scheduling.node_selector names the label at line ", kubernetes: true},
			"an experiment's name twice": {body: experimentsFile("{"+token.text+": {variants: [{name: only}]}, "+token.text+": {variants: [{name: other}]}}", ""),
				place: "projects.DEMO.experiments[1] names the experiment projects.DEMO.experiments[0] names", takes: asExperimentName},
			"a refusal of an experiment the token names": {body: experimentsFile("{"+token.text+": {mode: bogus, variants: [{name: only}]}}", ""),
				place: `projects.DEMO.experiments[0].mode must be off, on, or random (got "bogus")`, takes: asExperimentName},
			"two experiments that set plan, one the token names": {body: experimentsFile("{"+token.text+": {unit: issue, variants: [{name: a, plan: default}]}, beta: {unit: issue, variants: [{name: b, plan: owner}]}}", ""),
				place: "projects.DEMO.experiments[0] and projects.DEMO.experiments.beta both set plan", takes: asExperimentName},
			"on_variant's list of variants, one the token names": {body: experimentsFile("{alpha: {mode: on, on_variant: other, variants: [{name: "+token.text+"}, {name: only}]}}", ""),
				place: `projects.DEMO.experiments.alpha.on_variant names "other", which is no variant of the experiment (variants[0], only)`, takes: asExperimentName},
			"a variant's name twice": {body: experimentsFile("{alpha: {variants: [{name: "+token.text+"}, {name: "+token.text+"}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants[1] names the variant projects.DEMO.experiments.alpha.variants[0] names", takes: asExperimentName},
			"a refusal of a variant the token names": {body: experimentsFile("{alpha: {variants: [{name: "+token.text+", weight: 0}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants[0].weight must be a whole number above zero (got 0)", takes: asExperimentName},
			"a variant the token names that names no plan": {body: experimentsFile("{alpha: {unit: issue, variants: [{name: only, plan: default}, {name: "+token.text+"}]}}", ""),
				place: "projects.DEMO.experiments.alpha.variants[1] names no plan", takes: asExperimentName},
			"experiments.memory's variants, one the token names": {body: experimentsFile("{memory: {variants: [{name: memory}, {name: "+token.text+"}]}}", ""),
				place: "projects.DEMO.experiments.memory names the variants memory, variants[1]: ", takes: asExperimentName},
			"the overlays of a variant the token names": {body: kubernetesExperimentsFile("{alpha: {variants: [{name: "+token.text+", config_files: [/etc/nowhere/x.yml]}]}}", ""),
				place: "projects.LEGSMOKE.experiments.alpha.variants[0].config_files entry /etc/nowhere/x.yml is under no ", kubernetes: true, takes: asExperimentName},
			"a project's slack_channels twice": {body: project("slack_channels: [C" + upper(token.text) + ", C" + upper(token.text) + "]"),
				place: "projects.DEMO.slack_channels entry 2 names the channel entry 1 names", takes: asChannel},
			"a slack channel two projects name": {body: strings.Replace(minimalFile, "  DEMO: {}\n", "  DEMO: {slack_channels: [C"+upper(token.text)+"]}\n  OTHER: {slack_channels: [C"+upper(token.text)+"]}\n", 1),
				place: "projects.OTHER.slack_channels entry 1 names the channel projects.DEMO.slack_channels entry 1 names", takes: asChannel},
			"an AGENT_SECRETS_ provider variable": {body: minimalFile + "provider_keys: {AGENT_SECRETS_" + upper(token.text) + ": A_KEY}\n",
				place: "provider_keys names the variable of entry 1: an AGENT_SECRETS_* variable", takes: asVariable},
			"a provider variable twice": {body: minimalFile + "provider_keys: {" + upper(token.text) + ": A_KEY, " + upper(token.text) + ": B_KEY}\n",
				place: "provider_keys entry 2 names the variable entry 1 names", takes: asVariable},
			"a provider variable whose value is no string": {body: minimalFile + "provider_keys: {" + upper(token.text) + ": [a]}\n",
				place: "provider_keys value for the variable of entry 1 (the key that holds it) must be a string", takes: asVariable},
			"a provider variable whose file is not absolute": {body: minimalFile + "provider_keys: {" + upper(token.text) + ": 'file:relative'}\n",
				place: "provider_keys value for the variable of entry 1 names a file by a path that is not absolute", takes: asVariable},
			"a provider variable whose key is no name": {body: minimalFile + "provider_keys: {" + upper(token.text) + ": 'a b'}\n",
				place: "provider_keys value for the variable of entry 1 (the key that holds it) must be ", takes: asVariable},
			"a provider variable's file under kubernetes": {body: kubernetesFile + "provider_keys: {" + upper(token.text) + ": 'file:/etc/key'}\n",
				place: "provider_keys entry 1 names a file, which only runtime tmux reads", kubernetes: true, takes: asVariable},
			"a canary issue twice": {body: kubernetesFile + "    sandbox: {canary_issues: [" + upper(token.text) + "-7, " + upper(token.text) + "-7], microvm: {compute_class: example-microvm}}\n",
				place: "runtime.kubernetes.sandbox.canary_issues entry 2 names the issue entry 1 names", kubernetes: true, takes: asIssue},
			"the cache's account, the pods' too": {body: kubernetesFile + "    pod: {service_account: " + token.text + "}\n    repository_cache: {bucket: legion-cache-packs, service_account: " + token.text + "}\n",
				place: "runtime.kubernetes.repository_cache.service_account must differ from runtime.kubernetes.pod.service_account", kubernetes: true, takes: asDNSName},
			"the cache's account, the controller's too": {body: kubernetesFile + "    pod: {service_account: legion-pods, controller_service_account: " + token.text + "}\n    repository_cache: {bucket: legion-cache-packs, service_account: " + token.text + "}\n",
				place: "runtime.kubernetes.repository_cache.service_account must differ from runtime.kubernetes.pod.controller_service_account", kubernetes: true, takes: asDNSName},
			"a claim two volumes name": {body: pod("      volumes: [{name: a, persistent_volume_claim: {name: " + token.text + "}}, {name: b, persistent_volume_claim: {name: " + token.text + "}}]\n"),
				place: "runtime.kubernetes.pod.volumes[1].persistent_volume_claim.name is the claim of runtime.kubernetes.pod.volumes[0] too", kubernetes: true, takes: asDNSName},
			"a mount's path twice": {body: pod("      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds, mount_path: /" + token.text + "}, {volume: creds, mount_path: /" + token.text + "}]\n"),
				place: "runtime.kubernetes.pod.volume_mounts[1].mount_path is also runtime.kubernetes.pod.volume_mounts[0]'s", kubernetes: true},
			"a session user beside an account the token names": {body: sessionLogin(token.text),
				place: "runtime.kubernetes.session_database.user must be Cloud SQL's IAM login for the service account impersonate_service_account names", kubernetes: true, takes: asLogin},
			"a loopback daemon_url whose scheme is the token": {body: kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: "+token.text+"://127.0.0.1:13370"),
				place: "daemon_url names a loopback host", kubernetes: true, takes: asScheme},
			"a host beside a character that is not ASCII": {body: kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020", "envoy_url: \"http://\u017f"+token.text+":9020\""),
				place: "envoy_url host must be an IP address or an ASCII DNS name; it holds a character that is not ASCII", kubernetes: true},
			"a pod's spend attributes": {body: pod("      env: {OTEL_RESOURCE_ATTRIBUTES: \"acme.project=legion," + token.text + "\"}\n"),
				place: "runtime.kubernetes.pod.env sets OTEL_RESOURCE_ATTRIBUTES to " + spendAttributesRule + ": its member 2 ", kubernetes: true},
			"a pane's spend attributes": {body: minimalFile + "runtime: {tmux: {pane_env: {OTEL_RESOURCE_ATTRIBUTES: \"acme.project=legion," + token.text + "\"}}}\n",
				place: "runtime.tmux.pane_env names OTEL_RESOURCE_ATTRIBUTES with " + spendAttributesRule + ": its member 2 "},
			"an overlay twice": {body: minimalFile + "role_config_files: {implementer: [/" + token.text + ", /" + token.text + "]}\n",
				place: "role_config_files.implementer entry 2 names the path entry 1 names"},
			"an overlay every role names": {body: minimalFile + "runtime: {tmux: {pi_config_files: [/" + token.text + "]}}\nrole_config_files: {implementer: [/" + token.text + "]}\n",
				place: "role_config_files.implementer entry 1 is already every role's overlay (runtime.tmux.pi_config_files)"},
			"an overlay under no mount": {body: kubernetesFile + "role_config_files: {implementer: [/" + token.text + "]}\n",
				place: "role_config_files.implementer entry 1 is under no runtime.kubernetes.pod.volume_mounts mount_path", kubernetes: true},
			"an overlay among no item of a volume the token names": {body: routeVolume(token.text, token.text) + "role_config_files: {implementer: [/etc/legion-route/fallback.yml]}\n",
				place: "role_config_files.implementer entry /etc/legion-route/fallback.yml is not among the items volume runtime.kubernetes.pod.volumes[0] projects at /etc/legion-route (item 1)", kubernetes: true},
			"an overlay at the mount of a volume the token names": {body: routeVolume(token.text, "overlay.yml") + "role_config_files: {implementer: [/etc/legion-route]}\n",
				place: "role_config_files.implementer entry /etc/legion-route is the mount_path of volume runtime.kubernetes.pod.volumes[0], which mounts as a directory", kubernetes: true},
			"an overlay the token names among no item": {body: pod("      volumes: [{name: route, config_map: {name: overlays, items: [{key: a, path: overlay.yml}]}}]\n"+
				"      volume_mounts: [{volume: route, mount_path: /"+token.text+"}]\n") + "role_config_files: {implementer: [/" + token.text + "/fallback.yml]}\n",
				place: "role_config_files.implementer entry 1 is not among the items volume route projects (overlay.yml): add an item for it", kubernetes: true},
		} {
			if reader.mixedOnly && !token.mixed || reader.takes != nil && !reader.takes(token.text) {
				continue
			}
			t.Run(name+"/"+token.shape, func(t *testing.T) {
				load := Load
				if reader.kubernetes {
					load = LoadForValidation
				}
				_, err := load(writeConfigFile(t, reader.body), noEnv)
				if err == nil {
					t.Fatalf("the load took the token, want it refused")
				}
				if !strings.Contains(err.Error(), reader.place) {
					t.Fatalf("the refusal %q does not name %q", err, reader.place)
				}
				holdsNoPiece(t, err, token.text)
				holdsNoPiece(t, err, upper(token.text))
				holdsNoPiece(t, err, strings.ToLower(token.text))
			})
		}
	}
	// A project's key, a quantity and a variant's weight take no token of fakeTokens: a project's
	// key is at most 10 capitals and digits, and the other two are numbers. Each is tried with a
	// short value of its own grammar that holds a token's run (8 hex digits, or 10 letters and
	// digits that hold a digit), built here.
	for _, key := range []string{"DEAD" + "BEEF", "A1B2C3" + "D4E5"} {
		projects := func(lines string) string {
			return strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO: {}\n"+lines, 1)
		}
		for name, reader := range map[string]struct{ body, place string }{
			"a refusal of the project":     {projects("  " + key + ": {production_check: bogus}\n"), `projects[1].production_check must be off or tester (got "bogus")`},
			"the project's key twice":      {projects("  " + key + ": {}\n  " + key + ": {}\n"), "projects[2] names the project projects[1] names: "},
			"the project's default_steps":  {projects("  " + key + ": {default_steps: [implementer, checker]}\n"), "projects[1].default_steps: step 2 of task default names the role checker"},
			"the project's slack_channels": {projects("  " + key + ": {slack_channels: [C0ABCXYZ]}\n"), "projects[1].slack_channels needs controller: daemon"},
			"the project's memory":         {projects("  " + key + ": {memory: {mode: on}}\n"), "projects[1].memory is on and names no config_files"},
			"two of the project's experiments that set plan": {projects("  " + key + ": {experiments: {alpha: {unit: issue, variants: [{name: a, plan: default}]}, beta: {unit: issue, variants: [{name: b, plan: owner}]}}}\n"),
				"projects[1].experiments.alpha and projects[1].experiments.beta both set plan"},
			"two of the project's trailer repositories a rename makes one": {projects("  "+key+": {commit_issue_trailer_repos: [acme/widgets, acme/gadgets]}\n") +
				"repository_renames: [{from: acme/widgets, to: acme/gadgets}]\n",
				"projects[1].commit_issue_trailer_repos[0] (acme/widgets) and projects[1].commit_issue_trailer_repos[1] (acme/gadgets) name one repository"},
			"the daemon's own project": {strings.Replace(minimalFile, "project: DEMO\n", "project: "+key+"\n", 1),
				"projects must configure the project the key project names, the daemon's own"},
		} {
			t.Run(name+"/"+key, func(t *testing.T) {
				_, err := Load(writeConfigFile(t, reader.body), noEnv)
				if err == nil {
					t.Fatalf("Load took the file, want it refused")
				}
				if !strings.Contains(err.Error(), reader.place) {
					t.Fatalf("the refusal %q does not name %q", err, reader.place)
				}
				holdsNoPiece(t, err, key)
			})
		}
	}
	for name, reader := range map[string]struct {
		body, place, value string
		kubernetes         bool
	}{
		"a reservation's request over its limit, of many digits": {
			body:  kubernetesFile + "    resources: {issue: {memory: \"1" + strings.Repeat("0", 10) + "\", memory_request: \"2" + strings.Repeat("0", 10) + "\"}}\n",
			place: "runtime.kubernetes.resources.issue.memory_request exceeds memory", value: "2" + strings.Repeat("0", 10), kubernetes: true},
		"a variant's weight below 1, of many digits": {
			body:  experimentsFile("{alpha: {variants: [{name: only, weight: -1234"+"5678}]}}", ""),
			place: "projects.DEMO.experiments.alpha.variants.only.weight must be a whole number above zero: ", value: "1234" + "5678"},
	} {
		t.Run(name, func(t *testing.T) {
			load := Load
			if reader.kubernetes {
				load = LoadForValidation
			}
			_, err := load(writeConfigFile(t, reader.body), noEnv)
			if err == nil {
				t.Fatalf("the load took the value, want it refused")
			}
			if !strings.Contains(err.Error(), reader.place) {
				t.Fatalf("the refusal %q does not name %q", err, reader.place)
			}
			holdsNoPiece(t, err, reader.value)
		})
	}
}

// An access key id pasted where a provider_keys variable goes is named by the entry's place in
// every refusal of the loader, one whose base32 part holds no digit included: such an id holds no
// run of 8 hex digits and no run of 10 letters and digits that holds a digit, only a run of 20
// letters, and providerVarName takes it, since a variable holds capitals. The id is made up, and
// joined so that no scanner of this file reads one in it.
func TestADigitFreeAccessKeyIdWhereAProviderVariableGoesIsNeverPrinted(t *testing.T) {
	const pasted = "AKIA" + "QWERTYUIOPASDFGH"
	for name, reader := range map[string]struct {
		body, place string
		kubernetes  bool
	}{
		"an AGENT_SECRETS_ provider variable": {body: minimalFile + "provider_keys: {AGENT_SECRETS_" + pasted + ": A_KEY}\n",
			place: "provider_keys names the variable of entry 1: an AGENT_SECRETS_* variable"},
		"a provider variable twice": {body: minimalFile + "provider_keys: {" + pasted + ": A_KEY, " + pasted + ": B_KEY}\n",
			place: "provider_keys entry 2 names the variable entry 1 names"},
		"a provider variable whose value is no string": {body: minimalFile + "provider_keys: {" + pasted + ": [a]}\n",
			place: "provider_keys value for the variable of entry 1 (the key that holds it) must be a string"},
		"a provider variable whose file is not absolute": {body: minimalFile + "provider_keys: {" + pasted + ": 'file:relative'}\n",
			place: "provider_keys value for the variable of entry 1 names a file by a path that is not absolute"},
		"a provider variable whose key is no name": {body: minimalFile + "provider_keys: {" + pasted + ": 'a b'}\n",
			place: "provider_keys value for the variable of entry 1 (the key that holds it) must be "},
		"a provider variable's file under kubernetes": {body: kubernetesFile + "provider_keys: {" + pasted + ": 'file:/etc/key'}\n",
			place: "provider_keys entry 1 names a file, which only runtime tmux reads", kubernetes: true},
	} {
		t.Run(name, func(t *testing.T) {
			load := Load
			if reader.kubernetes {
				load = LoadForValidation
			}
			_, err := load(writeConfigFile(t, reader.body), noEnv)
			if err == nil {
				t.Fatalf("the load took the file, want it refused")
			}
			if !strings.Contains(err.Error(), reader.place) {
				t.Fatalf("the refusal %q does not name %q", err, reader.place)
			}
			holdsNoPiece(t, err, pasted)
			holdsNoPiece(t, err, strings.ToLower(pasted))
		})
	}
}

// A token pasted where a file boot reads goes, `instructions` (the daemon's and the controller's),
// `plan_guidance`, a hook's `prompt_file`, a role's `prompt_file`, or the `instructions` of a
// project's memory block or of a variant, loads, since the loader reads none of those files, and
// the read is refused naming the key, never the path nor the read's error, which repeats it; a
// token pasted where a hook's name goes is named by the hook's place, while the path beside it,
// written in a path's shape, is named; and a token an experiment and its variant take as their
// names is named by neither in the read of the variant's file. It reads the refusal's text for
// each 8-character piece of the token, as
// TestATokenThatFitsTheRoleGrammarIsNeverPrinted does.
func TestATokenWhereABootReadFileGoesIsNeverPrinted(t *testing.T) {
	hook := func(name, promptFile string) string {
		return minimalFile + "hooks: [{name: " + name + ", on: work_back, every: 1, roles: [implementer], prompt_file: " + promptFile + "}]\n"
	}
	// variantRead is ReadVariantInstructions of the one variant of the one experiment block declares.
	variantRead := func(t *testing.T, block string) error {
		experiment := loadedConfig(t, experimentsFile(block, "")).Projects["DEMO"].Experiments[0]
		variant := experiment.Variants[0]
		_, err := ReadVariantInstructions(experiment.Name, variant.Name, variant.InstructionsPath)
		return err
	}
	// blocked is a path under a regular file, where no directory can be made.
	blocked := func(t *testing.T) string {
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	// occupied makes path a directory that holds one, onto which no copy can be renamed.
	occupied := func(t *testing.T, path string) {
		if err := os.MkdirAll(filepath.Join(path, "held"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// declared is the name of the last experiment block declares and its first variant, as the
	// declared list carries them (Config.ExperimentsDeclared), the list boot writes the copies of.
	declared := func(t *testing.T, block string) (string, Variant) {
		list := loadedConfig(t, experimentsFile(block, "")).ExperimentsDeclared()
		experiment := list[len(list)-1]
		return experiment.Name, experiment.Variants[0]
	}
	for _, token := range fakeTokens() {
		for name, reader := range map[string]struct {
			read  func(t *testing.T) error
			place string
			// takes, where set, holds the tokens the row is tried with: an experiment's and a
			// variant's name take a lower-case token alone.
			takes func(token string) bool
		}{
			"instructions": {read: func(t *testing.T) error {
				_, err := loadedConfig(t, minimalFile+"instructions: "+token.text+"\n").ReadInstructions()
				return err
			}, place: "instructions names a file that could not be read: it does not exist"},
			"plan_guidance": {read: func(t *testing.T) error {
				_, err := loadedConfig(t, minimalFile+"plan_guidance: "+token.text+"\n").ReadPlanGuidance()
				return err
			}, place: "plan_guidance names a file that could not be read: it does not exist"},
			"a hook's prompt_file": {read: func(t *testing.T) error {
				_, err := ReadHookPrompt(0, loadedConfig(t, hook("nudge", token.text)).Hooks[0])
				return err
			}, place: "hook nudge prompt_file names a file that could not be read: it does not exist"},
			"a role's prompt_file": {read: func(t *testing.T) error {
				_, err := ReadRolePrompt(loadedConfig(t, minimalFile+"roles: {checker: {type: testing, prompt_file: "+token.text+"}}\n").Roles[0])
				return err
			}, place: "roles.checker.prompt_file names a file that could not be read: it does not exist"},
			"a hook's name": {read: func(t *testing.T) error {
				_, err := ReadHookPrompt(0, loadedConfig(t, hook(token.text, "missing.md")).Hooks[0])
				return err
			}, place: "hooks[0].prompt_file /"},
			"the controller's instructions": {read: func(t *testing.T) error {
				cfg, err := LoadController(controllerFile(t, requiredControllerKeys+"instructions: "+token.text+"\n"), "")
				if err != nil {
					t.Fatalf("LoadController: %v, want the file loaded: the loader reads no instructions file", err)
				}
				_, err = cfg.ReadInstructions()
				return err
			}, place: "instructions names a file that could not be read: it does not exist"},
			"the memory block's instructions": {read: func(t *testing.T) error {
				_, err := ReadMemoryInstructions(loadedConfig(t, memoryFile("{instructions: /"+token.text+"}", "")).Projects["DEMO"].Memory.InstructionsPath)
				return err
			}, place: "memory instructions names a file that could not be read: it does not exist"},
			"a variant's instructions": {read: func(t *testing.T) error {
				return variantRead(t, "{alpha: {variants: [{name: only, instructions: /"+token.text+"}]}}")
			}, place: "instructions of experiment alpha variant only names a file that could not be read: it does not exist"},
			"the instructions of a variant and an experiment the token names": {read: func(t *testing.T) error {
				return variantRead(t, "{"+token.text+": {variants: [{name: "+token.text+", instructions: /nonexistent/legion/absent.md}]}}")
			}, place: "instructions file /nonexistent/legion/absent.md of experiment " + tokenNameShown + " variant " + tokenNameShown + " could not be read: ",
				takes: experimentNamePattern.MatchString},
			"the state directory of the deployment's copy": {read: func(t *testing.T) error {
				return WriteDeploymentInstructions([]byte("Look first.\n"), filepath.Join(blocked(t), token.text), "DEMO")
			}, place: "create the state directory: "},
			"the deployment's copy": {read: func(t *testing.T) error {
				stateDir := filepath.Join(t.TempDir(), token.text)
				occupied(t, DeploymentInstructionsCopy(stateDir))
				return WriteDeploymentInstructions([]byte("Look first.\n"), stateDir, "DEMO")
			}, place: "write the deployment instructions' copy in the state directory: "},
			"the state directory of the plan guidance's copy": {read: func(t *testing.T) error {
				return WritePlanGuidance([]byte("Look first.\n"), filepath.Join(blocked(t), token.text), "DEMO")
			}, place: "create the state directory: "},
			"the plan guidance's copy": {read: func(t *testing.T) error {
				stateDir := filepath.Join(t.TempDir(), token.text)
				occupied(t, PlanGuidanceCopy(stateDir))
				return WritePlanGuidance([]byte("Look first.\n"), stateDir, "DEMO")
			}, place: "write the plan guidance's copy in the state directory: "},
			"the state directory of the copy of a variant the token names": {read: func(t *testing.T) error {
				experiment, variant := declared(t, "{"+token.text+": {variants: [{name: "+token.text+", instructions: /etc/legion/x.md}]}}")
				return WriteVariantInstructions([]byte("Look first.\n"), blocked(t), "DEMO", experiment, variant)
			}, place: "create the state directory of the instructions' copy of projects.DEMO.experiments[0].variants[0]: ",
				takes: experimentNamePattern.MatchString},
			"the copy of a variant the token names": {read: func(t *testing.T) error {
				experiment, variant := declared(t, "{"+token.text+": {variants: [{name: "+token.text+", instructions: /etc/legion/x.md}]}}")
				stateDir := t.TempDir()
				occupied(t, VariantInstructionsFile(stateDir, experiment, variant))
				return WriteVariantInstructions([]byte("Look first.\n"), stateDir, "DEMO", experiment, variant)
			}, place: "write the instructions' copy of projects.DEMO.experiments[0].variants[0]: ",
				takes: experimentNamePattern.MatchString},
		} {
			if reader.takes != nil && !reader.takes(token.text) {
				continue
			}
			t.Run(name+"/"+token.shape, func(t *testing.T) {
				err := reader.read(t)
				if err == nil {
					t.Fatalf("the read took a file no one wrote, want it refused")
				}
				if !strings.Contains(err.Error(), reader.place) {
					t.Fatalf("the refusal %q does not name %q", err, reader.place)
				}
				holdsNoPiece(t, err, token.text)
			})
		}
	}
}

// loadedConfig is the configuration Load reads of body, which the test means to load.
func loadedConfig(t *testing.T, body string) Config {
	t.Helper()
	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load: %v, want the file loaded: the loader reads no instructions or prompt file", err)
	}
	return cfg
}
