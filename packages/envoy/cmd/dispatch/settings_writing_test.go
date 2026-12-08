package main

import (
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/modelpace"
	"github.com/sjawhar/envoy/internal/dispatch/reviewer"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/redact"
)

var _ = declareSettingReaderCases(writingSettingCases())

// writingSettingCases are the cases TestEverySettingReachesItsReader runs for the rows of Rewrite
// and Define, their model group, the deployments' quotas and the test models: each hands its row
// to resolveWritingSettings through the table.
func writingSettingCases() map[string]func(t *testing.T) {
	cases := map[string]func(t *testing.T){
		"DISPATCH_REVIEWER_RULES": func(t *testing.T) {
			if got := resolveWith(t, nil).Writing.ReviewerRules; !slices.Equal(got, reviewer.DefaultRules) {
				t.Errorf("unset: ReviewerRules = %v", got)
			}
			if got := resolveWith(t, map[string]string{"DISPATCH_REVIEWER_RULES": " ask_parts, phrases,,ask_parts "}).Writing.ReviewerRules; !slices.Equal(got, []reviewer.RuleSet{reviewer.RuleAskParts, reviewer.RulePhrases}) {
				t.Errorf("ReviewerRules = %v, want ask_parts and phrases, each once", got)
			}
			refusedWith(t, map[string]string{"DISPATCH_REVIEWER_RULES": "noslop,passive-voice"}, `DISPATCH_REVIEWER_RULES names "passive-voice", which is not one of noslop, phrases, reader_words, ask_parts`)
			refusedWith(t, map[string]string{"DISPATCH_REVIEWER_RULES": "structure"}, `DISPATCH_REVIEWER_RULES names "structure", which is not one of noslop, phrases, reader_words, ask_parts`)
		},
		"DISPATCH_MODEL_DEPLOYMENT_QUOTAS": func(t *testing.T) {
			got := resolveWith(t, map[string]string{"DISPATCH_MODEL_DEPLOYMENT_QUOTAS": " grok-4.7=600000 , claude-haiku-4-5-20251001 = 400000,"}).Writing.DeploymentQuotas
			if want := map[string]int{"grok-4.7": 600000, "claude-haiku-4-5-20251001": 400000}; !maps.Equal(got, want) {
				t.Errorf("DeploymentQuotas = %v, want %v", got, want)
			}
			for _, bad := range []string{"grok-4.7", "grok-4.7=", "=600000", "grok-4.7=0", "grok-4.7=+5", "grok-4.7=six"} {
				refusedWith(t, map[string]string{"DISPATCH_MODEL_DEPLOYMENT_QUOTAS": bad}, "DISPATCH_MODEL_DEPLOYMENT_QUOTAS names "+`"`+bad+`"`)
			}
			refusedWith(t, map[string]string{"DISPATCH_MODEL_DEPLOYMENT_QUOTAS": "grok-4.7=1,grok-4.7=2"}, "DISPATCH_MODEL_DEPLOYMENT_QUOTAS names grok-4.7 twice")
		},
		"DISPATCH_TEST_MODEL_URL": func(t *testing.T) {
			if got := resolveWith(t, map[string]string{"DISPATCH_TEST_HOOKS": "1", "DISPATCH_TEST_MODEL_URL": " http://127.0.0.1:9040 "}).Writing.TestModelURL; got != "http://127.0.0.1:9040" {
				t.Errorf("TestModelURL = %q", got)
			}
			refusedWith(t, map[string]string{"DISPATCH_TEST_MODEL_URL": "http://127.0.0.1:9040"}, "DISPATCH_TEST_HOOKS=1 required with DISPATCH_TEST_MODEL_URL")
			// A value that is no absolute http or https URL with a host is named through
			// redact.URL, which prints none of a value that is no plain http(s) URL.
			for _, bad := range []string{"127.0.0.1:9040", "ftp://127.0.0.1:9040", "http:///v1"} {
				refusedWith(t, map[string]string{"DISPATCH_TEST_HOOKS": "1", "DISPATCH_TEST_MODEL_URL": bad}, "DISPATCH_TEST_MODEL_URL="+strconv.Quote(redact.URL(bad)))
			}
			// A value that can carry a credential is refused by the setting alone, and the
			// refusal holds no part of it (credentialURLRefusal). A made-up token stands in each.
			const token = "madeUpStandInToken0123"
			at := "@"
			for value, refusal := range map[string]string{
				"http://dispatch:" + token + at + "127.0.0.1:9040": "it holds a user name or a password",
				"http://" + token + at + "127.0.0.1:9040":          "it holds a user name or a password",
				"http://127.0.0.1:9040/?key=" + token:              "it holds a query or a fragment",
				"http://127.0.0.1:9040/#" + token:                  "it holds a query or a fragment",
			} {
				_, err := resolveBootConfig(bootEnvironment(map[string]string{"DISPATCH_TEST_HOOKS": "1", "DISPATCH_TEST_MODEL_URL": value}))
				if err == nil || !strings.HasPrefix(err.Error(), "DISPATCH_TEST_MODEL_URL cannot be read: "+refusal) {
					t.Errorf("a stand-in URL holding a credential: err = %v, want a refusal by DISPATCH_TEST_MODEL_URL: %s", err, refusal)
				} else if strings.Contains(err.Error(), token[:10]) {
					t.Errorf("the refusal %q holds part of the token", err)
				}
			}
		},
		"DISPATCH_TEST_MODELS": func(t *testing.T) {
			if got := slices.Sorted(maps.Keys(resolveWith(t, testModelsEnv(nil)).Writing.TestModels)); !slices.Equal(got, []string{"claude-haiku-5-5", "grok-4.7"}) {
				t.Errorf("TestModels = %v", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_HOOKS": ""}), "DISPATCH_TEST_HOOKS=1 required with DISPATCH_TEST_MODELS")
			for _, bad := range []string{"grok-4.7", "grok-4.7=openai", "=azure"} {
				refusedWith(t, testModelsEnv(withOverrides(noAzureSignIn, map[string]string{"DISPATCH_TEST_MODELS": bad})), "DISPATCH_TEST_MODELS names "+`"`+bad+`"`)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS": "grok-4.7=azure,grok-4.7=azure"}), "DISPATCH_TEST_MODELS names grok-4.7 twice")
		},
		"DISPATCH_TEST_MODELS_AZURE_ENDPOINT": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_ENDPOINT": " https://other.example/models "})).Writing.TestModels["grok-4.7"].Endpoint; got != "https://other.example/models" {
				t.Errorf("Endpoint = %q", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_ENDPOINT": ""}), "DISPATCH_TEST_MODELS_AZURE_ENDPOINT missing")
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_ENDPOINT": "http://models.example/models"}), `DISPATCH_TEST_MODELS_AZURE_ENDPOINT="http://models.example/models" (expected an absolute https URL`)
		},
		"DISPATCH_TEST_MODELS_AZURE_API_VERSION": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_API_VERSION": " 2024-05-01-preview "})).Writing.TestModels["grok-4.7"].APIVersion; got != "2024-05-01-preview" {
				t.Errorf("APIVersion = %q", got)
			}
		},
		"DISPATCH_TEST_MODELS_AZURE_SCOPE": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_SCOPE": " https://ai.azure.com/.default "})).Writing.TestModels["grok-4.7"].Scope; got != "https://ai.azure.com/.default" {
				t.Errorf("Scope = %q", got)
			}
			refusedWith(t, testModelsEnv(noAzureSignIn), "needs the keyless Azure sign-in")
		},
		"DISPATCH_TEST_MODELS_AZURE_TOKENS_PER_MINUTE": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_TOKENS_PER_MINUTE": " 90000 "})).Writing.TestModels["grok-4.7"].TokensPerMinute; got != 90000 {
				t.Errorf("TokensPerMinute = %d, want 90000", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_AZURE_TOKENS_PER_MINUTE": ""}), "DISPATCH_TEST_MODELS_AZURE_TOKENS_PER_MINUTE missing")
		},
		"DISPATCH_TEST_MODELS_ANTHROPIC_ENDPOINT": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_ENDPOINT": " https://gateway.example "})).Writing.TestModels["claude-haiku-5-5"].Endpoint; got != "https://gateway.example" {
				t.Errorf("Endpoint = %q", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_ENDPOINT": "http://gateway.example?x=1"}),
				"DISPATCH_TEST_MODELS_ANTHROPIC_ENDPOINT cannot be read: it holds a query or a fragment, which an endpoint's URL has none of")
		},
		"DISPATCH_TEST_MODELS_ANTHROPIC_KEY_FILE": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_KEY_FILE": " /keys/gateway "})).Writing.TestModels["claude-haiku-5-5"].KeyFile; got != "/keys/gateway" {
				t.Errorf("KeyFile = %q", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_KEY_FILE": ""}), "DISPATCH_TEST_MODELS_ANTHROPIC_KEY_FILE missing")
		},
		"DISPATCH_TEST_MODELS_ANTHROPIC_TOKENS_PER_MINUTE": func(t *testing.T) {
			if got := resolveWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_TOKENS_PER_MINUTE": " 90000 "})).Writing.TestModels["claude-haiku-5-5"].TokensPerMinute; got != 90000 {
				t.Errorf("TokensPerMinute = %d, want 90000", got)
			}
			refusedWith(t, testModelsEnv(map[string]string{"DISPATCH_TEST_MODELS_ANTHROPIC_TOKENS_PER_MINUTE": "0"}), `DISPATCH_TEST_MODELS_ANTHROPIC_TOKENS_PER_MINUTE="0" (expected a positive integer)`)
		},
	}
	maps.Copy(cases, modelGroupCases(rewriteDefineModel, rewriteDefineGroup))
	// With none of the group's settings set, the server main builds boots with no Rewrite and no
	// Define, and their routes say no model group is set.
	kind := cases[rewriteDefineModel+"KIND"]
	cases[rewriteDefineModel+"KIND"] = func(t *testing.T) {
		kind(t)
		boot := resolveWith(t, nil)
		rewriteDefine, err := newRewriteDefine(boot.Writing, modelpace.New(modelpace.Config{}))
		if err != nil || rewriteDefine != nil {
			t.Fatalf("no group: Rewrite and Define %v (%v), want none", rewriteDefine, err)
		}
		database := storetest.Open(t)
		handler := routerFor(t, boot, routes.AppContextOptions{RewriteDefine: rewriteDefine, Store: database})
		ask := openAsk(t, handler, database)
		for _, c := range []struct {
			target string
			body   any
			code   string
		}{
			{"/api/v1/asks/" + ask + "/rewrites", nil, "REWRITE_NO_MODEL"},
			{"/api/v1/definitions", map[string]any{"ask_id": ask, "words": []string{"the store"}}, "DEFINE_NO_MODEL"},
		} {
			response := serve(handler, personRequest(t, http.MethodPost, c.target, c.body, "alice"))
			if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), `"`+c.code+`"`) {
				t.Errorf("POST %s with no group: %d %s, want 503 %s", c.target, response.Code, response.Body.String(), c.code)
			}
		}
	}
	return cases
}

// modelGroupCases are the cases of one model group's seven rows.
func modelGroupCases(prefix string, groupOf func(writingSettings) modelGroup) map[string]func(t *testing.T) {
	group := func(t *testing.T, env map[string]string) modelGroup {
		t.Helper()
		return groupOf(resolveWith(t, env).Writing)
	}
	return map[string]func(t *testing.T){
		prefix + "KIND": func(t *testing.T) {
			if got := group(t, azureGroup(prefix, map[string]string{prefix + "KIND": " azure "})).Kind; got != "azure" {
				t.Errorf("Kind = %q, want azure", got)
			}
			if got := group(t, anthropicGroup(prefix, nil)).Kind; got != "anthropic" {
				t.Errorf("Kind = %q, want anthropic", got)
			}
			if got := group(t, nil); got != (modelGroup{}) {
				t.Errorf("unset: %+v, want no model", got)
			}
			refusedWith(t, azureGroup(prefix, map[string]string{prefix + "KIND": "openai"}), prefix+`KIND="openai" (expected azure or anthropic)`)
			// An azure group alone reads the shared sign-in; an anthropic group does not.
			refusedWith(t, anthropicGroup(prefix, azureFederated), "DISPATCH_AZURE_TENANT_ID, DISPATCH_AZURE_CLIENT_ID, DISPATCH_AZURE_FEDERATED_TOKEN_FILE set, but neither DISPATCH_EMBEDDER nor DISPATCH_ANSWERER is azure and no model group's kind is azure")
			refusedWith(t, azureGroup(prefix, map[string]string{"DISPATCH_AZURE_CLIENT_ID": ""}), "DISPATCH_AZURE_CLIENT_ID missing")
			refusedWith(t, azureGroup(prefix, noAzureSignIn), prefix+"KIND=azure needs the keyless Azure sign-in")
		},
		prefix + "ENDPOINT": func(t *testing.T) {
			if got := group(t, azureGroup(prefix, map[string]string{prefix + "ENDPOINT": " https://other.example/openai/v1 "})).Endpoint; got != "https://other.example/openai/v1" {
				t.Errorf("Endpoint = %q", got)
			}
			if got := group(t, anthropicGroup(prefix, map[string]string{prefix + "ENDPOINT": "https://gateway.example"})).Endpoint; got != "https://gateway.example" {
				t.Errorf("Endpoint = %q", got)
			}
			// Plain HTTP is an anthropic gateway's alone.
			refusedWith(t, azureGroup(prefix, map[string]string{prefix + "ENDPOINT": "http://models.example/models"}), prefix+`ENDPOINT="http://models.example/models" (expected an absolute https URL`)
			refusedWith(t, anthropicGroup(prefix, map[string]string{prefix + "ENDPOINT": "http://gateway.example?x=1"}),
				prefix+"ENDPOINT cannot be read: it holds a query or a fragment, which an endpoint's URL has none of")
			if _, err := resolveBootConfig(bootEnvironment(azureGroup(prefix, map[string]string{prefix + "ENDPOINT": "https://user:secret@models.example/v1"}))); err == nil ||
				!strings.Contains(err.Error(), prefix+"ENDPOINT cannot be read: it holds a user name or a password, which an endpoint's URL has none of") ||
				strings.Contains(err.Error(), "secret") {
				t.Errorf("endpoint with credentials: err = %v, want refusal naming %sENDPOINT with no secret", err, prefix)
			}
		},
		prefix + "DEPLOYMENT": func(t *testing.T) {
			if got := group(t, azureGroup(prefix, map[string]string{prefix + "DEPLOYMENT": " Kimi-K3.1-Pro "})).Deployment; got != "Kimi-K3.1-Pro" {
				t.Errorf("Deployment = %q", got)
			}
		},
		prefix + "API_VERSION": func(t *testing.T) {
			if got := group(t, azureGroup(prefix, map[string]string{prefix + "API_VERSION": " 2024-05-01-preview "})).APIVersion; got != "2024-05-01-preview" {
				t.Errorf("APIVersion = %q", got)
			}
			refusedWith(t, anthropicGroup(prefix, map[string]string{prefix + "API_VERSION": "2024-05-01-preview"}), prefix+"API_VERSION set, but "+prefix+"KIND is anthropic")
		},
		prefix + "SCOPE": func(t *testing.T) {
			if got := group(t, azureGroup(prefix, map[string]string{prefix + "SCOPE": " https://ai.azure.com/.default "})).Scope; got != "https://ai.azure.com/.default" {
				t.Errorf("Scope = %q", got)
			}
			if got := group(t, azureGroup(prefix, nil)).Scope; got != embed.DefaultEntraScope {
				t.Errorf("unset: Scope = %q, want the embedder's", got)
			}
			refusedWith(t, anthropicGroup(prefix, map[string]string{prefix + "SCOPE": "https://ai.azure.com/.default"}), prefix+"SCOPE set, but "+prefix+"KIND is anthropic")
		},
		prefix + "KEY_FILE": func(t *testing.T) {
			if got := group(t, anthropicGroup(prefix, map[string]string{prefix + "KEY_FILE": " /keys/gateway "})).KeyFile; got != "/keys/gateway" {
				t.Errorf("KeyFile = %q", got)
			}
			refusedWith(t, azureGroup(prefix, map[string]string{prefix + "KEY_FILE": "/keys/gateway"}), prefix+"KEY_FILE set, but "+prefix+"KIND is azure")
		},
		prefix + "TOKENS_PER_MINUTE": func(t *testing.T) {
			if got := group(t, anthropicGroup(prefix, map[string]string{prefix + "TOKENS_PER_MINUTE": " 90000 "})).TokensPerMinute; got != 90000 {
				t.Errorf("TokensPerMinute = %d, want 90000", got)
			}
			refusedWith(t, anthropicGroup(prefix, map[string]string{prefix + "TOKENS_PER_MINUTE": "0"}), prefix+`TOKENS_PER_MINUTE="0" (expected a positive integer)`)
		},
	}
}
