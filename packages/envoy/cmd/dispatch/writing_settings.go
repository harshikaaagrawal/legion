package main

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/sjawhar/envoy/agentloop"
	"github.com/sjawhar/envoy/going"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/modelpace"
	"github.com/sjawhar/envoy/internal/dispatch/reviewer"
	"github.com/sjawhar/envoy/internal/redact"
)

// writing_settings.go reads the settings of a person's Rewrite and Define: the
// rule sets they apply, the model group they call, the deployments' quotas, and a test process's
// stand-in model and test models. It reads them into writingSettings, and a model group into the
// model it calls and its share of the pacer (modelGroup.agentloopModel, modelGroup.pace); it calls
// nothing and reads no file, so a model service that is down, or a key file not written yet, never
// refuses boot.

// The kinds of a model group.
const (
	// modelKindAzure is a chat deployment of an Azure AI Foundry resource, signed in to with the
	// shared Azure sign-in, as the answerer's DISPATCH_ANSWERER=azure is.
	modelKindAzure = "azure"
	// modelKindAnthropic is an Anthropic Messages service, such as the operator's model gateway,
	// which takes the key a file holds.
	modelKindAnthropic = "anthropic"
)

// modelGroupSpec is one model group's settings: the prefix of its settings, whose group it is and
// what its calls are, as a refusal names them, and what each of its calls is charged on the pacer
// at the least (modelpace.Charge), which a minute's quota must be more than
// (refuseQuotaNoCallFits): the reply bound of its calls, the most tokens one reply may hold, and
// the shortest system prompt of the calls it sends under the rule sets of DISPATCH_REVIEWER_RULES
// (leastPrompt).
type modelGroupSpec struct {
	prefix, whose, calls string
	replyBound           int
	leastPrompt          func(rules []reviewer.RuleSet) (int, error)
}

// rewriteDefineModelSpec is Rewrite and Define's model group, which sends rewrites and
// definitions.
var rewriteDefineModelSpec = modelGroupSpec{"DISPATCH_REWRITE_DEFINE_MODEL_", "Rewrite and Define's", "rewrites and definitions", reviewer.DefaultOutputTokens,
	reviewerPrompts(reviewer.PurposeRewrite, reviewer.PurposeDefine)}

// reviewerPrompts is the shortest system prompt of the reviewer package's calls of purposes under
// rules (reviewer.LeastSystemPromptRunes).
func reviewerPrompts(purposes ...string) func([]reviewer.RuleSet) (int, error) {
	return func(rules []reviewer.RuleSet) (int, error) {
		return reviewer.LeastSystemPromptRunes(rules, purposes...)
	}
}

// testModelSpec is the spec of the test models of kind (DISPATCH_TEST_MODELS_<KIND>_*). A test
// model is named in place of Rewrite and Define's group, so it sends rewrites and definitions too.
func testModelSpec(kind string) modelGroupSpec {
	return modelGroupSpec{testModelPrefixes[kind], testModelsWhose(kind), "rewrites and definitions", reviewer.DefaultOutputTokens,
		reviewerPrompts(reviewer.PurposeRewrite, reviewer.PurposeDefine)}
}

// leastCharge is the least any call of the group is charged on the pacer under rules: its
// shortest system prompt and its reply bound (modelpace.Charge).
func (s modelGroupSpec) leastCharge(rules []reviewer.RuleSet) (int, error) {
	least, err := s.leastPrompt(rules)
	if err != nil {
		return 0, fmt.Errorf("%s %s' shortest system prompt: %w", s.whose, s.calls, err)
	}
	return modelpace.Charge(least, s.replyBound), nil
}

// The reply bound of Rewrite and Define's calls, and the least the calls of their group and of
// the test models are charged under the default rule sets, as the settings table's descriptions
// state them.
var (
	rewriteDefineReplyBound  = strconv.Itoa(rewriteDefineModelSpec.replyBound)
	rewriteDefineLeastCharge = leastChargeText(rewriteDefineModelSpec)
	testModelsLeastCharge    = leastChargeText(testModelSpec(modelKindAzure))
)

// answererLeastCharge is the least the answerer's calls are charged: the estimated tokens of what
// every call of its run sends (going.LeastCallRunes), and no reply bound, since its request names
// none. No rule set changes it.
var answererLeastCharge = modelpace.Charge(going.LeastCallRunes(), 0)

// leastChargeText is the least the calls of spec are charged under reviewer.DefaultRules.
func leastChargeText(spec modelGroupSpec) string {
	charge, err := spec.leastCharge(reviewer.DefaultRules)
	if err != nil {
		panic(err)
	}
	return strconv.Itoa(charge)
}

// ruleSetNames is the names of sets, as a setting spells them.
func ruleSetNames(sets ...reviewer.RuleSet) []string {
	names := make([]string, len(sets))
	for i, set := range sets {
		names[i] = string(set)
	}
	return names
}

// writingSettings are the settings of Rewrite and Define, as resolveWritingSettings checked them.
// Every default keeps them off: their model group is unset.
type writingSettings struct {
	// ReviewerRules are the rule sets Rewrite and Define apply (DISPATCH_REVIEWER_RULES).
	ReviewerRules []reviewer.RuleSet
	// RewriteDefineModel is Rewrite and Define's model group (DISPATCH_REWRITE_DEFINE_MODEL_*).
	// Its Kind is "" where it is unset: no model.
	RewriteDefineModel modelGroup
	// DeploymentQuotas is each deployment's tokens-per-minute quota by its name
	// (DISPATCH_MODEL_DEPLOYMENT_QUOTAS), which the process's pacer (modelpace) takes.
	DeploymentQuotas map[string]int
	// TestModelURL is DISPATCH_TEST_MODEL_URL, read only under the test hooks: the stand-in
	// model every set group's Endpoint is.
	TestModelURL string
	// TestModels are the models a test request may name in its Dispatch-Test-Model header
	// (DISPATCH_TEST_MODELS), read only under the test hooks, by name: each is the group of its
	// kind's DISPATCH_TEST_MODELS_<KIND>_* settings with the name's id as its Deployment and the
	// name's effort, if it names one, as its Effort.
	TestModels map[string]modelGroup
}

// modelGroup is one model group as resolveModelGroup checked it. Kind is "" where the group is
// unset; the rest belongs to a set group, Kind's fields alone.
type modelGroup struct {
	Kind string
	// Endpoint is the base URL the kind's route is appended to: the group's own, or the stand-in
	// model's (StandIn).
	Endpoint string
	// Deployment is what each request names as its model: the Azure deployment's name or the
	// Anthropic model's id.
	Deployment string
	// APIVersion is the api-version query value of an azure group's requests, "" for none.
	APIVersion string
	// Scope is the token scope an azure group's sign-in asks for.
	Scope string
	// KeyFile is the file holding an anthropic group's key, read on each call.
	KeyFile string
	// TokensPerMinute is the group's ceiling on its share of its deployment's quota.
	TokensPerMinute int
	// TenantID, ClientID and FederatedToken are the shared Azure sign-in an azure group signs in
	// with.
	TenantID       string
	ClientID       string
	FederatedToken string
	// StandIn says Endpoint is DISPATCH_TEST_MODEL_URL's stand-in, called with no credential.
	StandIn bool
	// Effort is the reasoning effort a test model's name asks for (`<id>:<effort>`,
	// DISPATCH_TEST_MODELS), one of testModelEfforts. It is "" for a model group and for a test
	// model named by its id alone, which ask for their kind's own (agentloopModel).
	Effort string
}

// standInToken is the credential every call to the stand-in model presents (DISPATCH_TEST_MODEL_URL),
// which reads none.
const standInToken = "stand-in"

// agentloopModel is the model a set group calls through agentloop: an azure group's chat
// deployment (agentloop.OpenAIChat), its api-version on every request and a token of the shared
// Azure sign-in at its scope; an anthropic group's Messages service (agentloop.AnthropicMessages),
// its key file read on each call, so a key rewritten under the process is the next call's. A group
// beside the stand-in model presents no credential of its own. An anthropic group asks for no
// thinking (effort "off"). An azure group sends no reasoning effort at all. A
// test model whose name asks for an effort (`<id>:<effort>`, DISPATCH_TEST_MODELS) asks for that
// one on either kind. It reads no file and calls nothing.
func (g modelGroup) agentloopModel() (agentloop.Model, error) {
	var token func(context.Context) (string, error)
	switch {
	case g.StandIn:
		token = func(context.Context) (string, error) { return standInToken, nil }
	case g.Kind == modelKindAzure:
		source, err := embed.NewEntraTokenSource(embed.EntraConfig{
			TenantID: g.TenantID, ClientID: g.ClientID, TokenFile: g.FederatedToken, Scope: g.Scope,
		})
		if err != nil {
			return agentloop.Model{}, err
		}
		token = source.Token
	case g.Kind == modelKindAnthropic:
		keyFile := g.KeyFile
		token = func(context.Context) (string, error) {
			key, err := os.ReadFile(keyFile)
			if err != nil {
				return "", fmt.Errorf("read the model group's key file: %w", err)
			}
			return strings.TrimSpace(string(key)), nil
		}
	}
	endpoint := agentloop.Endpoint{BaseURL: strings.TrimRight(g.Endpoint, "/"), Token: token}
	var effort string
	switch g.Kind {
	case modelKindAzure:
		endpoint.Kind = agentloop.OpenAIChat
		if g.APIVersion != "" {
			endpoint.Query = url.Values{"api-version": {g.APIVersion}}
		}
		// agentloop sends the effort "off" as `none` on Chat Completions, and a Foundry chat
		// deployment refuses `none` (measured on grok-4.7), so an azure group sends no reasoning
		// effort at all.
		effort = ""
	case modelKindAnthropic:
		endpoint.Kind = agentloop.AnthropicMessages
		effort = "off"
	default:
		return agentloop.Model{}, fmt.Errorf("a model group of kind %q calls no model", g.Kind)
	}
	if g.Effort != "" {
		effort = g.Effort
	}
	return agentloop.Model{Endpoint: endpoint, ID: g.Deployment, Effort: effort}, nil
}

// share is what the group asks of its deployment on the pacer: the deployment as the pacer keys
// it (pacedDeployment), with the group's tokens-per-minute setting the ceiling on its share. The
// boot weighs this same share against the least the group's calls are charged
// (refuseQuotaNoCallFits).
func (g modelGroup) share() (modelpace.Share, error) {
	deployment, err := pacedDeployment(g.Kind, g.Endpoint, g.Deployment)
	if err != nil {
		return modelpace.Share{}, fmt.Errorf("the model group's endpoint %q is not a URL", g.Endpoint)
	}
	return modelpace.Share{Deployment: deployment, TokensPerMinute: g.TokensPerMinute}, nil
}

// pace is the group's share of its deployment on pacer, the process's one pacer (modelpace): its
// tokens-per-minute setting is the ceiling on that share.
func (g modelGroup) pace(pacer *modelpace.Pacer) (*modelpace.Caller, error) {
	share, err := g.share()
	if err != nil {
		return nil, err
	}
	return pacer.Join(share), nil
}

// resolveWritingSettings reads the settings of Rewrite and Define and refuses, naming the setting,
// every value they could not run on: a rule set they do not apply, a malformed quota, a model
// group set in part (resolveModelGroup), a minute's quota no call of the calls it paces fits in
// (refuseQuotaNoCallFits), and DISPATCH_TEST_MODEL_URL and DISPATCH_TEST_MODELS without the test
// hooks. DISPATCH_REVIEWER_RULES left unset is the default the reviewer package exports, the one
// place that default is written. answerer is the answerer the boot resolved (resolveAnswerer),
// whose quota paces a group on its deployment.
func resolveWritingSettings(env settingValues, testHooksEnabled bool, answerer answererConfig) (writingSettings, error) {
	var cfg writingSettings
	if err := testHookURL(env, "DISPATCH_TEST_MODEL_URL", testHooksEnabled, &cfg.TestModelURL); err != nil {
		return writingSettings{}, err
	}
	var err error
	if cfg.TestModels, err = resolveTestModels(env, testHooksEnabled, cfg.TestModelURL); err != nil {
		return writingSettings{}, err
	}
	spec := rewriteDefineModelSpec
	if cfg.RewriteDefineModel, err = resolveModelGroup(env, spec.prefix, spec.whose, cfg.TestModelURL); err != nil {
		return writingSettings{}, err
	}
	if cfg.ReviewerRules, err = listSetting(env, "DISPATCH_REVIEWER_RULES", reviewer.AllRuleSets, reviewer.DefaultRules); err != nil {
		return writingSettings{}, err
	}
	if cfg.DeploymentQuotas, err = deploymentQuotas(env); err != nil {
		return writingSettings{}, err
	}
	if err := refuseQuotaNoCallFits(cfg, answerer); err != nil {
		return writingSettings{}, err
	}
	return cfg, nil
}

// refuseQuotaNoCallFits refuses a minute's quota that could serve no call of Rewrite and Define's
// model group, of a test model or of the answerer: one at or under the least any of the calls the
// caller sends is charged. A group's least is its reply bound and the estimated tokens of the
// shortest system prompt of its calls under DISPATCH_REVIEWER_RULES (modelGroupSpec.leastCharge,
// modelpace.Charge, the charge the pacer takes): Rewrite and Define's rewrites and definitions.
// The answerer's is the estimated tokens of what every call of its run sends, the rules' system
// message and the search tool (going.LeastCallRunes), and no reply bound, since its request names
// none. The pacer charges a call its prompt, the system prompt and the user message together, and
// its whole reply bound before the call is sent, and refuses for good a call that costs more than
// a minute's whole quota; every call's user message holds some of the text. Under such a quota
// every call would fail with nothing at boot saying why: each Rewrite and each Define would fail,
// and each question would end unanswered. Three settings can be a group's quota, and each is
// weighed as the pacer reads it, from the shares main joins the pacer with (modelGroup.share,
// answererConfig.share):
//
//   - the group's own _TOKENS_PER_MINUTE ceiling;
//   - the quota DISPATCH_MODEL_DEPLOYMENT_QUOTAS names for the group's deployment, which is then
//     the deployment's rate;
//   - where it names none, the quota answerer states, if the group's deployment is the
//     answerer's as the pacer keys it (pacedDeployment). An answerer of another kind, on another
//     endpoint host or of another deployment is another limiter, and is not weighed.
//
// The answerer's quota is weighed as a ceiling is: DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE, the
// ceiling on its share; and so is the quota DISPATCH_MODEL_DEPLOYMENT_QUOTAS names for its
// deployment. A test model serves Rewrite and Define's rewrites and definitions, so it is held to
// the shortest of them. A quota for a deployment that no group, no test model and not the
// answerer names is not weighed.
func refuseQuotaNoCallFits(cfg writingSettings, answerer answererConfig) error {
	const why = "each call is charged its prompt's estimated tokens and its whole reply bound before it is sent, so a minute's quota no larger could serve no call"
	// stated is what the answerer asks of its deployment. A share of no tokens states no quota,
	// as the pacer reads it: the endpoint form's, and that of no answerer.
	stated, err := answerer.share()
	if err != nil {
		return err
	}
	// weigh refuses asked, a share whose calls are charged least at the fewest (charged says so),
	// where its ceiling, the setting ceiling, or the quota DISPATCH_MODEL_DEPLOYMENT_QUOTAS names
	// for its deployment, the one the setting deployment names, is not more than least. A share of
	// no tokens sets no ceiling, as the pacer reads it. named says the quotas name its deployment.
	weigh := func(asked modelpace.Share, least int, charged, ceiling, deployment string) (named bool, err error) {
		if 0 < asked.TokensPerMinute && asked.TokensPerMinute <= least {
			return false, fmt.Errorf("%s=%d is not more than %s: %s", ceiling, asked.TokensPerMinute, charged, why)
		}
		quota, named := cfg.DeploymentQuotas[asked.Deployment.Name]
		if named && quota <= least {
			return true, fmt.Errorf("%s names %s=%d, not more than %s, which go to that deployment (%s): %s",
				deploymentQuotasSetting, asked.Deployment.Name, quota, charged, deployment, why)
		}
		return named, nil
	}
	// refuse weighs a set group's ceiling, then the quota that paces its deployment, against the
	// least its calls are charged. ceiling and deployment are the settings that name the group's
	// two.
	refuse := func(spec modelGroupSpec, group modelGroup, ceiling, deployment string) error {
		if group.Kind == "" {
			return nil
		}
		asked, err := group.share()
		if err != nil {
			return err
		}
		least, err := spec.leastCharge(cfg.ReviewerRules)
		if err != nil {
			return err
		}
		charged := fmt.Sprintf("%d, the least %s %s are charged (a reply bound of %d tokens and the shortest system prompt of those calls)", least, spec.whose, spec.calls, spec.replyBound)
		if named, err := weigh(asked, least, charged, ceiling, deployment); named || err != nil {
			return err
		}
		if stated.StatesQuota && stated.Deployment == asked.Deployment && 0 < stated.TokensPerMinute && stated.TokensPerMinute <= least {
			return fmt.Errorf("%s=%d is not more than %s, which go to the answerer's deployment (%s) and are paced at its quota, since %s names none for it: %s",
				answererQuotaSetting, stated.TokensPerMinute, charged, deployment, deploymentQuotasSetting, why)
		}
		return nil
	}
	spec := rewriteDefineModelSpec
	if err := refuse(spec, cfg.RewriteDefineModel, spec.prefix+"TOKENS_PER_MINUTE", spec.prefix+"DEPLOYMENT"); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.TestModels)) {
		group := cfg.TestModels[name]
		spec := testModelSpec(group.Kind)
		if err := refuse(spec, group, spec.prefix+"TOKENS_PER_MINUTE", testModelsSetting); err != nil {
			return err
		}
	}
	if answerer.Place == "" {
		return nil
	}
	// The answerer's own calls, on its share, whose ceiling its form states, and on its
	// deployment's limiter, paced at the quota DISPATCH_MODEL_DEPLOYMENT_QUOTAS names for it.
	charged := fmt.Sprintf("%d, the least the answerer's calls are charged (its system prompt and its search tool, and no reply bound)", answererLeastCharge)
	_, err = weigh(stated, answererLeastCharge, charged, answererQuotaSetting, answerer.deploymentSetting())
	return err
}

// answererQuotaSetting states the quota of the answerer's deployment under DISPATCH_ANSWERER=azure.
const answererQuotaSetting = azureChatSettingPrefix + "TOKENS_PER_MINUTE"

// modelGroupsReadSignIn reports whether a model group reads the shared Azure sign-in beside an
// azure embedder and an azure answerer: Rewrite and Define's group set with a kind that is not
// anthropic, or a test model of DISPATCH_TEST_MODELS whose kind is not. An azure group reads it,
// and a group whose kind is missing or unknown is counted too, so resolveModelGroup's refusal of
// that kind is the one an operator reads, not a refusal of the sign-in beside it.
func modelGroupsReadSignIn(env settingValues) bool {
	prefix := rewriteDefineModelSpec.prefix
	if len(settingsSet(env, prefix)) > 0 && strings.TrimSpace(env.get(prefix+"KIND")) != modelKindAnthropic {
		return true
	}
	for _, entry := range strings.Split(env.get(testModelsSetting), ",") {
		if _, kind, found := strings.Cut(entry, "="); found && strings.TrimSpace(kind) != modelKindAnthropic {
			return true
		}
	}
	return false
}

// modelKinds is what each kind of model group reads: the schemes its endpoint may have, the route
// its client appends to the endpoint, and the settings of a group it takes no value from, with
// why.
var modelKinds = map[string]struct {
	schemes []string
	route   string
	notRead []string
	why     string
}{
	modelKindAzure: {schemes: []string{"https"}, route: "/chat/completions", notRead: []string{"KEY_FILE"},
		why: "an azure group signs in with the shared Azure sign-in and presents no key"},
	// The model gateway serves plain HTTP inside the cluster: http is taken for a cluster-local
	// host alone (embed.ClusterLocalHost).
	modelKindAnthropic: {schemes: []string{"http", "https"}, route: "/v1/messages", notRead: []string{"API_VERSION", "SCOPE"},
		why: "an anthropic group sends no api-version and asks for no Azure token"},
}

// resolveModelGroup reads the model group whose settings begin with prefix. A group none of whose
// settings is set is unset, which is no model. A set group is refused, naming the settings, when
// its kind is neither azure nor anthropic; when it is missing a setting it needs (its kind, its
// endpoint, its deployment, its tokens-per-minute ceiling, and an anthropic group's key file);
// when it sets one its kind does not read (an azure group's key file, an anthropic group's
// api-version or scope); when its endpoint or its ceiling is malformed, or its endpoint is http
// on a host outside the cluster (embed.ClusterLocalHost); and when an azure group finds the shared
// Azure sign-in unset or set in part. Under testModelURL, the stand-in takes the place of the
// group's endpoint and credential: the group needs neither, refuses its endpoint, key file and
// scope, and reads no sign-in.
func resolveModelGroup(env settingValues, prefix, whose, testModelURL string) (modelGroup, error) {
	set := settingsSet(env, prefix)
	if len(set) == 0 {
		return modelGroup{}, nil
	}
	value := func(field string) string { return strings.TrimSpace(env.get(prefix + field)) }
	group := modelGroup{Kind: value("KIND"), Deployment: value("DEPLOYMENT"), APIVersion: value("API_VERSION")}
	kind, known := modelKinds[group.Kind]
	if group.Kind != "" && !known {
		return modelGroup{}, fmt.Errorf("%sKIND=%q (expected azure or anthropic)", prefix, group.Kind)
	}
	needed := []string{"KIND", "ENDPOINT", "DEPLOYMENT", "TOKENS_PER_MINUTE"}
	switch {
	case testModelURL != "":
		needed = slices.DeleteFunc(needed, func(field string) bool { return field == "ENDPOINT" })
	case group.Kind == modelKindAnthropic:
		needed = append(needed, "KEY_FILE")
	}
	var missing []string
	for _, field := range needed {
		if value(field) == "" {
			missing = append(missing, prefix+field)
		}
	}
	if len(missing) > 0 {
		return modelGroup{}, fmt.Errorf("%s set, but %s missing: %s model group is set whole or not at all", strings.Join(set, ", "), strings.Join(missing, ", "), whose)
	}
	for _, field := range kind.notRead {
		if value(field) != "" {
			return modelGroup{}, fmt.Errorf("%s%s set, but %sKIND is %s: %s", prefix, field, prefix, group.Kind, kind.why)
		}
	}
	tokens, err := positiveSetting(env, prefix+"TOKENS_PER_MINUTE")
	if err != nil {
		return modelGroup{}, err
	}
	group.TokensPerMinute = tokens
	if testModelURL != "" {
		for _, field := range []string{"ENDPOINT", "KEY_FILE", "SCOPE"} {
			if value(field) != "" {
				return modelGroup{}, fmt.Errorf("%s%s set beside DISPATCH_TEST_MODEL_URL: the stand-in model takes the place of the group's endpoint and credential, so set one or the other", prefix, field)
			}
		}
		group.Endpoint, group.StandIn = testModelURL, true
		return group, nil
	}
	group.Endpoint = value("ENDPOINT")
	if err := credentialURLRefusal(prefix+"ENDPOINT", "an endpoint's URL", group.Endpoint); err != nil {
		return modelGroup{}, err
	}
	parsed, err := url.Parse(group.Endpoint)
	if err != nil || !slices.Contains(kind.schemes, parsed.Scheme) || parsed.Host == "" || strings.ContainsAny(group.Endpoint, "?#") {
		return modelGroup{}, fmt.Errorf("%sENDPOINT=%q (expected an absolute %s URL with a host and no query or fragment, the base URL %s is appended to)",
			prefix, redact.URL(group.Endpoint), strings.Join(kind.schemes, " or "), kind.route)
	}
	if parsed.Scheme == "http" && !embed.ClusterLocalHost(parsed.Hostname()) {
		return modelGroup{}, fmt.Errorf("%sENDPOINT=%q is http to a host outside the cluster, which would carry %s model group's key in clear text: use https, or http to localhost, a loopback address or a cluster Service (*.svc, *.cluster.local)",
			prefix, redact.URL(group.Endpoint), whose)
	}
	if group.Kind == modelKindAnthropic {
		group.KeyFile = value("KEY_FILE")
		return group, nil
	}
	group.Scope = cmp.Or(value("SCOPE"), embed.DefaultEntraScope)
	signIn := readAzureSignIn(env)
	group.TenantID, group.ClientID, group.FederatedToken = signIn.TenantID, signIn.ClientID, signIn.TokenFile
	switch {
	case len(signIn.set) == 0:
		return modelGroup{}, fmt.Errorf("%sKIND=azure needs the keyless Azure sign-in (%s): %s model group takes no API key", prefix, azureKeylessNames, whose)
	case len(signIn.missing) > 0:
		return modelGroup{}, signIn.refusePartial()
	}
	return group, nil
}

// testModelsSetting lists the models a test request may name in its Dispatch-Test-Model header.
const testModelsSetting = "DISPATCH_TEST_MODELS"

// testModelPrefixes are the prefixes of the settings of the test models of each kind
// (DISPATCH_TEST_MODELS_<KIND>_*): where a test model of the kind is called, with what credential,
// and the ceiling of its share of its deployment.
var testModelPrefixes = map[string]string{
	modelKindAzure:     "DISPATCH_TEST_MODELS_AZURE_",
	modelKindAnthropic: "DISPATCH_TEST_MODELS_ANTHROPIC_",
}

// testModelsWhose is whose group the test models of kind are, as a refusal names it.
func testModelsWhose(kind string) string {
	return "the " + kind + " test models'"
}

// testModelEfforts are the reasoning efforts a test model's name may ask for: the words agentloop
// reads on each protocol it speaks. off asks for no reasoning (OpenAI's protocols send it as
// `none`, Anthropic's turn thinking off), minimal is Anthropic's low, and low, medium and high are
// each provider's own.
var testModelEfforts = []string{"off", "minimal", "low", "medium", "high"}

// resolveTestModels reads DISPATCH_TEST_MODELS: a comma list of name=kind, each name once, kind
// azure or anthropic, refused without the test hooks. A name is a model's id, or `<id>:<effort>`
// with effort one of testModelEfforts, which asks that model for that effort; an effort not in
// that list is refused, naming it. The test models of one kind are that kind's
// DISPATCH_TEST_MODELS_<KIND>_* settings read as a model group of the kind (resolveTestModelKind),
// each with its name's id as the deployment its requests name. The settings of a kind that no
// listed model has are refused. Unset, it is nil.
func resolveTestModels(env settingValues, testHooksEnabled bool, testModelURL string) (map[string]modelGroup, error) {
	raw := strings.TrimSpace(env.get(testModelsSetting))
	if raw != "" && !testHooksEnabled {
		return nil, fmt.Errorf("DISPATCH_TEST_HOOKS=1 required with %s", testModelsSetting)
	}
	models := map[string]modelGroup{}
	kinds := map[string]modelGroup{}
	for _, entry := range strings.Split(raw, ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		name, kind, found := strings.Cut(entry, "=")
		name, kind = strings.TrimSpace(name), strings.TrimSpace(kind)
		id, effort, named := strings.Cut(name, ":")
		prefix, known := testModelPrefixes[kind]
		if !found || id == "" || !known {
			return nil, fmt.Errorf("%s names %q (expected a comma list of name=kind, each a model's name and its kind, azure or anthropic)", testModelsSetting, entry)
		}
		if named && !slices.Contains(testModelEfforts, effort) {
			return nil, fmt.Errorf("%s names %s, whose effort %q is not one agentloop takes (expected <id> or <id>:<effort>, the effort one of %s)",
				testModelsSetting, name, effort, strings.Join(testModelEfforts, ", "))
		}
		if _, twice := models[name]; twice {
			return nil, fmt.Errorf("%s names %s twice", testModelsSetting, name)
		}
		group, resolved := kinds[kind]
		if !resolved {
			var err error
			if group, err = resolveTestModelKind(env, prefix, kind, testModelURL); err != nil {
				return nil, err
			}
			kinds[kind] = group
		}
		group.Deployment, group.Effort = id, effort
		models[name] = group
	}
	for kind, prefix := range testModelPrefixes {
		if _, listed := kinds[kind]; !listed {
			if set := settingsSet(env, prefix); len(set) > 0 {
				return nil, fmt.Errorf("%s set, but %s names no %s model", strings.Join(set, ", "), testModelsSetting, kind)
			}
		}
	}
	if len(models) == 0 {
		return nil, nil
	}
	return models, nil
}

// resolveTestModelKind reads the settings of the test models of kind under prefix as
// resolveModelGroup reads a model group of that kind, so it refuses each shape a group is refused
// for: its endpoint, an anthropic model's key file and the ceiling are needed, and beside the
// stand-in model (testModelURL) the ceiling alone, every call then going to the stand-in. A kind
// has no row for a field its group would not read (an azure key file, an anthropic api-version or
// scope), so each such field reads as unset.
func resolveTestModelKind(env settingValues, prefix, kind, testModelURL string) (modelGroup, error) {
	whose := testModelsWhose(kind)
	if len(settingsSet(env, prefix)) == 0 {
		return modelGroup{}, fmt.Errorf("%s names an %s model, but no %s* setting is set: %s group is set whole or not at all", testModelsSetting, kind, prefix, whose)
	}
	asGroup := maps.Clone(env)
	for _, field := range []string{"ENDPOINT", "API_VERSION", "SCOPE", "KEY_FILE", "TOKENS_PER_MINUTE"} {
		if _, listed := asGroup[prefix+field]; !listed {
			asGroup[prefix+field] = settingValue{}
		}
	}
	asGroup[prefix+"KIND"] = settingValue{value: kind, set: true}
	asGroup[prefix+"DEPLOYMENT"] = settingValue{value: testModelsSetting, set: true}
	return resolveModelGroup(asGroup, prefix, whose, testModelURL)
}

// deploymentQuotasSetting gives each deployment's tokens-per-minute quota, by the deployment's
// name.
const deploymentQuotasSetting = "DISPATCH_MODEL_DEPLOYMENT_QUOTAS"

// deploymentQuotas reads DISPATCH_MODEL_DEPLOYMENT_QUOTAS: a comma list of name=tokens_per_minute,
// each name once, each quota a positive integer. Unset, it is nil.
func deploymentQuotas(env settingValues) (map[string]int, error) {
	raw := strings.TrimSpace(env.get(deploymentQuotasSetting))
	if raw == "" {
		return nil, nil
	}
	quotas := map[string]int{}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		deployment, tokens, found := strings.Cut(entry, "=")
		deployment, tokens = strings.TrimSpace(deployment), strings.TrimSpace(tokens)
		quota, err := strconv.Atoi(tokens)
		if !found || deployment == "" || err != nil || strings.TrimLeft(tokens, "0123456789") != "" || quota < 1 {
			return nil, fmt.Errorf("%s names %q (expected a comma list of name=tokens_per_minute, each a deployment's name and its quota, a positive integer)", deploymentQuotasSetting, entry)
		}
		if _, twice := quotas[deployment]; twice {
			return nil, fmt.Errorf("%s names %s twice", deploymentQuotasSetting, deployment)
		}
		quotas[deployment] = quota
	}
	return quotas, nil
}

// listSetting reads a comma list of rule sets from known, each once in the order given; unset or
// empty, it is fallback.
func listSetting(env settingValues, name string, known, fallback []reviewer.RuleSet) ([]reviewer.RuleSet, error) {
	raw := strings.TrimSpace(env.get(name))
	if raw == "" {
		return slices.Clone(fallback), nil
	}
	list := []reviewer.RuleSet{}
	for _, entry := range strings.Split(raw, ",") {
		item := reviewer.RuleSet(strings.TrimSpace(entry))
		if item == "" || slices.Contains(list, item) {
			continue
		}
		if !slices.Contains(known, item) {
			return nil, fmt.Errorf("%s names %q, which is not one of %s", name, item, strings.Join(ruleSetNames(known...), ", "))
		}
		list = append(list, item)
	}
	return list, nil
}
