package main

import (
	"strconv"

	"github.com/sjawhar/envoy/internal/dispatch/embed"
)

var _ = declareSettingGroup(settingGroup{
	Order: 110,
	Settings: []setting{
		{Name: "DISPATCH_ANSWERER", Required: "no",
			Description: "Where Dispatch's server generates text: `azure` (a chat deployment of an Azure AI Foundry resource, configured by the `DISPATCH_AZURE_CHAT_*` settings and the shared Azure sign-in) or `endpoint` (any OpenAI-shaped chat completions service, configured by the `DISPATCH_CHAT_*` settings). Unset, no model is configured and the server starts and says so; each group is refused by the place that does not read it."},
		{Name: "DISPATCH_AZURE_CHAT_ENDPOINT", Required: "when `DISPATCH_ANSWERER` is `azure`",
			Description: "The base URL `/chat/completions` is appended to, such as `https://<resource>.services.ai.azure.com/models`: an absolute https URL with a host and no query or fragment. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone."},
		{Name: "DISPATCH_AZURE_CHAT_DEPLOYMENT", Required: "when `DISPATCH_ANSWERER` is `azure`",
			Description: "Name of the chat deployment the endpoint serves, sent as each request's model."},
		{Name: "DISPATCH_AZURE_CHAT_API_VERSION", Required: "no",
			Description: "The `api-version` query value each request carries, such as `2024-05-01-preview`; unset, a request sends no `api-version`, which is what the Azure OpenAI endpoint takes."},
		{Name: "DISPATCH_AZURE_CHAT_SCOPE", Default: "`" + embed.DefaultEntraScope + "`, the scope the embedder asks for", Required: "no",
			Description: "The token scope the federated sign-in asks for. It is configuration because one Azure AI Foundry resource serves two inference families: the models inference endpoint (`https://<resource>.services.ai.azure.com/models`, an `api-version`, scope `https://cognitiveservices.azure.com/.default`) and the Azure OpenAI endpoint (`https://<resource>.services.ai.azure.com/openai/v1`, no `api-version`, scope `https://ai.azure.com/.default`), and which of the two a deployment serves is named by that deployment rather than here."},
		{Name: "DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE", Required: "when `DISPATCH_ANSWERER` is `azure`",
			Description: "The deployment's tokens-per-minute quota, a positive integer, which paces the answerer's calls. Every caller of that deployment in the process, a model group among them, shares one limiter, paced at this quota where `DISPATCH_MODEL_DEPLOYMENT_QUOTAS` names none for the deployment. It is also the ceiling on the answerer's own share. Each answerer call reserves its request's estimated tokens before it is sent, at four characters a token and with no reply bound, and every call sends the rules' system prompt and the search tool, so a quota not more than that least, " + strconv.Itoa(answererLeastCharge) + " tokens, could serve no answer and refuses startup. A model group calls that deployment when its `_KIND` is `azure`, its `_ENDPOINT` has the host of `DISPATCH_AZURE_CHAT_ENDPOINT` and its `_DEPLOYMENT` is `DISPATCH_AZURE_CHAT_DEPLOYMENT`. Where this quota paces such a group, a quota not more than the least a call of the group is charged, its reply bound and its shortest system prompt (the group's `_TOKENS_PER_MINUTE` states it), could serve none of them and refuses startup."},
		{Name: "DISPATCH_CHAT_ENDPOINT", Required: "when `DISPATCH_ANSWERER` is `endpoint`",
			Description: "The base URL `/chat/completions` is appended to: an absolute https URL with a host and no query or fragment. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone."},
		{Name: "DISPATCH_CHAT_TOKEN_FILE", Required: "when `DISPATCH_ANSWERER` is `endpoint`",
			Description: "Path of the file holding the bearer token every call to that endpoint presents, re-read on each call, as `DISPATCH_AZURE_FEDERATED_TOKEN_FILE` is, so a rotation needs no restart. It names a file rather than being the `_FILE` form of a value: there is no `DISPATCH_CHAT_TOKEN`."},
		{Name: "DISPATCH_CHAT_MODEL", Required: "when `DISPATCH_ANSWERER` is `endpoint`",
			Description: "The model each request names."},
	},
})
