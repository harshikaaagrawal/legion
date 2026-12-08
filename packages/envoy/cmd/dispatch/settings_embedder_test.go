package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/embed"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_EMBEDDER": func(t *testing.T) {
		if boot := resolveWith(t, nil); boot.Embedder.Place != embed.PlaceBedrock {
			t.Errorf("unset: Embedder.Place = %q, want bedrock", boot.Embedder.Place)
		}
		if boot := resolveWith(t, map[string]string{"DISPATCH_EMBEDDER": "bedrock"}); boot.Embedder.Place != embed.PlaceBedrock {
			t.Errorf("bedrock: Embedder.Place = %q", boot.Embedder.Place)
		}
		refusedWith(t, map[string]string{"DISPATCH_EMBEDDER": "cohere"}, `DISPATCH_EMBEDDER="cohere" (expected bedrock or azure)`)
		// The place newEmbedder builds: Azure's client, named by the endpoint's host.
		if embedder := azureEmbedderFor(t, nil); !strings.HasPrefix(embedder.Identity(), "azure:") {
			t.Errorf("DISPATCH_EMBEDDER=azure built %s, want an Azure identity", embedder.Identity())
		}
	},
	"DISPATCH_AZURE_EMBED_ENDPOINT": func(t *testing.T) {
		boot := resolveWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_ENDPOINT": " https://Embed.Example/models/ "}))
		if boot.Embedder.AzureEndpoint != "https://Embed.Example/models/" {
			t.Errorf("AzureEndpoint = %q, want the trimmed URL", boot.Embedder.AzureEndpoint)
		}
		if embedder := azureEmbedderFor(t, map[string]string{"DISPATCH_AZURE_EMBED_ENDPOINT": "https://Embed.Example/models/"}); embedder.Identity() != "azure:embed.example/embed-v-4-0" {
			t.Errorf("Identity() = %q, want the endpoint's host", embedder.Identity())
		}
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_ENDPOINT": ""}), "DISPATCH_AZURE_EMBED_ENDPOINT is required")
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_ENDPOINT": "http://embed.example/models"}), "DISPATCH_AZURE_EMBED_ENDPOINT=")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_EMBED_ENDPOINT": "https://embed.example/models"}, "DISPATCH_AZURE_EMBED_ENDPOINT set, but DISPATCH_EMBEDDER is unset")
	},
	"DISPATCH_AZURE_EMBED_DEPLOYMENT": func(t *testing.T) {
		if boot := resolveWith(t, azureEmbedEnvironment(nil)); boot.Embedder.AzureDeployment != "embed-v-4-0" {
			t.Errorf("unset: AzureDeployment = %q, want embed-v-4-0", boot.Embedder.AzureDeployment)
		}
		if embedder := azureEmbedderFor(t, map[string]string{"DISPATCH_AZURE_EMBED_DEPLOYMENT": " cohere-embed "}); embedder.Identity() != "azure:embed.example/cohere-embed" {
			t.Errorf("Identity() = %q, want the trimmed deployment", embedder.Identity())
		}
		refusedWith(t, map[string]string{"DISPATCH_AZURE_EMBED_DEPLOYMENT": "cohere-embed"}, "DISPATCH_AZURE_EMBED_DEPLOYMENT set, but DISPATCH_EMBEDDER is unset")
	},
	"DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE": func(t *testing.T) {
		if embedder := azureEmbedderFor(t, map[string]string{"DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE": " 90000 "}); embedder.Limits().BackgroundTokensPerMinute != 60_000 {
			t.Errorf("BackgroundTokensPerMinute = %d, want two thirds of 90,000", embedder.Limits().BackgroundTokensPerMinute)
		}
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE": ""}), "DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE is required")
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE": "0"}), `DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE="0"`)
		refusedWith(t, map[string]string{"DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE": "90000"}, "DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE set, but DISPATCH_EMBEDDER is unset")
	},
	"DISPATCH_AZURE_EMBED_KEY": func(t *testing.T) {
		if boot := resolveWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY": " bare-key "})); boot.Embedder.AzureKey != "bare-key" {
			t.Errorf("bare: AzureKey = %q", boot.Embedder.AzureKey)
		}
		file := writeFile(t, "azure-key", "  file-key\n")
		if boot := resolveWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": file})); boot.Embedder.AzureKey != "file-key" {
			t.Errorf("both: AzureKey = %q, want the file's", boot.Embedder.AzureKey)
		}
		if boot := resolveWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY": "", "DISPATCH_AZURE_EMBED_KEY_FILE": file})); boot.Embedder.AzureKey != "file-key" {
			t.Errorf("file alone: AzureKey = %q, want the file's", boot.Embedder.AzureKey)
		}
		// An unreadable or blank file refuses, naming both variables and why, never the path,
		// rather than falling back to the bare key. A made-up seed pasted where the path goes
		// is named nowhere in the refusal.
		missing := filepath.Join(t.TempDir(), "missing")
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": missing}),
			"DISPATCH_AZURE_EMBED_KEY_FILE names a file that cannot be read (it does not exist), and DISPATCH_AZURE_EMBED_KEY is not read in its place")
		const pastedSeed = "SUAMADEUPPASTEDSEEDSHAPE0123456789ABCDEFGHIJKLMNOPQRSTUV"
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": pastedSeed}),
			"DISPATCH_AZURE_EMBED_KEY_FILE names a file that cannot be read (it does not exist), and DISPATCH_AZURE_EMBED_KEY is not read in its place")
		if _, err := resolveBootConfig(bootEnvironment(azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": pastedSeed}))); err == nil || strings.Contains(err.Error(), pastedSeed[:10]) {
			t.Errorf("a seed pasted as DISPATCH_AZURE_EMBED_KEY_FILE: err = %v, want a refusal holding none of it", err)
		}
		blank := writeFile(t, "blank", "\n")
		refusedWith(t, azureEmbedEnvironment(map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": blank}),
			"DISPATCH_AZURE_EMBED_KEY_FILE names a file that is empty, and DISPATCH_AZURE_EMBED_KEY is not read in its place")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_EMBED_KEY": "bare-key"}, "DISPATCH_AZURE_EMBED_KEY set, but DISPATCH_EMBEDDER is unset")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": file}, "DISPATCH_AZURE_EMBED_KEY_FILE set, but DISPATCH_EMBEDDER is unset")
		if _, ok := azureEmbedderFor(t, map[string]string{"DISPATCH_AZURE_EMBED_KEY_FILE": file}).(*embed.AzureClient); !ok {
			t.Error("the key form built no Azure client")
		}
	},
	"DISPATCH_AZURE_TENANT_ID": func(t *testing.T) {
		if boot := resolveWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_TENANT_ID": " tenant "}))); boot.Embedder.AzureTenantID != "tenant" {
			t.Errorf("AzureTenantID = %q", boot.Embedder.AzureTenantID)
		}
		// The sign-in is shared: a Bedrock embedder beside an Azure answerer resolves, and the
		// three rows are read by the answerer.
		boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_TENANT_ID": " tenant "}))
		if boot.Embedder.Place != embed.PlaceBedrock || boot.Embedder.AzureTenantID != "" || boot.Answerer.TenantID != "tenant" {
			t.Errorf("bedrock embedder beside an azure answerer: Embedder.Place = %q, Embedder.AzureTenantID = %q, Answerer.TenantID = %q",
				boot.Embedder.Place, boot.Embedder.AzureTenantID, boot.Answerer.TenantID)
		}
		refusedWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_TENANT_ID": ""})), "DISPATCH_AZURE_TENANT_ID missing")
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_TENANT_ID": ""}), "DISPATCH_AZURE_TENANT_ID missing")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_TENANT_ID": "tenant"}, "DISPATCH_AZURE_TENANT_ID set, but neither DISPATCH_EMBEDDER nor DISPATCH_ANSWERER is azure and no model group's kind is azure: the shared Azure sign-in is read by the embedder or the answerer that is azure, and by each azure model group")
		if embedder := azureEmbedderFor(t, azureKeyless); embedder.Identity() != "azure:embed.example/embed-v-4-0" {
			t.Errorf("keyless: Identity() = %q", embedder.Identity())
		}
	},
	"DISPATCH_AZURE_CLIENT_ID": func(t *testing.T) {
		if boot := resolveWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_CLIENT_ID": " client "}))); boot.Embedder.AzureClientID != "client" {
			t.Errorf("AzureClientID = %q", boot.Embedder.AzureClientID)
		}
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CLIENT_ID": " client "})); boot.Answerer.ClientID != "client" {
			t.Errorf("the answerer's ClientID = %q", boot.Answerer.ClientID)
		}
		refusedWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_CLIENT_ID": ""})), "DISPATCH_AZURE_CLIENT_ID missing")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CLIENT_ID": "client"}, "DISPATCH_AZURE_CLIENT_ID set, but neither DISPATCH_EMBEDDER nor DISPATCH_ANSWERER is azure")
	},
	"DISPATCH_AZURE_FEDERATED_TOKEN_FILE": func(t *testing.T) {
		// A path, read at each exchange, not at boot: a file that is not there yet boots.
		missing := filepath.Join(t.TempDir(), "token")
		if boot := resolveWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_FEDERATED_TOKEN_FILE": " " + missing + " "}))); boot.Embedder.AzureTokenFile != missing {
			t.Errorf("AzureTokenFile = %q, want %q", boot.Embedder.AzureTokenFile, missing)
		}
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_FEDERATED_TOKEN_FILE": " " + missing + " "})); boot.Answerer.FederatedToken != missing {
			t.Errorf("the answerer's FederatedToken = %q, want %q", boot.Answerer.FederatedToken, missing)
		}
		refusedWith(t, azureEmbedEnvironment(withOverrides(azureKeyless, map[string]string{"DISPATCH_AZURE_FEDERATED_TOKEN_FILE": ""})), "DISPATCH_AZURE_FEDERATED_TOKEN_FILE missing")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_FEDERATED_TOKEN_FILE": missing}, "DISPATCH_AZURE_FEDERATED_TOKEN_FILE set, but neither DISPATCH_EMBEDDER nor DISPATCH_ANSWERER is azure")
	},
})
