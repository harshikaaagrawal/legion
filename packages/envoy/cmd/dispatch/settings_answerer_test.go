package main

import (
	"path/filepath"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/embed"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_ANSWERER": func(t *testing.T) {
		if boot := resolveWith(t, nil); boot.Answerer.Place != "" {
			t.Errorf("unset: Answerer.Place = %q, want no model configured", boot.Answerer.Place)
		}
		if boot := resolveWith(t, azureChatEnvironment(nil)); boot.Answerer.Place != "azure" {
			t.Errorf("azure: Answerer.Place = %q", boot.Answerer.Place)
		}
		if boot := resolveWith(t, endpointChatEnvironment(nil)); boot.Answerer.Place != "endpoint" {
			t.Errorf("endpoint: Answerer.Place = %q", boot.Answerer.Place)
		}
		refusedWith(t, map[string]string{"DISPATCH_ANSWERER": "openai"}, `DISPATCH_ANSWERER="openai" (expected azure or endpoint)`)
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_ANSWERER": "Azure"}), `DISPATCH_ANSWERER="Azure" (expected azure or endpoint)`)
	},
	"DISPATCH_AZURE_CHAT_ENDPOINT": func(t *testing.T) {
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_ENDPOINT": " https://Chat.Example/models "})); boot.Answerer.Endpoint != "https://Chat.Example/models" {
			t.Errorf("Endpoint = %q, want the trimmed URL", boot.Answerer.Endpoint)
		}
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_ENDPOINT": ""}), "DISPATCH_AZURE_CHAT_ENDPOINT is required")
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_ENDPOINT": "http://chat.example/models"}), "DISPATCH_AZURE_CHAT_ENDPOINT=")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CHAT_ENDPOINT": "https://chat.example/models"}, "DISPATCH_AZURE_CHAT_ENDPOINT set, but DISPATCH_ANSWERER is unset")
		refusedWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_ENDPOINT": "https://chat.example/models"}), "DISPATCH_AZURE_CHAT_ENDPOINT set, but DISPATCH_ANSWERER is endpoint")
	},
	"DISPATCH_AZURE_CHAT_DEPLOYMENT": func(t *testing.T) {
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_DEPLOYMENT": " gpt-5-chat "})); boot.Answerer.Model != "gpt-5-chat" {
			t.Errorf("Model = %q, want the trimmed deployment", boot.Answerer.Model)
		}
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_DEPLOYMENT": ""}), "DISPATCH_AZURE_CHAT_DEPLOYMENT is required")
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CHAT_DEPLOYMENT": "gpt-5-chat"}, "DISPATCH_AZURE_CHAT_DEPLOYMENT set, but DISPATCH_ANSWERER is unset")
	},
	"DISPATCH_AZURE_CHAT_API_VERSION": func(t *testing.T) {
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_API_VERSION": " 2024-05-01-preview "})); boot.Answerer.APIVersion != "2024-05-01-preview" {
			t.Errorf("APIVersion = %q, want the trimmed value", boot.Answerer.APIVersion)
		}
		if boot := resolveWith(t, azureChatEnvironment(nil)); boot.Answerer.APIVersion != "" {
			t.Errorf("unset: APIVersion = %q, want no api-version sent", boot.Answerer.APIVersion)
		}
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CHAT_API_VERSION": "2024-05-01-preview"}, "DISPATCH_AZURE_CHAT_API_VERSION set, but DISPATCH_ANSWERER is unset")
	},
	"DISPATCH_AZURE_CHAT_SCOPE": func(t *testing.T) {
		if boot := resolveWith(t, azureChatEnvironment(nil)); boot.Answerer.Scope != embed.DefaultEntraScope {
			t.Errorf("unset: Scope = %q, want the embedder's %q", boot.Answerer.Scope, embed.DefaultEntraScope)
		}
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_SCOPE": " https://ai.azure.com/.default "})); boot.Answerer.Scope != "https://ai.azure.com/.default" {
			t.Errorf("Scope = %q, want the trimmed scope", boot.Answerer.Scope)
		}
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CHAT_SCOPE": "https://ai.azure.com/.default"}, "DISPATCH_AZURE_CHAT_SCOPE set, but DISPATCH_ANSWERER is unset")
	},
	"DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE": func(t *testing.T) {
		if boot := resolveWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE": " 90000 "})); boot.Answerer.TokensPerMinute != 90_000 {
			t.Errorf("TokensPerMinute = %d, want 90,000", boot.Answerer.TokensPerMinute)
		}
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE": ""}), "DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE is required")
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE": "0"}), `DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE="0"`)
		refusedWith(t, map[string]string{"DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE": "90000"}, "DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE set, but DISPATCH_ANSWERER is unset")
	},
	"DISPATCH_CHAT_ENDPOINT": func(t *testing.T) {
		if boot := resolveWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_ENDPOINT": " https://Chat.Example/v1 "})); boot.Answerer.Endpoint != "https://Chat.Example/v1" {
			t.Errorf("Endpoint = %q, want the trimmed URL", boot.Answerer.Endpoint)
		}
		refusedWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_ENDPOINT": ""}), "DISPATCH_CHAT_ENDPOINT is required")
		refusedWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_ENDPOINT": "http://chat.example/v1"}), "DISPATCH_CHAT_ENDPOINT=")
		refusedWith(t, map[string]string{"DISPATCH_CHAT_ENDPOINT": "https://chat.example/v1"}, "DISPATCH_CHAT_ENDPOINT set, but DISPATCH_ANSWERER is unset")
		refusedWith(t, azureChatEnvironment(map[string]string{"DISPATCH_CHAT_ENDPOINT": "https://chat.example/v1"}), "DISPATCH_CHAT_ENDPOINT set, but DISPATCH_ANSWERER is azure")
	},
	"DISPATCH_CHAT_TOKEN_FILE": func(t *testing.T) {
		// A path, read on each call, not at boot: a file that is not there yet boots.
		missing := filepath.Join(t.TempDir(), "chat-token")
		if boot := resolveWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_TOKEN_FILE": " " + missing + " "})); boot.Answerer.TokenFile != missing {
			t.Errorf("TokenFile = %q, want %q", boot.Answerer.TokenFile, missing)
		}
		refusedWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_TOKEN_FILE": ""}), "DISPATCH_CHAT_TOKEN_FILE is required")
		refusedWith(t, map[string]string{"DISPATCH_CHAT_TOKEN_FILE": missing}, "DISPATCH_CHAT_TOKEN_FILE set, but DISPATCH_ANSWERER is unset")
	},
	"DISPATCH_CHAT_MODEL": func(t *testing.T) {
		if boot := resolveWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_MODEL": " llama-3-70b "})); boot.Answerer.Model != "llama-3-70b" {
			t.Errorf("Model = %q, want the trimmed model", boot.Answerer.Model)
		}
		refusedWith(t, endpointChatEnvironment(map[string]string{"DISPATCH_CHAT_MODEL": ""}), "DISPATCH_CHAT_MODEL is required")
		refusedWith(t, map[string]string{"DISPATCH_CHAT_MODEL": "llama-3-70b"}, "DISPATCH_CHAT_MODEL set, but DISPATCH_ANSWERER is unset")
	},
})
