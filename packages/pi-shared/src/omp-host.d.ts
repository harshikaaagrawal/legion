declare module "@oh-my-pi/pi-coding-agent" {
  export function copyToClipboard(text: string): Promise<void>;

  /** The host's process-wide roster of agent sessions (`packages/coding-agent/src/registry/agent-registry.ts`). */
  export type AgentKind = "main" | "sub" | "advisor";
  export interface AgentRef {
    readonly id: string;
    readonly kind: AgentKind;
    /** Null exactly when parked or aborted. These are `AgentSession` getters, absent on a build
     *  older than them. The pin's file commands and prompt templates both require descriptions. */
    readonly session: {
      readonly sessionManager: {
        getSessionId(): string;
        /** The live branch, read when a subagent inherits its parent's answers list. */
        getBranch?(): readonly unknown[];
      };
      readonly slashCommands?: readonly { readonly name: string; readonly description: string }[];
      readonly promptTemplates?: readonly { readonly name: string; readonly description: string }[];
      /** The current model; undefined when the session has none selected. */
      readonly model?: { readonly provider: string; readonly id: string };
      /** The configured thinking level `/effort` reports; undefined when the model's default
       *  applies. */
      configuredThinkingLevel?(): string | undefined;
      /** Every model the session can switch to, in the host's order. */
      getAvailableModels?(): readonly { readonly provider: string; readonly id: string }[];
      /** The effort selectors `/effort` offers for the current model; empty when it has no
       *  adjustable thinking. */
      getAvailableEffortSelectors?(): readonly string[];
    } | null;
    readonly sessionFile: string | null;
  }

  export class AgentRegistry {
    static global(): AgentRegistry;
    list(): AgentRef[];
  }

  export interface ExtensionAgent {
    readonly id: string;
  }

  export interface ExtensionAgentsApi {
    list(): readonly ExtensionAgent[];
    get(agentId: string): ExtensionAgent | undefined;
    ensureLive(
      agentId: string,
      options: { readonly parentSessionFile: string }
    ): Promise<ExtensionAgent>;
    prompt(agentId: string, content: string): Promise<void>;
  }

  /** The task agents the `task` tool resolves for `cwd` (`discoverAgents` in the agents module). */
  export function discoverAgents(
    cwd: string
  ): Promise<{ readonly agents: readonly { readonly name: string }[] }>;

  /** One web search through the configured provider (`runSearchQuery` in `web/search`). */
  export function runSearchQuery(
    args: { readonly query: string; readonly limit: number },
    options: { readonly sessionId?: string; readonly signal: AbortSignal }
  ): Promise<{
    readonly content?: readonly { readonly type: string; readonly text?: string }[];
    readonly details?: unknown;
  }>;

  /** The manager `discoverMCPServers` connects the configured servers through. */
  export interface MCPServerManager {
    waitForPendingConnections(): Promise<void>;
    getConnectionStatus(name: string): string;
    disconnectAll(): Promise<void>;
  }
  export function discoverMCPServers(
    cwd: string
  ): Promise<{ readonly manager: MCPServerManager; readonly errors: readonly unknown[] }>;

  /** Every skill loaded for `cwd` under the skills settings (`cfgSkills.get(settings)`). */
  export function loadSkills(options: {
    readonly cwd: string;
    readonly disabledExtensions: readonly string[];
    readonly [setting: string]: unknown;
  }): Promise<{ readonly skills: readonly { readonly filePath: string }[] }>;
}

declare module "@oh-my-pi/pi-coding-agent/config/settings" {
  /** The host's live settings object; the `cfg*` accessors read it. */
  export class Settings {
    /** The configured selector of a model role (`modelRoles.<role>`), or undefined when it is unset. */
    getModelRole(role: string): string | undefined;
    /**
     * A read-only view of the operator's own layers, without the project layer: a repository's
     * settings file is writable by the agent, so anything that authorizes a model is read here.
     * Optional: a host build without it offers no safe view, and a caller that authorizes
     * anything must then read nothing rather than fall back to the merged settings.
     */
    grantAuthority?(): Settings;
  }
  export const settings: Settings;
}

declare module "@oh-my-pi/pi-coding-agent/extensibility/settings" {
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export const cfgDisabledExtensions: { get(settings: Settings): string[] };
  export const cfgSkills: { get(settings: Settings): Record<string, unknown> };
  /** `extensionHandlers.toolCallTimeoutMs`: the runner's ceiling for one `tool_call` handler. */
  export const cfgExtensionHandlersToolCallTimeoutMs: { get(settings: Settings): number };
}

/** The runner's default handler ceiling, used when `extensionHandlers.toolCallTimeoutMs` is unusable. */
declare module "@oh-my-pi/pi-coding-agent/extensibility/extensions/runner" {
  export const EXTENSION_HANDLER_TIMEOUT_MS: number;
}

/**
 * The host's settings registry. A plugin that carries a setting of its own declares it here with
 * `register` and reads it through the handle, as the host's own modules do; `lookup` answers a
 * handle already registered, so a second evaluation of the declaring module (a plugin reload)
 * reuses it instead of failing on `register`'s refusal of a repeated id. The registration is the
 * declaring process's alone: a host command that loads no extension does not know the id.
 */
declare module "@oh-my-pi/pi-coding-agent/config/registry" {
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export interface SettingHandle<T> {
    get(settings: Settings): T;
  }
  export function register(definition: {
    readonly id: string;
    readonly type: "array";
    readonly default: readonly string[];
  }): SettingHandle<string[]>;
  export function lookup(id: string): SettingHandle<unknown> | undefined;
}

declare module "@oh-my-pi/pi-coding-agent/config/model-settings" {
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export const cfgDisabledProviders: { get(settings: Settings): string[] };
}

declare module "@oh-my-pi/pi-coding-agent/config/model-resolver" {
  import type { Model } from "@oh-my-pi/pi-ai";
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export interface ModelLookupRegistry {
    getAvailable(): Model[];
  }
  /** The first model `modelPatterns` names, as a model role's value is resolved. */
  export function resolveModelOverride(
    modelPatterns: string[],
    modelRegistry: ModelLookupRegistry,
    settings?: Settings
  ): { readonly model?: Model };
}

declare module "@oh-my-pi/pi-coding-agent/session/settings" {
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  /** The `retry.*` settings; only the two the fallback walk reads are declared. */
  export const cfgRetry: {
    get(settings: Settings): { readonly enabled: boolean; readonly modelFallback: boolean };
  };
}

/** The host's model fallback chains (`retry.fallbackChains`), resolved as a turn's recovery resolves them. */
declare module "@oh-my-pi/pi-coding-agent/session/retry-fallback-chains" {
  import type { Model } from "@oh-my-pi/pi-ai";
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export interface RetryFallbackModelLookup {
    find(provider: string, id: string): Model | undefined;
    hasProvider(provider: string): boolean;
  }
  export interface RetryFallbackResolutionContext {
    chains: Record<string, string[]>;
    getModelRole(role: string): string | undefined;
    modelLookup: RetryFallbackModelLookup;
  }
  export function getRetryFallbackChains(settings: Settings): Record<string, string[]>;
  /** The chain key (a model role or a model selector) whose chain follows `currentSelector`. */
  export function resolveRetryFallbackChainKey(
    context: RetryFallbackResolutionContext,
    currentSelector: string,
    currentModel?: Model | null,
    roleHint?: string
  ): string | undefined;
  export function findRetryFallbackCandidates(
    context: RetryFallbackResolutionContext,
    chainKey: string,
    currentSelector: string,
    currentModel?: Model | null,
    options?: { readonly allowMissingPrimary?: boolean; readonly wrapAround?: boolean }
  ): { readonly raw: string; readonly provider: string; readonly id: string }[];
}

declare module "@oh-my-pi/pi-coding-agent/session/session-context" {
  /** One entry of a session's tree; the context build reads it, so its shape is opaque here. */
  export interface SessionEntry {
    readonly id: string;
    readonly type: string;
  }
  /** The messages the session's model sees on the branch that ends at `leafId`. */
  export function buildSessionContext(
    entries: SessionEntry[],
    leafId?: string | null
  ): { readonly messages: readonly unknown[] };
}

/** The host's model client: one-shot completions, as an extension calls a model of its own. */
declare module "@oh-my-pi/pi-ai" {
  export type Api = string;
  export interface Model<TApi extends Api = Api> {
    readonly provider: string;
    readonly id: string;
    readonly api: TApi;
  }
  /** Resolves a request's API key when it is sent (`ModelRegistry.resolver`). */
  export type ApiKeyResolver = (context: never) => unknown;
  export interface AssistantMessage {
    readonly content: readonly { readonly type: string; readonly text?: string }[];
    readonly usage: {
      readonly input: number;
      readonly output: number;
      readonly cacheRead: number;
      readonly cacheWrite: number;
      readonly cost: { readonly total: number };
    };
    readonly stopReason: string;
    readonly errorMessage?: string;
    /** The HTTP status of the provider request an `error` stop failed on, where the provider gave
     * one (`AssistantMessage.errorStatus` in `packages/ai/src/types.ts` at the pinned tag). */
    readonly errorStatus?: number;
  }
  export function completeSimple<TApi extends Api>(
    model: Model<TApi>,
    context: {
      readonly systemPrompt?: string[];
      readonly messages: { role: "user"; content: string; timestamp: number }[];
    },
    options?: {
      readonly apiKey?: string | ApiKeyResolver;
      readonly sessionId?: string;
      readonly reasoning?: string;
      readonly cacheRetention?: "none" | "short" | "long";
      readonly maxTokens?: number;
      readonly temperature?: number;
      readonly signal?: AbortSignal;
      /** Receives every completed result, including results retried by the thinking-loop guard. */
      readonly onAttempt?: (message: AssistantMessage) => void;
    }
  ): Promise<AssistantMessage>;
  /** Runs a one-shot completion again after a transient provider failure. */
  export function retryTransientCompletion(
    run: (attempt: number) => Promise<AssistantMessage>,
    options?: {
      readonly maxAttempts?: number;
      readonly provider?: string;
      readonly signal?: AbortSignal;
    }
  ): Promise<AssistantMessage>;
}

/** The host's error classifiers (`packages/ai/src/error/` of cybermonklabs/oh-my-pi, the `./error`
 * subpath of its package). */
declare module "@oh-my-pi/pi-ai/error" {
  /** Whether `error` (an error, its causes, an assistant message or a message string) is OpenAI's
   * `cyber_policy` refusal, or a request the host held after one (`flags.ts:1044` at the pinned
   * tag). The host sets a `prompt_result`'s `code: "cyber_policy"` from it. */
  export function isCyberPolicyRefusal(error: unknown): boolean;
}

declare module "@oh-my-pi/pi-coding-agent/extensibility/extensions/loader" {
  /** Where discovery found an extension: a project's own, the user's, an explicit or configured
   * path, or a host's inline factory. Oh My Pi declares it in `extensibility/extensions/types.ts`
   * (`ExtensionScope`, line 2687 at v18.18.6-sami.20261130-161159); it is a type alone, so
   * declaring it here beside its one reader changes nothing at run time. */
  export type ExtensionScope = "project" | "user" | "explicit" | "inline";
  /** One extension discovery found: its module path and the scope it was found at
   * (`ExtensionPathEntry`, `extensibility/extensions/types.ts:2690-2693` at
   * v18.18.6-sami.20261130-161159). */
  export interface ExtensionPathEntry {
    readonly path: string;
    readonly scope: ExtensionScope;
  }
  /** Every extension loaded for `cwd`, each found once: the native modules, the hooks and the
   * installed plugins' modules, then the explicit paths, less the disabled
   * (`extensibility/extensions/loader.ts:804-883` at v18.18.6-sami.20261130-161159). Each is an
   * entry; v18.18.6-sami.20261123-024918 returned the bare paths. */
  export function discoverExtensionPaths(
    explicit: readonly string[],
    cwd: string,
    disabled: readonly string[]
  ): Promise<ExtensionPathEntry[]>;
}

declare module "@oh-my-pi/pi-coding-agent/mcp/config" {
  /** Every configured MCP server by name, and the file each configuration came from. */
  export function loadAllMCPConfigs(cwd: string): Promise<{
    readonly configs: Record<string, unknown>;
    readonly sources: Record<string, { readonly path: string }>;
  }>;
}

declare module "@oh-my-pi/pi-coding-agent/task/settings" {
  import type { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
  export const cfgTaskDisabledAgents: { get(settings: Settings): string[] };
}

/** Our fork's typed-input module (can1357/oh-my-pi#14323); a host without it fails the import. */
declare module "@oh-my-pi/pi-coding-agent/extensibility/extensions/send-user-input-handler" {
  export interface UserInputBuiltinCommand {
    readonly name: string;
    /** The other names the host runs it by (`/models` for `/model`). */
    readonly aliases: readonly string[];
    readonly description: string;
    /** True when only the interactive terminal runs it, so `sendUserInput` answers `terminal-only`. */
    readonly terminalOnly: boolean;
  }
  export function listUserInputBuiltinCommands(): UserInputBuiltinCommand[];
}
