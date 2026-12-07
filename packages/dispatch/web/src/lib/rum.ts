import type { DatadogRum, RumEvent, RumInitConfiguration } from "@datadog/browser-rum-slim";

import { runningBuild } from "../api/build";
import { importRumSDK } from "./rum-sdk-loader";
import type { TimingMarkContexts, TimingMarkName } from "./timing-contract";

type RumConfig = Pick<
  RumInitConfiguration,
  "applicationId" | "clientToken" | "site" | "env" | "proxy"
>;
type MarkContext = TimingMarkContexts[TimingMarkName];
type EventContext = Parameters<NonNullable<RumInitConfiguration["beforeSend"]>>[1];

export function readRumConfig(script: HTMLElement | null): RumConfig | undefined {
  if (script?.getAttribute("type") !== "application/json") return;
  let parsed: unknown;
  try {
    parsed = JSON.parse(script.textContent ?? "");
  } catch {
    return;
  }
  if (typeof parsed !== "object" || parsed === null) return;
  const { applicationId, clientToken, site, env, proxy } = parsed as Record<string, unknown>;
  const present = (value: unknown): value is string =>
    typeof value === "string" && value.trim() !== "";
  if (!present(applicationId) || !present(clientToken) || !present(site) || !present(env)) return;
  // RUM always goes through the signed-in Dispatch origin. A missing or invalid forward disables it.
  if (!present(proxy) || !/^\/(?!\/)[^\\?#\s]*$/.test(proxy)) return;
  return { applicationId, clientToken, env, proxy, site };
}

function cleanRumUrl(value: string): string {
  if (value === "") return value;
  try {
    const url = new URL(value, location.href);
    if (
      url.protocol !== "http:" &&
      url.protocol !== "https:" &&
      url.protocol !== "ws:" &&
      url.protocol !== "wss:"
    ) {
      return "";
    }
    url.username = "";
    url.password = "";
    url.search = "";
    url.hash = "";
    return url.href;
  } catch {
    return "";
  }
}

/** `beforeSend` can only change fields the pinned SDK's assembly code explicitly allows. */
export function scrubRumEvent(
  event: RumEvent,
  resourceSince: number | undefined,
  context: EventContext
): boolean {
  // Errors also carry SDK-assembled fields outside the editable set, such as error.type.
  // Console errors can contain an entire frame or response. Don't send the event at all.
  if (event.type === "error") return false;
  if (event.type === "resource") {
    // The SDK's buffered Resource Timing observer supplies the entry's navigation-relative
    // start. Its event.date is an epoch timestamp that the SDK can adjust for clock drift.
    // Dispatch adds no manual resource events. An event with no start we can check is refused.
    if (resourceSince === undefined || !("performanceEntry" in context)) return false;
    const start = context.performanceEntry.startTime;
    if (
      !Number.isFinite(start) ||
      start < resourceSince ||
      (resourceSince > 0 && start === resourceSince)
    ) {
      return false;
    }
    event.resource.url = cleanRumUrl(event.resource.url);
  }
  const { view } = event;
  if (view !== undefined) {
    view.url = cleanRumUrl(view.url);
    if (view.referrer !== undefined) view.referrer = cleanRumUrl(view.referrer);
  }
  if (event.type === "view") {
    const lcp = event.view?.performance?.lcp;
    if (lcp?.resource_url !== undefined) lcp.resource_url = cleanRumUrl(lcp.resource_url);
  }
  if (event.type === "vital" && event.vital?.type === "websocket") {
    const socket = event.vital.websocket;
    if (typeof socket.url === "string") socket.url = cleanRumUrl(socket.url);
    if (socket.close_reason !== undefined) socket.close_reason = "";
    if (socket.requested_protocols !== undefined) socket.requested_protocols = [];
    if (socket.selected_protocol !== undefined) socket.selected_protocol = "";
  }
  if (event.type === "long_task") {
    for (const script of event.long_task.scripts ?? []) {
      if (script.source_url !== undefined) script.source_url = cleanRumUrl(script.source_url);
      // Can be a callback label supplied by a script, not a browser enum.
      if (script.invoker !== undefined) script.invoker = "";
    }
  }
  return true;
}

let sdk: DatadogRum | undefined;
let loading = false;
let login: string | undefined;
let identityKnown = false;
let resourceSince: number | undefined;
let view: string | undefined;
const pending: { name: string; context: MarkContext }[] = [];

/** Load the SDK independently of app rendering, but keep its consent off until whoami answers. */
export function loadRum(config: RumConfig): void {
  if (loading) return;
  loading = true;
  void importRumSDK()
    .then(({ datadogRum }) => {
      const build = runningBuild();
      datadogRum.init({
        ...config,
        beforeSend: (event, context) => scrubRumEvent(event, resourceSince, context),
        betaTrackSoftNavigations: true,
        betaTrackWebSockets: true,
        defaultPrivacyLevel: "mask",
        enablePrivacyForActionName: true,
        sessionReplaySampleRate: 0,
        sessionSampleRate: 100,
        telemetrySampleRate: 0,
        trackAnonymousUser: false,
        trackingConsent: "not-granted",
        trackLongTasks: true,
        trackResources: true,
        trackUserInteractions: true,
        trackViewsManually: true,
        version: build.toLowerCase() || undefined,
      });
      // Datadog's version tag cannot preserve case. Keep the exact request-log build as well.
      if (build !== "") datadogRum.setGlobalContextProperty("web_build", build);
      sdk = datadogRum;
      if (login === undefined) return;
      consent(login);
      if (view !== undefined) sdk.startView(view);
      for (const mark of pending) sdk.addAction(mark.name, mark.context);
      pending.length = 0;
    })
    .catch(() => {
      // Telemetry failure must not become an error on the page or log runtime settings.
      loading = false;
      pending.length = 0;
    });
}

function consent(id: string): void {
  sdk?.setUser({ id });
  sdk?.setTrackingConsent("granted");
}

export function setRumUser(next: string | undefined, signingOut?: string) {
  if (
    !loading ||
    (identityKnown && login === next) ||
    (signingOut !== undefined && login !== signingOut)
  ) {
    return;
  }
  const initialNavigation = !identityKnown && next !== undefined;
  identityKnown = true;
  resourceSince = undefined;
  if (login !== undefined) {
    sdk?.setTrackingConsent("not-granted");
    sdk?.clearUser();
  }
  login = next;
  view = undefined;
  pending.length = 0;
  if (next !== undefined) {
    resourceSince = initialNavigation ? 0 : performance.now();
    consent(next);
  }
  return initialNavigation ? "navigation" : "changed";
}

export function rumTracking(): boolean {
  return loading && login !== undefined;
}

export function startRumView(pattern: string): void {
  if (!rumTracking()) return;
  view = pattern;
  // Queued actions belong to the view in which they happened, not the one now being drawn.
  pending.length = 0;
  sdk?.startView(pattern);
}

export function rumMark<Name extends TimingMarkName>(
  name: Name,
  context: TimingMarkContexts[Name]
): void {
  if (!rumTracking() || view === undefined) return;
  if (sdk !== undefined) sdk.addAction(name, context);
  else if (pending.length < 32) pending.push({ context, name });
}
