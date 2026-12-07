import { mkdirSync } from "node:fs";
import { dirname, relative, resolve } from "node:path";

import {
  AGENT_STREAM_HISTORY_CURSOR_BYTES,
  AGENT_STREAM_INTERRUPT_ANSWER_MS,
  AGENT_STREAM_INTERRUPT_LATE_ANSWER_MS,
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_PROTOCOL,
  AGENT_STREAM_SUBJECT_PREFIX,
} from "../src/agent-stream";
import {
  BROKER_REQUEST_REASON_MAX,
  DASHBOARD_ENTRY_CHUNK_PATTERN,
  DEFAULT_ISSUE_PAGE_LIMIT,
  DEFAULT_THREAD_PAGE_LIMIT,
  DELETED_POST_DELIVERY_ERROR,
  DELIVERY_DUPLICATE_WINDOW_MS,
  DISPATCH_APPROVE_ONLY_TOKEN,
  DISPATCH_AS_OF_ABSENT_HEADER,
  DISPATCH_AS_OF_FILLED_THROUGH_HEADER,
  DISPATCH_AS_OF_HEADER,
  DISPATCH_AS_OF_NOT_SERVED,
  DISPATCH_AS_OF_SEARCH_NOT_FILLED,
  DISPATCH_AS_OF_TOKEN_NOT_SERVED,
  DISPATCH_ASKS_HEADER,
  DISPATCH_EVENT_TYPES,
  DISPATCH_INVALID_AS_OF,
  DISPATCH_LOGIN_CHANGED,
  DISPATCH_LOGIN_HEADER,
  DISPATCH_READ_ONLY_TOKEN,
  DISPATCH_SIGN_IN_REQUIRED,
  DISPATCH_SIGN_IN_SCOPES,
  DISPATCH_WEB_BUILD_HEADER,
  DOCUMENT_ADMISSION_REVOKED_CLOSE_CODE,
  DOCUMENT_ADMISSION_REVOKED_CLOSE_REASON,
  DOCUMENT_BUSY_CLOSE_CODE,
  DOCUMENT_BUSY_CLOSE_REASON,
  DOCUMENT_CLIENT_ID_MESSAGE_PREFIX,
  DOCUMENT_CLIENT_ID_PARAMETER,
  DOCUMENT_CLIENT_ID_REFUSED_CLOSE_REASON,
  DOCUMENT_NEEDS_REBUILD_CLOSE_REASON,
  DOCUMENT_NEWER_CONTENT_CLOSE_CODE,
  DOCUMENT_NEWER_CONTENT_CLOSE_REASON,
  DOCUMENT_SCHEMA_CLOSE_CODE,
  DOCUMENT_SCHEMA_CLOSE_REASON,
  DOCUMENT_TOO_LARGE_CLOSE_CODE,
  DOCUMENT_TOO_LARGE_CLOSE_REASON,
  DOCUMENT_TOO_TANGLED_CLOSE_REASON,
  DOCUMENT_UPDATE_REFUSED_CLOSE_REASON,
  HANDOFF_BODIES_MAX_BYTES,
  HANDOFF_BODIES_MAX_IDS,
  ID_AMBIGUOUS,
  IDEMPOTENCY_ANSWER_NOT_KEPT,
  IDEMPOTENCY_KEY_COMMITTED,
  IDEMPOTENCY_KEY_HEADER,
  IDEMPOTENCY_KEY_IN_FLIGHT,
  IDEMPOTENCY_KEY_INVALID,
  IDEMPOTENCY_KEY_MAX,
  IDEMPOTENCY_KEY_PATTERN,
  IDEMPOTENCY_KEY_REUSED,
  IDEMPOTENCY_KEY_TTL_MS,
  IDEMPOTENCY_LEASE_MS,
  IDEMPOTENCY_REPLAYED_HEADER,
  ISSUE_CLAIM_UNRESPONSIVE_GRACE_MS,
  ISSUE_LABEL_MAX,
  ISSUE_TITLE_MAX,
  JSON_REQUEST_MAX_BYTES,
  KEPT_FORWARD_UNCONFIRMED_CAUSE,
  KNOWN_SESSIONS_MAX,
  LIVE_SOCKET_BUILD_RETIRED_CLOSE,
  LIVE_SOCKET_MAX_AGE_CLOSE,
  LIVE_SOCKET_MAX_AGE_MS,
  LIVE_SOCKET_MAX_SUBSCRIPTIONS,
  LIVE_SOCKET_MIN_AGE_MS,
  LIVE_SOCKET_WEB_BUILD_PARAM,
  MARKDOWN_DOCUMENT_MAX_BYTES,
  MARKDOWN_DOCUMENT_TOO_LARGE,
  MAX_BROADCAST_RECIPIENTS,
  MAX_ISSUE_ADVANCES,
  MAX_ISSUE_BLOCKERS,
  MAX_ISSUE_COMPONENTS,
  MAX_ISSUE_LABELS,
  MAX_ISSUE_PAGE_LIMIT,
  MAX_THREAD_PAGE_LIMIT,
  NO_LIVE_SESSION,
  POST_HISTORY_PAGE_LIMIT,
  PRIORITY_ID_MAX,
  PROJECT_NAME_MAX,
  RECEIPT_TIMEOUT_CAUSE,
  REFERENCE_TARGETS_MAX,
  SEARCH_DEGRADED_EMBEDDER_UNAVAILABLE,
  SEARCH_DEGRADED_MEANING_TIMEOUT,
  SEARCH_OPERATOR_EXCLUDE,
  SEARCH_OPERATOR_OR,
  SEARCH_OPERATOR_PHRASE,
  SPEC_CHECK_OBSERVED_CUT_NOTE,
  SPEC_CHECK_OBSERVED_END,
  SPEC_CHECK_OBSERVED_MAX,
  SPEC_CHECK_OBSERVED_START,
  SPEC_CHECK_RESULT_BOUND_MS,
  STORE_UNCONFIRMED_CAUSE,
  TEXT_REFUSAL_HEADER,
} from "../src/dispatch-api";
import {
  DISPATCH_FILE_PICKER_UPLOAD_SOURCE,
  DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
  DISPATCH_MESSAGE_SOURCE_HEADER,
  DISPATCH_TIMING_GET_ROUTES,
  DISPATCH_TIMING_HEADER,
  DISPATCH_TIMING_ID_HEADER,
  DISPATCH_TIMING_POST_ROUTES,
  DISPATCH_UPLOAD_SOURCE_FIELD,
} from "../src/dispatch-api-limits";
import {
  DISPATCH_BLOCK_UNITS,
  DISPATCH_EVENT_BODY_MAX,
  DISPATCH_HANDOFF_BODY_MAX,
  DISPATCH_ITEM_BLOCKS,
  HANDOFF_PHASE_PATTERN,
  HANDOFF_PHASE_RULE_WORDS,
  MAX_COMMENT_MENTIONS,
  PLAN_INPUT_CODE,
  PLAN_OTHER_ISSUE_CODE,
  PLANNED_STEP_STATES,
  PROJECT_KEY_PATTERN,
  PROJECT_KEY_RULE,
  SEARCH_KIND_DEPTH,
  SEARCH_QUERY_HINT,
  SEARCH_QUERY_MAX,
  STEP_AGENT_TEXT_PATTERN,
  STEP_AGENT_TEXT_RULE_WORDS,
  STEP_ANSWERS_MAX,
  STEP_INPUT_CODE,
  STEP_KINDS,
  STEP_OTHER_ISSUE_CODE,
  STEP_RESULTS,
  STEP_TASK_MAX,
  STEP_TASK_PATTERN,
  STEP_TASK_RULE_WORDS,
  STEP_WRITER_CODE,
} from "../src/dispatch-tools";
import { MINTED_DEDUPE_KEY_PATTERN } from "../src/envelope";
import {
  BUS_UNANSWERED_PREFIX,
  LISTENER_CALL_ATTEMPTS,
  LISTENER_CALL_RETRY_DELAY_MS,
  LISTENER_CALL_TIMEOUT_MS,
  SESSION_CLAIM_STALE_MS,
  SESSION_HEARTBEAT_MS,
  SESSION_LIVE_WINDOW_MS,
} from "../src/envoy-session";
import {
  GOING_ANSWER_WORD_MAX,
  GOING_ERROR_ANSWER_DID_NOT_ARRIVE,
  GOING_ERROR_ANSWER_FAILED,
  GOING_ERROR_ANSWER_WITHDRAWN,
  GOING_ERROR_NO_MODEL_CONFIGURED,
  GOING_EVENT_CHANGED,
  GOING_EVENT_CUT,
  GOING_EVENT_END,
  GOING_EVENT_ERROR,
  GOING_EVENT_ITEM,
  GOING_EVENT_NONE,
  GOING_EVENT_TEXT,
  GOING_HIT_RUNE_MAX,
  GOING_MODEL_CALL_MAX,
  GOING_REQUEST_RUNE_MAX,
  GOING_REQUEST_TTL_MS,
  GOING_RUN_HEADER,
  GOING_RUN_MS,
  GOING_SEARCH_MAX,
  GOING_SEARCH_TOOL,
  GOING_WORDS_MAX,
} from "../src/going";
import {
  controllerToken,
  LEGION_PLAN_RATING_LEAST,
  LEGION_PLAN_RATING_MOST,
  LEGION_PLAN_REASON_MAX,
} from "../src/legion-roles";
import {
  agentSubject,
  DISPATCH_ISSUE_TOPIC_PREFIX,
  dispatchIssueSubject,
  LEGION_STATE_SUFFIX,
  legacyAgentSubject,
  legacyDispatchIssueSubject,
  legionControllerNoticeSubject,
  legionStateSubject,
  legionWakeSubject,
  MESSAGE_NOT_SENT_PREFIX,
  NO_PROJECT,
  roleSubject,
  SUBJECT_MAX_BYTES,
  SUBJECT_SEGMENT_REPLACED,
  uncapturedTopicWarning,
} from "../src/subject";
import {
  renderDispatchFrameSchema,
  renderDispatchFrameSchemaGo,
  renderDispatchFrameVerdicts,
} from "./gen-go-dispatch-frame";
import { renderDispatchTools } from "./gen-go-tools";

type ScalarKind = "string" | "integer" | "boolean";

// The slice of JSON Schema that schemas/envelope.schema.json uses. A property with no `type` is
// one whose values are not of a single JSON type, such as a mixed literal set; it names the Go
// type holding it through `x-go-type`, which is hand-written beside the generated file and
// validates itself.
type Prop = {
  type?: ScalarKind | "array" | "object";
  enum?: (string | boolean)[];
  minLength?: number;
  properties?: Record<string, Prop>;
  required?: string[];
  items?: Prop;
  additionalProperties?: Prop | false;
  "x-go-type"?: string;
};

type Schema = {
  type: "object";
  required?: string[];
  properties: Record<string, Prop>;
  additionalProperties?: boolean;
};

const envelopeFile = resolve(import.meta.dir, "../schemas/envelope.schema.json");
const blockSchemaFile = resolve(import.meta.dir, "../schemas/block-schema.schema.json");
// The dashboard's pages file: packages/dispatch's web/src/features/refs/dashboard-pages-file.ts
// writes it from the dashboard's route table, and src/dispatch-href.ts imports it.
const dashboardPagesFile = resolve(import.meta.dir, "../src/dashboard-pages.json");

const map = {
  string: "string",
  integer: "int64",
  boolean: "bool",
} satisfies Record<ScalarKind, string>;

// splitAtSentinels is the text a builder puts around the values it interpolates: what comes
// before the first value, between each pair of them, and after the last, read by building it with
// one sentinel per value. A builder that stopped interpolating one of them, interpolated one
// twice, or interpolated them in another order throws here rather than generating Go that reads
// nothing like it.
function splitAtSentinels(built: string, ...sentinels: string[]): string[] {
  const parts: string[] = [];
  let rest = built;
  for (const sentinel of sentinels) {
    const at = rest.indexOf(sentinel);
    if (built.split(sentinel).length !== 2 || at < 0) {
      throw new Error(`cannot split ${JSON.stringify(built)} at the sentinel ${sentinel}`);
    }
    parts.push(rest.slice(0, at));
    rest = rest.slice(at + sentinel.length);
  }
  parts.push(rest);
  return parts;
}

function goConcat(parts: string[], values: string[]): string {
  const terms = parts.flatMap((part, index) => {
    const value = values[index];
    return [
      ...(part === "" ? [] : [JSON.stringify(part)]),
      ...(value === undefined ? [] : [value]),
    ];
  });
  return terms.join(" + ");
}

// A Legion project token is lowercase alphanumeric (PROJECT_TOKEN in src/legion-roles.ts), which
// this sentinel is, so both builders below accept it.
const projectSentinel = "zzprojectzz";
const [legionNoticeTopicPrefix, controllerNoticeSuffix] = splitAtSentinels(
  legionControllerNoticeSubject(projectSentinel),
  projectSentinel
);
const controllerRoleToken = goConcat(
  splitAtSentinels(controllerToken(projectSentinel), projectSentinel),
  ["project"]
);
// The warning interpolates a topic and a session id, reading neither, so any text that appears
// nowhere else in the sentence stands in for them.
const topicSentinel = "zztopiczz";
const sessionSentinel = "zzsessionzz";
const uncapturedTopicWarningText = goConcat(
  splitAtSentinels(
    uncapturedTopicWarning(topicSentinel, sessionSentinel),
    topicSentinel,
    sessionSentinel
  ),
  ["topic", "sessionID"]
);

// Each builder of a project's message names is read at sentinels for its values, so the Go twin
// writes the very text the builder writes: a project token, an issue key and a type, a session
// and a role each stand in for one value. Any text that appears nowhere else in the name will do.
const issueSentinel = "zzissuezz";
const typeSentinel = "zztypezz";
const roleSentinel = "zzrolezz";
const dispatchIssueSubjectText = goConcat(
  splitAtSentinels(
    dispatchIssueSubject(projectSentinel, issueSentinel, typeSentinel),
    projectSentinel,
    issueSentinel,
    typeSentinel
  ),
  ["project", "issueKey", "typ"]
);
const agentSubjectText = goConcat(
  splitAtSentinels(
    agentSubject(projectSentinel, sessionSentinel),
    projectSentinel,
    sessionSentinel
  ),
  ["project", "session"]
);
const legacyAgentSubjectText = goConcat(
  splitAtSentinels(legacyAgentSubject(sessionSentinel), sessionSentinel),
  ["session"]
);
const legacyDispatchIssueSubjectText = goConcat(
  splitAtSentinels(
    legacyDispatchIssueSubject(issueSentinel, typeSentinel),
    issueSentinel,
    typeSentinel
  ),
  ["issueKey", "typ"]
);
const roleSubjectText = goConcat(
  splitAtSentinels(roleSubject(projectSentinel, roleSentinel), projectSentinel, roleSentinel),
  ["project", "role"]
);
const legionWakeSubjectText = goConcat(
  splitAtSentinels(legionWakeSubject(projectSentinel), projectSentinel),
  ["token"]
);
const legionStateSubjectText = goConcat(
  splitAtSentinels(legionStateSubject(projectSentinel), projectSentinel),
  ["token"]
);

const keep = `func ValidateWire(raw []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, field := range []string{"in_reply_to", "supersedes", "urgency", "expects_reply"} {
		if err := validateWireNonEmpty(fields, field, field); err != nil {
			return err
		}
	}
	senderRaw, found := fields["sender"]
	if !found {
		return nil
	}
	var sender map[string]json.RawMessage
	if err := json.Unmarshal(senderRaw, &sender); err != nil {
		return err
	}
	return validateWireNonEmpty(sender, "session_id", "sender.session_id")
}

func validateWireNonEmpty(fields map[string]json.RawMessage, field, path string) error {
	raw, found := fields[field]
	if !found {
		return nil
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	if value == "" {
		return fmt.Errorf("%s must not be empty", path)
	}
	return nil
}

const AgentTopicPrefix = "notifications.agent."
const RoleTopicPrefix = "notifications.role."

// DispatchIssueTopicPrefix begins every issue's event, in either form. Generated from
// DISPATCH_ISSUE_TOPIC_PREFIX in packages/contracts.
const DispatchIssueTopicPrefix = ${JSON.stringify(DISPATCH_ISSUE_TOPIC_PREFIX)}

// NoProject is the project token of a message name that belongs to no project: an agent message
// or a role lane outside every project. No project key (ProjectKeyPattern) can be it. Generated
// from NO_PROJECT in packages/contracts.
const NoProject = ${JSON.stringify(NO_PROJECT)}

// GithubTopicPrefix begins every GitHub subject, before the repository's owner and name.
const GithubTopicPrefix = "notifications.github."

// LegionNoticeTopicPrefix opens every Legion daemon notice subject, ControllerNoticeSuffix ends
// the one subject of that family naming a project's controller rather than an issue, so project
// <p>'s notice lane is LegionNoticeTopicPrefix + <p> + ControllerNoticeSuffix, and
// ControllerRoleToken is the Legion role token whose holder that lane is for. Generated from
// legionControllerNoticeSubject and controllerToken in packages/contracts: a rename there that Go
// did not follow would leave the listener refusing the holder's registration of its own lane
// (bus.ReachesPrivateStreamSubject would read a role token no claim names) and the controller
// would receive no notice, with nothing else failing.
const LegionNoticeTopicPrefix = ${JSON.stringify(legionNoticeTopicPrefix)}
const ControllerNoticeSuffix = ${JSON.stringify(controllerNoticeSuffix)}

func ControllerRoleToken(project string) string {
	return ${controllerRoleToken}
}

// MessageNotSentPrefix opens the error of the 503 POST /v1/messages/send and POST
// /v1/messages/publish answer for a message the bus refused before it sent anything, because the
// deployed stream does not capture a topic this build stores (bus.ErrSubjectNotDeployed): nothing
// was stored, and the same message may be sent again once the stream captures the topic. Generated
// from MESSAGE_NOT_SENT_PREFIX in packages/contracts, which envoy-client's transport reads to tell
// this answer from a 5xx after which the message may have been stored, so the listener and the
// client cannot word it apart.
const MessageNotSentPrefix = ${JSON.stringify(MESSAGE_NOT_SENT_PREFIX)}

// DeliveryDuplicateWindow is how long a repeated delivery is recognised as a duplicate, by the
// notification stream and by every host that reads it. Generated from
// DELIVERY_DUPLICATE_WINDOW_MS in packages/contracts, whose doc comment states the retry promise
// this window bounds, so the stream, the hosts and the dashboard read one number.
const DeliveryDuplicateWindow = ${DELIVERY_DUPLICATE_WINDOW_MS} * time.Millisecond

// IssueClaimUnresponsiveGrace is how long an issue claim is held for a holder the Envoy registry
// calls unresponsive: a session that missed its heartbeats keeps the issue it is working until it
// was last seen longer ago than this, and only then may another agent take or release the claim
// without a person's force. Generated from ISSUE_CLAIM_UNRESPONSIVE_GRACE_MS in
// packages/contracts, whose doc comment states the rule, so the server's refusal and the wait a
// client predicts are one number.
const IssueClaimUnresponsiveGrace = ${ISSUE_CLAIM_UNRESPONSIVE_GRACE_MS} * time.Millisecond

// MintedDedupeKeyPattern is the shape of a dedupe key minted once for its message, by the listener
// or by the shared transport's idempotency key, which DedupeKeyNamesTheUpstreamEvent counts as
// naming its event. Generated from MINTED_DEDUPE_KEY_PATTERN in packages/contracts, which the
// hosts' dedupe reads too, so the stream and the hosts answer one question the same way.
const MintedDedupeKeyPattern = ${JSON.stringify(MINTED_DEDUPE_KEY_PATTERN)}

// ReceiptTimeoutCause is what a delivery attempt records when the listener never answered its
// send. Generated from RECEIPT_TIMEOUT_CAUSE in packages/contracts so the string Dispatch writes
// and the string the dashboard keys its retry wording on cannot drift apart.
const ReceiptTimeoutCause = ${JSON.stringify(RECEIPT_TIMEOUT_CAUSE)}

// NoLiveSession opens the listener's refusal of a session it will not answer for ("no live
// session <id>", noLiveSession in cmd/listener) and is the failure Dispatch records for such a
// session itself. Generated from NO_LIVE_SESSION in packages/contracts so the listener, Dispatch
// and every reader that keys on the words spell them once.
const NoLiveSession = ${JSON.stringify(NO_LIVE_SESSION)}

// DeletedPostDeliveryError is what a delete settles each send of its post still pending with.
// Generated from DELETED_POST_DELIVERY_ERROR in packages/contracts so the string Dispatch writes
// and the string the dashboard reads a delete's receipts and attempts by cannot drift apart.
const DeletedPostDeliveryError = ${JSON.stringify(DELETED_POST_DELIVERY_ERROR)}

// StoreUnconfirmedCause is what a delivery attempt records when the listener answered its send
// 503 with the code that says the message may be stored (listenerwire.CodeMaybeStored). Generated
// from STORE_UNCONFIRMED_CAUSE in packages/contracts so the string Dispatch writes and the string
// the dashboard keys its retry wording on cannot drift apart.
const StoreUnconfirmedCause = ${JSON.stringify(STORE_UNCONFIRMED_CAUSE)}

// KeptForwardUnconfirmedCause is what a delivery attempt of a post to a role records when the copy
// the listener kept for the role ended after a forward of it to the role's holder began and was
// never confirmed (bus.KeptCopyExpiry.ForwardUnconfirmed). Generated from
// KEPT_FORWARD_UNCONFIRMED_CAUSE in packages/contracts so the string Dispatch writes and the
// string the dashboard keys its retry wording on cannot drift apart.
const KeptForwardUnconfirmedCause = ${JSON.stringify(KEPT_FORWARD_UNCONFIRMED_CAUSE)}

// MaxBroadcastRecipients is the most sessions one broadcast sends to. Generated from
// MAX_BROADCAST_RECIPIENTS in packages/contracts so the server's limit and the dashboard's
// cannot drift apart.
const MaxBroadcastRecipients = ${MAX_BROADCAST_RECIPIENTS}

// MaxCommentMentions is the most delivery targets one comment may mention. Generated from
// MAX_COMMENT_MENTIONS in packages/contracts so the server, comment tool and Inbox agree.
const MaxCommentMentions = ${MAX_COMMENT_MENTIONS}

// KnownSessionsMax is the most session ids one GET /api/v1/agents/known names. Generated from
// KNOWN_SESSIONS_MAX in packages/contracts so the server's refusal and the dashboard's batches
// cannot drift apart.
const KnownSessionsMax = ${KNOWN_SESSIONS_MAX}

// ReferenceTargetsMax is the most references one GET /api/v1/reference-targets may name. Generated
// from REFERENCE_TARGETS_MAX in packages/contracts so the server's refusal and the dashboard's
// batches are one number.
const ReferenceTargetsMax = ${REFERENCE_TARGETS_MAX}

// HandoffBodiesMaxIDs is the most handoff ids one GET /api/v1/issues/{key}/handoffs/bodies names.
// Generated from HANDOFF_BODIES_MAX_IDS in packages/contracts so the server's refusal and the
// page's batches are one number.
const HandoffBodiesMaxIDs = ${HANDOFF_BODIES_MAX_IDS}

// HandoffBodiesMaxBytes is the most bytes the entries of one GET
// /api/v1/issues/{key}/handoffs/bodies answer come to, each entry's body as a JSON string as the
// encoder sends it and its field trees where it carries them; the first id asked is answered
// whatever its size. Generated from HANDOFF_BODIES_MAX_BYTES in packages/contracts so the route
// and the page's loader read one number.
const HandoffBodiesMaxBytes = ${HANDOFF_BODIES_MAX_BYTES}

// SearchQueryMax is the longest GET /api/v1/search query, in UTF-16 units. Generated from
// SEARCH_QUERY_MAX in packages/contracts so the server's refusal and the \`dispatch search\`
// command's cannot drift apart.
const SearchQueryMax = ${SEARCH_QUERY_MAX}

// SearchQueryHint follows a refusal over SearchQueryMax, saying what to send instead. Generated
// from SEARCH_QUERY_HINT in packages/contracts so the server and the tool word it once.
const SearchQueryHint = ${JSON.stringify(SEARCH_QUERY_HINT)}

// ProjectKeyRule says the project-key pattern's rule in words; every refusal of a key that is not
// a project key gives it. Generated from PROJECT_KEY_RULE in packages/contracts so the server and
// the tool word it once.
const ProjectKeyRule = ${JSON.stringify(PROJECT_KEY_RULE)}

// ProjectKeyPattern is a whole project key, as the server creates them and the projects.key check
// constraint holds. Generated from PROJECT_KEY_PATTERN in packages/contracts, which the dispatch
// command checks a key against, so the two accept the same keys.
const ProjectKeyPattern = ${JSON.stringify(PROJECT_KEY_PATTERN.source)}

// SearchKindDepth is how many of its best matches each kind of content lists before
// GET /api/v1/search merges the kinds; a kind's later matches count in the total and no offset
// returns them. Generated from SEARCH_KIND_DEPTH in packages/contracts so the server's cut and the
// \`dispatch search\` command's account of it cannot drift apart.
const SearchKindDepth = ${SEARCH_KIND_DEPTH}

// SearchDegradedEmbedderUnavailable is GET /api/v1/search's SearchResponse.degraded value when
// meaning search could not run for this request and search fell back to keyword-only ranking.
// Generated from SEARCH_DEGRADED_EMBEDDER_UNAVAILABLE in packages/contracts so the string
// Dispatch writes and the string search-answer.ts compares against cannot drift apart.
const SearchDegradedEmbedderUnavailable = ${JSON.stringify(SEARCH_DEGRADED_EMBEDDER_UNAVAILABLE)}

// SearchDegradedMeaningTimeout marks keyword results after the meaning statement timed out.
const SearchDegradedMeaningTimeout = ${JSON.stringify(SEARCH_DEGRADED_MEANING_TIMEOUT)}

// SearchOperatorPhrase, SearchOperatorOr and SearchOperatorExclude are the operator forms
// GET /api/v1/search reads in a person's words and names in its answer's query.operators: a
// quoted phrase, the OR between two words, and a -word it leaves out. Generated from
// SEARCH_OPERATOR_PHRASE, SEARCH_OPERATOR_OR and SEARCH_OPERATOR_EXCLUDE in packages/contracts so
// the strings Dispatch answers and the strings a client reads them by cannot drift apart.
const (
	SearchOperatorPhrase  = ${JSON.stringify(SEARCH_OPERATOR_PHRASE)}
	SearchOperatorOr      = ${JSON.stringify(SEARCH_OPERATOR_OR)}
	SearchOperatorExclude = ${JSON.stringify(SEARCH_OPERATOR_EXCLUDE)}
)

// The names of the frames one answer's stream carries: text as the answer arrives, item for each
// thing the answer cites, cut when the answer reached its word cap, changed when the server did
// not pass the answer on as the model wrote it, none when the model produced no answer text at
// all, and end and error, the two that end a stream. A text frame carries plain text, every
// ASCII punctuation byte of it backslash-escaped, which closes markdown's own constructs, so a
// renderer makes no link, image, tag or code span of any of it; an escape closes none of GFM's
// literal autolinks, so a word a renderer would link on its own is dropped from the answer
// rather than sent; and an item frame is where the links of an answer live, each carrying a
// cited item's own href.
// Generated from GOING_EVENT_TEXT, GOING_EVENT_ITEM, GOING_EVENT_CUT,
// GOING_EVENT_CHANGED, GOING_EVENT_NONE, GOING_EVENT_END and GOING_EVENT_ERROR in
// packages/contracts so the frames the server writes and the frames the page reads cannot drift
// apart.
const GoingEventText = ${JSON.stringify(GOING_EVENT_TEXT)}
const GoingEventItem = ${JSON.stringify(GOING_EVENT_ITEM)}
const GoingEventCut = ${JSON.stringify(GOING_EVENT_CUT)}
const GoingEventChanged = ${JSON.stringify(GOING_EVENT_CHANGED)}
const GoingEventNone = ${JSON.stringify(GOING_EVENT_NONE)}
const GoingEventEnd = ${JSON.stringify(GOING_EVENT_END)}
const GoingEventError = ${JSON.stringify(GOING_EVENT_ERROR)}

// The codes an error frame carries: the run reached its window without an answer, the deployment
// has no text model configured, the model service refused or failed, and a post the run was
// given was deleted after it. Generated from GOING_ERROR_ANSWER_DID_NOT_ARRIVE,
// GOING_ERROR_NO_MODEL_CONFIGURED, GOING_ERROR_ANSWER_FAILED and GOING_ERROR_ANSWER_WITHDRAWN in
// packages/contracts so the code the server writes and the wording the page keys on it cannot
// drift apart.
const GoingErrorAnswerDidNotArrive = ${JSON.stringify(GOING_ERROR_ANSWER_DID_NOT_ARRIVE)}
const GoingErrorNoModelConfigured = ${JSON.stringify(GOING_ERROR_NO_MODEL_CONFIGURED)}
const GoingErrorAnswerFailed = ${JSON.stringify(GOING_ERROR_ANSWER_FAILED)}
const GoingErrorAnswerWithdrawn = ${JSON.stringify(GOING_ERROR_ANSWER_WITHDRAWN)}

// GoingSearchTool is the name of the one tool the model is given, another search of Dispatch.
// Generated from GOING_SEARCH_TOOL in packages/contracts so the name the server declares and the
// name the page explains cannot drift apart.
const GoingSearchTool = ${JSON.stringify(GOING_SEARCH_TOOL)}

// GoingAnswerWordMax is the most words an answer carries, past which the stream cuts it and says
// so. Generated from GOING_ANSWER_WORD_MAX in packages/contracts so the server's cut and the
// page's account of it cannot drift apart.
const GoingAnswerWordMax = ${GOING_ANSWER_WORD_MAX}

// GoingHitRuneMax is the most of one hit's own text the model is shown, and GoingRequestRuneMax
// the most hit text one run shows it in total; a hit past the total is still named to the model
// with no body, and stays something the answer may cite.
// Generated from GOING_HIT_RUNE_MAX and GOING_REQUEST_RUNE_MAX in packages/contracts so the
// server's bounds and the page's account of them cannot drift apart.
const GoingHitRuneMax = ${GOING_HIT_RUNE_MAX}
const GoingRequestRuneMax = ${GOING_REQUEST_RUNE_MAX}

// GoingSearchMax is the most searches one run makes, the server's own seeding search counting as
// the first, and GoingModelCallMax the most calls it makes to the model, which bounds a model
// that keeps searching instead of answering. Generated from GOING_SEARCH_MAX and
// GOING_MODEL_CALL_MAX in packages/contracts so the server's bounds and the page's account of
// them cannot drift apart.
const GoingSearchMax = ${GOING_SEARCH_MAX}
const GoingModelCallMax = ${GOING_MODEL_CALL_MAX}

// GoingWordsMax is the longest question the route accepts, in UTF-16 units. Generated from
// GOING_WORDS_MAX in packages/contracts so the server's refusal and the page's own cannot drift
// apart.
const GoingWordsMax = ${GOING_WORDS_MAX}

// GoingRunWindow is how long one run may take, measured from the POST that started it. Generated
// from GOING_RUN_MS in packages/contracts so the server's window and the page's account of it
// cannot drift apart.
const GoingRunWindow = ${GOING_RUN_MS} * time.Millisecond

// GoingRequestTTL is how long a run is readable, from its POST, by its going_requests row's
// created_at: then the sweep states the run's node gone and removes its rows, and the node, its
// words and its frames stay in the store. Generated from GOING_REQUEST_TTL_MS in packages/contracts.
const GoingRequestTTL = ${GOING_REQUEST_TTL_MS} * time.Millisecond

// GoingRunHeader is the request header a write made for a run names the run in: its uuid. The
// server holds the run to the caller's whole credential and to its window before the write runs,
// and the nodes a write it accepts creates or changes each carry a changed_by_run tuple to the
// run's interaction. A write sent again under the Idempotency-Key of a write already committed is
// answered that committed answer, even after the run has ended, and nothing runs again. The key's
// comparison of the two requests includes this header, so the key reused with another run, or
// with none, is 422 KEY_REUSED. Generated from GOING_RUN_HEADER in packages/contracts so the
// server's check and every caller that sends the header name it once.
const GoingRunHeader = ${JSON.stringify(GOING_RUN_HEADER)}

// MaxIssueBlockers bounds blocked_by input before deduplication. Generated from
// MAX_ISSUE_BLOCKERS in packages/contracts so the server and tool schemas share the limit.
const MaxIssueBlockers = ${MAX_ISSUE_BLOCKERS}

// MaxIssueAdvances bounds the \`advances\` input of an issue write before deduplication: the most
// priorities one issue states it advances, its own relations alone. Generated from
// MAX_ISSUE_ADVANCES in packages/contracts so the server's refusal and every client's bound are
// one number.
const MaxIssueAdvances = ${MAX_ISSUE_ADVANCES}

// MaxIssueLabels is the most labels one issue holds, and the most one labels or labels_add input
// names before deduplication, and IssueLabelMax the longest label, in UTF-16 units. Generated from
// MAX_ISSUE_LABELS and ISSUE_LABEL_MAX in packages/contracts so the server's refusals and the
// issue tools' bounds are one number each.
const MaxIssueLabels = ${MAX_ISSUE_LABELS}
const IssueLabelMax = ${ISSUE_LABEL_MAX}

// MaxIssueComponents bounds the ids of a components input of mode explicit before deduplication.
// Generated from MAX_ISSUE_COMPONENTS in packages/contracts so the server's refusal and the issue
// tools' bound are one number.
const MaxIssueComponents = ${MAX_ISSUE_COMPONENTS}

// MaxIssuePageLimit is the most issues one page of GET /api/v1/issues holds, and
// DefaultIssuePageLimit the page size when a caller pages with offset alone. Generated from
// MAX_ISSUE_PAGE_LIMIT and DEFAULT_ISSUE_PAGE_LIMIT in packages/contracts so the server's bounds
// and the \`dispatch issues\` command's cannot drift apart.
const MaxIssuePageLimit = ${MAX_ISSUE_PAGE_LIMIT}
const DefaultIssuePageLimit = ${DEFAULT_ISSUE_PAGE_LIMIT}

// SpecCheckObservedMax is the most runes of what a CI job observed that a result of a spec check
// keeps. A longer text is kept as its first SpecCheckObservedStart runes, then
// SpecCheckObservedCutNote, which says that the middle was cut, then its last
// SpecCheckObservedEnd runes, SpecCheckObservedMax runes in all. Generated from
// SPEC_CHECK_OBSERVED_MAX, SPEC_CHECK_OBSERVED_START, SPEC_CHECK_OBSERVED_CUT_NOTE and
// SPEC_CHECK_OBSERVED_END in packages/contracts, so the text Dispatch keeps and the text
// \`dispatch result --project\` sends are cut by one rule.
const SpecCheckObservedMax = ${SPEC_CHECK_OBSERVED_MAX}
const SpecCheckObservedStart = ${SPEC_CHECK_OBSERVED_START}
const SpecCheckObservedCutNote = ${JSON.stringify(SPEC_CHECK_OBSERVED_CUT_NOTE)}
const SpecCheckObservedEnd = ${SPEC_CHECK_OBSERVED_END}

// SpecCheckResultBound is the one bound of a CI job's \`dispatch result --project\`: the command
// ends every call it makes within it, answered or not. Generated from SPEC_CHECK_RESULT_BOUND_MS in
// packages/contracts, so a Go program that runs the command reads the command's own bound from the
// one source, whatever that bound becomes.
const SpecCheckResultBound = ${SPEC_CHECK_RESULT_BOUND_MS} * time.Millisecond

// MaxThreadPageLimit is the most threads one page of an issue's threads holds, and
// DefaultThreadPageLimit the page size when a caller names no limit: GET
// /api/v1/issues/{key}/comments, GET /api/v1/issues/{key}/messages and GET
// /api/v1/issues/{key}/asks under order=activity. Generated from MAX_THREAD_PAGE_LIMIT and
// DEFAULT_THREAD_PAGE_LIMIT in packages/contracts so the server's bounds and every client's cannot
// drift apart.
const MaxThreadPageLimit = ${MAX_THREAD_PAGE_LIMIT}
const DefaultThreadPageLimit = ${DEFAULT_THREAD_PAGE_LIMIT}

// PostHistoryPageLimit is the most rows one answer of GET /api/v1/comments/{id}/history or
// GET /api/v1/messages/{id}/history holds, newest first. Generated from POST_HISTORY_PAGE_LIMIT
// in packages/contracts so the page the server reads and the full page on which the
// \`dispatch read --history\` command names the read of older rows cannot drift apart.
const PostHistoryPageLimit = ${POST_HISTORY_PAGE_LIMIT}

// IssueTitleMax is the longest issue title, in UTF-16 units, that POST /api/v1/issues and
// PATCH /api/v1/issues/{key} accept. Generated from ISSUE_TITLE_MAX in packages/contracts so the
// server's refusal and the dashboard's title fields cannot drift apart.
const IssueTitleMax = ${ISSUE_TITLE_MAX}

// PriorityIDMax is the longest priority id, in characters, that POST /api/v1/priorities writes:
// the bound of an id the caller names and the length the id it derives from a title is cut to.
// Generated from PRIORITY_ID_MAX in packages/contracts so the server's refusal and the server's
// cut cannot drift apart.
const PriorityIDMax = ${PRIORITY_ID_MAX}

// DispatchBlockUnits is the longest one block of a comment, comment edit, message, broadcast or
// ask part may be, in UTF-16 units. Generated from DISPATCH_BLOCK_UNITS in packages/contracts;
// the server enforces it, names it in its refusal, and publishes it through GET /api/v1/limits.
const DispatchBlockUnits = ${DISPATCH_BLOCK_UNITS}

// DispatchItemBlocks is the most blocks one body may hold. Generated from DISPATCH_ITEM_BLOCKS in
// packages/contracts; the server enforces it, names it in its refusal, and publishes it through
// GET /api/v1/limits.
const DispatchItemBlocks = ${DISPATCH_ITEM_BLOCKS}

// DispatchEventBodyMax is the longest body an event carries whole, in UTF-16 units, and the bound
// on an ask's question and its options together. Generated from DISPATCH_EVENT_BODY_MAX in
// packages/contracts; the server enforces it, names it in its refusal, and publishes it through
// GET /api/v1/limits.
const DispatchEventBodyMax = ${DISPATCH_EVENT_BODY_MAX}

// DispatchEventTypes is every event type Dispatch writes to its log, sorted: the members of the
// DispatchEvent union. Generated from DISPATCH_EVENT_TYPES in packages/contracts, which the
// TypeScript compiler holds to that union, so a Go reader that sorts every type, as the keyword
// fill's inventory test (internal/dispatch/textversions) does, learns of a new type from it.
var DispatchEventTypes = []string{
${DISPATCH_EVENT_TYPES.map((type) => `\t${JSON.stringify(type)},`).join("\n")}
}

// DispatchSignInScopes are the Dispatch scopes a person may approve for a Dispatch sign-in, in the
// order a page lists them. Generated from DISPATCH_SIGN_IN_SCOPES in packages/contracts, so the
// broker that takes a sign-in's scopes, the verifier that reads its tokens and the clients and
// page that ask for them hold one list.
var DispatchSignInScopes = []string{
${DISPATCH_SIGN_IN_SCOPES.map((scope) => `\t${JSON.stringify(scope)},`).join("\n")}
}

// BrokerRequestReasonMax is the most characters, counted as Unicode code points, the reason of a
// request to the secrets broker may carry. Generated from BROKER_REQUEST_REASON_MAX in
// packages/contracts, so the broker's refusal (record.MaxReasonRunes) and each client's check
// before it asks hold one bound.
const BrokerRequestReasonMax = ${BROKER_REQUEST_REASON_MAX}

// DispatchHandoffBodyMax is the longest phase handoff body, in UTF-8 bytes, that
// POST /api/v1/issues/{key}/handoffs/{phase} accepts. Generated from DISPATCH_HANDOFF_BODY_MAX in
// packages/contracts so the server's 413 and the \`dispatch handoff-write\` command's pre-send
// refusal cannot drift apart.
const DispatchHandoffBodyMax = ${DISPATCH_HANDOFF_BODY_MAX}

// JSONRequestMaxBytes is the most bytes of a request's JSON body Dispatch reads on every route
// whose body has no limit of its own; a body past it is 413 REQUEST_TOO_LARGE. Generated from
// JSON_REQUEST_MAX_BYTES in packages/contracts so the server's refusal and the dashboard's bound
// on a write of a priority's text cannot drift apart.
const JSONRequestMaxBytes = ${JSON_REQUEST_MAX_BYTES}

// MarkdownDocumentMaxBytes is the most bytes of markdown one document may hold, and
// MarkdownDocumentTooLarge what the 413 CAP_EXCEEDED of an upload past it says. Generated from
// MARKDOWN_DOCUMENT_MAX_BYTES and MARKDOWN_DOCUMENT_TOO_LARGE in packages/contracts so the
// server's refusal and the one \`dispatch artifact\` makes before it sends cannot drift apart.
const MarkdownDocumentMaxBytes = ${MARKDOWN_DOCUMENT_MAX_BYTES}
const MarkdownDocumentTooLarge = ${JSON.stringify(MARKDOWN_DOCUMENT_TOO_LARGE)}

// TextRefusalHeader is the response header the markdown round trips put on their refusal of a
// text for the text alone, whatever the refusal's status: a mark, with one value, that says the
// answer is the refusal of the text (writeTextRefusal), so a client reads only that it is there.
// Generated from TEXT_REFUSAL_HEADER in packages/contracts so the routes and \`dispatch artifact\`,
// which reads an answer carrying it as the call's own refusal, name it once.
const TextRefusalHeader = ${JSON.stringify(TEXT_REFUSAL_HEADER)}

// PlanRatingLeast and PlanRatingMost are the scale of a retro's rating of the plan its issue ran,
// from the plan cost the work to the plan fit the work, and PlanReasonMax the most characters,
// counted as Unicode code points, the rating's reason holds. Generated from
// LEGION_PLAN_RATING_LEAST, LEGION_PLAN_RATING_MOST and LEGION_PLAN_REASON_MAX in
// packages/contracts, so Dispatch's record of the retro and the Legion daemon's completion route,
// which both hold a rating to CheckPlanRating (the daemon through github.com/sjawhar/envoy/steprecord),
// and the plugins' tools hold one scale.
const PlanRatingLeast = ${LEGION_PLAN_RATING_LEAST}
const PlanRatingMost = ${LEGION_PLAN_RATING_MOST}
const PlanReasonMax = ${LEGION_PLAN_REASON_MAX}

// HandoffPhaseRule says the handoff-phase pattern's rule in words; every refusal of a phase that is
// not a handoff phase gives it. Generated from HANDOFF_PHASE_RULE_WORDS in packages/contracts so
// the server and the tool word it once.
const HandoffPhaseRule = ${JSON.stringify(HANDOFF_PHASE_RULE_WORDS)}

// HandoffPhasePattern is a handoff's phase, the {phase} segment of the handoff routes, which the
// handoffs.phase check constraint holds too. Generated from HANDOFF_PHASE_PATTERN in
// packages/contracts, which the dispatch command checks a phase against, so the two accept the
// same phases.
const HandoffPhasePattern = ${JSON.stringify(HANDOFF_PHASE_PATTERN.source)}

// The kinds of a run a step record names: a step a plan names, at its place from 1, and the retro
// and the merge, which no plan names, at the place 0. The results of a run that ended. The codes of
// the step write's refusals that no retry changes. Generated from STEP_KINDS, STEP_RESULTS and the
// STEP_*_CODE constants in packages/contracts: Dispatch's store and route use them, and the Legion
// daemon reads them through github.com/sjawhar/envoy/steprecord, so no word is written twice.
const (
	StepKindStep       = ${JSON.stringify(STEP_KINDS[0])}
	StepKindRetro      = ${JSON.stringify(STEP_KINDS[1])}
	StepKindMerge      = ${JSON.stringify(STEP_KINDS[2])}
	StepResultPassed   = ${JSON.stringify(STEP_RESULTS[0])}
	StepResultFailed   = ${JSON.stringify(STEP_RESULTS[1])}
	StepResultStopped  = ${JSON.stringify(STEP_RESULTS[2])}
	StepInputCode      = ${JSON.stringify(STEP_INPUT_CODE)}
	StepWriterCode     = ${JSON.stringify(STEP_WRITER_CODE)}
	StepOtherIssueCode = ${JSON.stringify(STEP_OTHER_ISSUE_CODE)}
)

// The states of a step of an issue's plan in the steps read beside the results of a run that
// ended: not started before any run of it, and running while its newest run has no end.
// Generated from PLANNED_STEP_STATES in packages/contracts: Dispatch's steps read writes them.
const (
	PlannedStepNotStarted = ${JSON.stringify(PLANNED_STEP_STATES[0])}
	PlannedStepRunning    = ${JSON.stringify(PLANNED_STEP_STATES[1])}
)

// The codes of the plan write's refusals that no retry changes: a value outside its form, and an id
// whose plan is the plan of another issue (a writer that is not the daemon's session is refused
// StepWriterCode). Generated from PLAN_INPUT_CODE and PLAN_OTHER_ISSUE_CODE in packages/contracts:
// Dispatch's plan route answers them, and the Legion daemon reads them through
// github.com/sjawhar/envoy/steprecord.
const (
	PlanInputCode      = ${JSON.stringify(PLAN_INPUT_CODE)}
	PlanOtherIssueCode = ${JSON.stringify(PLAN_OTHER_ISSUE_CODE)}
)

// StepAgentTextPattern is the form of the agent, the session and the model a step record names:
// printable ASCII with no space, from 1 to 128 characters. Generated from STEP_AGENT_TEXT_PATTERN in
// packages/contracts: Dispatch's step write refuses text outside it, and the Legion daemon, through
// github.com/sjawhar/envoy/steprecord, leaves such text out of the records it writes.
const StepAgentTextPattern = ${JSON.stringify(STEP_AGENT_TEXT_PATTERN.source)}

// StepAgentTextRule says StepAgentTextPattern's rule in words, which Dispatch's refusal gives.
// Generated from STEP_AGENT_TEXT_RULE_WORDS in packages/contracts.
const StepAgentTextRule = ${JSON.stringify(STEP_AGENT_TEXT_RULE_WORDS)}

// StepAnswersMax is the most models a step record's answers names, each with its count of calls.
// Generated from STEP_ANSWERS_MAX in packages/contracts: Dispatch's step write refuses more, and the
// Legion daemon, through github.com/sjawhar/envoy/steprecord, writes no more.
const StepAnswersMax = ${STEP_ANSWERS_MAX}

// StepTaskPattern is the form of the id of a task a step record names, which is also the id of a
// plan_task block of an owner's plan: lowercase letters, digits and hyphens, the first a letter or
// a digit, at most StepTaskMax bytes. StepTaskRule says it in words, which the refusal of either
// side gives. Generated from STEP_TASK_PATTERN, STEP_TASK_MAX and STEP_TASK_RULE_WORDS in
// packages/contracts: Dispatch's step write and plan write refuse a task outside it, and the
// Legion daemon, through github.com/sjawhar/envoy/steprecord, refuses a plan whose task block has
// such an id, whose steps Dispatch could record none of.
const StepTaskPattern = ${JSON.stringify(STEP_TASK_PATTERN.source)}
const StepTaskMax = ${STEP_TASK_MAX}
const StepTaskRule = ${JSON.stringify(STEP_TASK_RULE_WORDS)}

// ProjectNameMax is the longest project name, in UTF-16 units, that POST /api/v1/projects
// accepts. Generated from PROJECT_NAME_MAX in packages/contracts so the server's refusal, the
// Settings name field and the dispatch command cannot drift apart.
const ProjectNameMax = ${PROJECT_NAME_MAX}

// DocumentSchemaCloseCode and DocumentSchemaCloseReason close a document websocket whose room is
// outside the Proof schema, before any sync. The code also closes a browser that hands back the
// history a rebuild of its document replaced, with a reason of its own. Generated from
// DOCUMENT_SCHEMA_CLOSE_CODE and DOCUMENT_SCHEMA_CLOSE_REASON in packages/contracts so the server's
// close and the dashboard's reading of it cannot drift apart.
const DocumentSchemaCloseCode = ${DOCUMENT_SCHEMA_CLOSE_CODE}
const DocumentSchemaCloseReason = ${JSON.stringify(DOCUMENT_SCHEMA_CLOSE_REASON)}

// DocumentTooLargeCloseCode, 4413, is permanent: with DocumentTooLargeCloseReason or one of the
// reasons that follow it (too tangled, needs rebuild, update refused, client id refused), it is to
// close a browser whose update the document refuses. DocumentBusyCloseCode, 4503, is transient:
// with DocumentBusyCloseReason it is to close a browser Dispatch cannot serve for now. No server
// sends either code yet.
// Generated from DOCUMENT_TOO_LARGE_CLOSE_CODE, DOCUMENT_TOO_LARGE_CLOSE_REASON,
// DOCUMENT_TOO_TANGLED_CLOSE_REASON, DOCUMENT_NEEDS_REBUILD_CLOSE_REASON,
// DOCUMENT_UPDATE_REFUSED_CLOSE_REASON,
// DOCUMENT_CLIENT_ID_REFUSED_CLOSE_REASON, DOCUMENT_BUSY_CLOSE_CODE and
// DOCUMENT_BUSY_CLOSE_REASON in packages/contracts so the server's closes and the dashboard's
// reading of them cannot drift apart.
const DocumentTooLargeCloseCode = ${DOCUMENT_TOO_LARGE_CLOSE_CODE}
const DocumentTooLargeCloseReason = ${JSON.stringify(DOCUMENT_TOO_LARGE_CLOSE_REASON)}
const DocumentTooTangledCloseReason = ${JSON.stringify(DOCUMENT_TOO_TANGLED_CLOSE_REASON)}
const DocumentNeedsRebuildCloseReason = ${JSON.stringify(DOCUMENT_NEEDS_REBUILD_CLOSE_REASON)}
const DocumentUpdateRefusedCloseReason = ${JSON.stringify(DOCUMENT_UPDATE_REFUSED_CLOSE_REASON)}
const DocumentClientIdRefusedCloseReason = ${JSON.stringify(DOCUMENT_CLIENT_ID_REFUSED_CLOSE_REASON)}
const DocumentBusyCloseCode = ${DOCUMENT_BUSY_CLOSE_CODE}
const DocumentBusyCloseReason = ${JSON.stringify(DOCUMENT_BUSY_CLOSE_REASON)}

// DocumentClientIdParameter is the query parameter a document websocket's page is to present the
// Yjs client id it holds for that document under, and DocumentClientIdMessagePrefix starts the
// stateless message that socket is to be sent first, naming the client id Dispatch gives the page.
// No server reads the parameter or sends the message yet.
// Generated from DOCUMENT_CLIENT_ID_PARAMETER and DOCUMENT_CLIENT_ID_MESSAGE_PREFIX in
// packages/contracts so the server's admission and the dashboard's reading of it cannot drift
// apart.
const DocumentClientIdParameter = ${JSON.stringify(DOCUMENT_CLIENT_ID_PARAMETER)}
const DocumentClientIdMessagePrefix = ${JSON.stringify(DOCUMENT_CLIENT_ID_MESSAGE_PREFIX)}

// DocumentNewerContentCloseCode and DocumentNewerContentCloseReason close a document websocket
// whose room holds an element this build cannot read, before any sync. The Hocuspocus provider
// reconnects on the code. Generated from DOCUMENT_NEWER_CONTENT_CLOSE_CODE and
// DOCUMENT_NEWER_CONTENT_CLOSE_REASON in packages/contracts so the server's close and the
// dashboard's reading of it cannot drift apart.
const DocumentNewerContentCloseCode = ${DOCUMENT_NEWER_CONTENT_CLOSE_CODE}
const DocumentNewerContentCloseReason = ${JSON.stringify(DOCUMENT_NEWER_CONTENT_CLOSE_REASON)}

// DocumentAdmissionRevokedCloseCode and DocumentAdmissionRevokedCloseReason close an open writable
// document socket whose page the live server processes no longer admit, once the message in flight
// on it is out, and an open document socket whose upgrade's Identity-Aware Proxy assertion has
// expired. The Hocuspocus provider reconnects on the code, and the reconnect is admitted again.
// Generated from DOCUMENT_ADMISSION_REVOKED_CLOSE_CODE and DOCUMENT_ADMISSION_REVOKED_CLOSE_REASON
// in packages/contracts so the server's close and the dashboard's reading of it cannot drift
// apart.
const DocumentAdmissionRevokedCloseCode = ${DOCUMENT_ADMISSION_REVOKED_CLOSE_CODE}
const DocumentAdmissionRevokedCloseReason = ${JSON.stringify(DOCUMENT_ADMISSION_REVOKED_CLOSE_REASON)}

// LiveSocketMaxAgeClose is the close code Dispatch ends a live socket with once the socket reaches
// its age, a random point in [LiveSocketMinAge, LiveSocketMaxAge), or once its upgrade's
// Identity-Aware Proxy assertion expires, and LiveSocketMaxSubscriptions the most subscriptions one
// live socket holds. Generated from LIVE_SOCKET_MAX_AGE_CLOSE, LIVE_SOCKET_MIN_AGE_MS,
// LIVE_SOCKET_MAX_AGE_MS and LIVE_SOCKET_MAX_SUBSCRIPTIONS in packages/contracts so the server's
// close and limit and the dashboard's reading of them cannot drift apart.
const LiveSocketMaxAgeClose = ${LIVE_SOCKET_MAX_AGE_CLOSE}
const LiveSocketMinAge = ${LIVE_SOCKET_MIN_AGE_MS} * time.Millisecond
const LiveSocketMaxAge = ${LIVE_SOCKET_MAX_AGE_MS} * time.Millisecond
const LiveSocketMaxSubscriptions = ${LIVE_SOCKET_MAX_SUBSCRIPTIONS}

// LiveSocketBuildRetiredClose is the close code Dispatch ends a live socket with at once when its
// page is of a retired build, which the page answers with Reload rather than a reconnect.
// DashboardEntryChunkPattern is the path of a dashboard build's entry chunk, which a page names its
// build by and dashboard_builds.entry records. DispatchWebBuildHeader is the request header a
// dashboard page names its build in on every request, and LiveSocketWebBuildParam the query
// parameter its live socket names it in, since a browser sets no header on a websocket; the
// request's log line writes it as web_build. Generated from LIVE_SOCKET_BUILD_RETIRED_CLOSE,
// DASHBOARD_ENTRY_CHUNK_PATTERN, DISPATCH_WEB_BUILD_HEADER and LIVE_SOCKET_WEB_BUILD_PARAM in
// packages/contracts so the server and the dashboard name them once.
const LiveSocketBuildRetiredClose = ${LIVE_SOCKET_BUILD_RETIRED_CLOSE}
const DashboardEntryChunkPattern = ${JSON.stringify(DASHBOARD_ENTRY_CHUNK_PATTERN.source)}
const DispatchWebBuildHeader = ${JSON.stringify(DISPATCH_WEB_BUILD_HEADER)}
const LiveSocketWebBuildParam = ${JSON.stringify(LIVE_SOCKET_WEB_BUILD_PARAM)}

// DispatchTimingHeader opts a dashboard request in to browser timing. DispatchTimingIDHeader
// returns the fresh ID the request's access-log line names as request_id.
const DispatchTimingHeader = ${JSON.stringify(DISPATCH_TIMING_HEADER)}
const DispatchTimingIDHeader = ${JSON.stringify(DISPATCH_TIMING_ID_HEADER)}

// AllowsDispatchTiming reports whether method and route pattern can carry a browser timing ID.
func AllowsDispatchTiming(method, route string) bool {
	switch method {
	case "GET":
		switch route {
		case ${Object.values(DISPATCH_TIMING_GET_ROUTES)
      .map((route) => JSON.stringify(route))
      .join(", ")}:
			return true
		}
	case "POST":
		switch route {
		case ${Object.values(DISPATCH_TIMING_POST_ROUTES)
      .map((route) => JSON.stringify(route))
      .join(", ")}:
			return true
		}
	}
	return false
}

// The direct session message header and the v1 session upload field are optional source
// markers. These are generated from packages/contracts so the dashboard and server use
// the same field names and values in requests and the server's access log.
const DispatchMessageSourceHeader = ${JSON.stringify(DISPATCH_MESSAGE_SOURCE_HEADER)}
const DispatchLiveViewMessageSource = ${JSON.stringify(DISPATCH_LIVE_VIEW_MESSAGE_SOURCE)}
const DispatchUploadSourceField = ${JSON.stringify(DISPATCH_UPLOAD_SOURCE_FIELD)}
const DispatchFilePickerUploadSource = ${JSON.stringify(DISPATCH_FILE_PICKER_UPLOAD_SOURCE)}

// IdempotencyKeyHeader is the request header a write names its intent with, the same on every
// retry of that intent, and IdempotencyReplayedHeader the response header (?1) on an answer
// replayed from the first request under the key rather than run again. Generated from
// IDEMPOTENCY_KEY_HEADER and IDEMPOTENCY_REPLAYED_HEADER in packages/contracts so the server, the
// dashboard and the agents' client name them once.
const IdempotencyKeyHeader = ${JSON.stringify(IDEMPOTENCY_KEY_HEADER)}
const IdempotencyReplayedHeader = ${JSON.stringify(IDEMPOTENCY_REPLAYED_HEADER)}

// IdempotencyKeyMax is the longest key and IdempotencyKeyPattern a whole one. Generated from
// IDEMPOTENCY_KEY_MAX and IDEMPOTENCY_KEY_PATTERN in packages/contracts so the server's refusal and
// the keys every client mints cannot drift apart.
const IdempotencyKeyMax = ${IDEMPOTENCY_KEY_MAX}
const IdempotencyKeyPattern = ${JSON.stringify(IDEMPOTENCY_KEY_PATTERN.source)}

// The codes of a keyed write's refusals and of a replay whose first answer was not kept: a key
// used for another request (422), a key whose first request still runs (409), a key whose write
// landed and whose answer was lost (409), a header that is not a key (400), and a first answer
// Dispatch gives no copy of (IDEMPOTENCY_ANSWER_NOT_KEPT names when). Generated from IDEMPOTENCY_KEY_REUSED, IDEMPOTENCY_KEY_IN_FLIGHT,
// IDEMPOTENCY_KEY_COMMITTED, IDEMPOTENCY_KEY_INVALID and IDEMPOTENCY_ANSWER_NOT_KEPT in
// packages/contracts so the server's codes and the clients' reading of them cannot drift apart.
const IdempotencyKeyReused = ${JSON.stringify(IDEMPOTENCY_KEY_REUSED)}
const IdempotencyKeyInFlight = ${JSON.stringify(IDEMPOTENCY_KEY_IN_FLIGHT)}
const IdempotencyKeyCommitted = ${JSON.stringify(IDEMPOTENCY_KEY_COMMITTED)}
const IdempotencyKeyInvalid = ${JSON.stringify(IDEMPOTENCY_KEY_INVALID)}
const IdempotencyAnswerNotKept = ${JSON.stringify(IDEMPOTENCY_ANSWER_NOT_KEPT)}

// IdempotencyKeyTTL is how long Dispatch keeps a key's answer, and IdempotencyLease how long a
// key's first request holds it before a repeat may run it again. Generated from
// IDEMPOTENCY_KEY_TTL_MS and IDEMPOTENCY_LEASE_MS in packages/contracts so the server's windows and
// the clients' account of them cannot drift apart.
const IdempotencyKeyTTL = ${IDEMPOTENCY_KEY_TTL_MS} * time.Millisecond
const IdempotencyLease = ${IDEMPOTENCY_LEASE_MS} * time.Millisecond

// DispatchAsOfNotServed is the code of the 400 for an as_of that a route cannot answer. A route
// that holds no history answers only the present, and it refuses every as_of with this code. A
// route that answers as_of refuses with this code a filter parameter that it cannot evaluate at
// that time. The message names that parameter. Generated from DISPATCH_AS_OF_NOT_SERVED in
// packages/contracts so the server's refusal and every client's reading of it cannot drift apart.
const DispatchAsOfNotServed = ${JSON.stringify(DISPATCH_AS_OF_NOT_SERVED)}

// DispatchInvalidAsOf is the code of the 400 for an as_of that Dispatch cannot read: a value that
// is not an RFC 3339 time, a time later than the server's present time, or an as_of that the
// request sends more than once. Generated from DISPATCH_INVALID_AS_OF in packages/contracts so the
// server's refusal and every client's reading of it cannot drift apart.
const DispatchInvalidAsOf = ${JSON.stringify(DISPATCH_INVALID_AS_OF)}

// DispatchAsOfSearchNotFilled is the code of the 409 for a search at a past time that the fill of
// the keyword table has not reached. Where the fill has reached a time, the message and
// DispatchAsOfFilledThroughHeader name that time; where it has reached no time yet, the message
// says so and the answer has no such header. Generated from DISPATCH_AS_OF_SEARCH_NOT_FILLED in
// packages/contracts so the server's refusal and every client's reading of it cannot drift apart.
const DispatchAsOfSearchNotFilled = ${JSON.stringify(DISPATCH_AS_OF_SEARCH_NOT_FILLED)}

// DispatchAsOfHeader is the response header on every answer that Dispatch gives as of a past time
// (the cut), for an as_of in the request or for a token that carries a cut. The value is the cut
// in RFC 3339, with six fractional digits, in UTC. Generated from DISPATCH_AS_OF_HEADER in
// packages/contracts so the server and every client name the header once.
const DispatchAsOfHeader = ${JSON.stringify(DISPATCH_AS_OF_HEADER)}

// DispatchAsOfAbsentHeader is the response header that names each member that a past-time answer
// omits because the records at the cut cannot give it. The value is a comma-separated list of
// RFC 6901 JSON Pointers, in which a segment * stands for every member of an array, such as
// /open_asks/*/referenced_by_count. Generated from DISPATCH_AS_OF_ABSENT_HEADER in
// packages/contracts so the server and every client name the header once.
const DispatchAsOfAbsentHeader = ${JSON.stringify(DISPATCH_AS_OF_ABSENT_HEADER)}

// DispatchAsOfFilledThroughHeader is the response header on a 409 DispatchAsOfSearchNotFilled when
// the fill of the keyword table has reached a time. The value is that time, in RFC 3339; a refusal
// whose fill has reached no time yet has no such header. Generated from
// DISPATCH_AS_OF_FILLED_THROUGH_HEADER in packages/contracts so the server and every client name
// the header once.
const DispatchAsOfFilledThroughHeader = ${JSON.stringify(DISPATCH_AS_OF_FILLED_THROUGH_HEADER)}

// SessionHeartbeat is how often a pane's pi-envoy plugin refreshes its listener registration, and
// SessionLiveWindow how long a session's last registration keeps it live to the listener. Three
// heartbeats plus one whole listener call fit inside the live window, so two refreshes may fail
// and the third still completes before the session stops reading live. Generated from
// SESSION_HEARTBEAT_MS and SESSION_LIVE_WINDOW_MS in packages/contracts, whose doc comments state
// that arrangement, so the pane's refresh and the listener's window cannot drift apart.
const SessionHeartbeat = ${SESSION_HEARTBEAT_MS} * time.Millisecond
const SessionLiveWindow = ${SESSION_LIVE_WINDOW_MS} * time.Millisecond

// SessionClaimStale is how long a session's role claim may go unrefreshed before a reader treats
// the process that wrote it as gone, which allows three missed heartbeats at SessionHeartbeat.
// Generated from SESSION_CLAIM_STALE_MS in packages/contracts so session.ClaimStaleAfter and the
// Legion daemon's copy of it, which times its last re-hold of a notice, are one number.
const SessionClaimStale = ${SESSION_CLAIM_STALE_MS} * time.Millisecond

// ListenerCallTimeout is how long one attempt of an envoy-client call waits for the listener,
// ListenerCallRetryDelay the pause before the next attempt, and ListenerCallAttempts how many
// attempts one call makes. Together they are a whole call's budget, which the heartbeat interval
// is set to leave room for. Generated from LISTENER_CALL_TIMEOUT_MS, LISTENER_CALL_RETRY_DELAY_MS
// and LISTENER_CALL_ATTEMPTS in packages/contracts so the client's cost and every check of that
// budget are computed from one set of numbers.
const ListenerCallTimeout = ${LISTENER_CALL_TIMEOUT_MS} * time.Millisecond
const ListenerCallRetryDelay = ${LISTENER_CALL_RETRY_DELAY_MS} * time.Millisecond
const ListenerCallAttempts = ${LISTENER_CALL_ATTEMPTS}

// BusUnansweredPrefix opens the error of every 503 the listener answers when its message bus did
// not answer a request. Generated from BUS_UNANSWERED_PREFIX in packages/contracts, which
// envoy-client's isBusUnanswered reads, so the words the listener writes and the words a client
// tells that answer by cannot drift apart.
const BusUnansweredPrefix = ${JSON.stringify(BUS_UNANSWERED_PREFIX)}

// DispatchLoginHeader is the request header a page puts on every write it makes, naming the login
// of the person who pressed it, and DispatchLoginChanged the code of the 409 for one whose caller
// is anyone else: nothing ran. Generated from DISPATCH_LOGIN_HEADER and DISPATCH_LOGIN_CHANGED in
// packages/contracts so the server's check and the page's header cannot drift apart.
const DispatchLoginHeader = ${JSON.stringify(DISPATCH_LOGIN_HEADER)}
const DispatchLoginChanged = ${JSON.stringify(DISPATCH_LOGIN_CHANGED)}

// DispatchAsksHeader is the request header a reader of the text routes (and /api/v2 artifact reads
// with include=text) sends, as Dispatch-Asks: 1, to say that it reads their asks member and should
// be served markdown with none of an ask block's eight server-owned attributes. Generated from
// DISPATCH_ASKS_HEADER in packages/contracts so the server and every client name it once.
const DispatchAsksHeader = ${JSON.stringify(DISPATCH_ASKS_HEADER)}

// IDAmbiguous is the code of the 409 an id written as a prefix two items or more carry is
// refused with, on a page address, a dispatch:// reference and a dashboard address in text, and
// on a route that takes an id in its path; the refusal's candidates list the items it names.
// Generated from ID_AMBIGUOUS in packages/contracts so the server's refusal and the page that
// lists its candidates cannot drift apart.
const IDAmbiguous = ${JSON.stringify(ID_AMBIGUOUS)}

// DispatchSignInRequired is the code of the 403 for a write by a broker-issued access token that
// names a session and a service but no person under the project scope person: the machine
// holding it has signed nobody in. A job's token, under named or public, and an exchange account
// entry's token naming no person, under named, write as their service.
// Generated from DISPATCH_SIGN_IN_REQUIRED in packages/contracts so the server's refusal and
// every client's reading of it cannot drift apart.
const DispatchSignInRequired = ${JSON.stringify(DISPATCH_SIGN_IN_REQUIRED)}

// DispatchReadOnlyToken is the code of the 403 for a request by a read-only token (any token that
// holds read, a broker's or a personal one) to a route outside the read class: the route ran
// nothing, and the request wrote only the record of the token's use. Generated from
// DISPATCH_READ_ONLY_TOKEN in packages/contracts so the server's refusal and every client's
// reading of it cannot drift apart.
const DispatchReadOnlyToken = ${JSON.stringify(DISPATCH_READ_ONLY_TOKEN)}

// DispatchApproveOnlyToken is the code of the 403 for a request by an approve-only token - the
// token the secrets broker mints for a person's approve grant and spends through Cipher's proxy -
// to a route the approve list does not name, or for its answer of an ask that is not an approval
// request: nothing ran and nothing was recorded. Generated from DISPATCH_APPROVE_ONLY_TOKEN in
// packages/contracts so the server's refusal and every client's reading of it cannot drift apart.
const DispatchApproveOnlyToken = ${JSON.stringify(DISPATCH_APPROVE_ONLY_TOKEN)}

// DispatchAsOfTokenNotServed is the code of the 403 for a request by a read-only token that
// carries a cut (as_of) to a read that holds no past answer: GET /ws/live, and each read route
// that does not answer as_of except GET /api/v1/whoami and GET /api/v2/me. A route that answers
// as_of answers such a token as of its cut, and GET /api/v1/whoami and GET /api/v2/me name the cut.
// No /api/v2 route answers as_of. The route ran nothing rather than answer with the present.
// Generated from DISPATCH_AS_OF_TOKEN_NOT_SERVED in packages/contracts so the server's refusal and
// every client's reading of it cannot drift apart.
const DispatchAsOfTokenNotServed = ${JSON.stringify(DISPATCH_AS_OF_TOKEN_NOT_SERVED)}

func NowMillis() int64 {
	return time.Now().UnixMilli()
}

// DispatchIssueSubject names an issue's event under its project and then its key
// (notifications.dispatch.issue.INFRA.INFRA-12.comment.created), AgentSubject one session's
// message under its project, RoleSubject a role's lane under the project it works for, each with
// NoProject for none, and LegionWakeSubject the wake lane of the Legion deployment whose project
// token is token. LegacyAgentSubject is a session's agent subject in the old form, with no
// project, which every reader takes too until the old form is refused (subject_project.go).
// Generated from dispatchIssueSubject, agentSubject, roleSubject, legionWakeSubject and
// legacyAgentSubject in packages/contracts, so the two languages write one name.
func DispatchIssueSubject(project, issueKey, typ string) string {
	return ${dispatchIssueSubjectText}
}

func AgentSubject(project, session string) string {
	return ${agentSubjectText}
}

func LegacyAgentSubject(session string) string {
	return ${legacyAgentSubjectText}
}

func LegacyDispatchIssueSubject(issueKey, typ string) string {
	return ${legacyDispatchIssueSubjectText}
}

func RoleSubject(project, role string) string {
	return ${roleSubjectText}
}

func LegionWakeSubject(token string) string {
	return ${legionWakeSubjectText}
}

// LegionStateSuffix ends the state lane of every Legion deployment, so that a reader of every
// deployment's state lane names them all with one pattern, LegionNoticeTopicPrefix + "*" +
// LegionStateSuffix, as Dispatch's durable does. LegionStateSubject is the state lane of the
// Legion deployment whose project token is token: the daemon publishes its state events there,
// one message per committed transaction. Generated from LEGION_STATE_SUFFIX and
// legionStateSubject in packages/contracts, so the daemon's publish and Dispatch's filter name
// one lane.
const LegionStateSuffix = ${JSON.stringify(LEGION_STATE_SUFFIX)}

func LegionStateSubject(token string) string {
	return ${legionStateSubjectText}
}

// GithubRepositoryPrefix begins every GitHub subject with its repository's owner and name, each one
// segment: a name may hold a dot, which a NATS subject splits on. Mirrored on the TS side as
// \`githubRepositoryPrefix\`.
func GithubRepositoryPrefix(owner, repo string) string {
	return GithubTopicPrefix + SanitizeSubjectSegment(owner) + "." + SanitizeSubjectSegment(repo)
}

func GithubSubject(owner string, repo string, kind string) string {
	return GithubRepositoryPrefix(owner, repo) + "." + kind
}

func SlackSubject(team string, channel string, kind string) string {
	return "notifications.slack." + team + "." + channel + "." + kind
}

// SanitizeSubjectSegment makes a value one NATS subject segment: a dot, which a subject splits on,
// and whitespace and the wildcards * and >, which a published subject may not hold, each become an
// underscore. A slash is kept. Generated from SUBJECT_SEGMENT_REPLACED in packages/contracts, which
// \`sanitizeSubjectSegment\` reads too, so what the listener publishes and what a consumer expects
// cannot drift apart.
func SanitizeSubjectSegment(value string) string {
	return subjectSegmentSanitizer.Replace(value)
}

var subjectSegmentSanitizer = strings.NewReplacer(${SUBJECT_SEGMENT_REPLACED.flatMap((char) => [JSON.stringify(char), '"_"']).join(", ")})

func SlackThreadSubject(team, channel, threadTs, kind string) string {
	return "notifications.slack." + team + "." + channel + ".thread." + SanitizeSubjectSegment(threadTs) + "." + kind
}

// SubjectMaxBytes is the longest subject the bus publishes on, in bytes: bus's maxSubjectBytes, the
// NATS server's 4 KiB max control line less the rest of the longest protocol line nats.go sends.
// The bus refuses a longer subject before sending it, since the server would close the connection
// over it. Generated from SUBJECT_MAX_BYTES in packages/contracts.
const SubjectMaxBytes = ${SUBJECT_MAX_BYTES}

// GithubPushSubject names a push by its ref name, one segment, sanitized. The ref is the one part of
// a GitHub subject that GitHub bounds only as git does, which is not at all, so a subject past
// SubjectMaxBytes keeps of the segment what fits, cut between runes, followed by ~ and the first 16
// hex digits of the SHA-256 of the whole ref name, and is then at most SubjectMaxBytes: the bus
// publishes it, and two refs that share the kept text still have two subjects. Git refuses ~ in a
// ref, so a cut segment is never another ref's whole one. A consumer that needs the exact ref reads
// the payload's ref. Mirrored on the TS side as \`githubPushSubject\`.
func GithubPushSubject(owner, repo, refType, refName string) string {
	prefix := GithubRepositoryPrefix(owner, repo) + ".push." + refType + "."
	segment := SanitizeSubjectSegment(refName)
	if len(prefix)+len(segment) <= SubjectMaxBytes {
		return prefix + segment
	}
	digest := sha256.Sum256([]byte(refName))
	suffix := "~" + hex.EncodeToString(digest[:8])
	keep := max(SubjectMaxBytes-len(prefix)-len(suffix), 0)
	for keep > 0 && !utf8.RuneStart(segment[keep]) {
		keep--
	}
	return prefix + segment[:keep] + suffix
}

func GithubWorkflowSubject(owner, repo, workflowFilename, action string) string {
	return GithubRepositoryPrefix(owner, repo) + ".workflow." + SanitizeSubjectSegment(workflowFilename) + "." + action
}

// GithubDefaultBranchWorkflowSubject is the second subject of a run of a workflow on its
// repository's default branch, of the repository's own head: its workflow file, its action and its
// trigger event, each one segment, sanitized. Mirrored on the TS side as
// \`githubDefaultBranchWorkflowSubject\`.
func GithubDefaultBranchWorkflowSubject(owner, repo, workflowFilename, action, event string) string {
	return GithubRepositoryPrefix(owner, repo) + ".default_branch.workflow." + SanitizeSubjectSegment(workflowFilename) + "." + SanitizeSubjectSegment(action) + "." + SanitizeSubjectSegment(event)
}

// GithubJobSubject names a finished GitHub Actions job on the default branch, of a run with no pull
// request, by its run. Mirrored on the TS side as \`githubJobSubject\`.
func GithubJobSubject(owner, repo, runID, action string) string {
	return GithubRepositoryPrefix(owner, repo) + ".job." + SanitizeSubjectSegment(runID) + "." + action
}

func GithubResourceSubject(owner string, repo string, resourceType string, resourceNumber string) string {
	return GithubRepositoryPrefix(owner, repo) + "." + resourceType + "." + resourceNumber
}

const GhostWisprTopicPrefix = "notifications.ghostwispr."

func GhostWisprSubject(sessionId string, kind string) string {
	return GhostWisprTopicPrefix + sessionId + "." + kind
}

// AgentStreamSubjectPrefix roots the live agent conversation stream. Generated from
// AGENT_STREAM_SUBJECT_PREFIX in packages/contracts so the session that publishes its own turns
// and the Dispatch relay that forwards them to a browser cannot drift apart. It sits outside
// "notifications." deliberately: that family is what the notification stream captures, so every
// frame travels over core NATS and the bus retains none of it.
const AgentStreamSubjectPrefix = ${JSON.stringify(AGENT_STREAM_SUBJECT_PREFIX)}

const (
	AgentStreamProtocol = ${AGENT_STREAM_PROTOCOL}
	AgentStreamHistoryCursorBytes = ${AGENT_STREAM_HISTORY_CURSOR_BYTES}
	AgentStreamHistoryMessages = ${AGENT_STREAM_LIMITS.historyMessages}
	AgentStreamHistoryBytes = ${AGENT_STREAM_LIMITS.historyBytes}
)

// The live stream's stop timeout and limits, shared with the session and the viewer.
// Turn IDs and reasons are counted as Unicode code points.
const (
	AgentStreamInterruptAnswerMS = ${AGENT_STREAM_INTERRUPT_ANSWER_MS}
	AgentStreamInterruptLateAnswerMS = ${AGENT_STREAM_INTERRUPT_LATE_ANSWER_MS}
	AgentStreamTurnIDChars = ${AGENT_STREAM_LIMITS.turnIdChars}
	AgentStreamStopReasonChars = ${AGENT_STREAM_LIMITS.stopReasonChars}
	AgentStreamWithdrawnMessages = ${AGENT_STREAM_LIMITS.withdrawnMessages}
)

func AgentStreamFramesSubject(sessionID string) string {
	return AgentStreamSubjectPrefix + sessionID + ".frames"
}

func AgentStreamControlSubject(sessionID string) string {
	return AgentStreamSubjectPrefix + sessionID + ".control"
}

func WhatsappSubject(phone, jid, kind string) string {
	return "notifications.whatsapp." + phone + "." + jid + "." + kind
}`;

function title(text: string) {
  if (text === "id") return "ID";
  return (text[0]?.toUpperCase() + text.slice(1)).replace(/Id$/, "ID");
}

function name(key: string) {
  return key.split("_").map(title).join("");
}

function mapValues(prop: Prop): Prop | undefined {
  if (prop.type !== "object" || prop.properties) return undefined;
  return prop.additionalProperties === false ? undefined : prop.additionalProperties;
}

function envelopeKind(prop: Prop, req: Set<string>, key: string) {
  // A property whose Go type is hand-written beside the generated file holds it whole: the type
  // decides what the field reads off the wire and writes back, and validates itself.
  const goType = prop["x-go-type"];
  if (goType) return goType;
  if (prop.type === "object") {
    const values = mapValues(prop);
    if (values) {
      if (values.type !== "string") throw new Error(`unsupported map values for ${key}`);
      return "map[string]string";
    }
    if (!prop.properties) throw new Error(`missing object properties for ${key}`);
    return `*Envelope${name(key)}`;
  }
  if (prop.type === "array") {
    if (prop.items?.type !== "string") {
      throw new Error(`unsupported array items for ${key}`);
    }
    return "[]string";
  }
  if (!prop.type) throw new Error(`${key} has no type and no x-go-type`);
  const base = map[prop.type];
  if (req.has(key) || prop.type === "string") return base;
  return `*${base}`;
}

function envelopeField(key: string, prop: Prop, req: Set<string>, wide: number, types: number) {
  const n = name(key);
  const t = envelopeKind(prop, req, key);
  const tag = req.has(key) ? key : `${key},omitempty`;
  return `\t${n.padEnd(wide)} ${t.padEnd(types)} \`json:"${tag}"\``;
}

function check(access: string, path: string, prop: Prop, depth = 1) {
  const indent = "\t".repeat(depth);
  if (prop.type === "string") {
    return `${indent}if strings.TrimSpace(${access}) == "" {\n${indent}\treturn fmt.Errorf("${path} is required")\n${indent}}`;
  }
  if (prop.type === "integer") {
    return `${indent}if ${access} == 0 {\n${indent}\treturn fmt.Errorf("${path} must be set")\n${indent}}`;
  }
  throw new Error(`unsupported required envelope type for ${path}`);
}

function valueChecks(key: string, prop: Prop, optional: boolean) {
  if (prop["x-go-type"]) {
    return `\tif err := e.${name(key)}.Validate(); err != nil {\n\t\treturn err\n\t}`;
  }
  if (!prop.enum?.length) return "";
  const n = name(key);
  const indent = optional ? "\t\t" : "\t";
  // The switch below reads a Go string, and the optional case leans on `""` being its zero
  // value, so a set holding anything else needs a Go type of its own to read and validate it
  // (`x-go-type`, answered above). Refuse such a set rather than emit Go that does not compile.
  const list = prop.enum
    .map((item) => {
      if (typeof item !== "string") {
        throw new Error(`${key}'s enum holds ${JSON.stringify(item)} and names no x-go-type`);
      }
      return `"${item}"`;
    })
    .join(", ");
  const body = [
    `${indent}switch e.${n} {`,
    `${indent}case ${list}:`,
    `${indent}default:`,
    `${indent}\treturn fmt.Errorf("${key} must be one of: ${prop.enum.join(", ")}")`,
    `${indent}}`,
  ].join("\n");
  if (!optional) return body;
  return `\tif e.${n} != "" {\n${body}\n\t}`;
}

function objectChecks(key: string, prop: Prop) {
  if (prop.type !== "object" || !prop.properties) {
    throw new Error(`missing object properties for ${key}`);
  }
  const access = `e.${name(key)}`;
  const checks = (prop.required ?? []).map((nestedKey) => {
    const nestedProp = prop.properties?.[nestedKey];
    if (!nestedProp) throw new Error(`missing property for required field ${key}.${nestedKey}`);
    return check(`${access}.${name(nestedKey)}`, `${key}.${nestedKey}`, nestedProp, 2);
  });
  if (!checks.length) return "";
  return `\tif ${access} != nil {\n${checks.join("\n")}\n\t}`;
}

function renderEnvelopeObject(key: string, prop: Prop) {
  if (prop.type !== "object" || !prop.properties) {
    throw new Error(`missing object properties for ${key}`);
  }
  const properties = prop.properties;
  const keys = Object.keys(properties);
  const req = new Set(prop.required ?? []);
  const wide = Math.max(...keys.map((nestedKey) => name(nestedKey).length));
  const types = Math.max(
    ...keys.map((nestedKey) => envelopeKind(properties[nestedKey], req, nestedKey).length)
  );
  const body = keys
    .map((nestedKey) => envelopeField(nestedKey, properties[nestedKey], req, wide, types))
    .join("\n");
  return `type Envelope${name(key)} struct {
${body}
}`;
}

function renderEnvelope(schema: Schema) {
  if (schema.type !== "object") throw new Error("envelope schema must be an object");
  const keys = Object.keys(schema.properties);
  const req = new Set(schema.required ?? []);
  const wide = Math.max(...keys.map((key) => name(key).length));
  const types = Math.max(
    ...keys.map((key) => envelopeKind(schema.properties[key], req, key).length)
  );
  const body = keys
    .map((key) => envelopeField(key, schema.properties[key], req, wide, types))
    .join("\n");
  const checks = (schema.required ?? [])
    .map((key) => {
      const prop = schema.properties[key];
      if (!prop) throw new Error(`missing property for required field ${key}`);
      return check(`e.${name(key)}`, key, prop);
    })
    .join("\n");
  const optionalStringChecks = keys
    .flatMap((key) => {
      const prop = schema.properties[key];
      if (req.has(key) || prop.type !== "string" || (prop.minLength ?? 0) < 1) return [];
      const field = `e.${name(key)}`;
      return [
        `\tif ${field} != "" && strings.TrimSpace(${field}) == "" {\n\t\treturn fmt.Errorf("${key} must not be empty")\n\t}`,
      ];
    })
    .join("\n");
  const propertyChecks = keys
    .map((key) => valueChecks(key, schema.properties[key], !req.has(key)))
    .filter(Boolean)
    .join("\n");
  const objects = envelopeObjects(schema);
  const nestedChecks = objects
    .map((key) => objectChecks(key, schema.properties[key]))
    .filter(Boolean)
    .join("\n");
  const validate = [checks, optionalStringChecks, propertyChecks, nestedChecks, "\treturn nil"]
    .filter(Boolean)
    .join("\n");
  const nested = objects
    .map((key) => renderEnvelopeObject(key, schema.properties[key]))
    .join("\n\n");
  return `type Envelope struct {
${body}
}

${nested}

func (e Envelope) Validate() error {
${validate}
}`;
}

function envelopeObjects(schema: Schema) {
  return Object.keys(schema.properties).filter(
    (key) => schema.properties[key].type === "object" && !mapValues(schema.properties[key])
  );
}

// The daemon is a Go module of its own, which cannot import envoy's internal contracts, so the
// key names and codes its Dispatch client reads a keyed write's answer by are written into its
// dispatch package as well (packages/daemon/internal/dispatch/keyed_generated.go), from the same
// constants, so the daemon's reading of Dispatch's keyed layer cannot drift from the server's.
function renderDaemonKeyed() {
  return `// Code generated by scripts/gen-go.ts from packages/contracts. DO NOT EDIT.

package dispatch

// IdempotencyKeyHeader is the request header a write names its intent with, the same on every
// retry of that intent, and IdempotencyReplayedHeader the response header (?1) on an answer
// Dispatch replayed from the first request under the key rather than ran again. Generated from
// IDEMPOTENCY_KEY_HEADER and IDEMPOTENCY_REPLAYED_HEADER in packages/contracts.
const IdempotencyKeyHeader = ${JSON.stringify(IDEMPOTENCY_KEY_HEADER)}
const IdempotencyReplayedHeader = ${JSON.stringify(IDEMPOTENCY_REPLAYED_HEADER)}

// IdempotencyKeyMax is the longest key Dispatch takes. Generated from IDEMPOTENCY_KEY_MAX.
const IdempotencyKeyMax = ${IDEMPOTENCY_KEY_MAX}

// The codes of the keyed layer's own answers: a key used for another request (422), a key whose
// first request still runs (409), and a key whose request committed and whose answer was lost
// (409). Generated from IDEMPOTENCY_KEY_REUSED, IDEMPOTENCY_KEY_IN_FLIGHT and
// IDEMPOTENCY_KEY_COMMITTED in packages/contracts.
const IdempotencyKeyReused = ${JSON.stringify(IDEMPOTENCY_KEY_REUSED)}
const IdempotencyKeyInFlight = ${JSON.stringify(IDEMPOTENCY_KEY_IN_FLIGHT)}
const IdempotencyKeyCommitted = ${JSON.stringify(IDEMPOTENCY_KEY_COMMITTED)}
`;
}

// The envelope's Go mirror is the Envoy listener's wire package's, packages/envoy/listenerwire,
// which the listener and its clients import and which imports the standard library and
// httpoutage alone, and so is the one sentence of a registration's answer that a plugin reads by
// its words; the generated file imports the standard library alone.
function renderListenerwireEnvelope(envelope: Schema) {
  return `// Code generated by scripts/gen-go.ts from schemas/envelope.schema.json and src/subject.ts. DO NOT EDIT.

package listenerwire

import (
	"fmt"
	"strings"
)

${renderEnvelope(envelope)}

// UncapturedTopicWarning is the warning POST /v1/interests/subscribe answers for topic, a
// notification topic that no stream subject captures yet, that is no role lane and that reaches
// no private stream subject: the registration keeps it for sessionID in the row, and nothing is
// delivered on it until a stream subject captures it (uncapturedTopics in cmd/listener). Generated
// from uncapturedTopicWarning in packages/contracts, so the listener and the plugins read one
// sentence. A plugin hides the warning of a topic its caller did not name only when the warning is
// this exact text for that topic and the answer's session_id (warningsForNamedTopics in
// @legion/envoy-client). A plugin built on other words shows every such warning.
func UncapturedTopicWarning(topic, sessionID string) string {
	return ${uncapturedTopicWarningText}
}
`;
}

// internal/contracts names each envelope type listenerwire declares, so the code of the envoy
// module reads the one type as contracts.Envelope.
function renderContracts(envelope: Schema) {
  const aliases = ["Envelope", ...envelopeObjects(envelope).map((key) => `Envelope${name(key)}`)]
    .map((type) => `type ${type} = listenerwire.${type}`)
    .join("\n");
  return `// Code generated by packages/contracts/scripts/gen-go.ts from
// packages/contracts/schemas/envelope.schema.json. DO NOT EDIT.

package contracts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sjawhar/envoy/listenerwire"
)

// The envelope and the types of its object properties are listenerwire's
// (listenerwire/envelope_generated.go), named here as well.
${aliases}

${keep}
`;
}

// The slice of JSON Schema that schemas/block-schema.schema.json uses, which the block schema
// renderers below read. `x-ordered` marks an object whose keys carry their declaration order and
// `x-go-type` names the Go type holding such an object; an object without `x-ordered` is a plain
// map, keyed by its property names. `x-go-constants` names the Go constant of each value of a
// string enum. `default` is the value a field holds where the manifest names none.
type BlockProp = {
  description?: string;
  type?: "object" | "array" | "string" | "integer" | "boolean";
  $ref?: string;
  const?: string;
  default?: unknown;
  enum?: string[];
  items?: BlockProp;
  anyOf?: BlockProp[];
  properties?: Record<string, BlockProp>;
  required?: string[];
  additionalProperties?: BlockProp;
  "x-ordered"?: boolean;
  "x-go-type"?: string;
  "x-go-constants"?: Record<string, string>;
};

type BlockSchemaDocument = BlockProp & { title: string; $defs: Record<string, BlockProp> };

function blockRefName(ref: string) {
  const referenced = ref.split("/").pop();
  if (!referenced) throw new Error(`unsupported block schema $ref ${ref}`);
  return referenced;
}

function blockDescription(prop: BlockProp, what: string) {
  if (!prop.description) throw new Error(`block schema ${what} has no description`);
  return prop.description;
}

function blockComment(text: string, prefix: string) {
  const lines: string[] = [];
  let line = "";
  for (const word of text.split(/\s+/)) {
    const candidate = line === "" ? word : `${line} ${word}`;
    if (line !== "" && prefix.length + candidate.length > 100) {
      lines.push(prefix + line);
      line = word;
    } else {
      line = candidate;
    }
  }
  if (line !== "") lines.push(prefix + line);
  return lines;
}

function blockDoc(text: string) {
  return ["/**", ...blockComment(text, " * "), " */"];
}

function blockGoType(prop: BlockProp): string {
  if (prop.$ref) return blockRefName(prop.$ref);
  // A value of several scalar shapes (an attribute's default) is held as it comes off the wire.
  if (prop.anyOf) return "any";
  switch (prop.type) {
    case "string":
      return "string";
    case "integer":
      return "int";
    case "boolean":
      // A flag true by default is held as a pointer: an absent one then reads as its default,
      // and a false one is written back rather than dropped as the zero value `omitempty` drops.
      return prop.default === true ? "*bool" : "bool";
    case "array":
      if (!prop.items) throw new Error("a block schema array has no items");
      return `[]${blockGoType(prop.items)}`;
    case "object": {
      const values = prop.additionalProperties;
      if (!values) throw new Error("a block schema object property needs additionalProperties");
      if (!prop["x-ordered"]) return `map[string]${blockGoType(values)}`;
      const goType = prop["x-go-type"];
      if (!goType) throw new Error("an ordered block schema object property needs x-go-type");
      return goType;
    }
    default:
      throw new Error(`unsupported block schema type ${prop.type}`);
  }
}

function blockTypeScriptType(prop: BlockProp): string {
  if (prop.$ref) return blockRefName(prop.$ref);
  if (prop.anyOf) return prop.anyOf.map(blockTypeScriptType).join(" | ");
  switch (prop.type) {
    case "string":
      return prop.const === undefined ? "string" : JSON.stringify(prop.const);
    case "integer":
      return "number";
    case "boolean":
      return "boolean";
    case "array":
      if (!prop.items) throw new Error("a block schema array has no items");
      return `readonly ${blockTypeScriptType(prop.items)}[]`;
    case "object": {
      const values = prop.additionalProperties;
      if (!values) throw new Error("a block schema object property needs additionalProperties");
      // A JavaScript object keeps the insertion order of its string keys, so an ordered object
      // the server sends carries the declaration order the Go decoder keeps.
      return `Readonly<Record<string, ${blockTypeScriptType(values)}>>`;
    }
    default:
      throw new Error(`unsupported block schema type ${prop.type}`);
  }
}

function blockFields(typeName: string, prop: BlockProp) {
  if (!prop.properties) throw new Error(`block schema object ${typeName} has no properties`);
  const req = new Set(prop.required ?? []);
  return Object.entries(prop.properties).map(([key, field]) => ({
    key,
    field,
    required: req.has(key),
  }));
}

function renderBlockGoStruct(typeName: string, prop: BlockProp) {
  const fields = blockFields(typeName, prop).map(({ key, field, required }) => {
    const tag = required ? key : `${key},omitempty`;
    // A $ref carries its description on the definition it names, which is rendered there.
    const doc = field.$ref
      ? []
      : blockComment(blockDescription(field, `${typeName}.${key}`), "\t// ");
    return [...doc, `\t${name(key)} ${blockGoType(field)} \`json:"${tag}"\``].join("\n");
  });
  return [
    ...blockComment(blockDescription(prop, typeName), "// "),
    `type ${typeName} struct {`,
    ...fields,
    "}",
  ].join("\n");
}

function renderBlockGoEnum(typeName: string, prop: BlockProp) {
  const constants = prop["x-go-constants"];
  if (!prop.enum?.length || !constants) {
    throw new Error(`block schema enum ${typeName} needs enum values and x-go-constants`);
  }
  const values = prop.enum.map((value) => {
    const constant = constants[value];
    if (!constant) throw new Error(`block schema enum ${typeName} value ${value} has no constant`);
    return `\t${constant} ${typeName} = ${JSON.stringify(value)}`;
  });
  return [
    ...blockComment(blockDescription(prop, typeName), "// "),
    `type ${typeName} string`,
    "",
    "const (",
    ...values,
    ")",
  ].join("\n");
}

function renderBlockInterface(typeName: string, prop: BlockProp) {
  const fields = blockFields(typeName, prop).map(({ key, field, required }) => {
    const doc = field.$ref
      ? []
      : blockDoc(blockDescription(field, `${typeName}.${key}`)).map((line) => `  ${line}`);
    const optional = required ? "" : "?";
    return [...doc, `  readonly ${key}${optional}: ${blockTypeScriptType(field)};`].join("\n");
  });
  return [
    ...blockDoc(blockDescription(prop, typeName)),
    `export interface ${typeName} {`,
    ...fields,
    "}",
  ].join("\n");
}

function renderBlockUnion(typeName: string, prop: BlockProp) {
  if (!prop.enum?.length) throw new Error(`block schema enum ${typeName} has no values`);
  const values = prop.enum.map((value) => JSON.stringify(value));
  const line = `export type ${typeName} = ${values.join(" | ")};`;
  const body =
    line.length <= 100
      ? line
      : `export type ${typeName} =\n${values.map((value) => `  | ${value}`).join("\n")};`;
  return [...blockDoc(blockDescription(prop, typeName)), body].join("\n");
}

// The Go the server reads its own block schema with: the types blocks.json is decoded into, and
// the attribute order every renderer of a typed block follows. The BlockAttributes type that
// `x-go-type` names is hand-written beside the generated file, in pmdoc/block_attributes.go: the
// schema shapes the field, not the ordered decoding behind it.
function renderBlockSchemaGo(document: BlockSchemaDocument) {
  const definitions = Object.entries(document.$defs).map(([typeName, definition]) =>
    definition.enum
      ? renderBlockGoEnum(typeName, definition)
      : renderBlockGoStruct(typeName, definition)
  );
  return `// Code generated by packages/contracts/scripts/gen-go.ts from
// packages/contracts/schemas/block-schema.schema.json. DO NOT EDIT.

package pmdoc

${renderBlockGoStruct(document.title, document)}

${definitions.join("\n\n")}
`;
}

// The same shape for every TypeScript client: the browser editor, the SPA and the tools.
function renderBlockSchemaTypes(document: BlockSchemaDocument) {
  const definitions = Object.entries(document.$defs).map(([typeName, definition]) =>
    definition.enum
      ? renderBlockUnion(typeName, definition)
      : renderBlockInterface(typeName, definition)
  );
  return `// Code generated by scripts/gen-go.ts from schemas/block-schema.schema.json. DO NOT EDIT.

${renderBlockInterface(document.title, document)}

${definitions.join("\n\n")}
`;
}

const envelope = (await Bun.file(envelopeFile).json()) as Schema;
const blockSchema = (await Bun.file(blockSchemaFile).json()) as BlockSchemaDocument;

const dispatchFrameSchema = renderDispatchFrameSchema();

const outputs = [
  {
    path: resolve(import.meta.dir, "../../envoy/internal/contracts/generated.go"),
    rendered: renderContracts(envelope),
    language: "go",
  },
  {
    path: resolve(import.meta.dir, "../../envoy/listenerwire/envelope_generated.go"),
    rendered: renderListenerwireEnvelope(envelope),
    language: "go",
  },
  {
    path: resolve(import.meta.dir, "../../envoy/internal/dispatch/pmdoc/schema_generated.go"),
    rendered: renderBlockSchemaGo(blockSchema),
    language: "go",
  },
  {
    path: resolve(import.meta.dir, "../../envoy/internal/contracts/dispatch_tools_generated.go"),
    rendered: renderDispatchTools(),
    language: "go",
  },
  {
    path: resolve(import.meta.dir, "../src/block-schema.generated.ts"),
    rendered: renderBlockSchemaTypes(blockSchema),
    language: "ts",
  },
  // The server's reader of a dashboard address embeds the pages file
  // (internal/dispatch/text/dashboard_pages.go), and go:embed names no file outside its package's
  // directory, so the copy there is this file's, byte for byte.
  {
    path: resolve(import.meta.dir, "../../envoy/internal/dispatch/text/dashboard-pages.json"),
    rendered: await Bun.file(dashboardPagesFile).text(),
    language: "json",
  },
  {
    path: resolve(import.meta.dir, "../schemas/dispatch-frame.schema.json"),
    rendered: dispatchFrameSchema,
    language: "json",
  },
  {
    path: resolve(import.meta.dir, "../fixtures/dispatch-frame-verdicts.json"),
    rendered: renderDispatchFrameVerdicts(),
    language: "json",
  },
  {
    path: resolve(import.meta.dir, "../../envoy/internal/contracts/dispatch_frame_generated.go"),
    rendered: renderDispatchFrameSchemaGo(dispatchFrameSchema),
    language: "go",
  },
  {
    path: resolve(import.meta.dir, "../../daemon/internal/dispatch/keyed_generated.go"),
    rendered: renderDaemonKeyed(),
    language: "go",
  },
] satisfies { path: string; rendered: string; language: "go" | "ts" | "json" }[];
const fmt = Bun.which("gofmt");

// `--check` pipes each Go render through gofmt and compares every render with the committed
// file, writing nothing, so CI fails on a generated file that no longer matches the TypeScript or
// the schema it comes from.
if (process.argv.includes("--check")) {
  if (fmt === null) {
    throw new Error("gen-go --check needs gofmt: the committed Go files are gofmt-formatted");
  }
  // GEN_GO_CHECK_ROOT points the comparison at copies of the outputs under another root, laid out
  // by their repository-relative paths, so a test can check a copy instead of a tracked file.
  // Unset, `--check` compares the committed files.
  const checkRoot = process.env.GEN_GO_CHECK_ROOT;
  const repoRoot = resolve(import.meta.dir, "../../..");
  for (const { path: output, rendered, language } of outputs) {
    const path = checkRoot ? resolve(checkRoot, relative(repoRoot, output)) : output;
    let expected = rendered;
    if (language === "go") {
      const gofmt = Bun.spawnSync({
        cmd: [fmt],
        stdin: new TextEncoder().encode(rendered),
        stderr: "inherit",
      });
      if (gofmt.exitCode !== 0) {
        throw new Error("gofmt failed");
      }
      expected = gofmt.stdout.toString();
    }
    if (expected !== (await Bun.file(path).text())) {
      Bun.spawnSync({
        cmd: ["diff", "-u", path, "-"],
        stdin: new TextEncoder().encode(expected),
        stderr: "inherit",
        stdout: "inherit",
      });
      console.error(
        `${path} is stale: run \`bun run gen:go\` in packages/contracts and commit the result.`
      );
      process.exit(1);
    }
  }
  process.exit(0);
}

for (const { path, rendered } of outputs) {
  mkdirSync(dirname(path), { recursive: true });
  await Bun.write(path, rendered);
}

if (fmt) {
  const gofmt = Bun.spawnSync({
    cmd: [
      fmt,
      "-w",
      ...outputs.filter(({ language }) => language === "go").map(({ path }) => path),
    ],
    stderr: "inherit",
    stdout: "inherit",
  });

  if (gofmt.exitCode !== 0) {
    throw new Error("gofmt failed");
  }
}
