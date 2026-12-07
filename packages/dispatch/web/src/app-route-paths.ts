// Route patterns shared by the browser router, routing helpers and the expert-path report.
export const INBOX_PATH = "/";
export const CREDENTIALS_PATH = "/credentials/*";
export const MACHINE_LOGIN_PATH = "/credentials/machine";
export const ISSUE_PATH = "/issues/:key/*";
export const AGENT_LIVE_PATH = "/agents/:sessionId/live";
export const AGENT_WORKSPACE_PATH = "/agents/workspace";

/** The page of an agent's artifact (`AgentArtifactPage`). */
export const AGENT_ARTIFACT_PATH = "/agents/:sessionId/artifacts/:slug";

/** The signed-in person's answers and ask replies (`AnswersPage`), linked from the Inbox page. */
export const ANSWERS_PATH = "/answers";

/** One person's page (`PersonPage`), linked from the signed-in login in the rail. */
export const PERSON_PATH = "/people/:login";
