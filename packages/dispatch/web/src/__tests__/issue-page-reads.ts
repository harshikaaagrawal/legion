import { http } from "msw";

import type {
  Artifact,
  ArtifactText,
  ArtifactVersionText,
  GraphReferences,
  IssueCoverage,
  IssueReferences,
} from "../api/types";
import { type GraphNode, graphNode } from "./graph-fixture";
import { answerRequests } from "./network";
import { artifactRecordHandler, decisionsAndReadMarkHandlers } from "./proof-document";

/**
 * The reads the issue page's own panels make: the header's component line, the Spec tab's
 * requirements, the Artifacts tab's lists, the issue's references, and each document's own
 * record, text, blocks and versions, with the decisions and read marks
 * `decisionsAndReadMarkHandlers` answers. Each is answered with the API's empty shape, so a
 * panel renders its loaded-empty state rather than its error state. A test that asserts one of
 * these spies the `api` method that fetches it (`spyOn(api, "getArtifactText")`) and never
 * reaches these handlers.
 *
 * `recordOf` finds each document's own record (`artifactRecordHandler`). `resolve` names the node
 * `GET /api/v1/references` answers for a reference the row resolves itself, such as a link that
 * writes an id short; every other reference is answered as an artifact of its own id.
 */
export function answerIssuePageReads(
  recordOf: (id: string) => Artifact | undefined,
  resolve?: (reference: string) => GraphNode | undefined
): void {
  answerRequests(
    http.get("/api/v1/projects/:project/architecture-sources", () => Response.json([])),
    http.get("/api/v1/issues/:key/coverage", ({ params }) =>
      Response.json({
        gaps: [],
        has_plan: false,
        issue: String(params.key),
        requirements: [],
        spec_artifact_id: "",
      } satisfies IssueCoverage)
    ),
    http.get("/api/v1/issues/:key/artifacts", () => Response.json([])),
    http.get("/api/v1/issues/:key/references", () =>
      Response.json({
        linked_from: [],
        links: [],
        members: [],
        truncated: false,
      } satisfies IssueReferences)
    ),
    http.get("/api/v1/references", ({ request }) => {
      const to = new URL(request.url).searchParams.get("to") ?? "";
      return Response.json({
        edges: [],
        node: resolve?.(to) ?? graphNode({ id: to, kind: "artifact" }),
      } satisfies GraphReferences);
    }),
    http.get("/api/v1/artifacts/:id/blocks", () => Response.json([])),
    http.get("/api/v1/artifacts/:id/text", () =>
      Response.json({
        markdown: "",
        token: "sha256:empty",
        version: null,
        unsettled: true,
      } satisfies ArtifactText)
    ),
    http.get("/api/v1/artifacts/:id/versions/:version", ({ params }) =>
      Response.json({
        authors: [],
        created_at: "2026-09-09T00:00:00Z",
        markdown: "",
        named: false,
        number: Number(params.version),
        summary: null,
      } satisfies ArtifactVersionText)
    ),
    artifactRecordHandler(recordOf),
    ...decisionsAndReadMarkHandlers()
  );
}
