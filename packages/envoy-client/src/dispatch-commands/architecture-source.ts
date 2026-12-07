import type { ArchitectureSource } from "@legion/contracts";
import { commandLine } from "../dispatch-command";
import { type CommandContext, type DispatchToolResult, stringArg } from "./context";
import { refusalWithCode } from "./failures";

function sourceLine(source: ArchitectureSource): string {
  const commit =
    source.last_commit === null ? "no commit imported" : `commit ${source.last_commit}`;
  const components = `${source.components} ${source.components === 1 ? "component" : "components"}`;
  const error = source.last_error === null ? "" : `, last error: ${source.last_error}`;
  return `${source.repo}@${source.branch}: ${commit}, ${components}${error}`;
}

/** `dispatch architecture-source`: add, list or remove the repositories whose
 *  `.dispatch/architecture/` files make a project's component model. An add imports nothing:
 *  the server's schedule, or `dispatch architecture-sync`, does. */
export async function architectureSourceCommand(
  context: CommandContext
): Promise<DispatchToolResult> {
  const { args, client, actor } = context;
  const project = stringArg(args, "project");
  const action = stringArg(args, "action");
  try {
    if (action === "list") {
      const sources = await client.listArchitectureSources(project);
      return {
        text:
          sources.length === 0
            ? `${project} has no architecture source.`
            : [
                `Architecture sources of ${project}:`,
                ...sources.map((source) => `- ${sourceLine(source)}`),
              ].join("\n"),
        details: {
          project,
          sources: sources.map((source) => ({
            repo: source.repo,
            branch: source.branch,
            commit: source.last_commit,
            error: source.last_error,
            components: source.components,
          })),
        },
      };
    }
    const repo = stringArg(args, "repo");
    if (action === "remove") {
      await client.deleteArchitectureSource(project, repo, actor);
      return {
        text: `Removed ${repo} from the architecture sources of ${project}, with the components it projected.`,
        details: { project, repo, removed: true },
      };
    }
    const source = await client.putArchitectureSource(
      project,
      repo,
      stringArg(args, "branch"),
      actor
    );
    return {
      text:
        `${project} takes ${source.repo}@${source.branch} as an architecture source. ` +
        "Dispatch imports it on its five-minute schedule; " +
        `${commandLine("dispatch_architecture_sync", { project, repo: source.repo })} imports it now.`,
      details: { project, repo: source.repo, branch: source.branch, enabled: source.enabled },
    };
  } catch (error) {
    throw refusalWithCode(error);
  }
}
