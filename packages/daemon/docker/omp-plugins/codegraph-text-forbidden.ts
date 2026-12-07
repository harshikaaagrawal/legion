const FORBIDDEN_PATTERNS = [
  {
    id: 1,
    name: "CLI maintenance command",
    pattern: /codegraph["'`\s]+(init|index|sync|unlock)\b/g,
  },
  {
    id: 2,
    name: "tool maintenance example",
    pattern: /action:\s*["'`](init|index|sync|unlock)["'`]/g,
  },
  {
    id: 3,
    name: "re-index, re-run, re-sync, run indexing, or run init()",
    pattern:
      /\bre-?(index(?:ed|es|ing)?|run(?:ning|s)?|ran|sync(?:ed|s|ing)?)\b|\brun\s+(?:init\(\)|indexing\b)/gi,
  },
  {
    id: 4,
    name: "index maintenance advice",
    pattern:
      /\b(rebuild|re-build|refresh|repair|maintain)\w*\b[^.\n]*\bindex\b|\bindex\b[^.\n]*\b(rebuild|refresh|repair)\w*\b/gi,
  },
  {
    id: 5,
    name: "initial imperative about the index",
    pattern:
      /(^|[.!?:;]\s+|^\W+)(build|rebuild|refresh|repair|update|sync|initiali[sz]e|init|unlock)\b[^.\n]*\b(index|graph|codegraph)\b/gi,
  },
] as const;

export function findForbiddenMatches(text: string) {
  return text.split(/\r?\n/).flatMap((line, index) =>
    FORBIDDEN_PATTERNS.flatMap(({ id, name, pattern }) =>
      Array.from(line.matchAll(pattern), ([match]) => ({
        id,
        name,
        lineNumber: index + 1,
        line,
        match,
      }))
    )
  );
}

export const LEGION_CODEGRAPH_RULE =
  "In a Legion issue pod only the launcher's warm-up builds and updates this CodeGraph index; a session never does. Before a query or a `status` call, run `find <project>/.codegraph/legion-warm.lock -mmin -1 2>/dev/null`: while it prints the path, the warm-up is building, so read the source and make no `codegraph` call. Read a file changed since the build, and any project with no index, from the source with your usual tools.";

export const CHANGED_FILE =
  "Read it from the source: only the launcher's warm-up updates the index.";
export const CHANGED_FILES =
  "Read them from the source: only the launcher's warm-up updates the index.";
export const CHANGED_STATUS =
  "Read the changed files from the source: only the launcher's warm-up updates the index.";
export const NO_INDEX =
  "No CodeGraph index here: read the source with your usual tools; only the launcher's warm-up builds the index.";
export const EMPTY_INDEX =
  "The index holds no file yet: read the source with your usual tools; only the launcher's warm-up fills the index.";
export const BUILD_RUNNING =
  "An index build is running in another process: read the source, and make no `codegraph` call until it ends.";
export const INCOMPLETE_INDEX = "Read the source for what it lacks.";
export const EXCLUDED_REPOS =
  "Read those excluded files from the source: only the launcher's warm-up builds the index.";
export const FROZEN_INDEX =
  "The CodeGraph index does not pick up edits on its own. Read a file changed since the build from the source: only the launcher's warm-up updates the index.";
export const OVERSIZED_WAL =
  "The write-ahead log is larger than the database — killed sessions left it behind; if it persists after a reclamation attempt, another live CodeGraph process is holding it.";
export const MAINTENANCE_ONLY =
  "Only the launcher's warm-up builds and updates the index. Read the source with your usual tools.";
