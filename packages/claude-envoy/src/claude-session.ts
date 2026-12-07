import type { Dirent } from "node:fs"
import { readdir, stat } from "node:fs/promises"
import { join } from "node:path"
import { hasErrnoCode } from "@legion/envoy-client/errors"

export interface ClaudeSessionEnvironment {
  readonly ENVOY_SESSION_ID?: string | undefined
  readonly CLAUDE_CODE_SESSION_ID?: string | undefined
  readonly CLAUDE_PROJECT_DIR?: string | undefined
}

export function configuredValue(value: string | undefined): string | undefined {
  return value !== undefined && value.trim().length > 0 ? value : undefined
}

/** The session route Claude Code supplies, allowing a QA override, or undefined where it
 *  supplies none. The one place that spells the precedence: a caller that must have an id calls
 *  `claudeSessionId`, and one that acts as a session only where its shell names one — a
 *  command's broker trade, which writes under that session — reads it here. */
export function configuredSessionId(environment: ClaudeSessionEnvironment): string | undefined {
  return (
    configuredValue(environment.ENVOY_SESSION_ID) ??
    configuredValue(environment.CLAUDE_CODE_SESSION_ID)
  )
}

export function claudeSessionId(environment: ClaudeSessionEnvironment): string {
  const id = configuredSessionId(environment)
  if (id !== undefined) return id
  throw new Error(
    "Envoy channel requires ENVOY_SESSION_ID or CLAUDE_CODE_SESSION_ID; Claude Code did not provide a session identity",
  )
}

/** The plugin process runs from its package root; Dispatch operations remain project-scoped. */
export function claudeProjectDirectory(
  environment: ClaudeSessionEnvironment,
  fallback: string,
): string {
  return configuredValue(environment.CLAUDE_PROJECT_DIR) ?? fallback
}

/** A native session id is safe as a transcript filename, not necessarily an Envoy route. */
export function isNativeClaudeSessionId(sessionId: string): boolean {
  return /^[\w-]+$/.test(sessionId)
}

/** Read a project directory or a path within it. Skip other entries, including symlinks
 *  confirmed to point to a regular file after ENOTDIR. A caller that ignores all read errors
 *  need not confirm the symlink's target. */
export function readClaudeProject<T>(
  projects: string,
  entry: Dirent,
  read: (project: string) => Promise<T>,
  confirmFileLink = true,
): Promise<T | undefined> | undefined {
  const directory = entry.isDirectory()
  if (!directory && !entry.isSymbolicLink()) return undefined
  const project = join(projects, entry.name)
  const result = read(project)
  if (directory || !confirmFileLink) return result
  return result.catch(async (error: unknown) => {
    if (!hasErrnoCode(error, "ENOTDIR")) throw error
    if ((await stat(project).catch(() => undefined))?.isFile()) return undefined
    throw error
  })
}

/** Locate the native transcript. Strict readers distinguish a failed search from a fresh session. */
export async function findClaudeTranscript(
  configDir: string,
  sessionId: string,
  strict = false,
): Promise<string | undefined> {
  if (!isNativeClaudeSessionId(sessionId)) return undefined
  const projects = join(configDir, "projects")
  const directories = await readdir(projects, { withFileTypes: true }).catch(
    (error: NodeJS.ErrnoException) => {
      if (strict && error.code !== "ENOENT") throw error
      return []
    },
  )
  const filename = `${sessionId}.jsonl`
  const readTranscript = async (project: string): Promise<string | undefined> => {
    const path = join(project, filename)
    if ((await stat(path)).isFile()) return path
    if (strict) throw new Error("the native transcript is not a regular file")
    return undefined
  }
  let failure: unknown
  for (const entry of directories) {
    const transcript = readClaudeProject(projects, entry, readTranscript, strict)
    if (transcript === undefined) continue
    try {
      const path = await transcript
      if (path !== undefined) return path
    } catch (error) {
      const cause = error as NodeJS.ErrnoException
      if (!strict || cause.code === "ENOENT") continue
      failure ??= cause
    }
  }
  if (failure !== undefined) throw failure
  return undefined
}
