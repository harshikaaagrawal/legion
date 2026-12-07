import { expect, test } from "bun:test"
import { mkdir, symlink, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories"
import {
  claudeProjectDirectory,
  claudeSessionId,
  findClaudeTranscript,
} from "../src/claude-session"

const temp = temporaryDirectories("claude-transcript-lookup-")

test("prefers an explicit Envoy session ID for controlled channel QA", () => {
  expect(
    claudeSessionId({ ENVOY_SESSION_ID: "claude-qa", CLAUDE_CODE_SESSION_ID: "claude-native" }),
  ).toBe("claude-qa")
})

test("uses the project directory rather than the plugin working directory", () => {
  expect(claudeProjectDirectory({ CLAUDE_PROJECT_DIR: "/work/project" }, "/plugin/root")).toBe(
    "/work/project",
  )
})

test("rejects a missing session identity instead of inventing one", () => {
  expect(() => claudeSessionId({})).toThrow(
    "Envoy channel requires ENVOY_SESSION_ID or CLAUDE_CODE_SESSION_ID; Claude Code did not provide a session identity",
  )
})

test("strict transcript lookup skips a projects child linked to a regular file", async () => {
  const configDir = temp()
  const projects = join(configDir, "projects")
  const target = join(configDir, "not-a-project")
  await mkdir(projects)
  await writeFile(target, "")
  await symlink(target, join(projects, "linked-file"))
  expect(await findClaudeTranscript(configDir, "native-a", true)).toBeUndefined()

  const project = join(projects, "real-project")
  const native = join(project, "native-a.jsonl")
  await mkdir(project)
  await writeFile(native, "")
  expect(await findClaudeTranscript(configDir, "native-a", true)).toBe(native)
})

test("strict transcript lookup fails when projects itself is not a directory", async () => {
  const configDir = temp()
  await writeFile(join(configDir, "projects"), "")
  await expect(findClaudeTranscript(configDir, "native-a", true)).rejects.toMatchObject({
    code: "ENOTDIR",
  })
})
