const languages = {
  lean: "lean4",
  lean4: "lean4",
  c: "c",
  cpp: "cpp",
  "c++": "cpp",
  rust: "rust",
  rs: "rust",
  go: "go",
  python: "python",
  py: "python",
  typescript: "typescript",
  ts: "typescript",
  javascript: "javascript",
  js: "javascript",
  json: "json",
  yaml: "yaml",
  yml: "yaml",
  toml: "toml",
  bash: "bash",
  sh: "bash",
  shell: "bash",
  diff: "diff",
  patch: "diff",
  sql: "sql",
  markdown: "markdown",
  md: "markdown",
  coq: "coq",
} as const;

export type CodeLanguage = (typeof languages)[keyof typeof languages];

export function codeLanguage(info: unknown): CodeLanguage | undefined {
  if (typeof info !== "string") return undefined;
  const name = info.trim().toLowerCase().split(/\s+/, 1)[0];
  return Object.hasOwn(languages, name) ? languages[name as keyof typeof languages] : undefined;
}
