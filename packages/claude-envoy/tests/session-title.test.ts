import { expect, test } from "bun:test"
import { execFileSync } from "node:child_process"
import { existsSync, readFileSync, writeFileSync } from "node:fs"
import { basename, join } from "node:path"
import { restoreEnvironment } from "@legion/test-fixtures/environment"
import { skipWithout } from "@legion/test-fixtures/host-tools"
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories"
import {
  queryTmux,
  sessionTitle,
  type TmuxPaneInput,
  type TmuxQuery,
  tmuxPaneInput,
  tmuxPaneTitle,
} from "../src/session-title"
import { waitFor } from "./channel-session-harness"
import { NO_TRANSPILER_CACHE } from "./transpiler-cache"

restoreEnvironment(["PATH", "FOREGROUND_PANE_ROW", "FOREGROUND_SENT"])
const foregroundScratch = temporaryDirectories("foreground")
const hostPath = process.env["PATH"] ?? ""

const SESSION_ID = "3084299d-32a7-41a3-ba9b-f61675b03b8d"
const SERVER_PID = "4242"
const TMUX = `/tmp/tmux-1000/default,${SERVER_PID},0`
/** The pane's first process, and this session's ancestors, which hold it. */
const PANE_PID = "777"
const ANCESTORS: ReadonlySet<string> = new Set(["900", "800", PANE_PID])
const ours = (panePid: string) => ANCESTORS.has(panePid)

/** A tmux server `pid` that answers every query with a pane in `session`, its window `window`
 *  with `automatic-rename` `automatic`, in group `group`, tab-joined as `display-message -p`
 *  prints them, and records the socket and pane each query named. */
function tmuxAnswering(
  session: string,
  window: string,
  automatic: string,
  {
    group = "",
    pid = SERVER_PID,
    panePid = PANE_PID,
  }: { group?: string; pid?: string; panePid?: string } = {},
): TmuxQuery & { readonly asked: string[][] } {
  const asked: string[][] = []
  const query = async (socket: string, pane: string) => {
    asked.push([socket, pane])
    return `${[session, window, automatic, group, pid, panePid].join("\t")}\n`
  }
  return Object.assign(query, { asked })
}

const noTmux: TmuxQuery = async () => {
  throw new Error("tmux must not be asked")
}

const paneTitle = (query: TmuxQuery) => tmuxPaneTitle("s", SERVER_PID, "%3", ours, query)

test("ENVOY_SESSION_TITLE names the session, ahead of tmux, on one line", async () => {
  const title = await sessionTitle(
    { ENVOY_SESSION_TITLE: "  review\n  the \u0007 listener ", TMUX, TMUX_PANE: "%3" },
    "/work/legion",
    { query: noTmux },
  )
  expect(title(SESSION_ID)).toBe("review the listener")
  expect(title("ses_after_clear")).toBe("review the listener")
})

test("a blank or invisible ENVOY_SESSION_TITLE falls through to tmux, asked of the server TMUX names", async () => {
  for (const blank of [
    "  ",
    "\u200b",
    " \u200b\u2060 ",
    "\u0001",
    "\u001b",
    "\ufe0f",
    "\u3164",
    "\u2800",
  ]) {
    const tmux = tmuxAnswering("work", "review", "0")
    const title = await sessionTitle(
      { ENVOY_SESSION_TITLE: blank, TMUX, TMUX_PANE: "%3" },
      "/work/legion",
      { query: tmux, ownPane: ours },
    )
    expect(title(SESSION_ID)).toBe("work:review 3084299d")
    expect(tmux.asked).toEqual([["/tmp/tmux-1000/default", "%3"]])
  }
})

test("the name the user gave the session stands alone, with no short id after it", async () => {
  const title = await sessionTitle({}, "/work/legion", {
    query: noTmux,
    ownPane: ours,
    chosen: () => "review the listener",
  })
  expect(title(SESSION_ID)).toBe("review the listener")
})

test("ENVOY_SESSION_TITLE beats the chosen name, which is never even read", async () => {
  const title = await sessionTitle({ ENVOY_SESSION_TITLE: "pinned" }, "/work/legion", {
    query: noTmux,
    ownPane: ours,
    chosen: () => {
      throw new Error("the chosen name must not be read")
    },
  })
  expect(title(SESSION_ID)).toBe("pinned")
})

test("a blank, invisible or missing chosen name falls through to the directory and short id", async () => {
  for (const blank of [undefined, "  ", "\u200b", "\u001b[31m\u001b[0m"]) {
    const title = await sessionTitle({}, "/work/legion", {
      query: noTmux,
      ownPane: ours,
      chosen: () => blank,
    })
    expect(title(SESSION_ID)).toBe("legion 3084299d")
  }
})

test("a multi-line or colour-coded chosen name is put on one line", async () => {
  const title = await sessionTitle({}, "/work/legion", {
    query: noTmux,
    ownPane: ours,
    chosen: () => "\u001b[31mreview\n  the \u0007 listener\u001b[0m\n",
  })
  expect(title(SESSION_ID)).toBe("review the listener")
})

test("the chosen name is read on every call, so a rename reaches the next registration", async () => {
  let chosen: string | undefined
  const title = await sessionTitle({}, "/work/legion", {
    query: noTmux,
    ownPane: ours,
    chosen: () => chosen,
  })
  expect(title(SESSION_ID)).toBe("legion 3084299d")

  chosen = "review the listener"

  expect(title(SESSION_ID)).toBe("review the listener")
  chosen = undefined
  expect(title(SESSION_ID)).toBe("legion 3084299d")
})

test("the socket is TMUX up to its last two commas, so a path holding a comma still names it", async () => {
  const tmux = tmuxAnswering("work", "review", "0")
  await sessionTitle(
    { TMUX: `/tmp/a,b/default,${SERVER_PID},0`, TMUX_PANE: "%3" },
    "/work/legion",
    { query: tmux, ownPane: ours },
  )
  expect(tmux.asked).toEqual([["/tmp/a,b/default", "%3"]])
})

test("a server started again on the same socket lends no name: its pane ids are another's", async () => {
  // A `claude` that outlived its tmux server keeps the old TMUX, and the new server gives out %3
  // again, to someone else's pane.
  const restarted = tmuxAnswering("unrelated", "secret", "0", { pid: "9999" })
  expect(await paneTitle(restarted)).toBeUndefined()
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: restarted,
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
})

test("a window whose automatic-rename is off lends its name", async () => {
  expect(await paneTitle(tmuxAnswering("work", "review", "0"))).toBe("work:review")
  // A tmux that prints the flag as on/off rather than 1/0.
  expect(await paneTitle(tmuxAnswering("work", "review", "off"))).toBe("work:review")
})

test("a pane of grouped sessions is named after the group, whichever session tmux answers with", async () => {
  expect(await paneTitle(tmuxAnswering("work-view", "review", "0", { group: "work" }))).toBe(
    "work:review",
  )
  expect(await paneTitle(tmuxAnswering("work", "claude", "1"))).toBe("work")
})

test("a tmux too old to expand the format lends no name", async () => {
  const unexpanded: TmuxQuery = async () =>
    "#{session_name}\t#{window_name}\t#{automatic-rename}\t#{session_group}\t#{pid}\t#{pane_pid}\n"
  expect(
    await tmuxPaneTitle("s", "#{pid}", "%3", (panePid) => panePid === "#{pane_pid}", unexpanded),
  ).toBeUndefined()
})

test("an automatically named window reads as the session alone, never its index", async () => {
  // automatic-rename names the window after the running command, which is the same in every pane,
  // and a window index moves under renumber-windows.
  expect(await paneTitle(tmuxAnswering("work", "claude", "1"))).toBe("work")
  // A tmux too old to expand option names leaves the flag empty: the window's name is not trusted.
  expect(await paneTitle(tmuxAnswering("work", "claude", ""))).toBe("work")
})

test("a session named only by digits lends no name in a window nobody named, so the project names it", async () => {
  // Plain `tmux` names its first session `0`, which on every machine says nothing.
  expect(await paneTitle(tmuxAnswering("0", "claude", "1"))).toBeUndefined()
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: tmuxAnswering("0", "claude", "1"),
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
  expect(await paneTitle(tmuxAnswering("0", "review", "0"))).toBe("0:review")
})

test("sessions sharing a tmux window or session keep apart by their short ids", async () => {
  const tmux = tmuxAnswering("split", "review", "0")
  const title = await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
    query: tmux,
    ownPane: ours,
  })
  expect(title("aaaaaaaa-1111")).toBe("split:review aaaaaaaa")
  expect(title("bbbbbbbb-2222")).toBe("split:review bbbbbbbb")
})

test("outside tmux, or when tmux cannot answer, the title is the project directory and the short id", async () => {
  expect((await sessionTitle({}, "/work/legion", { query: noTmux }))(SESSION_ID)).toBe(
    "legion 3084299d",
  )
  // A pane id names a pane only on its own server: without TMUX, tmux is not asked.
  expect(
    (await sessionTitle({ TMUX_PANE: "%3" }, "/work/legion", { query: noTmux }))(SESSION_ID),
  ).toBe("legion 3084299d")
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: async () => undefined,
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: tmuxAnswering("", "zsh", "1"),
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: async () => "work\n",
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
})

test("a project directory's own name is cleaned like any other title", async () => {
  expect((await sessionTitle({}, "/work/a\u202eb", { query: noTmux }))(SESSION_ID)).toBe(
    "ab 3084299d",
  )
  expect((await sessionTitle({}, "/work/two\nlines", { query: noTmux }))(SESSION_ID)).toBe(
    "two lines 3084299d",
  )
})

test("a title of combining marks alone falls through", async () => {
  expect(
    (await sessionTitle({ ENVOY_SESSION_TITLE: "\u0301" }, "/work/legion", { query: noTmux }))(
      SESSION_ID,
    ),
  ).toBe("legion 3084299d")
})

test("the short id follows the id it is given, so a /clear handoff's new id shows", async () => {
  const title = await sessionTitle({}, "/work/legion/", { query: noTmux })
  expect(title("aaaaaaaa-1111")).toBe("legion aaaaaaaa")
  expect(title("bbbbbbbb-2222")).toBe("legion bbbbbbbb")
  expect((await sessionTitle({}, "/", { query: noTmux }))("cccccccc-3333")).toBe("/ cccccccc")
})

test("queryTmux answers undefined for a server that does not exist", async () => {
  expect(await queryTmux("/nonexistent/tmux.sock", "%0", "#{session_name}")).toBeUndefined()
})

test("a TMUX_PANE left over from elsewhere names no pane but this session's own", async () => {
  // tmux hands a popup or run-shell job the TMUX_PANE its server was started with, which names a
  // pane this session is not in.
  const elsewhere = tmuxAnswering("other", "secret", "0", { panePid: "555" })
  expect(await paneTitle(elsewhere)).toBeUndefined()
  expect(
    (
      await sessionTitle({ TMUX, TMUX_PANE: "%3" }, "/work/legion", {
        query: elsewhere,
        ownPane: ours,
      })
    )(SESSION_ID),
  ).toBe("legion 3084299d")
})

test("a title that shows nothing once cleaned falls through, from every source", async () => {
  for (const blank of ["\u001b[0m", "\u001b[31m\u001b[0m", "\u001b[1m\u200b"]) {
    expect(
      (await sessionTitle({ ENVOY_SESSION_TITLE: blank }, "/work/legion", { query: noTmux }))(
        SESSION_ID,
      ),
    ).toBe("legion 3084299d")
  }
  expect(await paneTitle(tmuxAnswering("\u200b", "claude", "1"))).toBeUndefined()
  expect(await paneTitle(tmuxAnswering("work", "\u200b", "0"))).toBe("work")
  expect((await sessionTitle({}, "/work/\u001b[0m", { query: noTmux }))(SESSION_ID)).toBe(
    "session 3084299d",
  )
})

test("a colour code (a CSI sequence) leaves nothing of itself in a title", async () => {
  expect(
    (
      await sessionTitle({ ENVOY_SESSION_TITLE: "\t\u001b[31mred\u001b[0m" }, "/work/legion", {
        query: noTmux,
      })
    )(SESSION_ID),
  ).toBe("red")
})

test("a title keeps no bidirectional override, and keeps a private-use glyph", async () => {
  expect(
    (
      await sessionTitle({ ENVOY_SESSION_TITLE: "\u202eevil.txt" }, "/work/legion", {
        query: noTmux,
      })
    )(SESSION_ID),
  ).toBe("evil.txt")
  expect(await paneTitle(tmuxAnswering("adv", "\u202ewin", "0"))).toBe("adv:win")
  expect(
    (await sessionTitle({ ENVOY_SESSION_TITLE: "\uf121" }, "/work/legion", { query: noTmux }))(
      SESSION_ID,
    ),
  ).toBe("\uf121")
  expect(
    (
      await sessionTitle({ ENVOY_SESSION_TITLE: "\u{1f469}\u200d\u{1f4bb} dev" }, "/work/legion", {
        query: noTmux,
      })
    )(SESSION_ID),
  ).toBe("\u{1f469}\u200d\u{1f4bb} dev")
})

// These two drive a real tmux server, and a host without one runs neither and says so. Read once,
// at module scope: a call per row would print the warning per row.
const withoutTmux = skipWithout("tmux")

/** Where the two rows' tmux sockets go. A socket path has 107 bytes to fit in (Linux's `sun_path`
 *  holds 108 with its terminating zero), and tmux refuses a longer one (`Filename too long`):
 *  `<directory>/title-tmux-XXXXXX/tmux.sock` passes it under a `TMPDIR` over 79 bytes. So the
 *  directories go under `/tmp`, whatever `TMPDIR` is, as mod-link.test.ts's socket homes do. */
const SOCKET_ROOT = "/tmp"
const titleTmuxDirectory = temporaryDirectories("title-tmux", { root: SOCKET_ROOT })
const stopTmuxDirectory = temporaryDirectories("stop-tmux", { root: SOCKET_ROOT })
/** The directory of the stand-in tmux that ignores SIGTERM, which serves no socket. */
const standInTmuxDirectory = temporaryDirectories("title-tmux")

test.skipIf(withoutTmux)(
  "a real tmux server answers a pane it does not have with no answer, and names its own pid",
  async () => {
    // A running server answers a pane it does not have with an empty line and exit status 0.
    const directory = titleTmuxDirectory()
    const socket = join(directory, "tmux.sock")
    execFileSync("tmux", ["-S", socket, "-f", "/dev/null", "new-session", "-d", "-s", "probe"])
    try {
      expect(await queryTmux(socket, "%999999999", "#{session_name}")).toBeUndefined()
      const pid = execFileSync("tmux", ["-S", socket, "display-message", "-p", "#{pid}"], {
        encoding: "utf8",
      }).trim()
      // `-u`, as queryTmux passes it: with neither TMUX nor a UTF-8 locale, tmux prints tabs as `_`.
      const [pane = "", panePid = ""] = execFileSync(
        "tmux",
        ["-u", "-S", socket, "display-message", "-p", "#{pane_id}\t#{pane_pid}"],
        { encoding: "utf8" },
      )
        .trim()
        .split("\t")
      // Unbounded, unlike queryTmux: a loaded machine can take tmux past one second, and this
      // test is about reading the real server's answer, not the bound.
      const unbounded: TmuxQuery = async (at, target, format) =>
        execFileSync("tmux", ["-u", "-S", at, "display-message", "-p", "-t", target, format], {
          encoding: "utf8",
        })
      expect(
        await tmuxPaneTitle(socket, pid, pane, (candidate) => candidate === panePid, unbounded),
      ).toBe("probe")
      expect(
        await tmuxPaneTitle(socket, "1", pane, (candidate) => candidate === panePid, unbounded),
      ).toBeUndefined()
      expect(
        await tmuxPaneTitle(socket, pid, pane, (candidate) => candidate === "1", unbounded),
      ).toBeUndefined()
    } finally {
      execFileSync("tmux", ["-S", socket, "kill-server"])
    }
  },
)

test.skipIf(withoutTmux)(
  "queryTmux keeps the tabs between fields when its process has neither TMUX nor a UTF-8 locale",
  () => {
    const directory = titleTmuxDirectory()
    const socket = join(directory, "tmux.sock")
    execFileSync("tmux", ["-S", socket, "-f", "/dev/null", "new-session", "-d", "-s", "probe"])
    try {
      const pane = execFileSync("tmux", ["-S", socket, "display-message", "-p", "#{pane_id}"], {
        encoding: "utf8",
      }).trim()
      const pid = execFileSync("tmux", ["-S", socket, "display-message", "-p", "#{pid}"], {
        encoding: "utf8",
      }).trim()
      // A child of its own with no TMUX, LANG, LC_ALL or LC_CTYPE: tmux prints a tab as `_` to a
      // client with neither TMUX nor a UTF-8 locale, and this process's own environment may have one.
      const source = join(import.meta.dir, "../src/session-title.ts")
      const child = Bun.spawnSync(
        [
          process.execPath,
          "-e",
          `import { queryTmux } from ${JSON.stringify(source)}; process.stdout.write(JSON.stringify(await queryTmux(${JSON.stringify(socket)}, ${JSON.stringify(pane)}, "#{session_name}\\t#{pid}")))`,
        ],
        { env: { PATH: process.env["PATH"] ?? "", HOME: directory, ...NO_TRANSPILER_CACHE } },
      )
      expect(child.stdout.toString()).toBe(JSON.stringify(`probe\t${pid}\n`))
    } finally {
      execFileSync("tmux", ["-S", socket, "kill-server"])
    }
  },
)

test("queryTmux is bounded even by a tmux that ignores SIGTERM", () => {
  const directory = standInTmuxDirectory()
  const marker = join(directory, "ran")
  writeFileSync(join(directory, "tmux"), `#!/bin/sh\ntrap "" TERM\ntouch ${marker}\nsleep 5\n`, {
    mode: 0o755,
  })
  // A child of its own, so the stub is first on the PATH it starts with, wherever the spawn looks
  // `tmux` up. The child times its own call and prints the milliseconds beside the answer, because
  // what is bounded is `queryTmux`, not Bun's start-up and this import, which on a loaded machine
  // take longer than the bound itself.
  const source = join(import.meta.dir, "../src/session-title.ts")
  const started = Date.now()
  const child = Bun.spawnSync(
    [
      process.execPath,
      "-e",
      `import { queryTmux } from ${JSON.stringify(source)}; const started = Date.now(); const answer = await queryTmux("/nonexistent/tmux.sock", "%0", "x"); process.stdout.write(\`\${String(answer)} \${Date.now() - started}\`)`,
    ],
    {
      env: {
        PATH: `${directory}:${process.env["PATH"] ?? ""}`,
        HOME: directory,
        ...NO_TRANSPILER_CACHE,
      },
    },
  )
  const ran = Date.now() - started
  const [answer, elapsed] = child.stdout.toString().split(" ")
  expect(answer).toBe("undefined")
  expect(existsSync(marker)).toBe(true)
  // The stub ignores TERM and would sleep five seconds: the call waits out the one-second
  // timeout, then is killed rather than waited for.
  expect(Number(elapsed)).toBeGreaterThanOrEqual(1_000)
  expect(Number(elapsed)).toBeLessThan(3_000)
  // The killed stub's `sleep` still holds the pipe open; the child exits without waiting for it.
  expect(ran).toBeLessThan(5_000)
})

test.skipIf(withoutTmux)(
  "Esc reaches only the verified live foreground pane, never copy mode or another server",
  async () => {
    const directory = stopTmuxDirectory()
    const socket = join(directory, "tmux.sock")
    const ready = join(directory, "ready")
    const bytes = join(directory, "bytes")
    const receive = `
    import { appendFileSync, writeFileSync } from "node:fs"
    process.stdin.setRawMode(true)
    process.stdin.on("data", data => appendFileSync(${JSON.stringify(bytes)}, data))
    writeFileSync(${JSON.stringify(ready)}, "")
  `
    const tmux = (...args: string[]): string =>
      execFileSync("tmux", ["-S", socket, ...args], { encoding: "utf8" })
    tmux("-f", "/dev/null", "new-session", "-d", "-s", "probe", process.execPath, "-e", receive)
    try {
      await waitFor(async () => existsSync(ready), "the foreground process to enter raw mode")
      const pane = tmux("display-message", "-p", "#{pane_id}").trim()
      const pid = tmux("display-message", "-p", "#{pid}").trim()
      const panePid = tmux("display-message", "-p", "#{pane_pid}").trim()
      const env = { TMUX: `${socket},${pid},0`, TMUX_PANE: pane }
      const sources = {
        ownPane: (candidate: string) => candidate === panePid,
        foreground: {
          platform: "linux" as const,
          parentPid: () => 900,
          proc: (path: string) =>
            path.endsWith("/stat") ? "900 (claude) S 800 800 800 1 800\n" : "/opt/bun\0",
        },
      }
      const input = tmuxPaneInput(env, sources)
      if (input === undefined) throw new Error("expected a tmux pane")
      const another = tmuxPaneInput({ ...env, TMUX: `${socket},1,0` }, sources)
      await expect(
        another?.key(
          "Escape",
          writing(
            async () => true,
            () => true,
          ),
        ),
      ).rejects.toThrow("pane and server")
      const notOurs = tmuxPaneInput(env, { ...sources, ownPane: () => false })
      await expect(
        notOurs?.key(
          "Escape",
          writing(
            async () => true,
            () => true,
          ),
        ),
      ).rejects.toThrow("pane and server")
      const background = tmuxPaneInput(env, {
        ...sources,
        foreground: { ...sources.foreground, proc: () => "900 (claude) S 800 800 800 1 0\n" },
      })
      await expect(
        background?.key(
          "Escape",
          writing(
            async () => true,
            () => true,
          ),
        ),
      ).rejects.toThrow("foreground")
      tmux("copy-mode", "-t", pane)
      await expect(
        input.key(
          "Escape",
          writing(
            async () => true,
            () => true,
          ),
        ),
      ).rejects.toThrow("in a mode")
      expect(tmux("display-message", "-p", "#{pane_in_mode}").trim()).toBe("1")
      tmux("send-keys", "-X", "-t", pane, "cancel")
      await expect(
        input.key(
          "Escape",
          writing(
            async () => {
              tmux("copy-mode", "-t", pane)
              return true
            },
            () => true,
          ),
        ),
      ).rejects.toThrow("did not write")
      expect(tmux("display-message", "-p", "#{pane_in_mode}").trim()).toBe("1")
      tmux("send-keys", "-X", "-t", pane, "cancel")
      expect(
        await input.key(
          "Escape",
          writing(
            async () => false,
            () => true,
          ),
        ),
      ).toBe(false)
      expect(
        await input.key(
          "Escape",
          writing(
            async () => true,
            () => true,
          ),
        ),
      ).toBe(true)
      tmux("send-keys", "-t", pane, "-l", "x")
      await waitFor(
        async () => existsSync(bytes) && readFileSync(bytes).at(-1) === 0x78,
        "the foreground process to receive the trailing x",
      )
      expect([...readFileSync(bytes)]).toEqual([0x1b, 0x78])
    } finally {
      tmux("kill-server")
    }
  },
)

function writing(
  ready: () => Promise<boolean>,
  current: () => boolean,
): Parameters<TmuxPaneInput["key"]>[1] {
  return { ready, current, beforeWrite: () => undefined }
}

type ForegroundSources = NonNullable<NonNullable<Parameters<typeof tmuxPaneInput>[1]>["foreground"]>

/** Only the tmux transport is a stand-in. Foreground rows still use the product parser. */
function foregroundPane(
  foreground: ForegroundSources,
  row = `${SERVER_PID}\t%3\t${PANE_PID}\t0\tbun\n`,
) {
  const directory = foregroundScratch()
  const sent = join(directory, "sent")
  writeFileSync(
    join(directory, "tmux"),
    `#!/bin/sh
case "$4" in
  display-message) printf '%s' "$FOREGROUND_PANE_ROW" ;;
  if-shell) printf '%s\\n' "$@" >> "$FOREGROUND_SENT"; printf 'sent\\n' ;;
  *) exit 1 ;;
esac
`,
    { mode: 0o755 },
  )
  process.env["PATH"] = `${directory}:${hostPath}`
  process.env["FOREGROUND_PANE_ROW"] = row
  process.env["FOREGROUND_SENT"] = sent
  const input: TmuxPaneInput | undefined = tmuxPaneInput(
    { TMUX, TMUX_PANE: "%3" },
    { ownPane: ours, foreground },
  )
  if (input === undefined) throw new Error("expected a pane input")
  return { input, sent, directory }
}

test.each([
  ["missing foreground", "800", ""],
  ["zero foreground from a sandbox", "800", "0"],
  ["no controlling terminal", "800", "-1"],
  ["shell after Ctrl-Z", "800", "700"],
  ["vim foreground", "800", "600"],
  ["malformed foreground", "800", "800x"],
  ["unsafe foreground", "9007199254740992", "9007199254740992"],
  ["missing group", "", "800"],
  ["zero group", "0", "800"],
  ["malformed group", "8e2", "800"],
])("Linux foreground refusal: %s", async (_, group, foreground) => {
  let leaderReads = 0
  let readiness = 0
  const pane = foregroundPane({
    platform: "linux",
    parentPid: () => 900,
    proc: (path) => {
      if (path === "/proc/900/stat")
        return `900 (native claude) S 800 ${group} 800 1 ${foreground}\n`
      leaderReads += 1
      return "/opt/bun\0"
    },
  })
  await expect(
    pane.input.key(
      "Escape",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => true,
      ),
    ),
  ).rejects.toThrow("foreground")
  expect(readiness).toBe(0)
  expect(leaderReads).toBe(0)
  expect(existsSync(pane.sent)).toBe(false)
})

test("Linux reads the actual group leader, not the inspected native child", async () => {
  const pane = foregroundPane({
    platform: "linux",
    parentPid: () => 900,
    proc: (path) => {
      if (path === "/proc/900/stat") return "900 (native (claude)) S 800 800 800 1 800\n"
      if (path === "/proc/800/cmdline") return "/opt/bun\0x\0"
      throw new Error("the inspected child is not the group leader")
    },
  })
  let readiness = 0
  expect(
    await pane.input.key(
      "Escape",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => true,
      ),
    ),
  ).toBe(true)
  expect(readiness).toBe(1)
})

// Synthetic parser cases, not a recording of macOS.
test.each([
  ["no row", undefined, "/opt/bun\n"],
  ["zero terminal foreground", " 800 0\n", "/opt/bun\n"],
  ["no controlling terminal", " 800 -1\n", "/opt/bun\n"],
  ["shell after Ctrl-Z", " 800 700\n", "/opt/bun\n"],
  ["missing terminal column", " 800\n", "/opt/bun\n"],
  ["extra column", " 800 800 800\n", "/opt/bun\n"],
  ["multiple rows", " 800 800\n 800 800\n", "/opt/bun\n"],
  ["extra blank row", " 800 800\n\n", "/opt/bun\n"],
  ["malformed decimal", " 8e2 800\n", "/opt/bun\n"],
  ["unsafe decimal", " 9007199254740992 9007199254740992\n", "/opt/bun\n"],
  ["unsupported ps fields", "pgid tpgid\n", "/opt/bun\n"],
  ["missing group leader", " 800 800\n", undefined],
  ["multiple command rows", " 800 800\n", "/opt/bun\n/bin/sh\n"],
  ["literal quotes", " 800 800\n", '"/opt/bun"\n'],
  ["different spelling", " 800 800\n", "/opt/Bun\n"],
])("synthetic ps foreground refusal: %s", async (_, ids, leader) => {
  let readiness = 0
  const pane = foregroundPane({
    platform: "darwin",
    parentPid: () => 900,
    ps: async (args) => (args[3] === "pgid=,tpgid=" ? ids : leader),
  })
  await expect(
    pane.input.key(
      "Enter",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => true,
      ),
    ),
  ).rejects.toThrow("foreground")
  expect(readiness).toBe(0)
  expect(existsSync(pane.sent)).toBe(false)
})

test.each(["linux", "darwin"] as const)(
  "%s preserves literal quotes and case in the leader's basename",
  async (platform) => {
    for (const command of ['"bun"', "Bun"]) {
      const pane = foregroundPane({
        platform,
        parentPid: () => 900,
        proc: (path) =>
          path.endsWith("/stat") ? "900 (claude) S 800 800 800 1 800\n" : `${command}\0`,
        ps: async (args) => (args[3] === "pgid=,tpgid=" ? "800 800\n" : `${command}\n`),
      })
      await expect(pane.input.verify()).rejects.toThrow("foreground")
      expect(existsSync(pane.sent)).toBe(false)
    }
  },
)

test.each(["parent", "group", "leader"] as const)(
  "readiness rejects a changed %s while tmux still names the original command",
  async (change) => {
    let parent = 900
    let group = "800"
    let command = "/opt/bun"
    let readiness = 0
    const pane = foregroundPane({
      platform: "darwin",
      parentPid: () => parent,
      ps: async (args) => (args[3] === "pgid=,tpgid=" ? `${group} ${group}\n` : `${command}\n`),
    })
    await expect(
      pane.input.key(
        "Escape",
        writing(
          async () => {
            readiness += 1
            if (change === "parent") parent = 901
            if (change === "group") group = "801"
            if (change === "leader") command = "/bin/sh"
            return true
          },
          () => true,
        ),
      ),
    ).rejects.toThrow("foreground changed")
    expect(readiness).toBe(1)
    expect(existsSync(pane.sent)).toBe(false)
  },
)

test.each(["stale", "abort"] as const)(
  "a %s operation during the final ps lookup sends no key",
  async (change) => {
    const checking = Promise.withResolvers<void>()
    const resume = Promise.withResolvers<void>()
    const abort = new AbortController()
    let current = true
    let lookups = 0
    let readiness = 0
    const pane = foregroundPane({
      platform: "darwin",
      parentPid: () => 900,
      ps: async (args) => {
        if (args[3] === "pgid=,tpgid=") return "800 800\n"
        if (++lookups === 2) {
          checking.resolve()
          await resume.promise
        }
        return "/opt/bun\n"
      },
    })
    const sent = pane.input.key(
      "Enter",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => current,
      ),
      abort.signal,
    )
    await checking.promise
    if (change === "stale") current = false
    else abort.abort()
    resume.resolve()
    expect(await sent).toBe(false)
    expect(readiness).toBe(1)
    expect(existsSync(pane.sent)).toBe(false)
  },
)

test("failed readiness and a pre-aborted operation send no key", async () => {
  let queries = 0
  let readiness = 0
  const pane = foregroundPane({
    platform: "darwin",
    parentPid: () => 900,
    ps: async (args) => {
      queries += 1
      return args[3] === "pgid=,tpgid=" ? "800 800\n" : "/opt/bun\n"
    },
  })
  expect(
    await pane.input.key(
      "Enter",
      writing(
        async () => {
          readiness += 1
          return false
        },
        () => true,
      ),
    ),
  ).toBe(false)
  expect(readiness).toBe(1)
  expect(queries).toBe(2)
  await expect(
    pane.input.key(
      "Escape",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => true,
      ),
      AbortSignal.abort(),
    ),
  ).rejects.toThrow()
  expect(readiness).toBe(1)
  expect(queries).toBe(2)
  expect(existsSync(pane.sent)).toBe(false)
})

test.each([
  ["ids", "timeout"],
  ["leader", "timeout"],
  ["ids", "abort"],
  ["leader", "abort"],
] as const)(
  "the complete ps lookup bounds an uncooperative %s command and inherited pipe on %s",
  async (phase, ending) => {
    const pane = foregroundPane({ platform: "darwin", parentPid: () => 900 })
    writeFileSync(
      join(pane.directory, "ps"),
      `#!/bin/sh
if [ "$4" = "pgid=,tpgid=" ] && [ "${phase}" = leader ]; then
  sleep 0.75
  printf '800 800\\n'
  exit 0
fi
trap "" TERM
sleep 5 &
printf '%s' "$!" > "$FOREGROUND_DESCENDANT.tmp" && mv "$FOREGROUND_DESCENDANT.tmp" "$FOREGROUND_DESCENDANT"
printf started > "$FOREGROUND_STARTED"
wait
`,
      { mode: 0o755 },
    )
    const marker = join(pane.directory, "started")
    const descendant = join(pane.directory, "descendant")
    const child = Bun.spawn(
      [process.execPath, join(import.meta.dir, "fixtures/foreground-timeout.ts"), ending],
      {
        env: {
          ...process.env,
          FOREGROUND_STARTED: marker,
          FOREGROUND_DESCENDANT: descendant,
          ...NO_TRANSPILER_CACHE,
        },
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
      },
    )
    try {
      if (ending === "abort") {
        await waitFor(async () => existsSync(marker), "the uncooperative ps to start")
        child.stdin.write("abort")
      }
      child.stdin.end()
      const [output, error, code] = await Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
        child.exited,
      ])
      expect(error).toBe("")
      expect(code).toBe(0)
      const result = JSON.parse(output) as { elapsed: number; ready: number; reason: string }
      expect(result.reason).toContain("foreground")
      expect(result.ready).toBe(0)
      if (ending === "timeout") expect(result.elapsed).toBeGreaterThanOrEqual(900)
      // Giving each ps its own second would take at least 1.75 s in the leader case.
      expect(result.elapsed).toBeLessThan(1_600)
      expect(existsSync(marker)).toBe(true)
      expect(existsSync(pane.sent)).toBe(false)
    } finally {
      child.kill("SIGKILL")
      // A shell killed mid-write leaves no PID, and Number("") is 0: kill(0) signals this runner's whole group.
      const pid = existsSync(descendant) ? readFileSync(descendant, "utf8") : ""
      if (/^[1-9]\d*$/.test(pid) && Number(pid) > 1) {
        try {
          process.kill(Number(pid), "SIGKILL")
        } catch {
          // The descendant already ended.
        }
      }
    }
  },
)

interface CapturedPs {
  readonly argv: readonly string[]
  readonly stdout: string
  readonly exitCode: number
}

test("recorded macOS ps rows verify matching groups and refuse mismatches and missing terminals", async () => {
  // https://github.com/cybermonklabs/legion/actions/runs/47527776665
  // Real macOS Python/sleep rows. Claude exited before a startup ps row was captured.
  const path = join(import.meta.dir, "fixtures/macos-foreground.json")
  expect(
    existsSync(path),
    "retain the real macOS workflow capture at fixtures/macos-foreground.json",
  ).toBe(true)
  const capture = JSON.parse(readFileSync(path, "utf8")) as {
    platform: string
    cases: readonly {
      name: string
      inspectedPid: number
      foreground: boolean
      identity: CapturedPs
      leader?: CapturedPs
    }[]
  }
  expect(capture.platform).toBe("darwin")
  expect(capture.cases.map(({ name }) => name)).toEqual(
    expect.arrayContaining(["matching-child", "mismatching-child", "no-terminal"]),
  )
  const child = capture.cases.find(({ name }) => name === "matching-child")
  expect(child?.foreground).toBe(true)
  expect(child?.leader).toBeDefined()
  expect(child?.inspectedPid).not.toBe(Number(child?.leader?.argv[2]))
  for (const row of capture.cases) {
    const command = row.leader === undefined ? "unknown" : basename(row.leader.stdout.trim())
    let readiness = 0
    const pane = foregroundPane(
      {
        platform: "darwin",
        parentPid: () => row.inspectedPid,
        ps: async (args) => {
          const recorded = args[3] === "pgid=,tpgid=" ? row.identity : row.leader
          expect(recorded, row.name).toBeDefined()
          expect(recorded?.argv).toEqual(["ps", ...args])
          return recorded?.exitCode === 0 ? recorded.stdout : undefined
        },
      },
      `${SERVER_PID}\t%3\t${PANE_PID}\t0\t${command}\n`,
    )
    const sent = pane.input.key(
      "Escape",
      writing(
        async () => {
          readiness += 1
          return true
        },
        () => true,
      ),
    )
    if (row.foreground) {
      expect(await sent, row.name).toBe(true)
      expect(readiness).toBe(1)
      expect(existsSync(pane.sent)).toBe(true)
    } else {
      await expect(sent).rejects.toThrow("foreground")
      expect(readiness).toBe(0)
      expect(existsSync(pane.sent)).toBe(false)
    }
  }
})

test.each([
  ["wrong server", `1\t%3\t${PANE_PID}\t0\tbun\n`],
  ["wrong pane", `${SERVER_PID}\t%4\t${PANE_PID}\t0\tbun\n`],
  ["wrong pane process", `${SERVER_PID}\t%3\t778\t0\tbun\n`],
  ["copy mode", `${SERVER_PID}\t%3\t${PANE_PID}\t1\tbun\n`],
])("%s refuses before readiness or a key", async (_, row) => {
  let foregroundReads = 0
  let ready = 0
  let committed = 0
  const pane = foregroundPane(
    {
      platform: "darwin",
      ps: async () => {
        foregroundReads += 1
        return "800 800\n"
      },
    },
    row,
  )
  await expect(
    pane.input.key("Escape", {
      ready: async () => {
        ready += 1
        return true
      },
      current: () => true,
      beforeWrite: () => {
        committed += 1
      },
    }),
  ).rejects.toThrow()
  expect(foregroundReads).toBe(0)
  expect(ready).toBe(0)
  expect(committed).toBe(0)
  expect(existsSync(pane.sent)).toBe(false)
})

test("ps uses the actual leader's exact spelling and commits only after the final lookup", async () => {
  const order: string[] = []
  const pane = foregroundPane(
    {
      platform: "darwin",
      parentPid: () => 900,
      ps: async (args) => {
        if (args[1] === "900" && args[3] === "pgid=,tpgid=") {
          order.push("ids")
          return "  800\t800  \r\n"
        }
        if (args[1] === "800" && args[3] === "comm=") {
          order.push("leader")
          return "/opt/Bun-2.1\n"
        }
        return undefined
      },
    },
    `${SERVER_PID}\t%3\t${PANE_PID}\t0\tBun-2.1\n`,
  )
  expect(
    await pane.input.key("Enter", {
      ready: async () => {
        order.push("ready")
        return true
      },
      current: () => {
        order.push("current")
        return true
      },
      beforeWrite: () => {
        order.push("beforeWrite")
      },
    }),
  ).toBe(true)
  expect(order).toEqual(["ids", "leader", "ready", "ids", "leader", "current", "beforeWrite"])
})

test("a beforeWrite exception sends no key and readiness is not retried", async () => {
  let ready = 0
  let committed = 0
  const pane = foregroundPane({
    platform: "darwin",
    parentPid: () => 900,
    ps: async (args) => (args[3] === "pgid=,tpgid=" ? "800 800\n" : "/opt/bun\n"),
  })
  await expect(
    pane.input.key("Escape", {
      ready: async () => {
        ready += 1
        return true
      },
      current: () => true,
      beforeWrite: () => {
        committed += 1
        throw new Error("attribution refused")
      },
    }),
  ).rejects.toThrow("attribution refused")
  expect(ready).toBe(1)
  expect(committed).toBe(1)
  expect(existsSync(pane.sent)).toBe(false)
})

test.each(["ids", "leader"] as const)("a nonzero ps %s exit refuses the pane", async (phase) => {
  const pane = foregroundPane({ platform: "darwin", parentPid: () => 900 })
  writeFileSync(
    join(pane.directory, "ps"),
    `#!/bin/sh
if [ "$4" = "pgid=,tpgid=" ] && [ "${phase}" = leader ]; then
  printf '800 800\\n'
  exit 0
fi
printf '800 800\\n'
exit 7
`,
    { mode: 0o755 },
  )
  await expect(pane.input.verify()).rejects.toThrow("foreground")
  expect(existsSync(pane.sent)).toBe(false)
})
