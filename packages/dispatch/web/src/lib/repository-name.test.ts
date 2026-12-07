import { beforeAll, expect, spyOn, test } from "bun:test";
import {
  GITHUB_REPOSITORY_NAME_PATTERN,
  GITHUB_REPOSITORY_NAMES,
  parseGitHubRepository,
} from "@legion/contracts/github-repository-names";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createElement } from "react";

import { keyedAttempt } from "../__tests__/keyed-attempt";
import { boxTakes, rowsAsTyped, serverTakes } from "../__tests__/repository-rows";
import { api } from "../api/client";
import { repoParams, storedRepoParams } from "../api/paths";
import type { Project } from "../api/types";
import { warmMarkdownRenderer } from "../features/refs/markdown-engine";
import { ArchitectureSourcesSection } from "../features/settings/ArchitectureSourcesSection";
import { NOT_OWNER_NAME } from "../features/settings/classes";
import { ProjectsSection } from "../features/settings/ProjectsSection";

// Each place the web app reads a repository by the rule of `@legion/contracts` is held to its
// shared table, which the server's own test holds `refs.ParseGitHubRepo` to, so a row added there
// is checked at each of them: `repoParams` and `storedRepoParams`, the default-repository cell
// and the architecture source form here, and RepoControl's list and box and the delivery
// settings' deploy repository in their own test files.

// The file loads the shared renderer's Markdown engine, which loads lazily, before its first row,
// whichever row that is, since the rows run in random order.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

test("the rule the web imports reads each row as the server does", () => {
  expect(
    GITHUB_REPOSITORY_NAMES.map(({ value }) => ({
      value,
      repository: parseGitHubRepository(value) ?? null,
    }))
  ).toEqual([...GITHUB_REPOSITORY_NAMES]);
});

// A browser compiles a box's `pattern` as `^(?:…)$` with the `v` flag, and checks the value as it
// is, untrimmed.
test("the boxes' pattern, as a browser compiles it, takes exactly the rows the server takes", () => {
  const compiled = new RegExp(`^(?:${GITHUB_REPOSITORY_NAME_PATTERN})$`, "v");
  expect(
    GITHUB_REPOSITORY_NAMES.map(({ value }) => ({ value, takes: compiled.test(value) }))
  ).toEqual(serverTakes);
});

const notOwnerRepo = "repository must be formatted as owner/repo";

/** The path `params` builds for `value`, its two halves joined by `/` and read again by the rule,
 *  as a route reads its `{owner}/{repo}` (`refs.ParseGitHubRepo`): the `owner/name` that read
 *  answers, `null` where it refuses the path, or the message `params` throws. */
function pathReadOf(
  params: (repo: string) => { owner: string; repo: string },
  value: string
): string | null {
  try {
    const { owner, repo } = params(value);
    const read = parseGitHubRepository(`${owner}/${repo}`);
    return read === undefined ? null : `${read.owner}/${read.name}`;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

// A route reads its path through `refs.ParseGitHubRepo`, which trims one trailing `.git`. The
// path `repoParams` builds for a typed value, read that way, is the repository the server stores
// for the value, `owner/x.git` for `owner/x.git.git` among them; a value the rule refuses throws.
// Each read is keyed by its row's value, so a failure names the row.
test("the path repoParams builds for each accepted row reads back as its repository, and each refused row throws", () => {
  expect(
    Object.fromEntries(
      GITHUB_REPOSITORY_NAMES.map(({ value }) => [value, pathReadOf(repoParams, value)])
    )
  ).toEqual(
    Object.fromEntries(
      GITHUB_REPOSITORY_NAMES.map(({ repository, value }) => [
        value,
        repository === null ? notOwnerRepo : `${repository.owner}/${repository.name}`,
      ])
    )
  );
});

// A source's sync and delete name it by the stored name the server answers, which
// `storedRepoParams` takes as it is: the path it builds for each accepted row's stored name, read
// as the route reads it, is that same name. A value that read does not give back unchanged is no
// stored name, and throws.
test("the path storedRepoParams builds for each accepted row's stored name reads back as that name, and a value that is no stored name throws", () => {
  const stored = GITHUB_REPOSITORY_NAMES.flatMap(({ repository }) =>
    repository === null ? [] : [`${repository.owner}/${repository.name}`]
  );
  expect(
    Object.fromEntries(stored.map((name) => [name, pathReadOf(storedRepoParams, name)]))
  ).toEqual(Object.fromEntries(stored.map((name) => [name, name])));
  const notStored = ["owner/X", "Owner/x", "a/b/c", "owner", "", "owner/.git"];
  expect(
    Object.fromEntries(notStored.map((value) => [value, pathReadOf(storedRepoParams, value)]))
  ).toEqual(Object.fromEntries(notStored.map((value) => [value, notOwnerRepo])));
});

// One project a row, so no row's save reads a default an earlier row left: Save sends nothing
// when the box holds what the project holds already.
test("the default-repository cell sends each row the server takes, and refuses each it refuses", async () => {
  const user = userEvent.setup();
  let projects: Project[] = rowsAsTyped.map((_, index) => ({
    created_at: "2026-09-01T00:00:00Z",
    gated_steps: [],
    key: `R${index}`,
    name: `Row ${index}`,
    open_asks: 0,
    proven_sessions: false,
  }));
  const listProjects = spyOn(api, "listProjects").mockImplementation(async () => [...projects]);
  const listDefaults = spyOn(api, "listProjectDefaultAssignees").mockResolvedValue([]);
  // The server stores the name lower-cased, as it answers.
  const put = spyOn(api, "putProjectDefaultRepository").mockImplementation(
    async (project, { repo }) => {
      const stored = repo === null ? null : repo.toLowerCase();
      projects = projects.map((row) =>
        row.key === project && stored !== null ? { ...row, default_repo: stored } : row
      );
      return { project, repo: stored };
    }
  );
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  queryClient.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });

  try {
    render(
      createElement(QueryClientProvider, { client: queryClient }, createElement(ProjectsSection))
    );
    // Each row's project, and the cell its value was saved in.
    const pressed: { cell: HTMLElement; project: string; value: string }[] = [];
    for (const [index, { value }] of rowsAsTyped.entries()) {
      const project = `R${index}`;
      const box = await screen.findByRole<HTMLInputElement>("textbox", {
        name: `Default repository of ${project}`,
      });
      await user.click(box);
      if (value !== "") await user.paste(value);
      const cell = box.closest("td") as HTMLElement;
      await user.click(
        within(cell).getByRole("button", { name: `Save the default repository of ${project}` })
      );
      pressed.push({ cell, project, value });
    }
    // Every save made has landed, and the reads it refreshed have answered.
    await waitFor(() => expect(queryClient.isMutating()).toBe(0));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    expect(
      pressed.map(({ cell, project, value }) => ({
        value,
        refusal: within(cell).queryByRole("alert")?.textContent ?? null,
        sent: put.mock.calls.filter((call) => call[0] === project).map((call) => call[1]),
      }))
    ).toEqual(
      rowsAsTyped.map(({ repository, typed, value }) => ({
        value,
        refusal: repository === null ? NOT_OWNER_NAME : null,
        // An emptied box clears the default, which the project does not hold: nothing is sent.
        sent: repository === null || repository === "clear" ? [] : [{ repo: typed }],
      }))
    );
    for (const call of put.mock.calls) expect(call[2]).toEqual(keyedAttempt);
  } finally {
    cleanup();
    queryClient.clear();
    listProjects.mockRestore();
    listDefaults.mockRestore();
    put.mockRestore();
  }
});

// The source form's repository box holds the value as typed to its `pattern`, which the browser
// checks untrimmed before the form submits, and `required` refuses an empty box.
test("the architecture source form's repository box takes exactly the rows the server takes", async () => {
  const user = userEvent.setup();
  const listSources = spyOn(api, "listArchitectureSources").mockResolvedValue([]);
  const listProjects = spyOn(api, "listProjects").mockResolvedValue([
    {
      created_at: "2026-09-01T00:00:00Z",
      gated_steps: [],
      key: "CORE",
      name: "Core",
      open_asks: 0,
      proven_sessions: false,
    },
  ]);
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });

  try {
    render(
      createElement(
        QueryClientProvider,
        { client: queryClient },
        createElement(ArchitectureSourcesSection)
      )
    );
    const box = await screen.findByLabelText<HTMLInputElement>("Source repository");
    expect(await boxTakes(user, box)).toEqual(serverTakes);
  } finally {
    cleanup();
    queryClient.clear();
    listSources.mockRestore();
    listProjects.mockRestore();
  }
});
