/** These rows read the files and numbered document versions Dispatch stores, the pending picture
 *  it relays to another reader, and its answer to the retry of an upload whose answer was lost.
 *
 *  @stack real uploads, numbered versions and the pending picture's relay to another reader are
 *  the server's, which no recording answers */
import type { Artifact } from "../web/src/api/types";
import { getArtifact, latestVersion, listIssueArtifacts, patchIssue } from "./api";
import {
  type DocumentFile,
  dropFilesAt,
  holdUploads,
  pasteFiles,
  pointInText,
} from "./document-files";
import {
  DOCUMENT_PAGES,
  documentViewport,
  expectSaved,
  insertButton,
  openDocument,
  type SeededDocument,
  savedDocument,
  spec,
  withinFive,
  withPeer,
} from "./document-pages";
import {
  copy,
  documentEditor,
  openSpec,
  paste,
  pickVersion,
  placeCaret,
  selectTextIn,
} from "./editor";
import { answeredPost, holdPosts } from "./sends";
import { expect, type Locator, type Page, test } from "./test";
import { GIF, JPEG, PNG_BLUE, PNG_RED, WEBP } from "./tiny-pictures";

const shot = { name: "shot.png", mimeType: "image/png", base64: PNG_RED };
const photo = { name: "photo.jpg", mimeType: "image/jpeg", base64: JPEG };
const pdf = { name: "notes.pdf", mimeType: "application/pdf", base64: "JVBERi0xLjcKJSVFT0YK" };
const pendingSource = /pending-upload:[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/u;

function uploadPath({ owner }: SeededDocument) {
  return `/api/v1/${"issue" in owner ? `issues/${owner.issue}` : `projects/${owner.project}`}/artifacts`;
}

function address({ owner }: SeededDocument, slug: string, version?: number) {
  const key = "issue" in owner ? owner.issue : owner.project;
  return `dispatch://${key}/artifact/${slug}${version === undefined ? "" : `@v${version}`}`;
}

function syntax(file: DocumentFile, src: string) {
  return `![${file.name}](${src})`;
}

async function artifacts(page: Page, document: SeededDocument): Promise<Artifact[]> {
  if ("issue" in document.owner) return listIssueArtifacts(document.owner.issue);
  const response = await page.request.get(uploadPath(document));
  await expect(response).toBeOK();
  return response.json();
}

async function uploaded(page: Page, document: SeededDocument, file: DocumentFile, versions = [1]) {
  let matches: Artifact[] = [];
  await expect
    .poll(
      async () => {
        matches = (await artifacts(page, document)).filter(({ name }) => name === file.name);
        return matches.map(({ kind, versions }) => ({
          kind,
          versions: (versions ?? []).map(({ number }) => number).sort(),
        }));
      },
      { timeout: 10_000 }
    )
    .toEqual([{ kind: "image", versions }]);
  return matches[0];
}

function paragraph(page: Page, text: string) {
  return documentEditor(page).getByText(text, { exact: true });
}

async function moveToParagraph(source: Locator, target: Locator) {
  // Scroll the destination first: scrolling after the press can cancel the drag in Chromium.
  await target.scrollIntoViewIfNeeded();
  await expect(source).toBeInViewport();
  await source.dragTo(target);
}

async function pickFile(page: Page, after: string, file: DocumentFile, touch = false) {
  await placeCaret(page, "after", after);
  await page.keyboard.press("Enter");
  const item = page.getByRole("menu", { name: "Insert" }).getByRole("menuitem", { name: "Image" });
  if (touch) await insertButton(page).tap();
  else await insertButton(page).click();
  const [chooser] = await Promise.all([
    page.waitForEvent("filechooser"),
    touch ? item.tap() : item.click(),
  ]);
  await chooser.setFiles({
    buffer: Buffer.from(file.base64, "base64"),
    mimeType: file.mimeType,
    name: file.name,
  });
}

async function expectPixels(
  page: Page,
  document: SeededDocument,
  file: DocumentFile,
  slug: string,
  version: number
) {
  const src = `${uploadPath(document)}/${slug}/versions/${version}`;
  const img = documentEditor(page)
    .locator(`img[src="${src}"]`)
    .and(page.getByRole("img", { name: file.name, exact: true }));
  await expect(img).toBeVisible(withinFive);
  await img.scrollIntoViewIfNeeded();
  await expect
    .poll(() => img.evaluate((image: HTMLImageElement) => image.naturalWidth), withinFive)
    .toBeGreaterThan(0);
  return img;
}

for (const { name, seed } of DOCUMENT_PAGES) {
  // SLOW(>=2s): open the document in two browsers, upload an image and wait for its stored version.
  test(`adds a picture: pastes between words on the ${name}`, async ({ page, browser }) => {
    const document = await seed("Left right.\n");
    await withPeer(browser, async (peer) => {
      await Promise.all([
        openDocument(page, document, "Left right."),
        openDocument(peer, document, "Left right."),
      ]);
      await placeCaret(page, "after", "Left");
      await pasteFiles(documentEditor(page), [shot]);
      const pic = await uploaded(page, document, shot);
      await expectSaved(
        page,
        document,
        `Left${syntax(shot, address(document, pic.slug, 1))} right.\n`
      );
      await expectPixels(peer, document, shot, pic.slug, 1);
    });
  });
}

// SLOW(>=2s): upload two files to Dispatch and read the saved document after each drop.
test("adds a picture: drops a JPEG at the pointer and a PDF as a link", async ({ page }) => {
  const code = "\n\n```\nCaret stays here\n```\n";
  const document = await spec.seed(`Drop here.\n\nFile here.${code}`);
  await openSpec(page, document.owner.issue, "Drop here.");
  await placeCaret(page, "after", "Caret stays here");
  await dropFilesAt(page, await pointInText(paragraph(page, "Drop here."), 4), [photo]);
  const pic = await uploaded(page, document, photo);
  const pictureLine = `Drop${syntax(photo, address(document, pic.slug, 1))} here.`;
  await expectSaved(page, document, `${pictureLine}\n\nFile here.${code}`);

  const answer = answeredPost(page, uploadPath(document), 201);
  await dropFilesAt(page, await pointInText(paragraph(page, "File here."), 4), [pdf]);
  const { artifact } = (await (await answer).json()) as { artifact: Artifact };
  await expectSaved(
    page,
    document,
    `${pictureLine}\n\nFile ${address(document, artifact.slug)} here.${code}`
  );
});

// SLOW(>=2s): the real file chooser uploads two formats and Dispatch saves both edits.
test("adds a picture: picks a GIF and a WebP on empty lines", async ({ page }) => {
  const document = await spec.seed("Before GIF.\n\nBefore WebP.\n\nAfter WebP.\n");
  await openSpec(page, document.owner.issue, "Before GIF.");
  const gif = { name: "motion.gif", mimeType: "image/gif", base64: GIF };
  const webp = { name: "still.webp", mimeType: "image/webp", base64: WEBP };
  await pickFile(page, "Before GIF.", gif);
  const first = await uploaded(page, document, gif);
  const firstLine = syntax(gif, address(document, first.slug, 1));
  await expectSaved(page, document, `Before GIF.\n\n${firstLine}\n\nBefore WebP.\n\nAfter WebP.\n`);
  await pickFile(page, "Before WebP.", webp);
  const second = await uploaded(page, document, webp);
  await expectSaved(
    page,
    document,
    `Before GIF.\n\n${firstLine}\n\nBefore WebP.\n\n${syntax(webp, address(document, second.slug, 1))}\n\nAfter WebP.\n`
  );
});

// SLOW(>=2s): touch controls open a real file chooser, then Dispatch stores the upload and edit.
test("adds a picture: picks a PNG with taps @phone @phone-only", async ({ page }) => {
  const document = await spec.seed("Before.\n\nAfter.\n");
  await openSpec(page, document.owner.issue, "Before.");
  await pickFile(page, "Before.", shot, true);
  const pic = await uploaded(page, document, shot);
  await expectSaved(
    page,
    document,
    `Before.\n\n${syntax(shot, address(document, pic.slug, 1))}\n\nAfter.\n`
  );
});

// SLOW(>=2s): upload two versions, load both pictures, then save a drag and a plain-text paste.
test("adds a picture: ignores clipboard HTML with a file, pins versions, and moves a picture without uploading", async ({
  page,
}) => {
  await page.setViewportSize(documentViewport);
  const document = await spec.seed("First here.\n\nSecond here.\n\nMove here.\n\nPlain here.\n");
  await openSpec(page, document.owner.issue, "First here.");
  await placeCaret(page, "after", "First");
  await pasteFiles(documentEditor(page), [shot], {
    html: "<p>Clipboard HTML must not appear.</p>",
  });
  const first = await uploaded(page, document, shot);
  const v1 = syntax(shot, address(document, first.slug, 1));
  await expectSaved(
    page,
    document,
    `First${v1} here.\n\nSecond here.\n\nMove here.\n\nPlain here.\n`
  );
  await placeCaret(page, "after", "Second");
  await pasteFiles(documentEditor(page), [{ ...shot, base64: PNG_BLUE }]);
  const second = await uploaded(page, document, shot, [1, 2]);
  expect(second.id).toBe(first.id);
  const v2 = syntax(shot, address(document, second.slug, 2));
  await expectSaved(
    page,
    document,
    `First${v1} here.\n\nSecond${v2} here.\n\nMove here.\n\nPlain here.\n`
  );

  const red = await expectPixels(page, document, shot, first.slug, 1);
  await expectPixels(page, document, shot, first.slug, 2);
  for (const [version, base64] of [
    [1, PNG_RED],
    [2, PNG_BLUE],
  ] as const) {
    const bytes = await page.request.get(
      `${uploadPath(document)}/${first.slug}/versions/${version}`
    );
    await expect(bytes).toBeOK();
    expect((await bytes.body()).toString("base64")).toBe(base64);
  }

  const noUploads = await holdPosts(page, `**${uploadPath(document)}`);
  await moveToParagraph(red, paragraph(page, "Move here."));
  const movedText = `First here.\n\nSecond${v2} here.\n\n${v1}\n\nMove here.\n\nPlain here.\n`;
  await expectSaved(page, document, movedText);

  await placeCaret(page, "after", "Plain");
  await paste(page, { html: "", text: "-text" });
  await expectSaved(page, document, movedText.replace("Plain here.", "Plain-text here."));
  expect(noUploads.posts()).toBe(0);
});

const original = "catXhat\n";
const pendingName = `Uploading ${shot.name}`;
const uploading = (page: Page) => page.getByRole("status").filter({ hasText: "Uploading file…" });
const pendingPicture = (page: Page) =>
  documentEditor(page).getByRole("img", { name: pendingName, exact: true });

async function pastePending(page: Page) {
  await placeCaret(page, "after", "catXha");
  await pasteFiles(documentEditor(page), [shot]);
  await expect(pendingPicture(page)).toBeVisible();
  await expect(pendingPicture(page)).toHaveAttribute("data-dispatch-pending-picture", "");
  await expect(uploading(page)).toBeVisible();
}

async function savedPending(page: Page, document: SeededDocument) {
  const line = new RegExp(`^catXha!\\[shot\\.png\\]\\(${pendingSource.source}\\)t\\n$`, "u");
  return expectSaved(page, document, line);
}

async function openPendingSpec(page: Page, text = original) {
  const document = await spec.seed(text);
  await openSpec(page, document.owner.issue, "catXhat");
  return {
    document,
    path: uploadPath(document),
    uploads: await holdUploads(page, uploadPath(document)),
  };
}

async function removePendingWithBackspace(page: Page) {
  await placeCaret(page, "before", "catXha");
  // Start from the paragraph end: the first `t` is before the picture.
  await page.keyboard.press("End");
  await page.keyboard.press("ArrowLeft");
  // ProseMirror reads a caret move on the selectionchange after it, as a person's pause before
  // the next key lets the browser fire it. Before that read, Backspace beside the picture runs the
  // browser's own delete, which removes the other reader's caret label instead of the picture.
  await documentEditor(page).evaluate(() => document.dispatchEvent(new Event("selectionchange")));
  await page.keyboard.press("Backspace");
  await expect(pendingPicture(page)).toHaveCount(0);
}

// SLOW(>=2s): paste a spreadsheet clipboard and read the stored table and issue artifacts.
test("office paste: a 2x2 HTML table beside a PNG stores the cells without uploading", async ({
  page,
}) => {
  const document = await spec.seed("Before\n\nReplace\n\nAfter\n");
  await openSpec(page, document.owner.issue, "Replace");
  const before = (await artifacts(page, document)).map(({ id }) => id).sort();
  const uploads = await holdUploads(page, uploadPath(document));
  await selectTextIn(page, paragraph(page, "Replace"), "Replace");
  await pasteFiles(documentEditor(page), [shot], {
    html: "<table><tr><td>A1</td><td>B1</td></tr><tr><td>A2</td><td>B2</td></tr></table>",
  });
  const table = documentEditor(page).locator("table");
  await expect(table).toHaveCount(1);
  await expect(table.locator("tr").nth(0).locator("th, td")).toHaveText(["A1", "B1"]);
  await expect(table.locator("tr").nth(1).locator("th, td")).toHaveText(["A2", "B2"]);
  await expectSaved(
    page,
    document,
    "Before\n\n| A1 | B1 |\n| :--- | :--- |\n| A2 | B2 |\n\nAfter\n"
  );
  await expect(documentEditor(page).getByRole("img")).toHaveCount(0);
  expect(uploads.posts()).toBe(0);
  expect((await artifacts(page, document)).map(({ id }) => id).sort()).toEqual(before);
});

// SLOW(>=2s): paste Word body text and read the saved document and unchanged issue artifacts.
test("office paste: an Office body paragraph beside a PNG stores text without uploading", async ({
  page,
}) => {
  const document = await spec.seed("Before\n\nReplace\n\nAfter\n");
  await openSpec(page, document.owner.issue, "Replace");
  const before = (await artifacts(page, document)).map(({ id }) => id).sort();
  const uploads = await holdUploads(page, uploadPath(document));
  await selectTextIn(page, paragraph(page, "Replace"), "Replace");
  await pasteFiles(documentEditor(page), [shot], {
    html: `<html xmlns:o="urn:schemas-microsoft-com:office:office"><head>
      <meta name="Generator" content="Microsoft Word">
      <style>p.MsoNormal { margin: 0; }</style>
    </head><body><p class="MsoNormal">Office paragraph.</p></body></html>`,
  });
  await expectSaved(page, document, "Before\n\nOffice paragraph.\n\nAfter\n");
  await expect(paragraph(page, "Office paragraph.")).toBeVisible();
  await expect(documentEditor(page).getByRole("img")).toHaveCount(0);
  expect(uploads.posts()).toBe(0);
  expect((await artifacts(page, document)).map(({ id }) => id).sort()).toEqual(before);
});

// SLOW(>=2s): hold the Word image upload, read its pending version, then store the image and edit.
test("office paste: an image-only whitespace body uploads the PNG despite Office header text", async ({
  page,
}) => {
  const { document, uploads } = await openPendingSpec(page);
  const before = (await artifacts(page, document)).map(({ id }) => id).sort();
  await placeCaret(page, "after", "catXha");
  await pasteFiles(documentEditor(page), [shot], {
    html: `<html xmlns:o="urn:schemas-microsoft-com:office:office"><head>
      <title>Office clipboard metadata</title>
      <meta name="Generator" content="Microsoft Word">
      <style>p.MsoNormal { margin: 0; }</style>
    </head><body> \n<p class="MsoNormal">&nbsp;<img src="file:///clipboard.png"> \t</p>\n </body></html>`,
  });
  await expect(pendingPicture(page)).toBeVisible();
  await expect(pendingPicture(page)).toHaveAttribute("data-dispatch-pending-picture", "");
  await expect(uploading(page)).toBeVisible();
  await expect.poll(uploads.posts).toBe(1);
  const pending = await savedPending(page, document);
  expect(pending).not.toContain("dispatch://");
  expect((await artifacts(page, document)).map(({ id }) => id).sort()).toEqual(before);
  uploads.release(1);
  const pic = await uploaded(page, document, shot);
  await expectSaved(page, document, `catXha${syntax(shot, address(document, pic.slug, 1))}t\n`);
  await expect(pendingPicture(page)).toHaveCount(0);
  await expectPixels(page, document, shot, pic.slug, 1);
  expect(uploads.posts()).toBe(1);
  expect((await artifacts(page, document)).map(({ id }) => id).sort()).toEqual(
    [...before, pic.id].sort()
  );
});

// SLOW(>=2s): two browsers share live edits; one also opens the version saved during the upload.
test("pending picture: follows a peer's split and edit and draws in a saved version", async ({
  page,
  browser,
}) => {
  const { document, uploads } = await openPendingSpec(page);
  await withPeer(browser, async (peer) => {
    await openSpec(peer, document.owner.issue, "catXhat");
    await pastePending(page);
    await expect.poll(uploads.posts).toBe(1);
    await expect(pendingPicture(peer)).toBeVisible(withinFive);
    const pending = await savedPending(page, document);
    expect(pending).not.toContain("dispatch://");
    const numbered = await latestVersion(document.id);
    await pickVersion(peer, numbered);
    const past = peer.getByTestId("version-view").getByRole("img", { name: pendingName });
    await expect(past).toBeVisible();
    await expect(past).toHaveAttribute("data-dispatch-pending-picture", "");
    await expect(past.locator("img")).toHaveCount(0);
    await openSpec(peer, document.owner.issue, "catXha");

    await selectTextIn(
      peer,
      documentEditor(peer)
        .locator("p")
        .filter({ has: peer.getByRole("img", { name: pendingName, exact: true }) }),
      "catX"
    );
    await paste(peer, { html: "<p>bat</p><p>X</p>", text: "bat\nX" });
    await expect(paragraph(page, "bat")).toBeVisible(withinFive);
    await placeCaret(page, "before", "bat");
    await page.keyboard.type("Z");
    // The peer's paragraph also contains the uploader's cursor label; read the saved text.
    await expectSaved(page, document, pending.replace("catXha", "Zbat\n\nXha"));
    uploads.release(1);
    const pic = await uploaded(page, document, shot);
    await expectSaved(
      page,
      document,
      `Zbat\n\nXha${syntax(shot, address(document, pic.slug, 1))}t\n`
    );
  });
});

// SLOW(>=2s): two browsers hold one upload; the peer reads it live and in a saved version, then stored.
test("pending picture: each reader sees the words Uploading shot.png… in the editor and a saved version", async ({
  page,
  browser,
}) => {
  const words = `${pendingName}…`;
  // Found by its mark rather than by its name, so that the name is read below, not assumed.
  const mark = "[data-dispatch-pending-picture]";
  const readsWords = async (picture: Locator) => {
    await expect(picture).toHaveText(words, { useInnerText: true });
    await expect(picture).toHaveAccessibleName(pendingName);
  };
  const { document, uploads } = await openPendingSpec(page);
  await withPeer(browser, async (peer) => {
    const live = documentEditor(peer).locator(mark);
    const past = peer.getByTestId("version-view").locator(mark);
    await openSpec(peer, document.owner.issue, "catXhat");
    await pastePending(page);
    await readsWords(documentEditor(page).locator(mark));
    await expect.poll(uploads.posts).toBe(1);
    await expect(live).toBeVisible(withinFive);
    await readsWords(live);
    await savedPending(page, document);
    const numbered = await latestVersion(document.id);
    await pickVersion(peer, numbered);
    await readsWords(past);
    await openSpec(peer, document.owner.issue, "catXha");
    // The words are in the current editor until the release, so their absence below can fail.
    await readsWords(live);

    uploads.release(1);
    const pic = await uploaded(page, document, shot);
    // expectPixels finds the stored picture in the peer's editor, where the absence is read.
    await expectPixels(peer, document, shot, pic.slug, 1);
    await expect(documentEditor(peer)).not.toContainText("Uploading", { useInnerText: true });
    await pickVersion(peer, numbered);
    await readsWords(past);
  });
});

// SLOW(>=2s): save two pending states and the removal in between before releasing the retry.
test("pending picture: a 413 removes it and Retry puts it back at the same place", async ({
  page,
}) => {
  const { document, uploads } = await openPendingSpec(page);
  await pastePending(page);
  await expect.poll(uploads.posts).toBe(1);
  const pending = await savedPending(page, document);
  const reason = "The picture exceeds the allowed file size.";
  uploads.release(1, { status: 413, code: "FILE_TOO_LARGE", error: reason });
  await expect(page.getByText(reason, { exact: true })).toBeVisible();
  await expect(pendingPicture(page)).toHaveCount(0);
  await expectSaved(page, document, original);

  await page.getByRole("button", { name: "Retry", exact: true }).click();
  await expect(pendingPicture(page)).toBeVisible();
  await expect.poll(uploads.posts).toBe(2);
  expect(await savedPending(page, document)).toBe(pending);
  const [first, retry] = uploads.keys();
  expect(first).toBeTruthy();
  expect(retry).toBeTruthy();
  expect(retry).not.toBe(first);
  uploads.release(2);
  const pic = await uploaded(page, document, shot);
  await expectSaved(page, document, `catXha${syntax(shot, address(document, pic.slug, 1))}t\n`);
});

for (const removal of ["peer deletion", "Undo"] as const) {
  // SLOW(>=2s): a second reader sees the pending node and its removal before the upload ends.
  test(`pending picture: ${removal} removes it and settlement does not put it back`, async ({
    page,
    browser,
  }) => {
    const { document, uploads } = await openPendingSpec(page);
    await withPeer(browser, async (peer) => {
      await openSpec(peer, document.owner.issue, "catXhat");
      await pastePending(page);
      await expect.poll(uploads.posts).toBe(1);
      await expect(pendingPicture(peer)).toBeVisible(withinFive);
      await savedPending(page, document);
      if (removal === "peer deletion") await removePendingWithBackspace(peer);
      else await page.keyboard.press("ControlOrMeta+z");
      await expect(pendingPicture(page)).toHaveCount(0, withinFive);
      await expect(pendingPicture(peer)).toHaveCount(0, withinFive);
      await expectSaved(page, document, original);
      uploads.release(1);
      await uploaded(page, document, shot);
      await expect(uploading(page)).toHaveCount(0);
      await expect(documentEditor(page).getByRole("img")).toHaveCount(0);
      await expectSaved(page, document, original);
    });
  });
}

// SLOW(>=2s): reload with a request held, wait for the same key to be sent again, then save a peer's deletion.
test("pending picture: survives a reload for the other reader to delete", async ({
  page,
  browser,
}) => {
  const { document, path, uploads } = await openPendingSpec(page);
  await withPeer(browser, async (peer) => {
    await openSpec(peer, document.owner.issue, "catXhat");
    await pastePending(page);
    await expect.poll(uploads.posts).toBe(1);
    const pending = await savedPending(page, document);
    await expect(pendingPicture(peer)).toBeVisible(withinFive);
    page.on("dialog", (dialog) => dialog.accept());
    await page.reload();
    const answer = answeredPost(page, path, 201);
    await expect.poll(uploads.posts, { timeout: 20_000 }).toBe(2);
    expect(uploads.keys()[0]).toBeTruthy();
    expect(uploads.keys()[1]).toBe(uploads.keys()[0]);
    uploads.release(1, "abort");
    uploads.release(2);
    await answer;
    await uploaded(page, document, shot);
    await expectSaved(page, document, pending);
    await expect(pendingPicture(peer)).toBeVisible(withinFive);
    await removePendingWithBackspace(peer);
    await expectSaved(page, document, original);
  });
});

// SLOW(>=2s): close the issue with an upload held, read its real refusal and exercise the read-only editor.
test("pending picture: closing the issue keeps it and the closed spec accepts no files", async ({
  page,
}) => {
  const tail = "\n\nDrop here.\n";
  const { document, path, uploads } = await openPendingSpec(page, `catXhat${tail}`);
  await pastePending(page);
  await expect.poll(uploads.posts).toBe(1);
  const pending = await expectSaved(page, document, pendingSource);
  await patchIssue(document.owner.issue, { status: "done" });
  const editor = documentEditor(page);
  await expect(editor).toHaveAttribute("contenteditable", "false");
  const refused = answeredPost(page, path, 409);
  uploads.release(1);
  const { code: refusal, error } = (await (await refused).json()) as {
    code: string;
    error: string;
  };
  expect(refusal).toBe("ISSUE_CLOSED");
  await expect(page.getByText(error, { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "Retry", exact: true })).toHaveCount(0);
  await expectSaved(page, document, pending);

  await pasteFiles(editor, [shot]);
  await dropFilesAt(page, await pointInText(paragraph(page, "Drop here."), 4), [photo]);
  await editor.press("/");
  await expect(insertButton(page)).toHaveCount(0);
  await expect(page.getByRole("menu", { name: "Insert" })).toHaveCount(0);
  // An absence window: an accepted file could start a POST after the event handler returns.
  await page.waitForTimeout(1_000);
  expect(await savedDocument(page, document)).toBe(pending);
  expect(uploads.posts()).toBe(1);
});

// SLOW(>=2s): a second editor copies and moves the uploading node before both copies settle.
test("pending picture: a pasted copy settles to the same version without a title", async ({
  page,
  browser,
}) => {
  const { document, uploads } = await openPendingSpec(
    page,
    `${original}\nCopy here.\n\nMove here.\n`
  );
  await withPeer(browser, async (peer) => {
    await openSpec(peer, document.owner.issue, "catXhat");
    const peerUploads = await holdPosts(peer, `**${uploadPath(document)}`);
    await pastePending(page);
    await expect.poll(uploads.posts).toBe(1);
    await expect(pendingPicture(peer)).toBeVisible(withinFive);
    await pendingPicture(peer).click();
    const clipboard = await copy(peer);
    expect(clipboard.html).toMatch(pendingSource);
    await placeCaret(peer, "after", "Copy");
    await paste(peer, clipboard);
    await expect(pendingPicture(page)).toHaveCount(2, withinFive);
    await moveToParagraph(pendingPicture(peer).first(), paragraph(peer, "Move here."));
    await expect(paragraph(page, "catXhat")).toBeVisible(withinFive);
    await expect(pendingPicture(page)).toHaveCount(2, withinFive);
    uploads.release(1);
    const pic = await uploaded(page, document, shot);
    const line = syntax(shot, address(document, pic.slug, 1));
    await expectSaved(page, document, `${original}\nCopy${line} here.\n\n${line}\n\nMove here.\n`);
    expect(uploads.posts()).toBe(1);
    expect(peerUploads.posts()).toBe(0);
  });
});

// SLOW(>=2s): Dispatch stores the upload, the browser loses its answer, and the write store retries.
test("pending picture: a lost answer replays under one key and stores one version", async ({
  page,
}) => {
  const { document, path, uploads } = await openPendingSpec(page);
  await pastePending(page);
  await expect.poll(uploads.posts).toBe(1);
  await savedPending(page, document);
  const replayed = answeredPost(page, path, 201);
  uploads.release(1, "lose answer");
  expect(await (await replayed).headerValue("idempotency-replayed")).toBe("?1");
  const pic = await uploaded(page, document, shot);
  await expectSaved(page, document, `catXha${syntax(shot, address(document, pic.slug, 1))}t\n`);
  expect(uploads.keys()).toEqual([expect.any(String), uploads.keys()[0]]);
  expect((await getArtifact(pic.id)).versions?.map(({ number }) => number)).toEqual([1]);
});
