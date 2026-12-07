/**
 * The server serves each block's count from the comments and asks it stored on that block.
 * It opens the document rooms both issue pages use to draw those marks beside the text.
 *
 * @stack real the server stores each block's comments and asks and serves their counts to the
 * live document editor on both issue pages
 */

import { blockNodeId } from "../web/src/features/issue-page/statement-rules";
import { createAsk, createComment, createIssue, createProject, getArtifact } from "./api";
import { gotoIssue, viewportAt } from "./issue-page";
import { expectOpeningLanded, focusRow } from "./issue-page-g";
import type { Box } from "./layout";
import { settledValue } from "./settled";
import { expect, type Locator, type Page, test } from "./test";
import { asUser } from "./users";

const WIDTHS = [1920, 1440, 1280, 1024, 390] as const;
const BLOCKS = [
  { count: 1, id: "rhythm", quote: "The lantern flashes once at the start of a turn." },
  { count: 9, id: "color", quote: "The lantern shines blue in the practice round." },
  { count: 10, id: "pause", quote: "The lantern goes dark between turns.", withAsk: true },
  { count: 99, id: "end", quote: "The lantern flashes twice at the end of the game." },
];
const TOUCH_TARGET = 44;
const CENTER_TOLERANCE = 1;

interface SeededCountMarks {
  key: string;
  marks: { blockId: string; text: string }[];
  slug: string;
}

const SURFACES: readonly {
  name: string;
  open: (page: Page, seed: SeededCountMarks) => Promise<Locator>;
}[] = [
  {
    name: "today's page",
    open: async (page, { key }) => {
      await page.goto(`/issues/${key}/spec`);
      return page.getByRole("article", { exact: true, name: "Document" });
    },
  },
  {
    name: "new page",
    open: async (page, { key, slug }) => {
      await gotoIssue(page, `/issues/${key}/conversation?issue_page=new`);
      await expectOpeningLanded(page);
      const row = await focusRow(page, blockNodeId(slug, BLOCKS[0].id));
      await page.keyboard.press("Enter");
      return row.locator("[data-editor-box]");
    },
  },
];

async function seedCountMarks(): Promise<SeededCountMarks> {
  const project = await createProject({ key: "LAMP", name: "Lantern game" });
  const issue = await createIssue({
    project: project.key,
    spec: BLOCKS.map(({ id, quote }) => `:::requirement{#${id}}\n${quote}\n:::\n`).join("\n"),
    title: "Lantern rules",
  });
  const marks = [];
  for (const { count, quote, withAsk } of BLOCKS) {
    const anchor = { artifact: "spec", quote };
    const first = await createComment(issue.key, {
      anchor,
      body: "We tried this with a paper lantern.",
    });
    const blockId = first.anchor?.block_id;
    if (!blockId) throw new Error(`The first comment on "${quote}" has no block anchor.`);
    // A quote anchors to the paragraph inside the statement, not to the statement's id.
    marks.push({ blockId, text: String(count) });
    if (withAsk) {
      const ask = await createAsk(issue.key, { anchor, question: "Does a pause end the turn?" });
      expect(ask.anchor?.block_id, "The ask and comments must count toward the same block.").toBe(
        blockId
      );
    }
    // Each anchor changes the same document room, so let each write finish before the next.
    for (let written = withAsk ? 2 : 1; written < count; written++) {
      await createComment(issue.key, {
        anchor,
        body: `Lantern trial ${written}: the signal was clear.`,
      });
    }
  }
  expect(new Set(marks.map(({ blockId }) => blockId)).size, "Distinct blocks were seeded.").toBe(
    BLOCKS.length
  );
  const { slug } = await getArtifact(issue.primary_artifact_id);
  return { key: issue.key, marks, slug };
}

interface MarkReading {
  coarse: boolean;
  width: number;
  marks: {
    blockId: string | null;
    buttonBox: Box;
    text: string | undefined;
    textBox: Box | null;
    circle: boolean;
    fill: string;
    background: string;
  }[];
}

async function readMarks(marks: Locator): Promise<MarkReading> {
  return marks.evaluateAll(async (buttons) => {
    await document.fonts.ready;
    type Color = readonly [number, number, number, number];
    // Canvas gives both computed rgb() and oklch() colors the same sRGB representation.
    const canvas = document.createElement("canvas");
    canvas.width = canvas.height = 1;
    const pixel = canvas.getContext("2d", { willReadFrequently: true });
    if (!pixel) throw new Error("The browser did not provide a 2D canvas to read colors.");
    const rgba = (color: string): Color => {
      pixel.clearRect(0, 0, 1, 1);
      pixel.fillStyle = "transparent";
      pixel.fillStyle = color;
      pixel.fillRect(0, 0, 1, 1);
      const [red = 0, green = 0, blue = 0, alpha = 0] = pixel.getImageData(0, 0, 1, 1).data;
      return [red, green, blue, alpha / 255];
    };
    const over = ([red, green, blue, alpha]: Color, under: Color): Color => [
      red * alpha + under[0] * (1 - alpha),
      green * alpha + under[1] * (1 - alpha),
      blue * alpha + under[2] * (1 - alpha),
      1,
    ];
    const probe = document.body.appendChild(document.createElement("div"));
    probe.style.backgroundColor = "Canvas";
    const canvasColor = rgba(getComputedStyle(probe).backgroundColor);
    probe.remove();
    const behind = (parent: Element | null): Color => {
      const layers: Color[] = [];
      for (let at = parent; at !== null; at = at.parentElement) {
        const layer = rgba(getComputedStyle(at).backgroundColor);
        if (layer[3] === 0) continue;
        layers.push(layer);
        if (layer[3] === 1) break;
      }
      return layers.reduceRight((under, layer) => over(layer, under), canvasColor);
    };
    const differs = ([red, green, blue]: Color, [r, g, b]: Color) =>
      Math.round(red) !== Math.round(r) ||
      Math.round(green) !== Math.round(g) ||
      Math.round(blue) !== Math.round(b);
    const box = ({ x, y, width, height }: DOMRect) => ({ x, y, width, height });
    const range = document.createRange();
    return {
      coarse: matchMedia("(any-pointer: coarse)").matches,
      width: window.innerWidth,
      marks: buttons.map((button) => {
        const style = getComputedStyle(button);
        const background = behind(button.parentElement);
        const fill = over(rgba(style.backgroundColor), background);
        const ring = ["top", "right", "bottom", "left"].every((side) => {
          const border = style.getPropertyValue(`border-${side}-style`);
          return (
            Number.parseFloat(style.getPropertyValue(`border-${side}-width`)) >= 1 &&
            border !== "none" &&
            border !== "hidden" &&
            differs(
              over(rgba(style.getPropertyValue(`border-${side}-color`)), background),
              background
            )
          );
        });
        const node = document.createTreeWalker(button, NodeFilter.SHOW_TEXT).nextNode();
        if (node !== null) range.selectNodeContents(node);
        return {
          blockId: button.getAttribute("data-block-references"),
          buttonBox: box(button.getBoundingClientRect()),
          text: button.textContent?.trim(),
          textBox: node === null ? null : box(range.getBoundingClientRect()),
          circle: ring || differs(fill, background),
          fill: fill.map(Math.round).join(","),
          background: background.map(Math.round).join(","),
        };
      }),
    };
  });
}

function describeBox(box: Box): string {
  return `(${box.x.toFixed(2)},${box.y.toFixed(2)} ${box.width.toFixed(2)}×${box.height.toFixed(2)})`;
}

function markFaults(read: MarkReading, hasTouch: boolean, width: number): string[] {
  const faults: string[] = [];
  if (read.coarse !== hasTouch || read.width !== width) {
    faults.push(`Read viewport ${read.width} px, coarse pointer ${read.coarse}.`);
  }
  for (const { background, buttonBox, circle, fill, text, textBox } of read.marks) {
    const where = `count ${text || "(missing)"}: button ${describeBox(buttonBox)}, text ${textBox === null ? "(no box)" : describeBox(textBox)}`;
    if (
      textBox === null ||
      textBox.width === 0 ||
      textBox.height === 0 ||
      textBox.x < buttonBox.x ||
      textBox.y < buttonBox.y ||
      textBox.x + textBox.width > buttonBox.x + buttonBox.width ||
      textBox.y + textBox.height > buttonBox.y + buttonBox.height
    ) {
      faults.push(`${where}: number is not wholly inside the button.`);
    }
    if (textBox !== null) {
      const dx = textBox.x + textBox.width / 2 - (buttonBox.x + buttonBox.width / 2);
      const dy = textBox.y + textBox.height / 2 - (buttonBox.y + buttonBox.height / 2);
      if (Math.hypot(dx, dy) > CENTER_TOLERANCE) {
        faults.push(
          `${where}: the number's centre is more than ${CENTER_TOLERANCE} px from the circle's (dx=${dx.toFixed(2)}, dy=${dy.toFixed(2)}).`
        );
      }
    }
    if (hasTouch && (buttonBox.width < TOUCH_TARGET || buttonBox.height < TOUCH_TARGET)) {
      faults.push(`${where}: touch target is smaller than ${TOUCH_TARGET}×${TOUCH_TARGET} px.`);
    }
    if (!circle) {
      faults.push(
        `${where}: circle is not drawn (fill ${fill}, ancestor ${background}, no contrasting ring).`
      );
    }
  }
  return faults;
}

// On the new page the mark's pane fill matches the row card behind it, so only its ring draws
// the circle.
// SLOW(>=2s): Stores the anchored comments and ask, then opens both pages with a mouse and by touch.
test("c-mark: block reference counts draw whole and centred inside their circles", async ({
  browser,
}) => {
  const seeded = await seedCountMarks();
  for (const hasTouch of [false, true]) {
    const context = await asUser(browser, "alice", { hasTouch });
    try {
      const page = await context.newPage();
      for (const surface of SURFACES) {
        await page.setViewportSize(viewportAt(WIDTHS[0]));
        const scope = await surface.open(page, seeded);
        const marks = scope
          .getByRole("complementary", { exact: true, name: "Block references" })
          .locator("button[data-block-references]");
        for (const width of WIDTHS) {
          await page.setViewportSize(viewportAt(width));
          const at = `${surface.name}, ${hasTouch ? "touch" : "mouse"}, ${width} px`;
          await expect
            .soft(marks.filter({ visible: true }), `${at}: visible count marks`)
            .toHaveCount(BLOCKS.length);
          const read = await settledValue(`${at}: count marks`, () => readMarks(marks));
          expect
            .soft(
              read.marks.map(({ blockId, text }) => ({ blockId, text })),
              `${at}: seeded marks`
            )
            .toEqual(expect.arrayContaining(seeded.marks));
          expect.soft(read.marks, `${at}: total count marks`).toHaveLength(BLOCKS.length);
          expect.soft(markFaults(read, hasTouch, width), at).toEqual([]);
        }
      }
    } finally {
      await context.close();
    }
  }
});
