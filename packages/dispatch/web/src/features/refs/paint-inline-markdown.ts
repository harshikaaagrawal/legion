import type { ProseMirrorNode } from "@legion/proof-editor/display";
import type { PaintMarkdown } from "./useRenderedMarkdown";

/** Plain runs can share one text node without losing any inline marks. */
function unmarkedText(node: ProseMirrorNode): string | undefined {
  let text = "";
  for (let child = 0; child < node.content.childCount; child += 1) {
    const inline = node.content.child(child);
    if (!inline.isText || inline.marks.length > 0) return undefined;
    text += inline.text ?? "";
  }
  return text;
}

/** Both compact readers keep every block's marks. Code remains literal, never linkifiable.
 * Coalesce plain runs so a long list does not create thousands of nodes for a short preview. */
export const paintInlineMarkdown: PaintMarkdown = (element, parsed, serializer) => {
  element.replaceChildren();
  let first = true;
  let plain = "";
  const putThePlainWordsIn = (): void => {
    if (plain !== "") {
      element.appendChild(document.createTextNode(plain));
      plain = "";
    }
  };
  parsed.descendants((node) => {
    if (!node.isTextblock) return true;
    if (node.content.size === 0) return false;
    if (!first) plain += " ";
    first = false;
    const isCode = node.type.spec.code === true;
    const words = isCode ? undefined : unmarkedText(node);
    if (words !== undefined) {
      plain += words;
      return false;
    }
    putThePlainWordsIn();
    const content = serializer.serializeFragment(node.content);
    if (isCode) {
      const code = document.createElement("code");
      const language = node.attrs.language;
      if (typeof language === "string" && language.length > 0) code.dataset.language = language;
      code.appendChild(content);
      element.appendChild(code);
    } else {
      element.appendChild(content);
    }
    return false;
  });
  putThePlainWordsIn();
  for (const br of element.querySelectorAll("br")) {
    br.replaceWith(document.createTextNode(" "));
  }
};
