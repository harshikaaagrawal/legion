import type { ReactNode } from "react";

import { useInboxFillsViewport } from "./features/inbox/fills-viewport";
import { Inbox } from "./features/inbox/Inbox";
import { useDocumentTitle } from "./features/shell/useDocumentTitle";

/**
 * The Inbox page: the header line, control bar, list and the row the reader is reading (`Inbox`).
 * From the reading column's width, and below it while the reader has a row open, it fills the
 * viewport (`useInboxFillsViewport`); otherwise the page scrolls as one document.
 */
export function InboxPage(): ReactNode {
  useDocumentTitle("Inbox · Dispatch");
  const fillsViewport = useInboxFillsViewport();
  return (
    <section className={fillsViewport ? "flex min-h-0 flex-1 flex-col" : undefined}>
      <Inbox header={{ kind: "page" }} />
    </section>
  );
}
