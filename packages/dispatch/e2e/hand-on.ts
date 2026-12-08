import type { Locator } from "@playwright/test";

import { pressMenuItem } from "./ask-card";

/**
 * Hands the question `card` draws over to `login`, as a reader does: Hand this question to… in
 * the menu of the card's split button, and the person in the picker that opens
 * over the page (`components/PeoplePicker.tsx`), which reads the people only once it is open.
 * Naming the assignee of the ask's own issue is how a reader hands it back.
 */
export async function handTo(card: Locator, login: string): Promise<void> {
  await pressMenuItem(card, "hand-on");
  await card
    .page()
    .getByRole("dialog", { name: "Hand this question to" })
    .locator(`[data-ask-hand-on-person="${login}"]`)
    .click();
}
