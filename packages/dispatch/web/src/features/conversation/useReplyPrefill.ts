import { type RefObject, useEffect } from "react";

import { quoteWaiting } from "../threads/quote-reply";
import { type Draft, prefillMentions, replyPrefill, type SeededMention } from "./composer-draft";
import type { ReplyTarget } from "./composer-model";
import type { MentionFieldHandle } from "./MentionField";

interface ReplyPrefillInput {
  /** The composer's send by name, which a Quote reply names (`quoteWaiting`). */
  readonly composerName: string | undefined;
  readonly field: RefObject<MentionFieldHandle | null>;
  readonly holdsSend: boolean;
  readonly mountedHeldRef: RefObject<boolean>;
  readonly outlined: boolean;
  readonly prefilledRef: RefObject<string | undefined>;
  readonly previousBody: RefObject<string>;
  readonly previousReplyRef: RefObject<string | undefined>;
  readonly replaceDraft: (draft: Draft) => void;
  readonly replySeedsRef: RefObject<readonly SeededMention[]>;
  readonly replyTo: ReplyTarget | null;
  readonly standing: boolean;
}

export function useReplyPrefill({
  composerName,
  field,
  holdsSend,
  mountedHeldRef,
  outlined,
  prefilledRef,
  previousBody,
  previousReplyRef,
  replaceDraft,
  replySeedsRef,
  replyTo,
  standing,
}: ReplyPrefillInput): void {
  useEffect(() => {
    // A mount or arrival that took a kept draft leaves it alone (`shown` in `useKeptDrafts`).
    // A held send, out or refused, also keeps its draft; a refused send stays at its address
    // when the host moves the composer. Only a new reply without either draft gets a prefill.
    const tookHeldDraft = mountedHeldRef.current;
    mountedHeldRef.current = false;
    if (replyTo === null) {
      previousReplyRef.current = undefined;
      return;
    }
    if (previousReplyRef.current === replyTo.id) return;
    const movedFrom = previousReplyRef.current;
    previousReplyRef.current = replyTo.id;
    // A standing box never takes the focus for its own target: nobody asked for it, and the
    // Inbox column mounts one for every row the reader steps onto.
    const takeFocus = () => {
      if (!standing) field.current?.textarea()?.focus();
    };
    // A Quote reply that names this reply over what the reader has written keeps that too: its
    // quote goes at the end of it (`useQuoteIntake`, after this hook).
    if (
      tookHeldDraft ||
      holdsSend ||
      (quoteWaiting(composerName) && previousBody.current.trim() !== "")
    ) {
      takeFocus();
      return;
    }
    // A standing box's draft is its thread's (`unsentName` in `useKeptDrafts`), not one message's:
    // a newer message the host moves the box onto leaves what the reader wrote in the field, where
    // the prefill would write over it.
    const written = previousBody.current;
    if (
      standing &&
      movedFrom !== undefined &&
      written.trim() !== "" &&
      written !== prefilledRef.current
    ) {
      return;
    }
    const prefill = replyPrefill(replyTo);
    // The issue page's line remembers the very mentions the prefill writes (`prefillMentions`),
    // so the reader's own end of the reply takes out those and no others.
    if (outlined) replySeedsRef.current = prefillMentions(replyTo);
    prefilledRef.current = prefill.body;
    replaceDraft(prefill);
    takeFocus();
  }, [
    composerName,
    field,
    holdsSend,
    mountedHeldRef,
    outlined,
    prefilledRef,
    previousBody,
    previousReplyRef,
    replaceDraft,
    replySeedsRef,
    replyTo,
    standing,
  ]);
}
