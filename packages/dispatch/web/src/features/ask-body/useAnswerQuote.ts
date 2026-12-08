import { hashKey, type MutationKey } from "@tanstack/react-query";
import { type RefObject, useMemo } from "react";

import type { MentionFieldHandle } from "../conversation/MentionField";
import { placeInView } from "../doc/readers-place";
import type { AskAnswerForm } from "../inbox/useAskAnswerForm";
import {
  useFieldTextarea,
  useQuoteIntake,
  useQuotePlacement,
  useQuoteTarget,
  withQuote,
} from "../threads/quote-reply";

/**
 * Quote reply into the ask body's answer box (`threads/quote-reply.ts`): the selected words go
 * into the box, and the cursor waits on the empty line under them once the box holds them
 * (`useQuotePlacement`). The button that sends the answer comes into view with the box, where the
 * page has room.
 *
 * The body that holds an answer box - an open question's, and an answered one's while the reader
 * changes the answer - quotes into that box, from the question and the options, but not while its
 * answer or question back is out (`takesAnswer`, `answerTakesQuote` in `AskBody.tsx`); a decision
 * block's body, like every other text inside a document, offers no Quote reply. Define is the
 * body's own words' alone, never the document words an anchored ask quotes (`define`). A quote
 * of a text the caller draws around the body - a reply in its thread - is handed to the answer
 * box by name (`name`, `AskBodyProps.quote`): at once where it is mounted, or as it mounts.
 */
export function useAnswerQuote({
  actionsRef,
  answerFieldRef,
  define,
  form,
  name,
  root,
  takesAnswer,
}: {
  /** The answer's actions, which come into view with the box. */
  actionsRef: RefObject<HTMLElement | null>;
  answerFieldRef: RefObject<MentionFieldHandle | null>;
  /** Returns the runner that opens Define on the words selected in the question or options, or
   *  undefined when Define does not take the selection (`QuoteTarget.define`). */
  define: () => (() => void) | undefined;
  form: AskAnswerForm;
  /** The name a quote for the answer box is handed under (`quoteInto`), where the caller names
   *  one. */
  name: MutationKey | undefined;
  /** The body's root, which holds the question and the options. */
  root: Element | null;
  takesAnswer: boolean;
}): void {
  const { answerText, setAnswerText, setQuestionChoice } = form;
  const placeQuote = useQuotePlacement(useFieldTextarea(answerFieldRef), answerText, () =>
    actionsRef.current === null ? undefined : placeInView(actionsRef.current, { block: "nearest" })
  );
  const quoteIntoAnswer = (blocks: readonly string[]) => {
    const quoted = withQuote(answerText, blocks);
    if (quoted === null) return;
    setQuestionChoice(false);
    setAnswerText(quoted.text);
    placeQuote(quoted);
  };
  const rootRef = useMemo(() => ({ current: root }), [root]);
  useQuoteTarget(rootRef, takesAnswer ? { define, quote: quoteIntoAnswer } : null);
  useQuoteIntake(name === undefined ? undefined : hashKey(name), (blocks) => {
    if (takesAnswer) quoteIntoAnswer(blocks);
  });
}
