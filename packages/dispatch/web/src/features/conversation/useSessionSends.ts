import type { MessageDeliveryMode } from "@legion/contracts";
import type { MutationKey } from "@tanstack/react-query";

import type { AgentMessageSource } from "../../api/client";
import { beginNamedPress, recordSendPress, registerNamedWrite } from "../../lib/browser-timings";
import { newSendKey } from "../../lib/send-key";
import { TIMING_MARK } from "../../lib/timing-contract";
import { type HeldSend, useHeldSends, useHeldSendsTo, useSessionSendLandings } from "./held-sends";

export interface SessionSends {
  /** Every message to the session not yet landed - the live view's presses and its Agents row's -
   *  in press order, each shown as its own pending turn wherever the session is. */
  readonly pending: readonly HeldSend[];
  /** Sends `body` as written in `delivery`, under a key and a name of its own beneath `name`: each
   *  press is its own write, and it goes out behind every earlier message to the session still
   *  being tried. `singleFlight` keeps `name` as the send's address so a second press of that
   *  control is ignored until its first write settles. `messageSource` names the surface the
   *  message was sent from, which the server's line records. */
  readonly send: (
    name: MutationKey,
    body: string,
    delivery: MessageDeliveryMode,
    press?: Event,
    options?: { readonly messageSource?: AgentMessageSource; readonly singleFlight?: boolean }
  ) => void;
  /** Sends a refused message again, at the back of the session's line, as every Retry but a
   *  mounted composer's does: one body decides what those carry (`HeldSends.retry`), while a
   *  composer on screen builds its own from the fields the reader has in front of them. */
  readonly retry: (held: HeldSend) => void;
  readonly discard: (held: HeldSend) => void;
  /** Stops trying a late message once the attempt in flight settles. */
  readonly stop: (held: HeldSend) => void;
}

/** No message to any session: a thread rendered with no store behind it (a test harness). */
export const NO_SESSION_SENDS: SessionSends = {
  discard: () => {},
  pending: [],
  retry: () => {},
  send: () => {},
  stop: () => {},
};

/**
 * The messages to session `sessionId`, as every surface of that session reads and acts on them -
 * its live view and its Agents row. The session is the write's target: each message is a write of
 * its own in the app's write store, ordered on the session (`session:<id>`) in press order, a later
 * one waiting only behind an earlier one still being tried, and either surface's Retry, Discard or
 * Stop trying acts on the same write. Send is pressable whenever the box holds text (INFRA-442): a
 * press never waits on, refuses or replaces an earlier one. A message belongs to its session, not
 * to the surface that made it: leaving either leaves it being tried under its key, and both show
 * it until Dispatch answers, the reader stops it, or the reader discards its refusal. `landed`
 * runs whenever a message to the session lands while the caller is mounted.
 */
export function useSessionSends(sessionId: string, landed?: () => void): SessionSends {
  const store = useHeldSends();
  const pending = useHeldSendsTo(sessionId);
  useSessionSendLandings(sessionId, landed);
  return {
    discard: (held) => void store.discard(held.mutationKey),
    pending,
    retry: (held) => store.retry(held.mutationKey),
    send: (name, body, delivery, press, options) => {
      if (options?.singleFlight === true && store.sendingNow(name)) return;
      const sendKey = newSendKey();
      recordSendPress(sessionId, sendKey, press?.timeStamp);
      registerNamedWrite(sendKey, beginNamedPress(TIMING_MARK.liveSend, press));
      store.send(options?.singleFlight === true ? name : [...name, sendKey], {
        anchor: undefined,
        ask: { multiple: false, options: [], urgency: "med" },
        draft: { body, replacement: "" },
        edit: undefined,
        kind: "comment",
        messageSource: options?.messageSource,
        owner: { kind: "session", sessionId },
        pickedDelivery: delivery,
        plainDelivery: delivery,
        replyTo: null,
        sendKey,
      });
    },
    stop: (held) => void store.stop(held.mutationKey),
  };
}
