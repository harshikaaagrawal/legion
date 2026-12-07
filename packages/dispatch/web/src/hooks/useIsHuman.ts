import { type QueryStatus, useQuery } from "@tanstack/react-query";

import { whoAmIQuery } from "../api/queries";
import type { AuthenticatedUser } from "../api/types";

type FocusRule = (query: { readonly state: { readonly status: QueryStatus } }) => "always" | false;
/** The freshness of a read that events keep fresh: `EVENT_FRESH`'s two options, by shape. */
export type EventFreshness = Readonly<{ refetchOnWindowFocus: FocusRule; staleTime: number }>;

/** Whether `principal`, the sign-in read's answer (`/auth/whoami`), is a person (`kind: "user"`),
 *  whose sign-in holds the `person` scope that the routes behind these surfaces require: false
 *  while the principal is still loading and for every other principal. */
export function isHuman(principal: Pick<AuthenticatedUser, "kind"> | undefined): boolean {
  return principal?.kind === "user";
}

/** `isHuman` over the sign-in read, so a surface waits for that read before it asks and nothing
 *  without the scope cycles on a 403. */
export function useIsHuman(options?: EventFreshness): boolean {
  return isHuman(useQuery({ ...whoAmIQuery(), ...options }).data);
}
