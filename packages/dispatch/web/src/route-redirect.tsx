import type { ReactNode } from "react";
import { Navigate } from "react-router-dom";

import type { RouteEntry } from "./route-data";

/**
 * Replace a redirect entry with its own target, so Back returns to the page before the link.
 * Every redirect shares this component; its target is written once, in ROUTES.
 */
export function RouteRedirect({ route }: { route: RouteEntry }): ReactNode {
  if (route.redirectTo === undefined) {
    throw new Error(`${route.id}: RouteRedirect requires redirectTo`);
  }
  return <Navigate replace to={route.redirectTo} />;
}
