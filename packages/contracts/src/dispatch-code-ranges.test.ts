import { expect, test } from "bun:test";

import { DISPATCH_CODE_RANGES } from "./dispatch-code-ranges";

test("the Go reader's code range table is the same table", async () => {
  // `packages/envoy/internal/dispatch/text` cannot import TypeScript, so it walks a JSON copy.
  // Regenerate it from here rather than editing it:
  //   bun -e 'import {DISPATCH_CODE_RANGES as t} from "@legion/contracts";
  //           console.log(JSON.stringify(t, null, 2))' > <that file>
  const path = new URL(
    "../../envoy/internal/dispatch/text/testdata/dispatch-code-ranges.json",
    import.meta.url
  );
  expect(JSON.parse(await Bun.file(path).text())).toEqual([...DISPATCH_CODE_RANGES]);
});
