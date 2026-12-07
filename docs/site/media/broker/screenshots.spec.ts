import { mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { signIn } from "@legion/dispatch-e2e/users";
import { expect, test } from "@playwright/test";

import { startMachineLogin, startSecretRequest, waitForOutput } from "./agent";
import { broker, dispatch, machineLoginPath, operator, printed, rigState } from "./flow";

const assets = join(dirname(fileURLToPath(import.meta.url)), "../../public/media/broker");

test("the pages a person approves broker requests on", async ({ browser }) => {
  test.setTimeout(300_000);
  const rig = rigState();
  mkdirSync(assets, { recursive: true });
  const context = await browser.newContext({
    baseURL: rig.dispatchUrl,
    deviceScaleFactor: 2,
    viewport: { height: 800, width: 1280 },
  });
  await signIn(context, operator);
  const page = await context.newPage();

  const login = await startMachineLogin(rig.agentExec);
  await page.goto(machineLoginPath);
  await dispatch.codeField(page).fill(login.code);
  await dispatch.lookUp(page).click();
  await expect(dispatch.machineLoginRecord(page)).toBeVisible();
  await page.screenshot({ path: join(assets, "machine-login.png") });
  await dispatch.approve(page).click();
  await expect(dispatch.machineLoginApproved(page)).toBeVisible();
  expect((await login.done).code).toBe(0);

  // A secret request from a session on that machine: its Inbox row, its page on the broker, its
  // approval there. The operator signs in to the broker first, as one who approved anything that
  // day has, so the row opens the page at once: the rig's issuer signs her in with no page to
  // fill in and returns her to the page.
  const request = await startSecretRequest(rig.agentExec);
  await page.goto(request.approveUrl);
  await expect(broker.signedIn(page)).toBeVisible();
  await page.goto("/");
  const row = dispatch.inboxRequest(page);
  await expect(row).toHaveAttribute("href", request.approveUrl);
  await page.screenshot({ path: join(assets, "inbox-credential-request.png") });
  await row.click();
  await expect(page).toHaveURL(request.approveUrl);
  await expect(broker.requestReason(page)).toBeVisible();
  await expect(page.locator(`#record-${request.recordId}`)).toBeVisible();
  await page.screenshot({ path: join(assets, "credential-request.png") });
  await broker.approve(page).click();
  await expect(broker.requestGranted(page)).toBeVisible();
  await waitForOutput(request, printed.keyReached, "the command's output");
  await page.screenshot({ path: join(assets, "credential-request-approved.png") });

  // The grant that approval made, approved by alice, under Settings' Live grants: live while the
  // session that asked is open.
  await page.goto("/settings");
  const grants = dispatch.liveGrants(page);
  await expect(grants.getByText("DEMO_API_KEY")).toBeVisible();
  await grants.screenshot({ path: join(assets, "live-grants.png") });

  request.end();
  const ran = await request.done;
  expect(ran.code, ran.stderr).toBe(0);
  await context.close();
});
