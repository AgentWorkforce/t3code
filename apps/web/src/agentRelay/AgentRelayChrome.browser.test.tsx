import type * as Context from "effect/Context";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import * as primaryAuth from "~/environments/primary/auth";
import {
  ENVIRONMENT_ID,
  installFakeEnvironment,
  threadWithHistory,
  type FakeDriver,
} from "../../test/fakeEnvironment";
import { openApp } from "../../test/openApp";
import { RELAY_ENABLED_KEY } from "./preferences";

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- The app fixture supplies authentication locally so this navigation test never contacts a real server.
vi.mock("~/environments/primary/auth", { spy: true });
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- Keep the real route and shell while omitting the unrelated provider transcript surface.
vi.mock("~/components/ThreadRouteView", () => ({ ThreadRouteView: () => null }));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- Install the existing fake environment driver at the app runtime boundary, as used by other full-app browser fixtures.
vi.mock("../../../../packages/client-runtime/src/connection/driver.ts", async (importOriginal) => {
  const [actual, { fakeDriver }, Layer] = await Promise.all([
    importOriginal<{ readonly ConnectionDriver: Context.Key<unknown, FakeDriver> }>(),
    import("../../test/fakeEnvironment"),
    import("effect/Layer"),
  ]);
  return { ...actual, layer: Layer.succeed(actual.ConnectionDriver, fakeDriver) };
});

it("keeps optional Relay chrome across native navigation and returns to the stock workspace when off", async () => {
  const previous = localStorage.getItem(RELAY_ENABLED_KEY);
  using _preference = {
    [Symbol.dispose]() {
      if (previous === null) localStorage.removeItem(RELAY_ENABLED_KEY);
      else localStorage.setItem(RELAY_ENABLED_KEY, previous);
    },
  };
  localStorage.setItem(RELAY_ENABLED_KEY, "false");
  const first = threadWithHistory("relay-first", 1);
  const second = threadWithHistory("relay-second", 1);
  using _environment = installFakeEnvironment([first, second]);
  using _auth = vi
    .spyOn(primaryAuth, "resolveInitialServerAuthGateState")
    .mockResolvedValue({ status: "authenticated" });
  await page.viewport(1440, 960);
  await using app = await openApp(`/${ENVIRONMENT_ID}/${second.id}`);
  const panel = app.getByRole("complementary", { name: "Agent Relay workspace" });
  await expect.element(panel).not.toBeInTheDocument();
  await userEvent.click(app.getByRole("button", { name: "Enable Agent Relay" }));
  await expect.element(panel).toBeVisible();
  await userEvent.click(panel.getByRole("button", { name: "Threads", exact: true }));
  await userEvent.click(panel.getByRole("button", { name: first.title, exact: true }));
  await vi.waitFor(() =>
    expect(app.router.state.location.pathname).toBe(`/${ENVIRONMENT_ID}/${first.id}`),
  );
  await expect.element(panel.getByRole("heading", { name: "Project threads" })).toBeVisible();
  await userEvent.click(panel.getByRole("button", { name: "Hide Agent Relay" }));
  await expect.element(panel).not.toBeInTheDocument();
  expect(localStorage.getItem(RELAY_ENABLED_KEY)).toBe("true");
  await userEvent.click(app.getByRole("button", { name: "Show Agent Relay" }));
  await expect.element(panel.getByRole("heading", { name: "Project threads" })).toBeVisible();
  await userEvent.click(panel.getByRole("button", { name: "Turn off Agent Relay" }));
  await expect.element(panel).not.toBeInTheDocument();
  expect(localStorage.getItem(RELAY_ENABLED_KEY)).toBe("false");
  await expect.element(app.getByRole("button", { name: "Enable Agent Relay" })).toBeVisible();
});
