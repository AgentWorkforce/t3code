import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { act, fakeTimers, render, type Screen } from "../../test/render";
import AgentRelayPanel from "./AgentRelayPanel";
import {
  CloudSessionsClient,
  RelaycastClient,
  type RelayMessage,
  type SharedSession,
} from "@t3tools/client-runtime/agent-relay/client";
import { RELAY_PARENTS_KEY } from "./preferences";
import type { RelayThread } from "@t3tools/client-runtime/agent-relay/threads";

function isolateParentLinks(): Disposable {
  const previous = localStorage.getItem(RELAY_PARENTS_KEY);
  localStorage.removeItem(RELAY_PARENTS_KEY);
  return {
    [Symbol.dispose]() {
      if (previous === null) localStorage.removeItem(RELAY_PARENTS_KEY);
      else localStorage.setItem(RELAY_PARENTS_KEY, previous);
    },
  };
}

function thread(id: string, title: string, environmentId = "local"): RelayThread {
  return {
    key: JSON.stringify([environmentId, id]),
    id,
    environmentId,
    projectKey: "same-project-id",
    projectName: `${environmentId} project`,
    title,
  };
}

function session(source: string, title: string): SharedSession {
  return {
    source,
    sessionId: "same-session-id",
    title,
    project: "Agent Relay",
    excerpt: `${source} recorded evidence`,
  };
}

async function connectCloud(screen: Screen) {
  await userEvent.fill(screen.getByLabelText("Cloud MCP gateway URL"), "http://127.0.0.1:8787/mcp");
  await userEvent.fill(screen.getByLabelText("Cloud access token"), "test-cloud-access-token");
  await userEvent.click(screen.getByRole("button", { name: "Connect", exact: true }));
  await expect.element(screen.getByRole("status")).toMatchTextContent(/Connection configured/);
}

async function connectTeam(screen: Screen, writable: boolean) {
  await userEvent.fill(screen.getByLabelText("Relaycast base URL"), "https://relay.example.test");
  await userEvent.fill(screen.getByLabelText("Relaycast read token"), "test-observer-read-token");
  if (writable) {
    await userEvent.fill(
      screen.getByLabelText("Relaycast send token (optional)"),
      "test-agent-send-token",
    );
  }
  await userEvent.click(screen.getByRole("button", { name: "Connect", exact: true }));
  await expect.element(screen.getByRole("status")).toMatchTextContent(/Connection configured/);
}

describe("Agent Relay panel", () => {
  it("opens an explicit fictional demo without network or sending and preserves real T3 threads", async () => {
    const actualThread = thread("actual-thread", "Actual connected T3 thread");
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel threads={[actualThread]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
      { router: false },
    );
    using network = vi
      .spyOn(globalThis, "fetch")
      .mockRejectedValue(new Error("Unexpected network call in sample mode"));
    await expect
      .element(screen.getByRole("status", { name: "Demo Relay data" }))
      .not.toBeInTheDocument();
    await userEvent.click(
      screen.getByRole("button", { name: "Use sample Relay data", exact: true }),
    );
    const banner = screen.getByRole("status", { name: "Demo Relay data" });
    await expect
      .element(banner)
      .toMatchTextContent(/Relay sessions and messages are fictional samples/);
    await expect
      .element(banner)
      .toMatchTextContent(/T3 project threads use your real connected data/);
    await userEvent.fill(screen.getByRole("textbox", { name: "Search shared sessions" }), "timer");
    await userEvent.click(screen.getByRole("button", { name: "Search", exact: true }));
    await userEvent.click(screen.getByRole("button", { name: /Sample: focus timer/ }));
    const transcript = screen.getByRole("article", { name: "Shared transcript" });
    await expect
      .element(transcript)
      .toMatchTextContent(/Fictional sample prompt: make a small focus timer/);
    await userEvent.click(screen.getByRole("button", { name: "More transcript", exact: true }));
    await expect
      .element(transcript)
      .toMatchTextContent(/No real PR or bug relationship is attached to this sample/);

    await userEvent.click(screen.getByRole("button", { name: "Team", exact: true }));
    await expect.element(banner).toBeVisible();
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/Fictional sample: the focus timer is ready for a design review/);
    await expect
      .element(screen.getByText("Sample chat is read only.", { exact: false }))
      .toBeVisible();
    await expect
      .element(screen.getByRole("textbox", { name: "Message", exact: true }))
      .not.toBeInTheDocument();
    await expect
      .element(screen.getByRole("button", { name: "Send as connected agent", exact: true }))
      .not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Threads", exact: true }));
    await expect
      .element(screen.getByRole("button", { name: actualThread.title, exact: true }))
      .toBeVisible();
    await expect.element(banner).toBeVisible();
    await userEvent.click(screen.getByRole("button", { name: "Lineage", exact: true }));
    await expect.element(screen.getByText("Partial coverage:", { exact: false })).toBeVisible();
    await expect
      .element(screen.getByText("Implementation → PR: relationship unavailable", { exact: true }))
      .toBeVisible();

    await userEvent.click(screen.getByRole("button", { name: "Exit demo", exact: true }));
    await expect.element(banner).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Shared", exact: true }));
    await expect
      .element(screen.getByText("Configure a Cloud MCP gateway", { exact: false }))
      .toBeVisible();
    await expect.element(transcript).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    await userEvent.click(
      screen.getByRole("button", { name: "Use sample Relay data", exact: true }),
    );
    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    await connectCloud(screen);
    await expect.element(banner).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Shared", exact: true }));
    await expect.element(transcript).not.toBeInTheDocument();
    expect(network).not.toHaveBeenCalled();
  });

  it("rejects an insecure endpoint before connecting and keeps connection tokens out of storage", async () => {
    using storageWrites = vi.spyOn(Storage.prototype, "setItem");
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
      { router: false },
    );
    const cloudToken = "browser-test-cloud-secret";
    const readToken = "browser-test-read-secret";
    const sendToken = "browser-test-send-secret";
    await userEvent.fill(
      screen.getByLabelText("Cloud MCP gateway URL"),
      "http://relay.example.test/mcp",
    );
    await userEvent.fill(screen.getByLabelText("Cloud access token"), cloudToken);
    await userEvent.fill(screen.getByLabelText("Relaycast base URL"), "https://relay.example.test");
    await userEvent.fill(screen.getByLabelText("Relaycast read token"), readToken);
    await userEvent.fill(screen.getByLabelText("Relaycast send token (optional)"), sendToken);
    await userEvent.click(screen.getByRole("button", { name: "Connect", exact: true }));
    await expect.element(screen.getByRole("alert")).toMatchTextContent(/HTTPS endpoint/);
    await expect.element(screen.getByRole("status")).not.toBeInTheDocument();

    await userEvent.fill(
      screen.getByLabelText("Cloud MCP gateway URL"),
      "http://127.0.0.1:8787/mcp",
    );
    await userEvent.click(screen.getByRole("button", { name: "Connect", exact: true }));
    await expect.element(screen.getByRole("status")).toMatchTextContent(/Connection configured/);
    await expect.element(screen.getByLabelText("Cloud access token")).toHaveValue("");
    await expect.element(screen.getByLabelText("Relaycast read token")).toHaveValue("");
    await expect.element(screen.getByLabelText("Relaycast send token (optional)")).toHaveValue("");
    await screen.rerender(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} collapsed />,
    );
    await expect
      .element(screen.getByRole("complementary", { name: "Agent Relay workspace" }))
      .not.toBeInTheDocument();
    await screen.rerender(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
    );
    await expect.element(screen.getByRole("status")).toMatchTextContent(/Connection configured/);
    await userEvent.click(screen.getByRole("button", { name: "Disconnect", exact: true }));
    await userEvent.click(screen.getByRole("button", { name: "Shared", exact: true }));
    await expect
      .element(screen.getByText("Configure a Cloud MCP gateway", { exact: false }))
      .toBeVisible();
    expect(
      storageWrites.mock.calls.some(([, value]) =>
        [cloudToken, readToken, sendToken].some((token) => value.includes(token)),
      ),
    ).toBe(false);
  });

  it("persists and removes explicit thread parents without crossing T3 environments", async () => {
    using _parents = isolateParentLinks();
    const root = thread("root", "Local root");
    const child = { ...thread("follow-up", "Local follow-up"), nativeParentKey: root.key };
    const remote = thread("root", "Remote root", "remote");
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel
        threads={[child, remote, root]}
        onOpenThread={vi.fn()}
        onDisable={vi.fn()}
      />,
      { router: false },
    );
    await userEvent.click(screen.getByRole("button", { name: "Threads", exact: true }));
    const coverage = screen.getByText("Only currently loaded, visible T3 threads appear here.", {
      exact: false,
    });
    await expect.element(coverage).toBeVisible();
    await expect
      .element(coverage)
      .toMatchTextContent(/Idle subagents and older settled work may be missing\./);
    const rootRow = screen
      .getByRole("button", { name: "Local root", exact: true })
      .element()
      .closest("li")!;
    const childButton = screen
      .getByRole("button", { name: "Local follow-up", exact: true })
      .element();
    expect(rootRow.querySelector("ul")?.contains(childButton)).toBe(true);

    await userEvent.click(
      screen.getByRole("button", { name: "Edit parent of Local follow-up", exact: true }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Parent of Local follow-up", exact: true }),
    );
    await expect
      .element(page.getByRole("option", { name: "Remote root", exact: true }))
      .not.toBeInTheDocument();
    await userEvent.click(page.getByRole("option", { name: "No parent", exact: true }));
    const detachedChild = screen
      .getByRole("button", { name: "Local follow-up", exact: true })
      .element()
      .closest("li")!;
    expect(detachedChild.parentElement?.closest("li")).toBeNull();
    expect(JSON.parse(localStorage.getItem(RELAY_PARENTS_KEY)!)).toEqual({ [child.key]: "" });

    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    await userEvent.click(screen.getByRole("button", { name: "Threads", exact: true }));
    expect(
      screen
        .getByRole("button", { name: "Local follow-up", exact: true })
        .element()
        .closest("li")!
        .parentElement?.closest("li"),
    ).toBeNull();
    await userEvent.click(
      screen.getByRole("button", { name: "Edit parent of Local follow-up", exact: true }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Parent of Local follow-up", exact: true }),
    );
    await userEvent.click(page.getByRole("option", { name: "Local root", exact: true }));
    expect(JSON.parse(localStorage.getItem(RELAY_PARENTS_KEY)!)).toEqual({ [child.key]: root.key });

    await userEvent.click(
      screen.getByRole("button", { name: "Edit parent of Local follow-up", exact: true }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Parent of Local follow-up", exact: true }),
    );
    await userEvent.click(page.getByRole("option", { name: "Use T3 relationship", exact: true }));
    expect(JSON.parse(localStorage.getItem(RELAY_PARENTS_KEY)!)).toEqual({});
    const restoredRoot = screen
      .getByRole("button", { name: "Local root", exact: true })
      .element()
      .closest("li")!;
    expect(
      restoredRoot
        .querySelector("ul")
        ?.contains(screen.getByRole("button", { name: "Local follow-up", exact: true }).element()),
    ).toBe(true);
    await expect
      .element(screen.getByRole("button", { name: "Remote root", exact: true }))
      .toBeVisible();
  });

  it("keeps shared source identities distinct and pages transcripts inside the panel", async () => {
    const codex = session("codex", "Codex implementation");
    const claude = session("claude", "Claude implementation");
    using search = vi
      .spyOn(CloudSessionsClient.prototype, "search")
      .mockResolvedValueOnce({ items: [codex], nextCursor: "next-search-page" })
      .mockResolvedValueOnce({ items: [claude], nextCursor: null });
    using transcript = vi
      .spyOn(CloudSessionsClient.prototype, "transcript")
      .mockImplementation(async (identity, cursor) => ({
        items: [
          {
            id: cursor ? "second-event" : "first-event",
            role: "assistant",
            content: `${identity.source} ${cursor ? "continuation" : "first page"}`,
            timestamp: "2026-12-28T09:00:00.000Z",
          },
        ],
        nextCursor: identity.source === "codex" && !cursor ? "next-transcript-page" : null,
      }));
    using browserOpen = vi.spyOn(window, "open").mockReturnValue(null);
    const initialLocation = window.location.href;
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
      { router: false },
    );
    await connectCloud(screen);
    await userEvent.click(screen.getByRole("button", { name: "Shared", exact: true }));
    await userEvent.fill(screen.getByRole("textbox", { name: "Search shared sessions" }), "relay");
    await userEvent.click(screen.getByRole("button", { name: "Search", exact: true }));
    await expect
      .element(screen.getByRole("button", { name: /Codex implementation/ }))
      .toBeVisible();
    await userEvent.click(screen.getByRole("button", { name: "More sessions", exact: true }));
    await expect
      .element(screen.getByRole("button", { name: /Claude implementation/ }))
      .toBeVisible();
    await expect
      .element(screen.getByRole("button", { name: /Codex implementation/ }))
      .toBeVisible();
    expect(search).toHaveBeenLastCalledWith("relay", "next-search-page", expect.any(AbortSignal));

    await userEvent.click(screen.getByRole("button", { name: /Codex implementation/ }));
    const article = screen.getByRole("article", { name: "Shared transcript" });
    await expect.element(article).toMatchTextContent(/codex first page/);
    await userEvent.click(screen.getByRole("button", { name: "More transcript", exact: true }));
    await expect.element(article).toMatchTextContent(/codex continuation/);
    await expect.element(article).toMatchTextContent(/codex first page/);
    expect(transcript).toHaveBeenLastCalledWith(
      codex,
      "next-transcript-page",
      expect.any(AbortSignal),
    );

    await userEvent.click(screen.getByRole("button", { name: /Claude implementation/ }));
    await expect.element(article).toMatchTextContent(/claude first page/);
    await expect.element(article).not.toMatchTextContent(/codex first page/);
    expect(transcript).toHaveBeenLastCalledWith(claude, undefined, expect.any(AbortSignal));
    expect(window.location.href).toBe(initialLocation);
    expect(browserOpen).not.toHaveBeenCalled();
  });

  it("shows recorded evidence while explicitly leaving missing SDLC relationships unavailable", async () => {
    using _parents = isolateParentLinks();
    const evidence = session("codex", "Release investigation");
    const root = {
      ...thread("plan", "T3 plan"),
      pullRequests: ["https://github.com/AgentWorkforce/example/pull/42"],
      issues: ["https://github.com/AgentWorkforce/example/issues/10"],
    };
    const implementation = {
      ...thread("implementation", "T3 implementation"),
      nativeParentKey: root.key,
      nativeRelationship: "implementation",
    };
    localStorage.setItem(RELAY_PARENTS_KEY, JSON.stringify({ [implementation.key]: "" }));
    using _search = vi.spyOn(CloudSessionsClient.prototype, "search").mockResolvedValue({
      items: [evidence],
      nextCursor: null,
    });
    using _transcript = vi.spyOn(CloudSessionsClient.prototype, "transcript").mockResolvedValue({
      items: [],
      nextCursor: null,
    });
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel
        threads={[root, implementation]}
        onOpenThread={vi.fn()}
        onDisable={vi.fn()}
      />,
      { router: false },
    );
    await userEvent.click(screen.getByRole("button", { name: "Lineage", exact: true }));
    const coverage = screen.getByText("Only currently loaded, visible T3 threads appear here.", {
      exact: false,
    });
    await expect.element(coverage).toBeVisible();
    await expect
      .element(coverage)
      .toMatchTextContent(/Idle subagents and older settled work may be missing\./);
    const nativeRoot = screen
      .getByRole("button", { name: "T3 plan", exact: true })
      .element()
      .closest("li")!;
    expect(
      nativeRoot.contains(
        screen.getByRole("button", { name: "T3 implementation", exact: true }).element(),
      ),
    ).toBe(true);
    await expect
      .element(screen.getByText("T3 relationship: implementation", { exact: true }))
      .toBeVisible();
    await expect.element(screen.getByText(root.pullRequests[0]!, { exact: true })).toBeVisible();
    await expect.element(screen.getByText(root.issues[0]!, { exact: true })).toBeVisible();
    await expect
      .element(
        screen.getByText("A linked issue does not establish a PR-to-bug relationship.", {
          exact: false,
        }),
      )
      .toBeVisible();
    await expect
      .element(screen.getByText("Choose a shared thread to inspect", { exact: false }))
      .toBeVisible();
    await userEvent.click(
      screen.getByRole("button", { name: "Choose shared thread", exact: true }),
    );
    await expect.element(screen.getByRole("heading", { name: "Shared threads" })).toBeVisible();
    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    await connectCloud(screen);
    await userEvent.click(screen.getByRole("button", { name: "Shared", exact: true }));
    await userEvent.fill(
      screen.getByRole("textbox", { name: "Search shared sessions" }),
      "release",
    );
    await userEvent.click(screen.getByRole("button", { name: "Search", exact: true }));
    await userEvent.click(screen.getByRole("button", { name: /Release investigation/ }));
    await userEvent.click(screen.getByRole("button", { name: "Lineage", exact: true }));

    await expect.element(screen.getByText("Partial coverage:", { exact: false })).toBeVisible();
    await expect
      .element(screen.getByText("codex recorded evidence", { exact: true }))
      .toBeVisible();
    await expect
      .element(
        screen.getByText("Initial prompt → implementation: relationship unavailable", {
          exact: true,
        }),
      )
      .toBeVisible();
    await expect
      .element(screen.getByText("Implementation → PR: relationship unavailable", { exact: true }))
      .toBeVisible();
    await expect
      .element(screen.getByText("PR → bug report: relationship unavailable", { exact: true }))
      .toBeVisible();
  });

  it("changes team channels and sends only after an explicit action using the connected agent", async () => {
    using _canSend = vi.spyOn(RelaycastClient.prototype, "canSend", "get").mockReturnValue(true);
    using _senderStatus = vi
      .spyOn(RelaycastClient.prototype, "senderStatus", "get")
      .mockReturnValue("verified");
    using _sender = vi
      .spyOn(RelaycastClient.prototype, "verifiedSender", "get")
      .mockReturnValue({ id: "sender-1", name: "connected-agent", workspaceId: "workspace-1" });
    const general: RelayMessage = {
      id: "general-1",
      agentName: "planner",
      text: "General team update",
      createdAt: "2026-12-28T09:00:00.000Z",
    };
    const review: RelayMessage = {
      id: "review-1",
      agentName: "reviewer",
      text: "Review is ready",
      createdAt: "2026-12-28T09:01:00.000Z",
    };
    let delivered = false;
    const readSignals: AbortSignal[] = [];
    using _channels = vi
      .spyOn(RelaycastClient.prototype, "channels")
      .mockResolvedValue([{ name: "general" }, { name: "review" }]);
    using _messages = vi
      .spyOn(RelaycastClient.prototype, "messages")
      .mockImplementation(async (channel, signal) => {
        if (signal) readSignals.push(signal);
        return channel === "general"
          ? [general]
          : delivered
            ? [
                review,
                {
                  id: "review-2",
                  agentName: "connected-agent",
                  text: "Ready to review",
                  createdAt: "2026-12-28T09:02:00.000Z",
                },
              ]
            : [review];
      });
    using send = vi.spyOn(RelaycastClient.prototype, "send").mockImplementation(async () => {
      delivered = true;
    });
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
      { router: false },
    );
    await connectTeam(screen, true);
    await userEvent.click(screen.getByRole("button", { name: "Team", exact: true }));
    await expect
      .element(screen.getByText("Verified sender: connected-agent", { exact: true }))
      .toBeVisible();
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/General team update/);
    await userEvent.click(screen.getByRole("combobox", { name: "Channel", exact: true }));
    await userEvent.click(page.getByRole("option", { name: "#review", exact: true }));
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/Review is ready/);
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .not.toMatchTextContent(/General team update/);
    expect(readSignals[0]?.aborted).toBe(true);
    await userEvent.fill(
      screen.getByRole("textbox", { name: "Message", exact: true }),
      "  Ready to review  ",
    );
    expect(send).not.toHaveBeenCalled();
    await userEvent.click(
      screen.getByRole("button", { name: "Send as connected agent", exact: true }),
    );
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/Ready to review/);
    await expect
      .element(screen.getByRole("textbox", { name: "Message", exact: true }))
      .toHaveValue("");
    expect(send).toHaveBeenCalledExactlyOnceWith(
      "review",
      "Ready to review",
      expect.any(AbortSignal),
    );
    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    expect(readSignals.every((signal) => signal.aborted)).toBe(true);
  });

  it("refreshes observer-only team chat without allowing sends and stops when the panel closes", async () => {
    using _channels = vi
      .spyOn(RelaycastClient.prototype, "channels")
      .mockResolvedValue([{ name: "general" }]);
    using messages = vi
      .spyOn(RelaycastClient.prototype, "messages")
      .mockResolvedValueOnce([
        {
          id: "observer-message",
          agentName: "builder",
          text: "Visible to the observer",
          createdAt: "2026-12-28T09:00:00.000Z",
        },
      ])
      .mockResolvedValue([
        {
          id: "observer-update",
          agentName: "builder",
          text: "New team update",
          createdAt: "2026-12-28T09:01:00.000Z",
        },
      ]);
    using send = vi.spyOn(RelaycastClient.prototype, "send").mockResolvedValue(undefined);
    // This panel uses callbacks for native thread navigation and has no router dependency.
    await using screen = await render(
      <AgentRelayPanel threads={[]} onOpenThread={vi.fn()} onDisable={vi.fn()} />,
      { router: false },
    );
    await connectTeam(screen, false);
    using _timers = fakeTimers();
    await userEvent.click(screen.getByRole("button", { name: "Team", exact: true }));
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/Visible to the observer/);
    await expect
      .element(screen.getByText("Read only. Add an agent send token", { exact: false }))
      .toBeVisible();
    await expect
      .element(screen.getByRole("textbox", { name: "Message", exact: true }))
      .not.toBeInTheDocument();
    await expect
      .element(screen.getByRole("button", { name: "Send as connected agent", exact: true }))
      .not.toBeInTheDocument();
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    await expect
      .element(screen.getByRole("list", { name: "Team messages" }))
      .toMatchTextContent(/New team update/);
    expect(messages).toHaveBeenCalledTimes(2);
    await userEvent.click(screen.getByRole("button", { name: "Connection", exact: true }));
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    expect(messages).toHaveBeenCalledTimes(2);
    expect(send).not.toHaveBeenCalled();
  });
});
