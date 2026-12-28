import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { CloudSessionsClient, RelaycastClient, validateRelayEndpoint } from "./client.ts";

const ENDPOINT = "http://127.0.0.1:4318/sessions";
const TOKEN = "test-only-cloud-token";
const TIME = "2026-12-28T10:00:00.000Z";

function event(overrides: Record<string, unknown> = {}) {
  return {
    event_id: "event-1",
    session_id: "session-1",
    source: "codex",
    timestamp: TIME,
    kind: "message",
    type: "user_message",
    task_title: "Implement feature",
    project_id: "/project",
    actor_role: "user",
    content: "Initial request",
    content_truncated: false,
    ...overrides,
  };
}

function mcpFetch(payloads: unknown[]) {
  const calls: { url: string; init: RequestInit; body: Record<string, unknown> }[] = [];
  const fetcher = vi.fn<typeof fetch>(async (url, init) => {
    const body = JSON.parse(String(init?.body)) as Record<string, unknown>;
    calls.push({ url: String(url), init: init ?? {}, body });
    if (body.method === "initialize")
      return Response.json(
        {
          jsonrpc: "2.0",
          id: body.id,
          result: {
            protocolVersion: "2025-03-26",
            capabilities: {},
            serverInfo: { name: "test", version: "1" },
          },
        },
        { headers: { "Mcp-Session-Id": "test-session-id" } },
      );
    if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
    return Response.json({
      jsonrpc: "2.0",
      id: body.id,
      result: { structuredContent: payloads.shift() },
    });
  });
  return { fetcher, calls };
}

function searchPage(matches = [event()], next_cursor: string | null = null) {
  return { workspace_id: "workspace-1", matches, next_cursor, correlation_id: "request-1" };
}

function transcriptPage(events = [event()], overrides: Record<string, unknown> = {}) {
  return {
    workspace_id: "workspace-1",
    session_id: "session-1",
    source: "codex",
    events,
    next_cursor: null,
    citation_url: "https://agentrelay.test/session-1",
    page_overview: { events_returned: events.length },
    correlation_id: "request-2",
    ...overrides,
  };
}

afterEach(() => vi.useRealTimers());

describe("Relay endpoint validation", () => {
  it("accepts HTTPS and HTTP loopback, including proxy paths", () => {
    expect(validateRelayEndpoint("https://relay.test/proxy/")).toBe("https://relay.test/proxy");
    expect(validateRelayEndpoint("http://localhost:4318/mcp")).toBe("http://localhost:4318/mcp");
    expect(validateRelayEndpoint("http://[::1]:4318/")).toBe("http://[::1]:4318");
  });

  it.each([
    "http://relay.test/mcp",
    "http://192.168.1.2/mcp",
    "file:///tmp/mcp",
    "javascript:alert(1)",
    "https://user:secret@relay.test/mcp",
    "https://relay.test/mcp?token=secret",
    "https://relay.test/mcp#secret",
    "https://relay.test/mcp?",
    "https://relay.test/mcp#",
    "https://relay.test/\nmcp",
    "invalid",
  ])("rejects unsafe endpoint %s before sending credentials", (endpoint) => {
    const fetcher = vi.fn<typeof fetch>();
    expect(() => new CloudSessionsClient(endpoint, TOKEN, fetcher)).toThrow(/endpoint/u);
    expect(fetcher).not.toHaveBeenCalled();
  });
});

describe("CloudSessionsClient", () => {
  it("initializes MCP once, forwards session headers and pages exact transcript search results", async () => {
    const { fetcher, calls } = mcpFetch([
      searchPage(
        [event(), event({ event_id: "event-2" }), event({ source: "claude" })],
        "next-page",
      ),
      searchPage([event({ session_id: "session-2", task_title: null, project_id: null })]),
    ]);
    const client = new CloudSessionsClient(ENDPOINT, TOKEN, fetcher);
    expect(await client.search("feature")).toEqual({
      items: [
        {
          source: "codex",
          sessionId: "session-1",
          title: "Implement feature",
          project: "/project",
          excerpt: "Initial request",
        },
        {
          source: "claude",
          sessionId: "session-1",
          title: "Implement feature",
          project: "/project",
          excerpt: "Initial request",
        },
      ],
      nextCursor: "next-page",
    });
    expect((await client.search("feature", "next-page")).items[0]).toMatchObject({
      title: "session-2",
      project: null,
    });
    expect(calls.map((call) => call.body.method)).toEqual([
      "initialize",
      "notifications/initialized",
      "tools/call",
      "tools/call",
    ]);
    expect(calls[2]?.body.params).toEqual({
      name: "search_shared_sessions",
      arguments: { query: "feature", limit: 20, max_content: 1_200 },
    });
    expect(calls[3]?.body.params).toEqual({
      name: "search_shared_sessions",
      arguments: { query: "feature", cursor: "next-page", limit: 20, max_content: 1_200 },
    });
    for (const [index, call] of calls.entries()) {
      expect(call.url).toBe(ENDPOINT);
      expect(call.url).not.toContain(TOKEN);
      expect(call.init).toMatchObject({
        cache: "no-store",
        credentials: "omit",
        redirect: "error",
        referrerPolicy: "no-referrer",
      });
      expect(call.init.signal).toBeInstanceOf(AbortSignal);
      const headers = new Headers(call.init.headers);
      expect(headers.get("Authorization")).toBe(`Bearer ${TOKEN}`);
      expect(headers.get("Mcp-Session-Id")).toBe(index === 0 ? null : "test-session-id");
    }
  });

  it("reads transcript pages and tolerates missing role without guessing a user", async () => {
    const noRole = event({ actor_role: undefined, content: null });
    const { fetcher, calls } = mcpFetch([transcriptPage([noRole], { next_cursor: "older" })]);
    const page = await new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).transcript(
      { source: "codex", sessionId: "session-1" },
      "current",
    );
    expect(page).toEqual({
      items: [{ id: "event-1", role: "unknown", content: "", timestamp: TIME }],
      nextCursor: "older",
    });
    expect(calls[2]?.body.params).toEqual({
      name: "get_shared_session",
      arguments: {
        session_id: "session-1",
        source: "codex",
        limit: 50,
        order: "asc",
        max_content: 4_000,
        cursor: "current",
      },
    });
  });

  it.each([
    transcriptPage([event()], { session_id: "another-session" }),
    transcriptPage([event()], { source: "claude" }),
    transcriptPage([event({ source: "claude" })]),
    transcriptPage([event({ session_id: "another-session" })]),
  ])("refuses transcripts with a mismatched session or provider", async (payload) => {
    const { fetcher } = mcpFetch([payload]);
    await expect(
      new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).transcript({
        source: "codex",
        sessionId: "session-1",
      }),
    ).rejects.toThrow("different session");
  });

  it.each([
    { matches: "not an array", next_cursor: null },
    searchPage([event({ source: undefined })]),
    searchPage([event({ timestamp: "yesterday" })]),
    searchPage([event({ content: { secret: TOKEN } })]),
    { matches: [], next_cursor: { token: TOKEN } },
  ])("rejects malformed service data without reflecting it", async (payload) => {
    const { fetcher } = mcpFetch([payload]);
    const failure = await new CloudSessionsClient(ENDPOINT, TOKEN, fetcher)
      .search("feature")
      .catch((error) => error as Error);
    expect(failure).toBeInstanceOf(Error);
    expect(String(failure)).not.toContain(TOKEN);
    expect(String(failure)).toContain("unsupported response");
  });

  it("rejects empty queries without contacting the service", async () => {
    const fetcher = vi.fn<typeof fetch>();
    await expect(new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).search(" ")).rejects.toThrow(
      "search query",
    );
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("does not expose error bodies, fetch errors, or JSON-RPC error messages", async () => {
    for (const fetcher of [
      vi.fn<typeof fetch>(async () => Response.json({ error: TOKEN }, { status: 403 })),
      vi.fn<typeof fetch>(async () => {
        throw new Error(`Failed at ${TOKEN}`);
      }),
      vi.fn<typeof fetch>(async (_url, init) =>
        Response.json({
          jsonrpc: "2.0",
          id: JSON.parse(String(init?.body)).id,
          error: { message: TOKEN },
        }),
      ),
    ]) {
      const failure = await new CloudSessionsClient(ENDPOINT, TOKEN, fetcher)
        .search("feature")
        .catch((error) => error as Error);
      expect(failure).toBeInstanceOf(Error);
      expect(String(failure)).not.toContain(TOKEN);
    }
  });

  it("requires the proxy to expose a usable MCP session header", async () => {
    const fetcher = vi.fn<typeof fetch>(async (_url, init) =>
      Response.json({
        jsonrpc: "2.0",
        id: JSON.parse(String(init?.body)).id,
        result: { protocolVersion: "2025-03-26" },
      }),
    );
    await expect(
      new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).search("feature"),
    ).rejects.toThrow("Mcp-Session-Id");
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("rejects oversized responses before parsing them", async () => {
    const fetcher = vi.fn<typeof fetch>(async () => new Response(" ".repeat(2 * 1024 * 1024 + 1)));
    await expect(
      new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).search("feature"),
    ).rejects.toThrow("unsupported response");
  });

  it("cancels a pending request when its caller aborts", async () => {
    const started = Promise.withResolvers<void>();
    const fetcher = vi.fn<typeof fetch>(
      async (_url, init) =>
        new Promise((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(new Error(TOKEN)), { once: true });
          started.resolve();
        }),
    );
    const controller = new AbortController();
    const operation = new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).search(
      "feature",
      undefined,
      controller.signal,
    );
    const failure = expect(operation).rejects.toThrow("cancelled");
    await started.promise;
    controller.abort();
    await failure;
  });

  it("bounds stalled requests with a timeout", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn<typeof fetch>(
      async (_url, init) =>
        new Promise((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(new Error(TOKEN)), { once: true });
        }),
    );
    const operation = new CloudSessionsClient(ENDPOINT, TOKEN, fetcher).search("feature");
    const failure = expect(operation).rejects.toThrow("timed out");
    await vi.advanceTimersByTimeAsync(15_000);
    await failure;
  });
});

describe("RelaycastClient", () => {
  it("lists channels and orders recent messages oldest first using only the read token", async () => {
    const calls: { url: string; init: RequestInit }[] = [];
    const fetcher = vi.fn<typeof fetch>(async (url, init) => {
      calls.push({ url: String(url), init: init ?? {} });
      return Response.json({
        ok: true,
        data:
          calls.length === 1
            ? [{ name: "team/ui" }]
            : [
                {
                  id: "2",
                  agent_name: "reviewer",
                  text: "Reviewed",
                  created_at: "2026-12-28T11:00:00.000Z",
                },
                { id: "1", agent_name: "builder", text: "Ready", created_at: TIME },
              ],
      });
    });
    const client = new RelaycastClient("https://relay.test/proxy", "read-test-token", "", fetcher);
    expect(await client.channels()).toEqual([{ name: "team/ui" }]);
    expect((await client.messages("team/ui")).map((row) => row.id)).toEqual(["1", "2"]);
    expect(calls[1]?.url).toBe("https://relay.test/proxy/v1/channels/team%2Fui/messages?limit=50");
    for (const call of calls)
      expect(new Headers(call.init.headers).get("Authorization")).toBe("Bearer read-test-token");
  });

  it("verifies the exact workspace and sender before enabling sending and before every explicit POST", async () => {
    const fetcher = vi.fn<typeof fetch>(async (url) => {
      const path = new URL(String(url)).pathname;
      const data =
        path === "/v1/workspace"
          ? { id: "workspace-a" }
          : path === "/v1/agent"
            ? { id: "agent-1", name: "ui-builder", workspace_id: "workspace-a" }
            : path === "/v1/channels"
              ? [{ name: "general" }]
              : { id: "3" };
      return Response.json({ ok: true, data });
    });
    const client = new RelaycastClient(
      "https://relay.test",
      "read-test-token",
      "send-test-token",
      fetcher,
    );
    expect(client.canSend).toBe(false);
    expect(client.senderStatus).toBe("unverified");
    expect(client.verifiedSender).toBeNull();
    expect(fetcher).not.toHaveBeenCalled();
    await client.channels();
    expect(client.canSend).toBe(true);
    expect(client.senderStatus).toBe("verified");
    expect(client.verifiedSender).toEqual({
      id: "agent-1",
      name: "ui-builder",
      workspaceId: "workspace-a",
    });
    expect(client.sendUnavailableReason).toBeNull();
    expect(fetcher.mock.calls.every(([, init]) => init?.method === "GET")).toBe(true);
    fetcher.mockClear();
    await client.send("general", "A message\nwith two lines");
    expect(
      fetcher.mock.calls.map(([url, init]) => [new URL(String(url)).pathname, init?.method]),
    ).toEqual([
      ["/v1/workspace", "GET"],
      ["/v1/agent", "GET"],
      ["/v1/channels/general/messages", "POST"],
    ]);
    const [url, init] = fetcher.mock.calls[2] ?? [];
    expect(url).toBe("https://relay.test/v1/channels/general/messages");
    expect(new Headers(fetcher.mock.calls[0]?.[1]?.headers).get("Authorization")).toBe(
      "Bearer read-test-token",
    );
    expect(new Headers(fetcher.mock.calls[1]?.[1]?.headers).get("Authorization")).toBe(
      "Bearer send-test-token",
    );
    expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer send-test-token");
    expect(JSON.parse(String(init?.body))).toEqual({ text: "A message\nwith two lines" });
    expect(fetcher.mock.calls.slice(0, 2).every(([, options]) => options?.body === undefined)).toBe(
      true,
    );
  });

  it("refuses cross-workspace sends even for a channel with the same name, preserving read access and transmitting zero POSTs", async () => {
    const fetcher = vi.fn<typeof fetch>(async (url) => {
      const path = new URL(String(url)).pathname;
      const data =
        path === "/v1/workspace"
          ? { id: "workspace-a" }
          : path === "/v1/agent"
            ? { id: "agent-b", name: "foreign-builder", workspace_id: "workspace-b" }
            : path === "/v1/channels"
              ? [{ name: "general" }]
              : [
                  {
                    id: "1",
                    agent_name: "teammate-a",
                    text: "Private workspace A context",
                    created_at: TIME,
                  },
                ];
      return Response.json({ ok: true, data });
    });
    const client = new RelaycastClient(
      "https://relay.test",
      "read-workspace-a",
      "send-workspace-b",
      fetcher,
    );
    expect(await client.channels()).toEqual([{ name: "general" }]);
    expect(client.canSend).toBe(false);
    expect(client.senderStatus).toBe("workspace-mismatch");
    expect(client.verifiedSender).toBeNull();
    expect(client.sendUnavailableReason).toContain("same workspace");
    expect((await client.messages("general"))[0]?.text).toBe("Private workspace A context");
    await expect(client.send("general", "Private workspace A context")).rejects.toThrow(
      "same workspace",
    );
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(0);
    expect(
      fetcher.mock.calls.every(
        ([url, init]) => !String(url).includes("Private") && init?.body === undefined,
      ),
    ).toBe(true);
  });

  it.each([
    { workspace: { id: "workspace-a" }, agent: { id: "agent-1", name: "builder" } },
    {
      workspace: { workspace_id: "workspace-a" },
      agent: { id: "agent-1", name: "builder", workspace_id: "workspace-a" },
    },
    {
      workspace: { id: "workspace-a" },
      agent: { id: "agent-1", name: null, workspace_id: "workspace-a" },
    },
  ])(
    "never sends if workspace or sender identity cannot be validated",
    async ({ workspace, agent }) => {
      const fetcher = vi.fn<typeof fetch>(async (url) =>
        Response.json({ ok: true, data: String(url).endsWith("/workspace") ? workspace : agent }),
      );
      const client = new RelaycastClient(
        "https://relay.test",
        "read-test-token",
        "send-test-token",
        fetcher,
      );
      await expect(client.send("general", "private content")).rejects.toThrow(
        "could not be verified",
      );
      expect(client.canSend).toBe(false);
      expect(client.senderStatus).toBe("unavailable");
      expect(client.verifiedSender).toBeNull();
      expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(0);
    },
  );

  it("keeps read-only access when sender authentication fails, without reflecting credentials or service errors", async () => {
    const fetcher = vi.fn<typeof fetch>(async (url) => {
      const path = new URL(String(url)).pathname;
      if (path === "/v1/agent") return Response.json({ error: TOKEN }, { status: 401 });
      return Response.json({
        ok: true,
        data: path === "/v1/workspace" ? { id: "workspace-a" } : [{ name: "general" }],
      });
    });
    const client = new RelaycastClient("https://relay.test", "read-test-token", TOKEN, fetcher);
    expect(await client.channels()).toEqual([{ name: "general" }]);
    expect(client.senderStatus).toBe("unavailable");
    expect(client.canSend).toBe(false);
    expect(client.sendUnavailableReason).not.toContain(TOKEN);
    const failure = await client
      .send("general", "private content")
      .catch((error) => error as Error);
    expect(String(failure)).toContain("could not be verified");
    expect(String(failure)).not.toContain(TOKEN);
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(0);
  });

  it("keeps syntactically invalid send credentials from disabling authorized reads", async () => {
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json({ ok: true, data: [{ name: "general" }] }),
    );
    const client = new RelaycastClient(
      "https://relay.test",
      "read-test-token",
      "invalid token",
      fetcher,
    );
    expect(await client.channels()).toEqual([{ name: "general" }]);
    expect(client.senderStatus).toBe("unavailable");
    await expect(client.send("general", "private content")).rejects.toThrow(
      "could not be verified",
    );
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("pins a previously verified read workspace instead of silently following a changed token binding", async () => {
    let workspaceId = "workspace-a";
    const fetcher = vi.fn<typeof fetch>(async (url) => {
      const path = new URL(String(url)).pathname;
      return Response.json({
        ok: true,
        data:
          path === "/v1/workspace"
            ? { id: workspaceId }
            : path === "/v1/agent"
              ? { id: "agent-1", name: "builder", workspace_id: workspaceId }
              : [{ name: "general" }],
      });
    });
    const client = new RelaycastClient(
      "https://relay.test",
      "read-test-token",
      "send-test-token",
      fetcher,
    );
    await client.channels();
    expect(client.canSend).toBe(true);
    workspaceId = "workspace-b";
    await expect(client.send("general", "workspace A context")).rejects.toThrow("same workspace");
    expect(client.canSend).toBe(false);
    expect(client.senderStatus).toBe("workspace-mismatch");
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(0);
  });

  it("deduplicates overlapping verification while cancelling only the caller that left", async () => {
    const gate = Promise.withResolvers<void>();
    const started = Promise.withResolvers<void>();
    let identityReads = 0;
    const observed: { signal?: AbortSignal | null } = {};
    const fetcher = vi.fn<typeof fetch>(async (url, init) => {
      const path = new URL(String(url)).pathname;
      if (init?.method === "POST") return Response.json({ ok: true, data: { id: "sent" } });
      observed.signal = init?.signal ?? null;
      identityReads++;
      if (identityReads === 2) started.resolve();
      await gate.promise;
      return Response.json({
        ok: true,
        data:
          path === "/v1/workspace"
            ? { id: "workspace-a" }
            : { id: "agent-1", name: "builder", workspace_id: "workspace-a" },
      });
    });
    const client = new RelaycastClient(
      "https://relay.test",
      "read-test-token",
      "send-test-token",
      fetcher,
    );
    const controller = new AbortController();
    const cancelled = client.send("general", "cancelled content", controller.signal);
    const cancellation = expect(cancelled).rejects.toThrow("cancelled");
    const retained = client.send("general", "retained content");
    await started.promise;
    expect(client.senderStatus).toBe("verifying");
    expect(client.canSend).toBe(false);
    controller.abort();
    await cancellation;
    expect(observed.signal?.aborted).toBe(false);
    gate.resolve();
    await retained;
    expect(identityReads).toBe(2);
    const posts = fetcher.mock.calls.filter(([, init]) => init?.method === "POST");
    expect(posts).toHaveLength(1);
    expect(JSON.parse(String(posts[0]?.[1]?.body))).toEqual({ text: "retained content" });
  });

  it("supports read-only connections and refuses sends without any network request", async () => {
    const fetcher = vi.fn<typeof fetch>();
    const client = new RelaycastClient("https://relay.test", "read-test-token", "", fetcher);
    expect(client.canSend).toBe(false);
    expect(client.senderStatus).toBe("read-only");
    await expect(client.send("general", "hello")).rejects.toThrow("read-only");
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("rejects invalid message data and service error envelopes", async () => {
    for (const data of [
      [{ name: TOKEN }],
      [{ id: "1", agent_name: "builder", text: "hello", created_at: "invalid" }],
    ]) {
      const fetcher = vi.fn<typeof fetch>(async () => Response.json({ ok: true, data }));
      await expect(
        new RelaycastClient("https://relay.test", TOKEN, "", fetcher).messages("general"),
      ).rejects.toThrow("unsupported response");
    }
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json({ ok: false, error: { message: TOKEN } }),
    );
    const failure = await new RelaycastClient("https://relay.test", TOKEN, "", fetcher)
      .channels()
      .catch((error) => error as Error);
    expect(String(failure)).toContain("unsupported response");
    expect(String(failure)).not.toContain(TOKEN);
  });
});
