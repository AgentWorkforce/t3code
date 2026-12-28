import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import * as HttpRouter from "effect/http/HttpRouter";

import { createRelayGateway } from "../../scripts/agent-relay-gateway";

const UPSTREAM = "https://cloud.example/mcp/shared-sessions";
const ORIGIN = "t3code://app";
const TOKEN = "test-only-gateway-token";
const READ = {
  jsonrpc: "2.0",
  id: 7,
  method: "tools/call",
  params: { name: "search_shared_sessions", arguments: { query: "feature" } },
};
const handlers = new Map<string, (request: Request) => Promise<Response>>();
const disposers: (() => Promise<void>)[] = [];
let gatewayCount = 0;

function rpcBody(options?: RequestInit) {
  return JSON.parse(
    options?.body instanceof Uint8Array
      ? new TextDecoder().decode(options.body)
      : String(options?.body),
  );
}

async function gateway(options: Partial<Parameters<typeof createRelayGateway>[0]> = {}) {
  const routes = createRelayGateway({ upstream: UPSTREAM, origins: [ORIGIN], ...options });
  const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
  const origin = `https://gateway-${++gatewayCount}.test`;
  handlers.set(origin, handler);
  disposers.push(dispose);
  return `${origin}/mcp`;
}

function localFetch(url: string, options: RequestInit = {}) {
  const handler = handlers.get(new URL(url).origin);
  if (!handler) throw new Error("Unknown test gateway.");
  return handler(new Request(url, options));
}

function post(url: string, body: unknown = READ, headers: Record<string, string> = {}) {
  return localFetch(url, {
    method: "POST",
    headers: {
      Origin: ORIGIN,
      Authorization: `Bearer ${TOKEN}`,
      "Content-Type": "application/json",
      ...headers,
    },
    body: JSON.stringify(body),
  });
}

afterEach(async () => {
  vi.useRealTimers();
  handlers.clear();
  await Promise.all(disposers.splice(0).map((dispose) => dispose()));
});

describe("Agent Relay loopback gateway", () => {
  it("validates pinned upstreams and exact origin configuration before opening a server", () => {
    for (const upstream of [
      "http://cloud.example/mcp",
      "https://user:secret@cloud.example/mcp",
      "https://cloud.example/mcp?token=secret",
      "https://cloud.example/mcp#secret",
    ]) {
      expect(() => createRelayGateway({ upstream, origins: [ORIGIN] })).toThrow();
    }
    for (const origins of [
      [],
      ["*"],
      ["null"],
      ["https://frontend.example/path"],
      ["https://frontend.example/"],
      ["https://user:secret@frontend.example"],
    ]) {
      expect(() => createRelayGateway({ upstream: UPSTREAM, origins })).toThrow();
    }
    expect(() =>
      createRelayGateway({
        upstream: "http://127.0.0.1:4567/mcp",
        origins: [ORIGIN, "http://127.0.0.1:5733"],
      }),
    ).not.toThrow();
  });

  it("rejects missing or unapproved origins and bearer authentication before contacting Cloud", async () => {
    const fetcher = vi.fn<typeof fetch>();
    const url = await gateway({ fetcher });
    for (const headers of [
      { Authorization: `Bearer ${TOKEN}` },
      { Origin: "null", Authorization: `Bearer ${TOKEN}` },
      { Origin: "https://unapproved.example", Authorization: `Bearer ${TOKEN}` },
      { Origin: ORIGIN, Cookie: `session=${TOKEN}` },
    ]) {
      const response = await localFetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...headers },
        body: JSON.stringify(READ),
      });
      expect([401, 403]).toContain(response.status);
      expect(await response.text()).not.toContain(TOKEN);
      expect(response.headers.get("access-control-allow-credentials")).toBeNull();
    }
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("supports an approved-origin private-network preflight with exact CORS headers", async () => {
    const fetcher = vi.fn<typeof fetch>();
    const url = await gateway({ fetcher });
    const response = await localFetch(url, {
      method: "OPTIONS",
      headers: {
        Origin: ORIGIN,
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers":
          "authorization, content-type, mcp-session-id, mcp-protocol-version",
        "Access-Control-Request-Private-Network": "true",
      },
    });
    expect(response.status).toBe(204);
    expect(response.headers.get("access-control-allow-origin")).toBe(ORIGIN);
    expect(response.headers.get("access-control-allow-private-network")).toBe("true");
    expect(response.headers.get("access-control-allow-methods")).toBe("POST, OPTIONS");
    expect(response.headers.get("access-control-allow-headers")).toContain("mcp-session-id");
    expect(response.headers.get("vary")).toBe("Origin");
    const denied = await localFetch(url, {
      method: "OPTIONS",
      headers: {
        Origin: "null",
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Private-Network": "true",
      },
    });
    expect(denied.status).toBe(403);
    expect(denied.headers.get("access-control-allow-private-network")).toBeNull();
    expect(denied.headers.get("access-control-allow-origin")).toBeNull();
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("forwards only the allowlisted RPC, authorization and MCP headers to the pinned upstream", async () => {
    const output = {
      jsonrpc: "2.0",
      id: READ.id,
      result: { structuredContent: { matches: [], next_cursor: null } },
    };
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json(output, {
        headers: { "Mcp-Session-Id": "cloud-session-1", "Set-Cookie": "secret=never-forward" },
      }),
    );
    const url = await gateway({ fetcher });
    const response = await post(url, READ, {
      "Mcp-Session-Id": "cloud-session-1",
      "MCP-Protocol-Version": "2025-03-26",
      Cookie: "session=never-forward",
      "X-Unrelated": "never-forward",
    });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual(output);
    expect(response.headers.get("mcp-session-id")).toBe("cloud-session-1");
    expect(response.headers.get("access-control-expose-headers")).toBe("Mcp-Session-Id");
    expect(response.headers.get("access-control-allow-origin")).toBe(ORIGIN);
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(response.headers.get("set-cookie")).toBeNull();
    const [target, options] = fetcher.mock.calls[0] ?? [];
    expect(String(target)).toBe(UPSTREAM);
    expect(options).toMatchObject({
      method: "POST",
      redirect: "manual",
      credentials: "omit",
      cache: "no-store",
    });
    const headers = new Headers(options?.headers);
    expect(headers.get("authorization")).toBe(`Bearer ${TOKEN}`);
    expect(headers.get("mcp-session-id")).toBe("cloud-session-1");
    expect(headers.get("mcp-protocol-version")).toBe("2025-03-26");
    expect(headers.get("origin")).toBeNull();
    expect(headers.get("cookie")).toBeNull();
    expect(headers.get("x-unrelated")).toBeNull();
    expect(rpcBody(options)).toEqual(READ);
  });

  it("permits the MCP initialize and initialized notification without opening additional tools", async () => {
    const fetcher = vi.fn<typeof fetch>(async (_url, options) => {
      const body = rpcBody(options);
      return body.method === "notifications/initialized"
        ? new Response(null, { status: 202 })
        : Response.json(
            { jsonrpc: "2.0", id: body.id, result: { protocolVersion: "2025-03-26" } },
            { headers: { "Mcp-Session-Id": "session-1" } },
          );
    });
    const url = await gateway({ fetcher });
    expect(
      (
        await post(url, {
          jsonrpc: "2.0",
          id: 1,
          method: "initialize",
          params: {
            protocolVersion: "2025-03-26",
            capabilities: {},
            clientInfo: { name: "test", version: "1" },
          },
        })
      ).status,
    ).toBe(200);
    expect((await post(url, { jsonrpc: "2.0", method: "notifications/initialized" })).status).toBe(
      202,
    );
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("blocks other paths, methods, batch requests and tools before calling upstream", async () => {
    const fetcher = vi.fn<typeof fetch>();
    const url = await gateway({ fetcher });
    expect((await localFetch(url, { headers: { Origin: ORIGIN } })).status).toBe(405);
    expect((await post(`${url}?upstream=https://untrusted.example`)).status).toBe(404);
    for (const body of [
      [READ],
      { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} },
      {
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "send_relay_message", arguments: { text: TOKEN } },
      },
      {
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "get_shared_session_context", arguments: {} },
      },
    ]) {
      const response = await post(url, body);
      expect([400, 403]).toContain(response.status);
      expect(await response.text()).not.toContain(TOKEN);
    }
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("sanitizes upstream redirects, auth errors, JSON-RPC failures and fetch exceptions", async () => {
    for (const fetcher of [
      vi.fn<typeof fetch>(
        async () =>
          new Response(TOKEN, {
            status: 302,
            headers: { Location: `https://untrusted.example/${TOKEN}` },
          }),
      ),
      vi.fn<typeof fetch>(async () => Response.json({ error: TOKEN }, { status: 401 })),
      vi.fn<typeof fetch>(async () =>
        Response.json({ jsonrpc: "2.0", id: READ.id, error: { message: TOKEN } }),
      ),
      vi.fn<typeof fetch>(async () =>
        Response.json({
          jsonrpc: "2.0",
          id: READ.id,
          result: { isError: true, content: [{ type: "text", text: TOKEN }] },
        }),
      ),
      vi.fn<typeof fetch>(async () => {
        throw new Error(TOKEN);
      }),
    ]) {
      const url = await gateway({ fetcher });
      const response = await post(url);
      expect([401, 502]).toContain(response.status);
      expect(await response.text()).not.toContain(TOKEN);
      expect(response.headers.get("location")).toBeNull();
      expect(fetcher).toHaveBeenCalledTimes(1);
    }
  });

  it("bounds request and response bodies and rejects SSE responses", async () => {
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json({ jsonrpc: "2.0", id: READ.id, result: { content: "x".repeat(512) } }),
    );
    const url = await gateway({ fetcher, maxRequestBytes: 128 });
    expect((await post(url, { ...READ, extra: "x".repeat(256) })).status).toBe(413);
    expect(fetcher).not.toHaveBeenCalled();
    const limitedResponse = await gateway({ fetcher, maxResponseBytes: 128 });
    expect((await post(limitedResponse)).status).toBe(502);
    const sse = await gateway({
      fetcher: async () =>
        new Response(`data: ${TOKEN}`, { headers: { "Content-Type": "text/event-stream" } }),
    });
    const response = await post(sse);
    expect(response.status).toBe(502);
    expect(await response.text()).not.toContain(TOKEN);
  });

  it("times out a stalled upstream and cancels the outbound request", async () => {
    vi.useFakeTimers();
    const started = Promise.withResolvers<void>();
    const captured: { signal?: AbortSignal | null } = {};
    const fetcher = vi.fn<typeof fetch>(async (_url, options) => {
      captured.signal = options?.signal ?? null;
      started.resolve();
      return new Promise<Response>(() => undefined);
    });
    const url = await gateway({ fetcher, timeoutMs: 100 });
    const pending = post(url);
    await vi.advanceTimersByTimeAsync(0);
    await started.promise;
    await vi.advanceTimersByTimeAsync(99);
    expect(captured.signal?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    const response = await pending;
    expect(response.status).toBe(504);
    expect(captured.signal?.aborted).toBe(true);
  });
});
