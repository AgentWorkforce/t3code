import { describe, expect, it, vi } from "vite-plus/test";

import { stripDesktopOriginHeaders } from "../../../desktop/src/window/RemoteRequestHeaders";
import { createRelayFrameTransport, RELAY_FRAME_PROTOCOL } from "./relayTransport";

function ownedTransport() {
  const transport = createRelayFrameTransport();
  return { ...transport, [Symbol.dispose]: transport.dispose };
}

function iframe() {
  const element = document.querySelector<HTMLIFrameElement>("iframe[data-agent-relay-transport]");
  if (!element?.contentWindow) throw new Error("Relay transport frame was not mounted.");
  return { element, view: element.contentWindow as Window & typeof globalThis };
}

async function openFrame(transport: ReturnType<typeof createRelayFrameTransport>) {
  const url = new URL(`${import.meta.env.BASE_URL}agent-relay-transport.html`, location.href);
  const response = await transport.fetch(url);
  expect(response.status).toBe(200);
  return iframe();
}

describe("Relay iframe transport", () => {
  it("matches the exact stock header policy: packaged main strips Origin and a subframe preserves it", () => {
    const policy = { desktopOrigin: "t3code://app", mainWebContentsId: 7, isDevelopment: false };
    const requestHeaders = {
      Origin: "t3code://app",
      "Sec-Fetch-Mode": "cors",
      Authorization: "Bearer synthetic-test",
    };
    const details = { url: "http://127.0.0.1:8787/mcp", webContentsId: 7, requestHeaders };
    expect(stripDesktopOriginHeaders(policy, { ...details, frame: { parent: null } })).toEqual({
      Authorization: "Bearer synthetic-test",
    });
    // Undefined tells Electron to leave the original headers untouched; this is a pure policy check.
    expect(
      stripDesktopOriginHeaders(policy, { ...details, frame: { parent: {} } }),
    ).toBeUndefined();
    expect(requestHeaders.Origin).toBe("t3code://app");
  });

  it("opens one real same-origin frame lazily and routes bounded GET/POST responses through its private port", async () => {
    using transport = ownedTransport();
    expect(document.querySelector("iframe[data-agent-relay-transport]")).toBeNull();
    using mainFetch = vi
      .spyOn(window, "fetch")
      .mockRejectedValue(new Error("Main-window fetch must not be used"));
    const { element, view } = await openFrame(transport);
    expect(element.hidden).toBe(true);
    expect(new URL(element.src).origin).toBe(location.origin);
    using childFetch = vi.spyOn(view, "fetch").mockImplementation(
      async () =>
        new view.Response(JSON.stringify({ ok: true, data: "from child" }), {
          headers: { "Content-Type": "application/json", "Mcp-Session-Id": "synthetic-session" },
        }),
    );
    const response = await transport.fetch("http://127.0.0.1:8787/mcp", {
      method: "POST",
      headers: {
        Authorization: "Bearer synthetic-frame-token",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ jsonrpc: "2.0", method: "initialize", id: 1 }),
      credentials: "include",
      redirect: "follow",
      referrerPolicy: "unsafe-url",
    });
    expect(await response.json()).toEqual({ ok: true, data: "from child" });
    expect(response.headers.get("Mcp-Session-Id")).toBe("synthetic-session");
    const [url, options] = childFetch.mock.calls[0]!;
    expect(url).toBe("http://127.0.0.1:8787/mcp");
    expect(options).toMatchObject({
      cache: "no-store",
      credentials: "omit",
      redirect: "error",
      referrerPolicy: "no-referrer",
      mode: "cors",
    });
    expect(new Headers(options?.headers).get("Authorization")).toBe("Bearer synthetic-frame-token");
    expect(new TextDecoder().decode(options?.body as ArrayBuffer)).toContain("initialize");
    await transport.fetch("https://relay.example.test/v1/channels/general/messages?limit=50");
    expect(childFetch.mock.calls[1]?.[0]).toBe(
      "https://relay.example.test/v1/channels/general/messages?limit=50",
    );
    expect(document.querySelectorAll("iframe[data-agent-relay-transport]")).toHaveLength(1);
    expect(element.outerHTML).not.toContain("synthetic-frame-token");
    expect(mainFetch).not.toHaveBeenCalled();
  });

  it("rejects forged ready origins and sources, and ignores request messages outside the transferred port", async () => {
    using transport = ownedTransport();
    const append = document.body.append.bind(document.body);
    using _append = vi.spyOn(document.body, "append").mockImplementationOnce((...nodes) => {
      append(...nodes);
      const { view } = iframe();
      window.dispatchEvent(
        new MessageEvent("message", {
          origin: "https://untrusted.example.test",
          source: view,
          data: { type: "ready", protocol: RELAY_FRAME_PROTOCOL },
        }),
      );
      window.dispatchEvent(
        new MessageEvent("message", {
          origin: location.origin,
          source: window,
          data: { type: "ready", protocol: RELAY_FRAME_PROTOCOL },
        }),
      );
    });
    const { view } = await openFrame(transport);
    using childFetch = vi.spyOn(view, "fetch").mockResolvedValue(new view.Response("ok"));
    const delivered = Promise.withResolvers<void>();
    view.addEventListener("message", () => delivered.resolve(), { once: true });
    view.postMessage(
      {
        type: "request",
        id: 999,
        url: "https://untrusted.example.test/steal",
        method: "GET",
        headers: [],
        body: null,
      },
      location.origin,
    );
    await delivered.promise;
    expect(childFetch).not.toHaveBeenCalled();
    expect((await transport.fetch("https://relay.example.test/v1/channels")).status).toBe(200);
    expect(childFetch).toHaveBeenCalledTimes(1);
  });

  it("propagates cancellation, bounds concurrent work and rejects pending requests when disposed", async () => {
    using transport = ownedTransport();
    const { element, view } = await openFrame(transport);
    const entered = Promise.withResolvers<void>();
    const canceled = Promise.withResolvers<void>();
    using childFetch = vi.spyOn(view, "fetch").mockImplementation(
      (_input, options) =>
        new Promise<Response>((_resolve, reject) => {
          options?.signal?.addEventListener(
            "abort",
            () => {
              canceled.resolve();
              reject(new view.DOMException("canceled", "AbortError"));
            },
            { once: true },
          );
          entered.resolve();
        }),
    );
    const controller = new AbortController();
    const canceledResponse = transport
      .fetch("https://relay.example.test/v1/channels", { signal: controller.signal })
      .catch((error: unknown) => error);
    await entered.promise;
    controller.abort();
    expect(await canceledResponse).toMatchObject({ name: "AbortError" });
    await canceled.promise;

    const allEntered = Promise.withResolvers<void>();
    let inFlight = 0;
    childFetch.mockImplementation(() => {
      inFlight++;
      if (inFlight === 8) allEntered.resolve();
      return new Promise<Response>(() => {});
    });
    const pending = Array.from({ length: 8 }, () =>
      transport.fetch("https://relay.example.test/v1/channels").catch((error: unknown) => error),
    );
    await allEntered.promise;
    await expect(transport.fetch("https://relay.example.test/v1/channels")).rejects.toThrow(
      "Too many concurrent",
    );
    transport.dispose();
    for (const result of await Promise.all(pending))
      expect(result).toMatchObject({ name: "AbortError" });
    expect(element.isConnected).toBe(false);
    await expect(transport.fetch("https://relay.example.test/v1/channels")).rejects.toMatchObject({
      name: "AbortError",
    });
  });

  it("bounds response size and rejects unsafe requests before creating a frame", async () => {
    using transport = ownedTransport();
    for (const url of [
      "http://untrusted.example.test/mcp",
      "file:///private/file",
      "https://relay.example.test/mcp#secret",
      "https://relay.example.test/mcp?token=secret",
    ])
      await expect(transport.fetch(url)).rejects.toBeInstanceOf(TypeError);
    const rejectedUrl = await transport
      .fetch("https://user:synthetic-url-secret@example.test/mcp")
      .catch((error: unknown) => error);
    expect(rejectedUrl).toBeInstanceOf(TypeError);
    expect(String(rejectedUrl)).not.toContain("synthetic-url-secret");
    await expect(
      transport.fetch("https://relay.example.test/mcp", { method: "DELETE" }),
    ).rejects.toBeInstanceOf(TypeError);
    await expect(
      transport.fetch("https://relay.example.test/mcp", {
        method: "POST",
        body: "x".repeat(64 * 1024 + 1),
      }),
    ).rejects.toBeInstanceOf(TypeError);
    expect(document.querySelector("iframe[data-agent-relay-transport]")).toBeNull();
    const { view } = await openFrame(transport);
    using childFetch = vi
      .spyOn(view, "fetch")
      .mockResolvedValue(new view.Response(new Uint8Array(2 * 1024 * 1024 + 1)));
    await expect(transport.fetch("https://relay.example.test/v1/channels")).rejects.toThrow(
      "failed or exceeded its limits",
    );
    childFetch.mockRejectedValueOnce(new Error("Bearer synthetic-private-token"));
    const failure = await transport
      .fetch("https://relay.example.test/v1/channels")
      .catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(TypeError);
    expect(String(failure)).not.toContain("synthetic-private-token");
  });
});
