export const RELAY_FRAME_PROTOCOL = "t3.agent-relay.frame.v1";
export const RELAY_FRAME_LIMITS = {
  concurrency: 8,
  requestBytes: 64 * 1024,
  responseBytes: 2 * 1024 * 1024,
  headerBytes: 32 * 1024,
  deadlineMs: 15_000,
  handshakeMs: 10_000,
} as const;

type HeaderPairs = [string, string][];
type RelayFrameRequest = {
  type: "request";
  id: number;
  url: string;
  method: "GET" | "POST";
  headers: HeaderPairs;
  body: ArrayBuffer | null;
};

export function relayFrameRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function relayFrameId(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

export function relayFrameUrl(value: string): string {
  const url = new URL(value);
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  const query = [...url.searchParams];
  if (
    value.length > 2_048 ||
    /[\u0000-\u0020\u007f]/u.test(value) ||
    !(url.protocol === "https:" || (url.protocol === "http:" && loopback)) ||
    url.username ||
    url.password ||
    url.hash ||
    value.includes("#") ||
    (query.length > 0 &&
      !(query.length === 1 && query[0]?.[0] === "limit" && query[0]?.[1] === "50"))
  )
    throw new TypeError(
      "Agent Relay requires HTTPS or HTTP loopback, without credentials, fragments or arbitrary queries.",
    );
  return url.href;
}

export function relayFrameHeaders(value: unknown, request: boolean): HeaderPairs {
  if (!Array.isArray(value) || value.length > 32) throw new TypeError("Unsupported Relay headers.");
  const allowed = new Set(
    request
      ? ["accept", "authorization", "content-type", "mcp-session-id", "mcp-protocol-version"]
      : ["content-type", "mcp-session-id", "mcp-protocol-version", "retry-after"],
  );
  const pairs: HeaderPairs = [];
  let bytes = 0;
  for (const item of value) {
    if (
      !Array.isArray(item) ||
      item.length !== 2 ||
      typeof item[0] !== "string" ||
      typeof item[1] !== "string"
    ) {
      throw new TypeError("Unsupported Relay headers.");
    }
    const name = item[0].toLowerCase();
    if (!allowed.has(name)) {
      if (request) throw new TypeError("Unsupported Relay headers.");
      continue;
    }
    bytes += new TextEncoder().encode(name + item[1]).byteLength;
    if (bytes > RELAY_FRAME_LIMITS.headerBytes || /[\r\n\u0000]/u.test(item[1])) {
      throw new TypeError("Unsupported Relay headers.");
    }
    pairs.push([name, item[1]]);
  }
  return [...new Headers(pairs)];
}

function aborted() {
  return new DOMException("Agent Relay request was canceled.", "AbortError");
}

export function relayFrameAbortable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(aborted());
    signal.addEventListener("abort", abort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", abort);
        resolve(value);
      },
      () => {
        signal.removeEventListener("abort", abort);
        reject(new TypeError("Agent Relay frame request failed."));
      },
    );
    if (signal.aborted) abort();
  });
}

export async function relayFrameBody(
  stream: ReadableStream<Uint8Array> | null,
  limit: number,
  signal: AbortSignal,
): Promise<ArrayBuffer> {
  if (signal.aborted) throw aborted();
  if (!stream) return new ArrayBuffer(0);
  const reader = stream.getReader();
  const cancel = () => {
    void reader.cancel().catch(() => {});
  };
  signal.addEventListener("abort", cancel, { once: true });
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    while (true) {
      const chunk = await relayFrameAbortable(reader.read(), signal);
      if (signal.aborted) throw aborted();
      if (chunk.done) break;
      bytes += chunk.value.byteLength;
      if (bytes > limit) {
        cancel();
        throw new RangeError("Agent Relay transport body limit exceeded.");
      }
      chunks.push(chunk.value);
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
  const result = new Uint8Array(bytes);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result.buffer;
}

type PendingRequest = {
  finish: (response?: Response, error?: Error) => void;
};

/** Desktop strips the main window's synthetic Origin; a same-origin child keeps its browser Origin. */
export function createRelayFrameTransport(): {
  fetch: typeof globalThis.fetch;
  dispose: () => void;
} {
  let disposed = false;
  let frame: HTMLIFrameElement | null = null;
  let port: MessagePort | null = null;
  let initialization: Promise<MessagePort> | null = null;
  let rejectInitialization: (() => void) | null = null;
  let removeHandshake: (() => void) | null = null;
  let nextId = 0;
  const pending = new Map<number, PendingRequest>();

  function dispose() {
    if (disposed) return;
    disposed = true;
    for (const entry of pending.values()) entry.finish(undefined, aborted());
    rejectInitialization?.();
    rejectInitialization = null;
    removeHandshake?.();
    removeHandshake = null;
    try {
      port?.postMessage({ type: "dispose" });
    } catch {
      /* The frame may already be gone. */
    }
    if (port) {
      port.onmessage = null;
      port.onmessageerror = null;
      port.close();
    }
    port = null;
    initialization = null;
    frame?.remove();
    frame = null;
  }

  function initialize(): Promise<MessagePort> {
    if (initialization) return initialization;
    const ready = Promise.withResolvers<MessagePort>();
    initialization = ready.promise;
    rejectInitialization = () => ready.reject(aborted());
    const origin = window.location.origin;
    const url = new URL(
      `${import.meta.env.BASE_URL}agent-relay-transport.html`,
      window.location.href,
    );
    if (origin === "null" || url.protocol !== location.protocol || url.host !== location.host) {
      ready.reject(new TypeError("Agent Relay requires a same-origin frontend transport."));
      return initialization;
    }
    frame = document.createElement("iframe");
    frame.hidden = true;
    frame.tabIndex = -1;
    frame.setAttribute("aria-hidden", "true");
    frame.dataset.agentRelayTransport = "";
    frame.referrerPolicy = "no-referrer";
    frame.src = url.href;
    const fail = () => {
      ready.reject(new TypeError("Agent Relay frame transport is unavailable."));
      dispose();
    };
    const timeout = setTimeout(fail, RELAY_FRAME_LIMITS.handshakeMs);
    const message = (event: MessageEvent<unknown>) => {
      if (
        event.origin !== origin ||
        event.source !== frame?.contentWindow ||
        !relayFrameRecord(event.data) ||
        event.data.type !== "ready" ||
        event.data.protocol !== RELAY_FRAME_PROTOCOL
      )
        return;
      window.removeEventListener("message", message);
      const channel = new MessageChannel();
      port = channel.port1;
      port.onmessageerror = fail;
      port.onmessage = (packet: MessageEvent<unknown>) => {
        const body = packet.data;
        if (!relayFrameRecord(body)) return;
        if (body.type === "connected" && body.protocol === RELAY_FRAME_PROTOCOL) {
          clearTimeout(timeout);
          rejectInitialization = null;
          ready.resolve(channel.port1);
          return;
        }
        if (!relayFrameId(body.id)) return;
        const entry = pending.get(body.id);
        if (!entry) return;
        if (body.type === "error") {
          entry.finish(
            undefined,
            new TypeError("Agent Relay frame request failed or exceeded its limits."),
          );
          return;
        }
        try {
          if (
            body.type !== "response" ||
            typeof body.status !== "number" ||
            !Number.isInteger(body.status) ||
            body.status < 200 ||
            body.status > 599 ||
            !(body.body instanceof ArrayBuffer) ||
            body.body.byteLength > RELAY_FRAME_LIMITS.responseBytes
          ) {
            throw new TypeError("Unsupported Relay response.");
          }
          const responseBody = [204, 205, 304].includes(body.status) ? null : body.body;
          entry.finish(
            new Response(responseBody, {
              status: body.status,
              headers: relayFrameHeaders(body.headers, false),
            }),
          );
        } catch {
          entry.finish(
            undefined,
            new TypeError("Agent Relay returned an unsupported frame response."),
          );
        }
      };
      port.start();
      try {
        frame?.contentWindow?.postMessage(
          { type: "connect", protocol: RELAY_FRAME_PROTOCOL },
          origin,
          [channel.port2],
        );
      } catch {
        channel.port2.close();
        fail();
      }
    };
    removeHandshake = () => {
      clearTimeout(timeout);
      window.removeEventListener("message", message);
    };
    frame.addEventListener("error", fail, { once: true });
    window.addEventListener("message", message);
    document.body.append(frame);
    return ready.promise;
  }

  const frameFetch: typeof globalThis.fetch = async (input, init) => {
    if (disposed) throw aborted();
    if (pending.size >= RELAY_FRAME_LIMITS.concurrency)
      throw new RangeError("Too many concurrent Agent Relay requests.");
    let request: Request;
    try {
      const target =
        input instanceof Request ? input.url : input instanceof URL ? input.href : input;
      relayFrameUrl(new URL(target, window.location.href).href);
      request = new Request(input, {
        ...init,
        cache: "no-store",
        credentials: "omit",
        redirect: "error",
        referrerPolicy: "no-referrer",
        mode: "cors",
      });
    } catch {
      throw new TypeError("Unsupported Agent Relay frame request.");
    }
    const url = relayFrameUrl(request.url);
    const method = request.method;
    if (method !== "GET" && method !== "POST")
      throw new TypeError("Agent Relay frame transport only supports GET and POST.");
    const headers = relayFrameHeaders([...request.headers], true);
    const id = ++nextId;
    const result = Promise.withResolvers<Response>();
    const controller = new AbortController();
    let finished = false;
    const cancel = () => entry.finish(undefined, aborted());
    const timer = setTimeout(
      () =>
        entry.finish(
          undefined,
          new DOMException("Agent Relay frame request timed out.", "TimeoutError"),
        ),
      RELAY_FRAME_LIMITS.deadlineMs,
    );
    const entry: PendingRequest = {
      finish(response, error) {
        if (finished) return;
        finished = true;
        pending.delete(id);
        clearTimeout(timer);
        request.signal.removeEventListener("abort", cancel);
        if (error) {
          controller.abort();
          try {
            port?.postMessage({ type: "abort", id });
          } catch {
            /* A disposed port needs no cancellation. */
          }
          result.reject(error);
        } else if (response) result.resolve(response);
      },
    };
    pending.set(id, entry);
    request.signal.addEventListener("abort", cancel, { once: true });
    if (request.signal.aborted) cancel();
    void (async () => {
      try {
        const bytes = await relayFrameBody(
          request.body,
          RELAY_FRAME_LIMITS.requestBytes,
          controller.signal,
        );
        if (finished || disposed) return;
        const activePort = await relayFrameAbortable(initialize(), controller.signal);
        if (finished || disposed) return;
        const body = method === "POST" ? bytes : null;
        const payload: RelayFrameRequest = {
          type: "request",
          id,
          url,
          method,
          headers,
          body,
        };
        activePort.postMessage(payload, body ? [body] : []);
      } catch {
        entry.finish(
          undefined,
          new TypeError("Agent Relay frame transport could not complete this request."),
        );
      }
    })();
    return result.promise;
  };
  return { fetch: frameFetch, dispose };
}
