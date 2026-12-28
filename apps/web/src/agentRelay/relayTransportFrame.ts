import {
  RELAY_FRAME_LIMITS,
  RELAY_FRAME_PROTOCOL,
  relayFrameAbortable,
  relayFrameBody,
  relayFrameHeaders,
  relayFrameId,
  relayFrameRecord,
  relayFrameUrl,
} from "./relayTransport";

function installFrame() {
  if (window.parent === window || location.origin === "null") return;
  const origin = location.origin;
  const active = new Map<number, AbortController>();
  let port: MessagePort | null = null;
  let disposed = false;
  function dispose() {
    if (disposed) return;
    disposed = true;
    for (const controller of active.values()) controller.abort();
    active.clear();
    port?.close();
    port = null;
    window.removeEventListener("message", connect);
    window.removeEventListener("pagehide", dispose);
  }
  async function request(body: Record<string, unknown>) {
    const id = body.id;
    if (!relayFrameId(id)) return;
    if (active.has(id) || active.size >= RELAY_FRAME_LIMITS.concurrency) {
      port?.postMessage({ type: "error", id });
      return;
    }
    const controller = new AbortController();
    active.set(id, controller);
    const timeout = setTimeout(() => controller.abort(), RELAY_FRAME_LIMITS.deadlineMs);
    try {
      if (
        typeof body.url !== "string" ||
        (body.method !== "GET" && body.method !== "POST") ||
        (body.body !== null &&
          (!(body.body instanceof ArrayBuffer) ||
            body.body.byteLength > RELAY_FRAME_LIMITS.requestBytes)) ||
        (body.method === "GET" && body.body !== null)
      ) {
        throw new TypeError("Unsupported Relay request.");
      }
      const url = relayFrameUrl(body.url);
      const response = await relayFrameAbortable(
        fetch(url, {
          method: body.method,
          headers: relayFrameHeaders(body.headers, true),
          body: body.body,
          cache: "no-store",
          credentials: "omit",
          redirect: "error",
          referrerPolicy: "no-referrer",
          mode: "cors",
          signal: controller.signal,
        }),
        controller.signal,
      );
      const bytes = await relayFrameBody(
        response.body,
        RELAY_FRAME_LIMITS.responseBytes,
        controller.signal,
      );
      if (disposed || controller.signal.aborted) return;
      port?.postMessage(
        {
          type: "response",
          id,
          status: response.status,
          headers: relayFrameHeaders([...response.headers], false),
          body: bytes,
        },
        [bytes],
      );
    } catch {
      if (!disposed) port?.postMessage({ type: "error", id });
    } finally {
      clearTimeout(timeout);
      active.delete(id);
    }
  }
  function connect(event: MessageEvent<unknown>) {
    if (
      disposed ||
      port ||
      event.source !== window.parent ||
      event.origin !== origin ||
      event.ports.length !== 1 ||
      !relayFrameRecord(event.data) ||
      event.data.type !== "connect" ||
      event.data.protocol !== RELAY_FRAME_PROTOCOL
    )
      return;
    port = event.ports[0] ?? null;
    if (!port) return;
    window.removeEventListener("message", connect);
    port.onmessageerror = dispose;
    port.onmessage = (packet: MessageEvent<unknown>) => {
      const body = packet.data;
      if (!relayFrameRecord(body)) return;
      if (body.type === "dispose") dispose();
      else if (body.type === "abort" && relayFrameId(body.id)) active.get(body.id)?.abort();
      else if (body.type === "request") void request(body);
    };
    port.start();
    port.postMessage({ type: "connected", protocol: RELAY_FRAME_PROTOCOL });
  }
  window.addEventListener("message", connect);
  window.addEventListener("pagehide", dispose);
  window.parent.postMessage({ type: "ready", protocol: RELAY_FRAME_PROTOCOL }, origin);
}

installFrame();
