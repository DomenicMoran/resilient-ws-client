/**
 * A reconnecting WebSocket client with exponential backoff and a
 * send-with-acknowledgement queue.
 *
 * Runs without a DOM: the WebSocket implementation is injected
 * (`WebSocketImpl`), so the same code works with a browser's
 * `globalThis.WebSocket`, Node's `ws` package, or a fake in tests.
 *
 * State machine: `disconnected -> connecting -> connected -> ready`
 *   disconnected – no connection (initial state, or after a connection loss)
 *   connecting   – the WebSocket handshake is in progress
 *   connected    – the WebSocket connection is open (transport level)
 *   ready         – the first message from the server has arrived
 *                   (application-level confirmation — a server that rejects
 *                   the connection at the application layer and closes
 *                   without ever sending a message will therefore never
 *                   reach "ready")
 *
 * Backoff on disconnect: exponential with jitter, configurable base, factor,
 * and cap (`computeBackoffMs` is pure and independently testable).
 *
 * Send queue: every sent message gets an "id". Until the server acknowledges
 * it with `{ type: "ack", id }`, it stays in the queue and is resent (in
 * order) on every reconnect. Acknowledged messages are removed from the
 * queue and never resent.
 */

export type ClientState = "disconnected" | "connecting" | "connected" | "ready";

export interface BackoffOptions {
  /** Delay before the first retry, in milliseconds. Default 500. */
  baseMs?: number;
  /** Multiplier applied to the delay on each subsequent attempt. Default 2. */
  factor?: number;
  /** Upper bound on the delay, in milliseconds, before jitter is applied. Default 30000. */
  capMs?: number;
  /** Source of randomness in [0, 1). Defaults to `Math.random`; inject a fake in tests. */
  random?: () => number;
}

/**
 * Computes the delay before the next connection attempt.
 * `attempt` starts at 0 (the first reconnect attempt after a disconnect).
 * ±10% jitter is applied around the exponential value to avoid every client
 * of a fleet retrying in lockstep.
 */
export function computeBackoffMs(attempt: number, options: BackoffOptions = {}): number {
  const { baseMs = 500, factor = 2, capMs = 30000, random = Math.random } = options;
  const exponent = Math.max(0, Math.floor(attempt));
  const exponential = baseMs * Math.pow(factor, exponent);
  const uncapped = Math.min(exponential, capMs);
  const jitterSpan = uncapped * 0.2;
  const withJitter = uncapped - jitterSpan / 2 + random() * jitterSpan;
  return Math.max(0, Math.min(capMs, Math.round(withJitter)));
}

/** The subset of the WebSocket interface this package relies on. */
export interface WebSocketLike {
  readyState: number;
  OPEN: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { data: unknown }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  onclose: ((event: unknown) => void) | null;
}

export type WebSocketConstructor = new (url: string, protocols?: string | string[], options?: unknown) => WebSocketLike;

export interface CreateClientOptions {
  /** The WebSocket URL to connect to. */
  url: string;
  /** Sent as the WebSocket sub-protocol (`Sec-WebSocket-Protocol`), the common way to pass a bearer token during the handshake. */
  token?: string;
  /** WebSocket constructor to use: `globalThis.WebSocket` in a browser, the `ws` package in Node, or a fake in tests. */
  WebSocketImpl?: WebSocketConstructor;
  /** Called on every state transition. */
  onState?: (state: ClientState) => void;
  /** Called for every message other than an acknowledgement. */
  onMessage?: (data: unknown) => void;
  /** Called on connection errors and on a failed handshake attempt. */
  onError?: (error: unknown) => void;
  backoffBaseMs?: number;
  backoffFactor?: number;
  backoffCapMs?: number;
  random?: () => number;
  /**
   * Called on every connection attempt to produce a third constructor
   * argument for `WebSocketImpl` (for example TLS options or extra headers
   * for the `ws` package in Node). Unused in a browser, where `WebSocket`
   * only takes two arguments. If this throws, the failure is treated the
   * same as a failed connection attempt: `onError` fires and the regular
   * backoff applies — there is no special case for it.
   */
  getSocketOptions?: (() => unknown) | null;
}

export interface Client {
  /** Starts connecting. Safe to call once; reconnects happen automatically after that. */
  connect(): void;
  /**
   * Sends a message. Without an open connection, it is only queued and sent
   * on the next successful connection. Returns the message id.
   */
  send(message: Record<string, unknown>): string;
  /** Shuts the client down for good: no further automatic reconnects after this. */
  close(): void;
  /** The current state. */
  state(): ClientState;
  /** Number of messages sent but not yet acknowledged. */
  pendingCount(): number;
}

/** Creates a reconnecting WebSocket client. */
export function createClient(options: CreateClientOptions): Client {
  const {
    url,
    token = "",
    WebSocketImpl,
    onState = () => {},
    onMessage = () => {},
    onError = () => {},
    backoffBaseMs = 500,
    backoffFactor = 2,
    backoffCapMs = 30000,
    random = Math.random,
    getSocketOptions = null,
  } = options;

  if (!url) throw new Error("resilient-ws-client: 'url' is missing");
  const resolvedWS = WebSocketImpl ?? (globalThis as unknown as { WebSocket?: WebSocketConstructor }).WebSocket;
  if (!resolvedWS) {
    throw new Error("resilient-ws-client: WebSocketImpl is missing — inject globalThis.WebSocket in a browser, or the 'ws' package in Node");
  }
  const WS: WebSocketConstructor = resolvedWS;

  let ws: WebSocketLike | null = null;
  let state: ClientState = "disconnected";
  let attempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let closed = false;
  let firstMessageReceived = false;
  const queue = new Map<string, Record<string, unknown>>(); // id -> full message
  let counter = 0;

  function setState(next: ClientState): void {
    if (state === next) return;
    state = next;
    onState(next);
  }

  function nextId(): string {
    counter += 1;
    return `c-${Date.now()}-${counter}`;
  }

  function sendIfConnected(full: Record<string, unknown>): void {
    if (ws && ws.readyState === ws.OPEN) {
      ws.send(JSON.stringify(full));
    }
  }

  function flushQueue(): void {
    for (const message of queue.values()) sendIfConnected(message);
  }

  function send(message: Record<string, unknown>): string {
    const id = (message?.id as string | undefined) ?? nextId();
    const full = { ...message, id };
    queue.set(id, full);
    sendIfConnected(full);
    return id;
  }

  function scheduleReconnect(): void {
    if (closed) return;
    const delay = computeBackoffMs(attempt, {
      baseMs: backoffBaseMs,
      factor: backoffFactor,
      capMs: backoffCapMs,
      random,
    });
    attempt += 1;
    reconnectTimer = setTimeout(connect, delay);
  }

  function connect(): void {
    if (closed) return;
    setState("connecting");
    firstMessageReceived = false;

    try {
      const extraOptions = typeof getSocketOptions === "function" ? getSocketOptions() : null;
      if (extraOptions) {
        ws = token ? new WS(url, [token], extraOptions) : new WS(url, undefined, extraOptions);
      } else {
        ws = token ? new WS(url, [token]) : new WS(url);
      }
    } catch (e) {
      onError(e);
      setState("disconnected");
      scheduleReconnect();
      return;
    }

    ws.onopen = () => {
      attempt = 0;
      // Flush the previously queued (unacknowledged) messages BEFORE
      // reporting the state change: an onState("connected") handler that
      // itself calls send() would otherwise put the same, just-queued
      // message on the wire twice — once via the direct send() call, once
      // via the following flush of that same message.
      flushQueue();
      setState("connected");
    };

    ws.onmessage = (event) => {
      let data: { type?: string; id?: string; [key: string]: unknown };
      try {
        data = JSON.parse(String((event as { data?: unknown })?.data ?? event));
      } catch {
        return;
      }
      if (!firstMessageReceived) {
        firstMessageReceived = true;
        setState("ready");
      }
      if (data?.type === "ack" && data.id) {
        queue.delete(data.id);
        return;
      }
      onMessage(data);
    };

    ws.onerror = (event) => {
      onError((event as { error?: unknown })?.error ?? event);
    };

    ws.onclose = () => {
      setState("disconnected");
      if (!closed) scheduleReconnect();
    };
  }

  function close(): void {
    closed = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    if (ws) {
      try {
        ws.close(1000, "client closed");
      } catch {
        /* connection may already have been closed */
      }
    }
  }

  return {
    connect,
    send,
    close,
    state: () => state,
    pendingCount: () => queue.size,
  };
}
