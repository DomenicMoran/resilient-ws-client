import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { computeBackoffMs, createClient, type WebSocketConstructor, type WebSocketLike } from "./index";

describe("computeBackoffMs", () => {
  it("grows exponentially with the attempt number, without jitter", () => {
    const random = () => 0.5; // midpoint -> jitter cancels out
    expect(computeBackoffMs(0, { baseMs: 500, factor: 2, random })).toBe(500);
    expect(computeBackoffMs(1, { baseMs: 500, factor: 2, random })).toBe(1000);
    expect(computeBackoffMs(2, { baseMs: 500, factor: 2, random })).toBe(2000);
    expect(computeBackoffMs(3, { baseMs: 500, factor: 2, random })).toBe(4000);
  });

  it("caps the delay", () => {
    const random = () => 0.5;
    expect(computeBackoffMs(10, { baseMs: 500, factor: 2, capMs: 30000, random })).toBe(30000);
  });

  it("applies up to ±10% jitter around the exponential value", () => {
    const base = 500;
    const atMin = computeBackoffMs(0, { baseMs: base, factor: 2, random: () => 0 });
    const atMax = computeBackoffMs(0, { baseMs: base, factor: 2, random: () => 1 });
    expect(atMin).toBe(450); // base - 10%
    expect(atMax).toBe(550); // base + 10%
  });

  it("treats negative or fractional attempts as attempt 0", () => {
    const random = () => 0.5;
    expect(computeBackoffMs(-5, { baseMs: 500, factor: 2, random })).toBe(500);
    expect(computeBackoffMs(0.9, { baseMs: 500, factor: 2, random })).toBe(500);
  });

  it("never returns a negative delay", () => {
    expect(computeBackoffMs(0, { baseMs: 0, factor: 2, random: () => 0 })).toBeGreaterThanOrEqual(0);
  });
});

// --- createClient: fake WebSocket, no real network --------------------------

class FakeWebSocket implements WebSocketLike {
  static instances: FakeWebSocket[] = [];
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;

  readonly OPEN = FakeWebSocket.OPEN;
  readyState = FakeWebSocket.CONNECTING;
  onopen: ((event: unknown) => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  onclose: ((event: unknown) => void) | null = null;
  sent: string[] = [];
  url: string;
  protocols?: string | string[];

  constructor(url: string, protocols?: string | string[]) {
    this.url = url;
    this.protocols = protocols;
    FakeWebSocket.instances.push(this);
  }

  send(data: string): void {
    if (this.readyState !== FakeWebSocket.OPEN) throw new Error("not open");
    this.sent.push(data);
  }

  close(): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.({});
  }

  // --- test helpers, not part of the real WebSocket interface ---
  open(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.({});
  }

  receive(data: unknown): void {
    this.onmessage?.({ data: JSON.stringify(data) });
  }

  drop(): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.({});
  }
}

const FakeWebSocketCtor = FakeWebSocket as unknown as WebSocketConstructor;

beforeEach(() => {
  vi.useFakeTimers();
  FakeWebSocket.instances = [];
});

afterEach(() => {
  vi.useRealTimers();
});

describe("createClient", () => {
  it("goes through connecting -> connected -> ready on the first message", () => {
    const states: string[] = [];
    const client = createClient({
      url: "wss://example.com/ws",
      WebSocketImpl: FakeWebSocketCtor,
      onState: (s) => states.push(s),
      random: () => 0.5,
    });

    client.connect();
    expect(states).toEqual(["connecting"]);

    const socket = FakeWebSocket.instances[0]!;
    socket.open();
    expect(states).toEqual(["connecting", "connected"]);

    socket.receive({ type: "hello" });
    expect(states).toEqual(["connecting", "connected", "ready"]);
  });

  it("queues a message sent while disconnected and delivers it once connected", () => {
    const client = createClient({ url: "wss://example.com/ws", WebSocketImpl: FakeWebSocketCtor, random: () => 0.5 });
    client.connect();
    client.send({ type: "greeting" });
    expect(client.pendingCount()).toBe(1);

    const socket = FakeWebSocket.instances[0]!;
    expect(socket.sent).toEqual([]); // not open yet
    socket.open();
    expect(socket.sent).toHaveLength(1);
    const sent = JSON.parse(socket.sent[0]!);
    expect(sent.type).toBe("greeting");
    expect(sent.id).toBeTruthy();
  });

  it("removes a message from the queue once it is acknowledged", () => {
    const client = createClient({ url: "wss://example.com/ws", WebSocketImpl: FakeWebSocketCtor, random: () => 0.5 });
    client.connect();
    const id = client.send({ type: "greeting" });
    const socket = FakeWebSocket.instances[0]!;
    socket.open();
    expect(client.pendingCount()).toBe(1);

    socket.receive({ type: "ack", id });
    expect(client.pendingCount()).toBe(0);
  });

  it("resends unacknowledged messages, in order, after a reconnect", () => {
    const client = createClient({ url: "wss://example.com/ws", WebSocketImpl: FakeWebSocketCtor, random: () => 0.5 });
    client.connect();
    const idA = client.send({ type: "a" });
    const idB = client.send({ type: "b" });
    const first = FakeWebSocket.instances[0]!;
    first.open();
    expect(first.sent).toHaveLength(2);

    // Connection drops before either message is acknowledged.
    first.drop();
    // Reconnect happens after a backoff delay.
    vi.runOnlyPendingTimers();
    const second = FakeWebSocket.instances[1]!;
    expect(second).toBeDefined();
    second.open();

    expect(second.sent).toHaveLength(2);
    expect(JSON.parse(second.sent[0]!)).toMatchObject({ type: "a", id: idA });
    expect(JSON.parse(second.sent[1]!)).toMatchObject({ type: "b", id: idB });
    expect(client.pendingCount()).toBe(2);
  });

  it("does not resend a message already acknowledged before the drop", () => {
    const client = createClient({ url: "wss://example.com/ws", WebSocketImpl: FakeWebSocketCtor, random: () => 0.5 });
    client.connect();
    const idA = client.send({ type: "a" });
    const first = FakeWebSocket.instances[0]!;
    first.open();
    first.receive({ type: "ack", id: idA });
    expect(client.pendingCount()).toBe(0);

    first.drop();
    vi.runOnlyPendingTimers();
    const second = FakeWebSocket.instances[1]!;
    second.open();
    expect(second.sent).toEqual([]);
  });

  it("reconnects with growing backoff after repeated drops, then resets on success", () => {
    const client = createClient({
      url: "wss://example.com/ws",
      WebSocketImpl: FakeWebSocketCtor,
      backoffBaseMs: 100,
      backoffFactor: 2,
      random: () => 0.5, // no jitter noise
    });
    client.connect();
    FakeWebSocket.instances[0]!.drop();

    expect(vi.getTimerCount()).toBe(1);
    vi.advanceTimersByTime(99);
    expect(FakeWebSocket.instances).toHaveLength(1); // not yet
    vi.advanceTimersByTime(1);
    expect(FakeWebSocket.instances).toHaveLength(2); // reconnected at 100ms

    FakeWebSocket.instances[1]!.drop();
    vi.advanceTimersByTime(199);
    expect(FakeWebSocket.instances).toHaveLength(2);
    vi.advanceTimersByTime(1);
    expect(FakeWebSocket.instances).toHaveLength(3); // second attempt backs off to 200ms

    // A successful connection resets the attempt counter.
    FakeWebSocket.instances[2]!.open();
    FakeWebSocket.instances[2]!.drop();
    vi.advanceTimersByTime(99);
    expect(FakeWebSocket.instances).toHaveLength(3);
    vi.advanceTimersByTime(1);
    expect(FakeWebSocket.instances).toHaveLength(4); // back to the 100ms base delay
  });

  it("stops reconnecting once close() is called", () => {
    const client = createClient({ url: "wss://example.com/ws", WebSocketImpl: FakeWebSocketCtor, backoffBaseMs: 100, random: () => 0.5 });
    client.connect();
    client.close();
    expect(FakeWebSocket.instances[0]!.readyState).toBe(FakeWebSocket.CLOSED);
    vi.advanceTimersByTime(10_000);
    expect(FakeWebSocket.instances).toHaveLength(1); // no reconnect after close()
  });

  it("treats a getSocketOptions() throw the same as a failed connection attempt", () => {
    const onError = vi.fn();
    const states: string[] = [];
    const client = createClient({
      url: "wss://example.com/ws",
      WebSocketImpl: FakeWebSocketCtor,
      backoffBaseMs: 100,
      random: () => 0.5,
      onError,
      onState: (s) => states.push(s),
      getSocketOptions: () => {
        throw new Error("missing certificate");
      },
    });
    client.connect();
    expect(onError).toHaveBeenCalledTimes(1);
    expect(states.at(-1)).toBe("disconnected");
    expect(FakeWebSocket.instances).toHaveLength(0);

    vi.advanceTimersByTime(100);
    // The regular backoff still applies, and the next attempt uses the same path.
    expect(onError).toHaveBeenCalledTimes(2);
  });
});
