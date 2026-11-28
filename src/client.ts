import net from 'node:net';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { BusError, errorMessage } from './errors';
import type { BusErrorCode } from './errors';
import { parseResponse } from './protocol';
import type { AnyResponse, Op } from './protocol';
import type {
  AckResult,
  HelloResult,
  LeasedMessage,
  ProgressEntry,
  PublishResult,
  ReclaimResult,
  Stats,
  SubscribeResult,
  SubscriptionInfo,
} from './types';

export interface ClientOptions {
  /**
   * `unix:/path/to.sock`, `tcp:127.0.0.1:7000`, a bare path, or a data
   * directory containing `farmbus.endpoint.json`.
   */
  endpoint: string;
  /** Milliseconds to wait for a response frame (default 30s). */
  requestTimeoutMs?: number;
  connectTimeoutMs?: number;
}

export interface LeaseOptions {
  /** Override the broker's default lease duration. */
  leaseMs?: number;
}

interface Pending {
  resolve(value: unknown): void;
  reject(error: Error): void;
  timer: NodeJS.Timeout;
}

interface ResolvedEndpoint {
  connect: net.NetConnectOpts;
  label: string;
}

function resolveEndpoint(endpoint: string): ResolvedEndpoint {
  const trimmed = endpoint.trim();
  if (trimmed.startsWith('tcp:')) {
    const rest = trimmed.slice(4);
    const idx = rest.lastIndexOf(':');
    if (idx <= 0) throw new BusError('INVALID_PARAMS', `bad tcp endpoint ${trimmed}`);
    const host = rest.slice(0, idx);
    const port = Number(rest.slice(idx + 1));
    if (!Number.isInteger(port) || port <= 0) {
      throw new BusError('INVALID_PARAMS', `bad tcp port in ${trimmed}`);
    }
    return { connect: { host, port }, label: trimmed };
  }
  if (trimmed.startsWith('unix:')) {
    return { connect: { path: trimmed.slice(5) }, label: trimmed };
  }
  // A directory: look for the endpoint description the server wrote, falling
  // back to the conventional socket path.
  if (existsSync(path.join(trimmed, 'farmbus.endpoint.json'))) {
    const info = JSON.parse(readFileSync(path.join(trimmed, 'farmbus.endpoint.json'), 'utf8')) as {
      transport?: string;
      socketPath?: string | null;
      tcpPort?: number | null;
    };
    if (info.transport === 'tcp' && typeof info.tcpPort === 'number') {
      return { connect: { host: '127.0.0.1', port: info.tcpPort }, label: `tcp:127.0.0.1:${info.tcpPort}` };
    }
    if (typeof info.socketPath === 'string') {
      return { connect: { path: info.socketPath }, label: `unix:${info.socketPath}` };
    }
  }
  return { connect: { path: trimmed }, label: `unix:${trimmed}` };
}

/**
 * One independent connection to the broker.  Frames are newline-delimited
 * JSON with a per-connection request id, so several clients (or several
 * connections from one process) never interfere with each other.
 */
export class BusClient {
  private readonly options: ClientOptions;
  private readonly target: ResolvedEndpoint;
  private socket: net.Socket | null = null;
  private connecting: Promise<void> | null = null;
  private buffer = '';
  private nextId = 1;
  private readonly pending = new Map<number, Pending>();
  private closedExplicitly = false;
  private terminalError: Error | null = null;

  constructor(options: ClientOptions) {
    this.options = options;
    this.target = resolveEndpoint(options.endpoint);
  }

  get endpoint(): string {
    return this.target.label;
  }

  async connect(): Promise<this> {
    await this.ensureConnected();
    return this;
  }

  async close(): Promise<void> {
    this.closedExplicitly = true;
    const socket = this.socket;
    this.socket = null;
    this.connecting = null;
    this.terminalError = new BusError('CLIENT_CLOSED', 'client closed');
    for (const [, pending] of this.pending) {
      clearTimeout(pending.timer);
      pending.reject(this.terminalError);
    }
    this.pending.clear();
    if (socket) {
      await new Promise<void>((resolve) => {
        socket.once('close', () => resolve());
        socket.destroy();
        // destroy() emits close asynchronously; do not hang if it already did.
        setTimeout(resolve, 250).unref();
      });
    }
  }

  // ------------------------------------------------------------ typed calls

  async hello(): Promise<HelloResult> {
    return (await this.call('hello')) as HelloResult;
  }

  async ping(): Promise<{ pong: true; at: number }> {
    return (await this.call('ping')) as { pong: true; at: number };
  }

  async publish(node: string, body: unknown): Promise<PublishResult> {
    return (await this.call('publish', { node, body })) as PublishResult;
  }

  async subscribe(subscription?: string): Promise<SubscribeResult> {
    return (await this.call('subscribe', subscription === undefined ? {} : { subscription })) as SubscribeResult;
  }

  async unsubscribe(subscription: string): Promise<{ removed: boolean }> {
    return (await this.call('unsubscribe', { subscription })) as { removed: boolean };
  }

  /** Returns the next claimable version, or null when nothing is due. */
  async lease(subscription: string, options: LeaseOptions = {}): Promise<LeasedMessage | null> {
    const params: Record<string, unknown> = { subscription };
    if (options.leaseMs !== undefined) params.leaseMs = options.leaseMs;
    return (await this.call('lease', params)) as LeasedMessage | null;
  }

  async ack(subscription: string, node: string, leaseToken: string, seq?: number): Promise<AckResult> {
    const params: Record<string, unknown> = { subscription, node, leaseToken };
    if (seq !== undefined) params.seq = seq;
    return (await this.call('ack', params)) as AckResult;
  }

  async release(subscription: string, node: string, leaseToken: string): Promise<{ released: true; seq: number }> {
    return (await this.call('release', { subscription, node, leaseToken })) as {
      released: true;
      seq: number;
    };
  }

  async stats(): Promise<Stats> {
    return (await this.call('stats')) as Stats;
  }

  async reclaim(): Promise<ReclaimResult> {
    return (await this.call('reclaim')) as ReclaimResult;
  }

  async progress(subscription: string): Promise<ProgressEntry[]> {
    return (await this.call('progress', { subscription })) as ProgressEntry[];
  }

  async subscriptions(): Promise<SubscriptionInfo[]> {
    return (await this.call('subscriptions')) as SubscriptionInfo[];
  }

  /**
   * Leases until the broker reports nothing due.  Stops as soon as one node's
   * lease is outstanding (the caller must ack it) or the idle budget elapses.
   * Convenience for consumers; they may also drive `lease` directly.
   */
  async leaseBatch(subscription: string, max = 64, options: LeaseOptions = {}): Promise<LeasedMessage[]> {
    const out: LeasedMessage[] = [];
    while (out.length < max) {
      const msg = await this.lease(subscription, options);
      if (!msg) break;
      out.push(msg);
    }
    return out;
  }

  // --------------------------------------------------------------- plumbing

  private async call(op: Op, params?: unknown): Promise<unknown> {
    await this.ensureConnected();
    const socket = this.socket;
    if (!socket || socket.destroyed) {
      throw new BusError('CLIENT_CLOSED', 'connection is not open');
    }
    const id = this.nextId;
    this.nextId = this.nextId >= Number.MAX_SAFE_INTEGER ? 1 : this.nextId + 1;
    const frame: Record<string, unknown> = { id, op };
    if (params !== undefined) frame.params = params;
    const timeoutMs = this.options.requestTimeoutMs ?? 30_000;
    const line = `${JSON.stringify(frame)}\n`;
    return new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new BusError('REQUEST_TIMEOUT', `${op} timed out after ${timeoutMs}ms`));
      }, timeoutMs);
      timer.unref();
      this.pending.set(id, { resolve, reject, timer });
      socket.write(line, (error) => {
        if (!error) return;
        const pending = this.pending.get(id);
        if (!pending) return;
        this.pending.delete(id);
        clearTimeout(pending.timer);
        pending.reject(new BusError('CLIENT_CLOSED', errorMessage(error)));
      });
    });
  }

  private ensureConnected(): Promise<void> {
    if (this.closedExplicitly) {
      return Promise.reject(new BusError('CLIENT_CLOSED', 'client is closed'));
    }
    if (this.socket && !this.socket.destroyed) return Promise.resolve();
    if (this.connecting) return this.connecting;
    this.connecting = new Promise<void>((resolve, reject) => {
      const socket = net.createConnection(this.target.connect);
      this.socket = socket;
      const connectTimer = setTimeout(() => {
        socket.destroy();
        reject(new BusError('CLIENT_CLOSED', `could not connect to ${this.target.label} in time`));
      }, this.options.connectTimeoutMs ?? 5_000);
      connectTimer.unref();

      const settleError = (error: Error): void => {
        clearTimeout(connectTimer);
        this.connecting = null;
        this.terminalError = error;
        reject(error);
        this.failAll(error);
      };

      socket.setEncoding('utf8');
      socket.setNoDelay(true);
      socket.once('connect', () => {
        clearTimeout(connectTimer);
        this.connecting = null;
        socket.on('data', (chunk: string) => this.onData(chunk));
        socket.on('error', (error) => {
          this.terminalError = error;
          this.failAll(new BusError('CLIENT_CLOSED', errorMessage(error)));
        });
        socket.on('close', () => {
          if (this.socket === socket) this.socket = null;
          if (!this.closedExplicitly) {
            const error = new BusError('CLIENT_CLOSED', 'connection to broker closed');
            this.terminalError = error;
            this.failAll(error);
          }
        });
        resolve();
      });
      socket.once('error', (error) => settleError(new BusError('CLIENT_CLOSED', errorMessage(error))));
    });
    return this.connecting;
  }

  private onData(chunk: string): void {
    this.buffer += chunk;
    let newline = this.buffer.indexOf('\n');
    while (newline >= 0) {
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      if (line.trim().length > 0) this.onFrame(line);
      newline = this.buffer.indexOf('\n');
    }
  }

  private onFrame(line: string): void {
    let response: AnyResponse;
    try {
      response = parseResponse(line);
    } catch (error) {
      this.failAll(error as Error);
      return;
    }
    const pending = this.pending.get(response.id);
    if (!pending) return;
    this.pending.delete(response.id);
    clearTimeout(pending.timer);
    if (response.ok) pending.resolve(response.result);
    else pending.reject(new BusError(response.error.code as BusErrorCode, response.error.message));
  }

  private failAll(error: Error): void {
    for (const [, pending] of this.pending) {
      clearTimeout(pending.timer);
      pending.reject(error);
    }
    this.pending.clear();
  }
}

/** Shortcut: connect and return a ready client. */
export async function connect(options: ClientOptions): Promise<BusClient> {
  return new BusClient(options).connect();
}
