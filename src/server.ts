import { chmodSync, existsSync, rmSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { BusError, errorMessage, isBusError } from './errors';
import { OPS } from './protocol';
import type { AnyResponse, Op, RequestFrame } from './protocol';
import { Store } from './store';
import type { StoreOptions } from './store';
import type {
  AckResult,
  HelloResult,
  LeasedMessage,
  PublishResult,
  ReclaimResult,
  Stats,
  SubscribeResult,
} from './types';

export type { AckResult, HelloResult, LeasedMessage, PublishResult, ReclaimResult, Stats, SubscribeResult };

export interface ServeOptions extends StoreOptions {
  dataDir: string;
  /** Unix socket path (default: <dataDir>/farmbus.sock). */
  socketPath?: string;
  /** If set, also serve on TCP loopback. */
  tcpPort?: number;
  /** Disable the unix socket (used with tcpPort). */
  noSocket?: boolean;
}

export interface RunningServer {
  store: Store;
  socketPath: string | null;
  tcpPort: number | null;
  /** Endpoint string a client can pass as `endpoint`. */
  endpoint: string;
  close(): Promise<void>;
}

const MAX_FRAME_BYTES = 8 * 1024 * 1024;

function isOp(value: unknown): value is Op {
  return typeof value === 'string' && (OPS as readonly string[]).includes(value);
}

function requireObject(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new BusError('INVALID_PARAMS', 'params must be an object');
  }
  return value as Record<string, unknown>;
}

function requireString(params: Record<string, unknown>, key: string): string {
  const value = params[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new BusError('INVALID_PARAMS', `params.${key} must be a non-empty string`);
  }
  return value;
}

function optionalNumber(params: Record<string, unknown>, key: string): number | undefined {
  const value = params[key];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new BusError('INVALID_PARAMS', `params.${key} must be a number`);
  }
  return value;
}

function dispatch(store: Store, op: Op, rawParams: unknown): unknown {
  const params = rawParams === undefined ? {} : requireObject(rawParams);
  switch (op) {
    case 'hello':
      return store.hello();
    case 'ping':
      return { pong: true, at: Date.now() };
    case 'publish': {
      if (!('body' in params)) throw new BusError('INVALID_PARAMS', 'params.body is required');
      return store.publish(requireString(params, 'node'), params.body);
    }
    case 'subscribe':
      return store.subscribe(
        params.subscription === undefined || params.subscription === null
          ? undefined
          : requireString(params, 'subscription'),
      );
    case 'unsubscribe':
      return store.unsubscribe(requireString(params, 'subscription'));
    case 'lease':
      return store.lease(requireString(params, 'subscription'), optionalNumber(params, 'leaseMs'));
    case 'ack':
      return store.ack(
        requireString(params, 'subscription'),
        requireString(params, 'node'),
        requireString(params, 'leaseToken'),
        optionalNumber(params, 'seq'),
      );
    case 'release':
      return store.release(
        requireString(params, 'subscription'),
        requireString(params, 'node'),
        requireString(params, 'leaseToken'),
      );
    case 'stats':
      return store.stats();
    case 'reclaim':
      return store.reclaim();
    case 'progress':
      return store.progress(requireString(params, 'subscription'));
    case 'subscriptions':
      return store.listSubscriptions();
    default:
      throw new BusError('UNKNOWN_OP', `unknown operation ${String(op)}`);
  }
}

function errorFrame(id: number, error: unknown): AnyResponse {
  return {
    id,
    ok: false,
    error: isBusError(error)
      ? error.toJSON()
      : { code: 'INTERNAL', message: errorMessage(error) },
  };
}

class Connection {
  private buffer = '';
  private readonly socket: net.Socket;
  private readonly store: Store;
  private readonly onClosed: () => void;

  constructor(socket: net.Socket, store: Store, onClosed: () => void) {
    this.socket = socket;
    this.store = store;
    this.onClosed = onClosed;
    socket.setEncoding('utf8');
    socket.setNoDelay(true);
    socket.on('data', (chunk: string) => this.onData(chunk));
    socket.on('error', () => {
      /* 'close' follows */
    });
    socket.on('close', () => this.onClosed());
  }

  /** Closes the connection from the server side (used during shutdown). */
  destroy(): void {
    this.socket.destroy();
  }

  private onData(chunk: string): void {
    this.buffer += chunk;
    if (!this.buffer.includes('\n') && Buffer.byteLength(this.buffer, 'utf8') > MAX_FRAME_BYTES) {
      this.write({
        id: 0,
        ok: false,
        error: { code: 'INVALID_REQUEST', message: 'frame exceeds maximum size' },
      });
      this.socket.destroy();
      return;
    }
    let newline = this.buffer.indexOf('\n');
    while (newline >= 0) {
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      if (line.trim().length > 0) this.handleLine(line);
      if (this.socket.destroyed) return;
      newline = this.buffer.indexOf('\n');
    }
  }

  private handleLine(line: string): void {
    let id = 0;
    let frame: RequestFrame;
    try {
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch {
        throw new BusError('INVALID_REQUEST', 'request must be valid JSON');
      }
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        throw new BusError('INVALID_REQUEST', 'request must be a JSON object');
      }
      const candidate = parsed as Record<string, unknown>;
      if (typeof candidate.id === 'number' && Number.isInteger(candidate.id)) id = candidate.id;
      else throw new BusError('INVALID_REQUEST', 'request.id must be an integer');
      if (!isOp(candidate.op)) {
        throw new BusError('UNKNOWN_OP', `unknown operation ${String(candidate.op)}`);
      }
      frame = { id: candidate.id, op: candidate.op, params: candidate.params };
    } catch (error) {
      this.write(errorFrame(id, error));
      return;
    }
    try {
      this.write({ id: frame.id, ok: true, result: dispatch(this.store, frame.op, frame.params) });
    } catch (error) {
      this.write(errorFrame(frame.id, error));
    }
  }

  private write(frame: AnyResponse): void {
    if (this.socket.destroyed) return;
    this.socket.write(`${JSON.stringify(frame)}\n`);
  }
}

function listen(server: net.Server, options: net.ListenOptions): Promise<number | null> {
  return new Promise((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off('listening', onListening);
      reject(error);
    };
    const onListening = (): void => {
      server.off('error', onError);
      const address = server.address();
      resolve(address && typeof address === 'object' ? address.port : null);
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(options);
  });
}

/** Starts the broker inside the current process. */
export async function serve(options: ServeOptions): Promise<RunningServer> {
  const store = new Store(options.dataDir, options);
  const servers: net.Server[] = [];
  const connections = new Set<Connection>();
  let socketPath: string | null = null;
  let tcpPort: number | null = null;

  const makeServer = (): net.Server =>
    net.createServer((socket) => {
      let connection: Connection;
      connection = new Connection(socket, store, () => connections.delete(connection));
      connections.add(connection);
    });

  try {
    if (!options.noSocket) {
      socketPath = options.socketPath ?? path.join(store.dataDir, 'farmbus.sock');
      if (existsSync(socketPath)) rmSync(socketPath, { force: true });
      const server = makeServer();
      await listen(server, { path: socketPath, backlog: 128 });
      try {
        chmodSync(socketPath, 0o600);
      } catch {
        // Non-fatal on filesystems without unix permissions.
      }
      servers.push(server);
    }
    if (options.tcpPort !== undefined) {
      const server = makeServer();
      tcpPort = await listen(server, { host: '127.0.0.1', port: options.tcpPort });
      servers.push(server);
    }
    if (servers.length === 0) {
      throw new BusError('INVALID_PARAMS', 'serve needs a unix socket or a tcp port');
    }
  } catch (error) {
    store.close();
    throw error;
  }

  const endpoint = socketPath ? `unix:${socketPath}` : `tcp:127.0.0.1:${tcpPort}`;
  writeFileSync(
    path.join(store.dataDir, 'farmbus.endpoint.json'),
    `${JSON.stringify(
      {
        transport: socketPath ? 'unix' : 'tcp',
        socketPath,
        tcpPort,
        pid: process.pid,
        startedAt: Date.now(),
      },
      null,
      2,
    )}\n`,
  );

  let closing: Promise<void> | null = null;
  const close = (): Promise<void> => {
    if (closing) return closing;
    closing = (async () => {
      for (const connection of connections) connection.destroy();
      connections.clear();
      await Promise.all(
        servers.map(
          (server) =>
            new Promise<void>((resolve) => {
              server.close(() => resolve());
            }),
        ),
      );
      try {
        rmSync(path.join(store.dataDir, 'farmbus.endpoint.json'), { force: true });
      } catch {
        // ignore
      }
      if (socketPath) {
        try {
          rmSync(socketPath, { force: true });
        } catch {
          // ignore
        }
      }
      store.close();
    })();
    return closing;
  };

  return { store, socketPath, tcpPort, endpoint, close };
}
