import { chmodSync, existsSync, lstatSync, rmSync, writeFileSync } from 'node:fs';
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

/**
 * Throws unless a unix socket may be bound at `socketPath`.  A regular file,
 * directory or other non-socket object is never touched: the bind would fail
 * and the owner's file must survive.  A socket that still accepts connections
 * belongs to a live broker and is refused.  Only a socket with no listener
 * (a crashed broker's leftover) is safe to remove.
 */
async function assertSocketPathBindable(socketPath: string): Promise<void> {
  let stat: ReturnType<typeof lstatSync>;
  try {
    stat = lstatSync(socketPath);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return;
    throw error;
  }
  if (!stat.isSocket()) {
    throw new BusError(
      'SOCKET_IN_USE',
      `refusing to replace ${socketPath}: it exists and is not a unix socket`,
    );
  }
  if (await socketIsLive(socketPath)) {
    throw new BusError(
      'SOCKET_IN_USE',
      `refusing to replace ${socketPath}: a broker is already listening there`,
    );
  }
  // A dead socket: safe to unlink before binding so bind() succeeds.
  rmSync(socketPath, { force: true });
}

/** True if a process is accepting connections on the unix socket right now. */
function socketIsLive(socketPath: string): Promise<boolean> {
  return new Promise((resolve) => {
    const probe = net.createConnection({ path: socketPath });
    let settled = false;
    const finish = (live: boolean): void => {
      if (settled) return;
      settled = true;
      probe.destroy();
      resolve(live);
    };
    probe.once('connect', () => finish(true));
    probe.once('error', (error: NodeJS.ErrnoException) => {
      // ECONNREFUSED / ENOENT mean nobody is listening; anything else is
      // treated as live so we never clobber a working broker.
      finish(error.code !== 'ECONNREFUSED' && error.code !== 'ENOENT');
    });
    // A live listener accepts into its backlog immediately, so a timeout means
    // we cannot prove it is dead: refuse to touch it.
    probe.setTimeout(1_000, () => finish(true));
  });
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
  // If the store cannot be opened this throws before anything is bound, so no
  // socket or endpoint file is touched at all.
  const store = new Store(options.dataDir, options);
  const servers: net.Server[] = [];
  const connections = new Set<Connection>();
  let socketPath: string | null = null;
  let tcpPort: number | null = null;
  const endpointPath = path.join(store.dataDir, 'farmbus.endpoint.json');
  // Whether this call created each object, so cleanup never unlinks something
  // it did not create (a loser must not touch the winner's resources).
  let ownsSocket = false;
  let ownsEndpoint = false;

  const makeServer = (): net.Server =>
    net.createServer((socket) => {
      let connection: Connection;
      connection = new Connection(socket, store, () => connections.delete(connection));
      connections.add(connection);
    });

  /** Closes everything this call opened and drops the ownership guard. */
  const fullCleanup = async (): Promise<void> => {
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
    if (ownsSocket && socketPath) {
      try {
        rmSync(socketPath, { force: true });
      } catch {
        // ignore
      }
    }
    if (ownsEndpoint) {
      try {
        rmSync(endpointPath, { force: true });
      } catch {
        // ignore
      }
    }
    store.close();
  };

  try {
    if (!options.noSocket) {
      socketPath = options.socketPath ?? path.join(store.dataDir, 'farmbus.sock');
      // May throw SOCKET_IN_USE; nothing has been bound yet in that case.
      await assertSocketPathBindable(socketPath);
      const server = makeServer();
      try {
        await listen(server, { path: socketPath, backlog: 128 });
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'EADDRINUSE') {
          // Someone bound the path between our probe and our bind.  We never
          // created the socket, so ownsSocket stays false and cleanup will not
          // remove it.
          throw new BusError(
            'SOCKET_IN_USE',
            `refusing to replace ${socketPath}: another listener took it first`,
          );
        }
        throw error;
      }
      ownsSocket = true;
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
    // Only now, with every listener up, do we advertise the endpoint.
    const descriptor = {
      transport: socketPath ? ('unix' as const) : ('tcp' as const),
      socketPath,
      tcpPort,
      pid: process.pid,
      startedAt: Date.now(),
    };
    const existed = existsSync(endpointPath);
    try {
      writeFileSync(endpointPath, `${JSON.stringify(descriptor, null, 2)}\n`);
      // We have just installed this broker's descriptor, so it is ours to
      // remove on shutdown.
      ownsEndpoint = true;
    } catch (error) {
      // If we created a partial file, do not leave it behind; a pre-existing
      // file belongs to someone else and is left alone.
      if (!existed) rmSync(endpointPath, { force: true });
      throw error;
    }
  } catch (error) {
    // Release exactly what this attempt acquired; the data directory and any
    // pre-existing files/sockets are left as they were.
    await fullCleanup();
    throw error;
  }

  const endpoint = socketPath ? `unix:${socketPath}` : `tcp:127.0.0.1:${tcpPort}`;

  let closing: Promise<void> | null = null;
  const close = (): Promise<void> => {
    if (closing) return closing;
    closing = fullCleanup();
    return closing;
  };

  return { store, socketPath, tcpPort, endpoint, close };
}
