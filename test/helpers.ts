import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { BusClient, connect } from '../src/client';
import { serve } from '../src/server';
import type { RunningServer, ServeOptions } from '../src/server';
import { Store } from '../src/store';
import type { StoreOptions } from '../src/store';

/** A throwaway data directory under the OS temp dir. */
export function tempDir(prefix = 'farmbus-test-'): string {
  return mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function removeDir(dir: string): void {
  rmSync(dir, { recursive: true, force: true });
}

export interface Harness {
  dir: string;
  server: RunningServer;
  store: Store;
  client(): Promise<BusClient>;
  clients(): BusClient[];
  /** Closes clients and the server; optionally keeps the data dir for a restart. */
  stop(options?: { keepDataDir?: boolean }): Promise<void>;
}

/** Boots an in-process broker on a unix socket in a fresh temp dir. */
export async function startServer(
  options: Partial<ServeOptions> & { dir?: string } = {},
): Promise<Harness> {
  const dir = options.dir ?? tempDir();
  const server = await serve({ ...options, dataDir: dir });
  const opened: BusClient[] = [];
  const harness: Harness = {
    dir,
    server,
    store: server.store,
    async client() {
      const client = await connect({ endpoint: server.endpoint });
      opened.push(client);
      return client;
    },
    clients() {
      return opened;
    },
    async stop(stopOptions: { keepDataDir?: boolean } = {}) {
      for (const client of opened.splice(0)) {
        await client.close().catch(() => undefined);
      }
      await server.close();
      if (!stopOptions.keepDataDir) removeDir(dir);
    },
  };
  return harness;
}

/** Opens the store directly (no socket) for storage-level tests. */
export function openStore(dir: string, options: StoreOptions = {}): Store {
  return new Store(dir, options);
}

/** Awaits a condition, polling every `intervalMs`, up to `timeoutMs`. */
export async function waitFor(
  condition: () => boolean | Promise<boolean>,
  timeoutMs = 5_000,
  intervalMs = 10,
  what = 'condition',
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  // eslint-disable-next-line no-constant-condition
  while (true) {
    if (await condition()) return;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(intervalMs);
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Deterministic body of a given size, useful for reclaim-size checks. */
export function fixedBody(bytes: number, seed = 0): { payload: string; seq: number } {
  const chunk = String.fromCharCode(97 + (seed % 26));
  return { payload: chunk.repeat(bytes), seq: seed };
}

export function padBody(label: string, bytes = 2048): Record<string, unknown> {
  return { label, pad: 'x'.repeat(bytes) };
}
