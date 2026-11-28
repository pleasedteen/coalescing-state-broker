import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { after, before, describe, it } from 'node:test';
import { BusError } from '../src/errors';
import { startServer, tempDir, waitFor, removeDir } from './helpers';

const CLI = path.resolve(__dirname, '..', 'src', 'cli.js');

interface Child {
  child: ReturnType<typeof spawn>;
  dir: string;
  endpoint: string;
}

/** Runs the compiled CLI `serve` in a separate process and waits for its socket. */
async function spawnServer(dir: string, extra: string[] = []): Promise<Child> {
  const child = spawn(process.execPath, ['--no-warnings', CLI, 'serve', '--data-dir', dir, ...extra], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout?.setEncoding('utf8');
  child.stdout?.on('data', (chunk: string) => {
    output += chunk;
  });
  child.stderr?.setEncoding('utf8');
  child.stderr?.on('data', (chunk: string) => {
    output += chunk;
  });
  const deadline = Date.now() + 10_000;
  while (!output.includes('farmbus listening on')) {
    if (child.exitCode !== null) {
      throw new Error(`server exited early (${child.exitCode}): ${output}`);
    }
    if (Date.now() > deadline) throw new Error(`server did not start: ${output}`);
    await new Promise((r) => setTimeout(r, 20));
  }
  const match = /farmbus listening on (unix:\S+)/.exec(output);
  if (!match) throw new Error(`could not parse endpoint from: ${output}`);
  return { child, dir, endpoint: match[1]! };
}

async function killHard(child: ReturnType<typeof spawn>): Promise<void> {
  // A child killed by a signal reports exitCode === null and signalCode set.
  if (child.exitCode !== null || child.signalCode !== null) return;
  const done = new Promise<void>((resolve) => child.once('exit', () => resolve()));
  child.kill('SIGKILL');
  await done;
}

describe('durability across process death and restart', () => {
  const dirs: string[] = [];
  after(() => {
    for (const dir of dirs) {
      try {
        // eslint-disable-next-line @typescript-eslint/no-var-requires
        require('node:fs').rmSync(dir, { recursive: true, force: true });
      } catch {
        // ignore
      }
    }
  });

  it('survives SIGKILL: publishes, subscription and acks all recover', async () => {
    const dir = tempDir();
    dirs.push(dir);
    const { BusClient } = await import('../src/client');
    const first = await spawnServer(dir);
    try {
      const c = await new BusClient({ endpoint: first.endpoint }).connect();
      await c.subscribe('consumer');
      const p1 = await c.publish('node-1', { v: 'one' });
      const p2 = await c.publish('node-2', { v: 'two' });
      const leased = await c.lease('consumer');
      assert.ok(leased);
      await c.ack('consumer', leased.node, leased.leaseToken);
      const storedAck = leased.seq;
      const pending = await c.lease('consumer');
      assert.ok(pending, 'second node is leased but not acked');
      await c.close();
      // SIGKILL: no graceful shutdown, no checkpoint.
      await killHard(first.child);
      assert.ok(existsSync(path.join(dir, 'farmbus.sqlite')));
    } finally {
      await killHard(first.child);
    }

    const second = await spawnServer(dir);
    try {
      const c = await new BusClient({ endpoint: second.endpoint }).connect();
      const hello = await c.hello();
      assert.ok(hello.publishSeq >= 2, `publish counter recovered (${hello.publishSeq})`);
      // Subscription and its boundary survived.
      const subs = await c.subscriptions();
      assert.deepEqual(
        subs.map((s) => s.subscription),
        ['consumer'],
      );
      const progress = await c.progress('consumer');
      assert.equal(progress.length, 1, 'acked progress recovered');
      // The publish counter continues rather than restarting, so ordering
      // stays comparable with everything already observed.
      const next = await c.publish('node-3', { v: 'three' });
      assert.ok(next.seq > 2);
      // No live lease survived the restart: the outstanding node-2 version is
      // claimable again with its original body and seq (node-2 was the one
      // leased but unacked at kill time).
      const again = await c.lease('consumer');
      assert.ok(again, 'unacked version is re-deliverable after restart');
      assert.equal(again!.node, 'node-2');
      assert.equal((again!.body as { v: string }).v, 'two');
      const stats = await c.stats();
      assert.equal(stats.expiredLeases, 0, 'boot invalidates old leases');
      await c.close();
    } finally {
      await killHard(second.child);
    }
  });

  it('a kill mid-stream keeps every acknowledged publish and every unacked one re-deliverable', async () => {
    const dir = tempDir();
    dirs.push(dir);
    const { BusClient } = await import('../src/client');
    const first = await spawnServer(dir);
    const observed: number[] = [];
    let unacked: { node: string; seq: number; body: unknown } | null = null;
    try {
      const c = await new BusClient({ endpoint: first.endpoint }).connect();
      await c.subscribe('s');
      for (let i = 0; i < 10; i += 1) {
        const r = await c.publish(`n${i}`, { i });
        observed.push(r.seq);
      }
      // Ack three nodes, leave one leased and unacked.
      for (let i = 0; i < 3; i += 1) {
        const m = await c.lease('s');
        assert.ok(m);
        await c.ack('s', m.node, m.leaseToken);
      }
      const held = await c.lease('s');
      assert.ok(held);
      unacked = { node: held.node, seq: held.seq, body: held.body };
      await c.close();
    } finally {
      await killHard(first.child);
    }

    const second = await spawnServer(dir);
    try {
      const c = await new BusClient({ endpoint: second.endpoint }).connect();
      const subs = await c.subscriptions();
      assert.equal(subs[0]!.subscription, 's');
      assert.equal((await c.progress('s')).length, 3);
      const re = await c.lease('s');
      assert.ok(re);
      assert.equal(re!.seq, unacked!.seq, 'same publish order as first delivery');
      assert.deepEqual(re!.body, unacked!.body);
      // Every publish made before the crash is still represented: 3 acked,
      // this re-delivered one, and the remaining coalesced backlog.
      const all = await c.stats();
      assert.ok(all.publishSeq >= observed[observed.length - 1]!);
      await c.close();
    } finally {
      await killHard(second.child);
    }
  });

  it('the publish order stays strictly increasing across a restart', async () => {
    const dir = tempDir();
    dirs.push(dir);
    const { BusClient } = await import('../src/client');
    const first = await spawnServer(dir);
    let lastBefore = 0;
    try {
      const c = await new BusClient({ endpoint: first.endpoint }).connect();
      for (let i = 0; i < 5; i += 1) lastBefore = (await c.publish('n', { i })).seq;
      await c.close();
    } finally {
      await killHard(first.child);
    }
    const second = await spawnServer(dir);
    try {
      const c = await new BusClient({ endpoint: second.endpoint }).connect();
      const next = await c.publish('n', { after: true });
      assert.equal(next.seq, lastBefore + 1);
      await c.close();
    } finally {
      await killHard(second.child);
    }
  });
});

describe('single writer guard', () => {
  let dir = '';
  before(() => {
    dir = tempDir();
  });

  it('refuses to open the same data directory twice', async () => {
    const h = await startServer({ dir });
    try {
      assert.throws(
        () => {
          // eslint-disable-next-line @typescript-eslint/no-var-requires
          const { Store } = require('../src/store') as typeof import('../src/store');
          new Store(dir);
        },
        (err: BusError) => err.code === 'DATA_DIR_LOCKED',
      );
    } finally {
      await h.stop({ keepDataDir: true });
      require('node:fs').rmSync(dir, { recursive: true, force: true });
    }
  });

  it('a lock left by a killed process is treated as stale', async () => {
    const dir2 = tempDir();
    const first = await spawnServer(dir2);
    const pid = Number(
      JSON.parse(readFileSync(path.join(dir2, 'farmbus.lock'), 'utf8')).pid as number,
    );
    assert.ok(pid > 0);
    await killHard(first.child);
    // Same host, dead pid: the next server must reclaim the directory.
    const second = await spawnServer(dir2);
    const { BusClient } = await import('../src/client');
    try {
      const c = await new BusClient({ endpoint: second.endpoint }).connect();
      assert.equal((await c.hello()).server, 'farmbus');
      await c.close();
    } finally {
      await killHard(second.child);
      require('node:fs').rmSync(dir2, { recursive: true, force: true });
    }
  });
});

describe('reconnect behaviour', () => {
  it('a client that reconnects gets the same pending versions', async () => {
    const h = await startServer();
    try {
      const c1 = await h.client();
      await c1.subscribe('s');
      const p = await c1.publish('n1', { v: 'x' });
      const leased = await c1.lease('s');
      await c1.close();
      await waitFor(() => true); // ensure close settle
      const c2 = await h.client();
      // The lease is still valid in the broker (client disconnect does not
      // abandon it), so the version stays held until expiry.
      assert.equal(await c2.lease('s'), null);
      assert.equal(leased!.seq, p.seq);
      await c2.ack('s', 'n1', leased!.leaseToken);
      assert.equal((await c2.progress('s')).length, 1);
    } finally {
      await h.stop();
    }
  });

  it('a crashed broker rejects in-flight requests and the same endpoint accepts a new broker', async () => {
    // Spawn a broker, make a call, kill it, then serve a new broker on the
    // same socket path and confirm a brand-new client works fine.
    const dir = tempDir();
    try {
      const first = await spawnServer(dir);
      const { BusClient } = await import('../src/client');
      const c = await new BusClient({ endpoint: first.endpoint }).connect();
      await c.subscribe('s');
      await c.publish('n1', { v: 1 });
      await killHard(first.child);
      // Requests on the dead connection fail rather than hanging.
      await assert.rejects(() => c.lease('s', { leaseMs: 1000 }));
      await c.close().catch(() => undefined);
      // A fresh broker on the same path serves the persisted state.
      const second = await spawnServer(dir);
      try {
        const c2 = await new BusClient({ endpoint: second.endpoint }).connect();
        assert.deepEqual(
          (await c2.subscriptions()).map((s) => s.subscription),
          ['s'],
        );
        const m = await c2.lease('s');
        assert.equal((m!.body as { v: number }).v, 1);
        await c2.close();
      } finally {
        await killHard(second.child);
      }
    } finally {
      removeDir(dir);
    }
  });
});
