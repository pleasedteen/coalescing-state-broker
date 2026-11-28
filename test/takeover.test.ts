import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { after, describe, it } from 'node:test';
import { BusClient } from '../src/client';
import { BusError } from '../src/errors';
import { serve } from '../src/server';
import { Store } from '../src/store';
import { removeDir, sleep, tempDir } from './helpers';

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
  let out = '';
  let err = '';
  child.stdout?.setEncoding('utf8');
  child.stdout?.on('data', (chunk: string) => {
    out += chunk;
  });
  child.stderr?.setEncoding('utf8');
  child.stderr?.on('data', (chunk: string) => {
    err += chunk;
  });
  const deadline = Date.now() + 10_000;
  while (!out.includes('farmbus listening on')) {
    if (child.exitCode !== null) {
      throw new Error(`server exited early (${child.exitCode}/${child.signalCode}): ${out}${err}`);
    }
    if (Date.now() > deadline) throw new Error(`server did not start: ${out}${err}`);
    await sleep(20);
  }
  const match = /farmbus listening on (unix:\S+)/.exec(out);
  if (!match) throw new Error(`could not parse endpoint from: ${out}`);
  return { child, dir, endpoint: match[1]! };
}

/** Waits for a child to exit and returns its exit code (or null). */
function waitExit(child: ReturnType<typeof spawn>): Promise<number | null> {
  if (child.exitCode !== null) return Promise.resolve(child.exitCode);
  return new Promise((resolve) => child.once('exit', (code) => resolve(code)));
}

async function killHard(child: ReturnType<typeof spawn>): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const done = waitExit(child);
  child.kill('SIGKILL');
  await done;
}

/** Runs a one-off CLI invocation and resolves with its exit code and output. */
async function runCli(args: string[]): Promise<{ code: number | null; out: string; err: string }> {
  const child = spawn(process.execPath, ['--no-warnings', CLI, ...args], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let out = '';
  let err = '';
  child.stdout?.setEncoding('utf8');
  child.stdout?.on('data', (c: string) => (out += c));
  child.stderr?.setEncoding('utf8');
  child.stderr?.on('data', (c: string) => (err += c));
  const code = await waitExit(child);
  return { code, out, err };
}

const dirs: string[] = [];
function makeDir(): string {
  const dir = tempDir();
  dirs.push(dir);
  return dir;
}
after(() => {
  for (const dir of dirs.splice(0)) {
    try {
      removeDir(dir);
    } catch {
      // ignore
    }
  }
});

describe('takeover after a force-kill', () => {
  it('exactly one concurrent restarter takes over; the loser leaves the winner untouched', async () => {
    const dir = makeDir();
    const first = await spawnServer(dir);
    // Seed recoverable state: a subscription, acked progress and an unacked
    // version that must be re-delivered with the same seq and body.
    let held: { node: string; seq: number; body: unknown; token: string };
    try {
      const c = await new BusClient({ endpoint: first.endpoint }).connect();
      await c.subscribe('consumer');
      await c.publish('n-ack', { v: 'acked' });
      const a = await c.lease('consumer');
      await c.ack('consumer', a!.node, a!.leaseToken);
      const p = await c.publish('n-pending', { v: 'pending' });
      const m = await c.lease('consumer');
      held = { node: m!.node, seq: m!.seq, body: m!.body, token: m!.leaseToken };
      assert.equal(m!.seq, p.seq);
      await c.close();
    } finally {
      await killHard(first.child);
    }

    // Race several processes to take over the same data directory at once.
    const children = await Promise.all(
      Array.from({ length: 5 }, async () => {
        const child = spawn(
          process.execPath,
          ['--no-warnings', CLI, 'serve', '--data-dir', dir],
          { stdio: ['ignore', 'pipe', 'pipe'] },
        );
        let out = '';
        let err = '';
        child.stdout.setEncoding('utf8');
        child.stdout.on('data', (c: string) => (out += c));
        child.stderr.setEncoding('utf8');
        child.stderr.on('data', (c: string) => (err += c));
        return { child, get: () => ({ out, err }) };
      }),
    );
    // Wait until either someone is listening or every process has exited.
    const winners: string[] = [];
    let endpoint = '';
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const running = children.filter((c) => c.child.exitCode === null);
      const listening = children.filter((c) => c.get().out.includes('farmbus listening on'));
      if (listening.length === 1) {
        const match = /farmbus listening on (unix:\S+)/.exec(listening[0]!.get().out);
        endpoint = match![1]!;
        winners.push(endpoint);
        break;
      }
      if (running.length === 0) break;
      await sleep(20);
    }
    try {
      assert.equal(winners.length, 1, 'exactly one restarter becomes the broker');
      // Let every other process finish so its exit path is observable.
      await Promise.all(
        children
          .filter((c) => c.child.exitCode === null && !c.get().out.includes('farmbus listening on'))
          .map((c) => waitExit(c.child)),
      );
      // Any other process must have failed with DATA_DIR_LOCKED, not crashed
      // some other way and not stolen the socket.
      for (const c of children) {
        const { out, err } = c.get();
        if (out.includes('farmbus listening on')) continue;
        assert.match(err, /DATA_DIR_LOCKED|data directory is already/i, `loser failed cleanly: ${err}`);
      }
      // Only one live listener on the socket.
      const probeLive = await new Promise<boolean>((resolve) => {
        const s = net.createConnection({ path: endpoint.slice(5) });
        s.once('connect', () => {
          s.destroy();
          resolve(true);
        });
        s.once('error', () => resolve(false));
      });
      assert.ok(probeLive, 'the winner is accepting connections');

      const c = await new BusClient({ endpoint }).connect();
      try {
        const hello = await c.hello();
        assert.ok(hello.publishSeq >= held.seq, 'publish counter recovered');
        assert.deepEqual(
          (await c.subscriptions()).map((s) => s.subscription),
          ['consumer'],
        );
        assert.equal((await c.progress('consumer')).length, 1, 'acked progress recovered');
        // Unacked version re-delivered with its original seq and body...
        const again = await c.lease('consumer');
        assert.ok(again, 'unacked version re-deliverable after takeover');
        assert.equal(again!.seq, held.seq);
        assert.deepEqual(again!.body, held.body);
        assert.notEqual(again!.leaseToken, held.token, 'a fresh token is issued');
        // ...and the token from before the kill can no longer confirm it.
        await assert.rejects(
          () => c.ack('consumer', held.node, held.token),
          (err: { code?: string }) => err.code === 'LEASE_TOKEN_MISMATCH',
        );
        await c.ack('consumer', again!.node, again!.leaseToken);
      } finally {
        await c.close();
      }
    } finally {
      await Promise.all(children.map((c) => killHard(c.child)));
    }
  });

  it('a leftover record with a recycled PID does not stop the OS guard from arbitrating', async () => {
    const dir = makeDir();
    const first = await spawnServer(dir);
    // Rewrite the lock record to claim a PID that is certainly alive but is
    // not the broker: our own process.  A naive "is the pid alive?" check would
    // wrongly conclude the directory is still owned.
    const lockPath = path.join(dir, 'farmbus.lock');
    const record = JSON.parse(readFileSync(lockPath, 'utf8')) as Record<string, unknown>;
    writeFileSync(
      lockPath,
      JSON.stringify({ ...record, pid: process.pid, host: record.host, nonce: 'recycled' }),
    );
    await killHard(first.child);

    // A live store in this process owns the directory; a second one in the
    // same process must lose even though the record's PID is alive.
    const owner = new Store(dir);
    try {
      // The winner installs its own record; capture it before the loser tries.
      const owned = readFileSync(lockPath, 'utf8');
      assert.throws(
        () => new Store(dir),
        (err: BusError) => err.code === 'DATA_DIR_LOCKED',
      );
      // The losing attempt must not have changed the winner's lock record.
      assert.equal(readFileSync(lockPath, 'utf8'), owned, 'loser did not rewrite the lock record');
      const after = JSON.parse(owned) as Record<string, unknown>;
      assert.equal(after.pid, process.pid);
      // The owner is still fully usable.
      owner.publish('n1', { ok: true });
    } finally {
      owner.close();
    }
    // Once the owner is gone, a fresh owner wins immediately.
    const next = new Store(dir);
    try {
      assert.equal(next.hello().server, 'farmbus');
    } finally {
      next.close();
    }
  });

  it('concurrent restarters still elect one broker even when the dead record names a live pid', async () => {
    const dir = makeDir();
    const first = await spawnServer(dir);
    const lockPath = path.join(dir, 'farmbus.lock');
    // An unrelated process that is unquestionably alive: our own test runner.
    // A PID-reuse-sensitive check would consider the directory still owned.
    const recycled = JSON.parse(readFileSync(lockPath, 'utf8')) as Record<string, unknown>;
    writeFileSync(
      lockPath,
      JSON.stringify({ ...recycled, pid: process.pid, nonce: 'recycled-elsewhere' }),
    );
    await killHard(first.child);

    const children = await Promise.all(
      Array.from({ length: 4 }, async () => {
        const child = spawn(process.execPath, ['--no-warnings', CLI, 'serve', '--data-dir', dir], {
          stdio: ['ignore', 'pipe', 'pipe'],
        });
        let out = '';
        let err = '';
        child.stdout.setEncoding('utf8');
        child.stdout.on('data', (c: string) => (out += c));
        child.stderr.setEncoding('utf8');
        child.stderr.on('data', (c: string) => (err += c));
        return { child, get: () => ({ out, err }) };
      }),
    );
    let endpoint = '';
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const listening = children.filter((c) => c.get().out.includes('farmbus listening on'));
      if (listening.length >= 1) {
        endpoint = /farmbus listening on (unix:\S+)/.exec(listening[0]!.get().out)![1]!;
        break;
      }
      if (children.every((c) => c.child.exitCode !== null)) break;
      await sleep(20);
    }
    try {
      assert.notEqual(endpoint, '', 'one process took over despite the recycled-pid record');
      await sleep(100); // give any would-be second winner time to (wrongly) appear
      const listening = children.filter((c) => c.get().out.includes('farmbus listening on'));
      assert.equal(listening.length, 1, 'exactly one live broker was elected');
      const c = await new BusClient({ endpoint }).connect();
      try {
        await c.publish('n1', { v: 1 });
      } finally {
        await c.close();
      }
    } finally {
      await Promise.all(children.map((c) => killHard(c.child)));
    }
  });

  it('a losing competitor never cleans up the winner resources', async () => {
    const dir = makeDir();
    const winner = await spawnServer(dir);
    try {
      // Give the winner a live lease to protect.
      const seed = await new BusClient({ endpoint: winner.endpoint }).connect();
      await seed.subscribe('s');
      await seed.publish('n1', { v: 'held' });
      const held = await seed.lease('s');
      await seed.close();
      // A second broker on the same dir must fail while leaving the winner's
      // socket, endpoint file and lock record in place.
      const endpointPath = path.join(dir, 'farmbus.endpoint.json');
      const beforeEndpoint = readFileSync(endpointPath, 'utf8');
      const beforeLock = readFileSync(path.join(dir, 'farmbus.lock'), 'utf8');
      const loser = await runCli(['serve', '--data-dir', dir]);
      assert.notEqual(loser.code, 0);
      assert.match(loser.err, /DATA_DIR_LOCKED|data directory is already/i);
      assert.equal(readFileSync(endpointPath, 'utf8'), beforeEndpoint, 'endpoint untouched');
      assert.equal(readFileSync(path.join(dir, 'farmbus.lock'), 'utf8'), beforeLock, 'lock untouched');
      assert.ok(existsSync(winner.endpoint.slice(5)), 'winner socket still present');
      // The original broker still serves, and the loser did not invalidate the
      // lease it was holding: the token still confirms.
      const c = await new BusClient({ endpoint: winner.endpoint }).connect();
      try {
        await c.publish('n2', { v: 2 });
        const ack = await c.ack('s', held!.node, held!.leaseToken);
        assert.equal(ack.ackedSeq, held!.seq, 'the pre-existing lease is intact');
        assert.equal((await c.progress('s')).length, 1);
      } finally {
        await c.close();
      }
    } finally {
      await killHard(winner.child);
    }
  });
});

describe('startup failures', () => {
  it('refuses a socket path that is a regular file and preserves its contents', async () => {
    const dir = makeDir();
    const socketPath = path.join(dir, 'custom.sock');
    writeFileSync(socketPath, 'do not delete me');
    await assert.rejects(
      () => serve({ dataDir: dir, socketPath }),
      (err: BusError) => err.code === 'SOCKET_IN_USE',
    );
    assert.equal(readFileSync(socketPath, 'utf8'), 'do not delete me');
    // A failed start released the data dir: a normal serve works immediately.
    const h = await serve({ dataDir: dir });
    try {
      assert.equal((await new BusClient({ endpoint: h.endpoint }).connect()).endpoint.startsWith('unix:'), true);
    } finally {
      await h.close();
    }
    // The custom file is still intact after all of that.
    assert.equal(readFileSync(socketPath, 'utf8'), 'do not delete me');
  });

  it('refuses a socket path with a live broker and does not disturb it', async () => {
    const dir = makeDir();
    const socketPath = path.join(dir, 'custom.sock');
    const first = await serve({ dataDir: dir, socketPath });
    try {
      await assert.rejects(
        () => serve({ dataDir: makeDir(), socketPath }),
        (err: BusError) => err.code === 'SOCKET_IN_USE',
      );
      // The live service still answers on that exact path.
      const client = await new BusClient({ endpoint: `unix:${socketPath}` }).connect();
      try {
        assert.equal((await client.hello()).server, 'farmbus');
        await client.publish('n1', { v: 1 });
      } finally {
        await client.close();
      }
    } finally {
      await first.close();
    }
    assert.equal(existsSync(socketPath), false, 'owner removes its own socket on close');
  });

  it('a live listener on a custom path is preserved even when a store owns the dir', async () => {
    // Regression for the shared endpoint case: the second broker fails on the
    // socket before it could ever advertise itself or drop the first's state.
    const ownerDir = makeDir();
    const socketPath = path.join(ownerDir, 'shared.sock');
    const owner = await serve({ dataDir: ownerDir, socketPath });
    try {
      const intruderDir = makeDir();
      await assert.rejects(
        () => serve({ dataDir: intruderDir, socketPath }),
        (err: BusError) => err.code === 'SOCKET_IN_USE',
      );
      // The intruder's data dir got no endpoint file (nothing was registered).
      assert.equal(existsSync(path.join(intruderDir, 'farmbus.endpoint.json')), false);
      // Intruder's store was released, so its directory can be opened now.
      const retry = await serve({ dataDir: intruderDir });
      await retry.close();
      const client = await new BusClient({ endpoint: `unix:${socketPath}` }).connect();
      try {
        assert.equal((await client.hello()).server, 'farmbus');
      } finally {
        await client.close();
      }
    } finally {
      await owner.close();
    }
  });

  it('a stale socket left by a killed broker is reclaimed', async () => {
    const dir = makeDir();
    const socketPath = path.join(dir, 'custom.sock');
    const first = spawn(process.execPath, ['--no-warnings', CLI, 'serve', '--data-dir', dir, '--socket', socketPath], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    first.stdout.setEncoding('utf8');
    first.stdout.on('data', (c: string) => (out += c));
    const deadline = Date.now() + 10_000;
    while (!out.includes('farmbus listening on')) {
      if (first.exitCode !== null) throw new Error(`exited: ${out}`);
      if (Date.now() > deadline) throw new Error('did not start');
      await sleep(20);
    }
    await killHard(first);
    assert.ok(existsSync(socketPath), 'SIGKILL leaves the socket file behind');
    // A new broker binds over the dead socket without user intervention.
    const second = await serve({ dataDir: dir, socketPath });
    try {
      const c = await new BusClient({ endpoint: `unix:${socketPath}` }).connect();
      try {
        assert.equal((await c.hello()).server, 'farmbus');
      } finally {
        await c.close();
      }
    } finally {
      await second.close();
    }
  });

  it('a failed endpoint registration releases the listener and the lock for an immediate retry', async () => {
    const dir = makeDir();
    // A directory where the endpoint file must go: writeFileSync fails with
    // EISDIR after the socket and store are already up.
    const endpointPath = path.join(dir, 'farmbus.endpoint.json');
    mkdirSync(endpointPath);
    await assert.rejects(() => serve({ dataDir: dir }));
    assert.equal(existsSync(path.join(dir, 'farmbus.sock')), false, 'socket released');
    // The data dir lock was released with the store, so a retry at the same
    // entry point succeeds as soon as the fault is cleared.
    rmSync(endpointPath, { recursive: true, force: true });
    const retry = await serve({ dataDir: dir });
    try {
      const c = await new BusClient({ endpoint: retry.endpoint }).connect();
      try {
        await c.publish('n1', { v: 'after-fix' });
      } finally {
        await c.close();
      }
    } finally {
      await retry.close();
    }
  });

  it('a tcp-port failure on top of a bound socket releases only what this attempt made', async () => {
    const dir = makeDir();
    // Occupy a port so listen fails with EADDRINUSE.
    const blocker = net.createServer();
    const port = await new Promise<number>((resolve) => {
      blocker.listen(0, '127.0.0.1', () => resolve((blocker.address() as net.AddressInfo).port));
    });
    try {
      await assert.rejects(() => serve({ dataDir: dir, tcpPort: port }));
      // The socket bound before the tcp failure must be gone, and the data dir
      // must be free again: an immediate retry at the same entry point works.
      assert.equal(existsSync(path.join(dir, 'farmbus.sock')), false, 'partial socket released');
      assert.equal(existsSync(path.join(dir, 'farmbus.endpoint.json')), false, 'no descriptor');
      const retry = await serve({ dataDir: dir });
      try {
        const c = await new BusClient({ endpoint: retry.endpoint }).connect();
        try {
          await c.publish('n1', { v: 'retry' });
        } finally {
          await c.close();
        }
      } finally {
        await retry.close();
      }
    } finally {
      await new Promise<void>((resolve) => blocker.close(() => resolve()));
    }
  });
});

describe('recovery semantics after takeover', () => {
  it('publish order, subscriptions and acked progress all resume exactly', async () => {
    const dir = makeDir();
    const first = spawn(process.execPath, ['--no-warnings', CLI, 'serve', '--data-dir', dir], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    first.stdout.setEncoding('utf8');
    first.stdout.on('data', (c: string) => (out += c));
    const deadline = Date.now() + 10_000;
    while (!out.includes('farmbus listening on')) {
      if (first.exitCode !== null) throw new Error('exited early');
      if (Date.now() > deadline) throw new Error('did not start');
      await sleep(20);
    }
    const match = /farmbus listening on (unix:\S+)/.exec(out)!;
    let lastSeq = 0;
    let pending: { node: string; seq: number; body: unknown; token: string } | null = null;
    try {
      const c = await new BusClient({ endpoint: match[1]! }).connect();
      await c.subscribe('s');
      for (let i = 0; i < 5; i += 1) lastSeq = (await c.publish(`n${i}`, { i })).seq;
      const a = await c.lease('s');
      await c.ack('s', a!.node, a!.leaseToken);
      const held = await c.lease('s');
      pending = { node: held!.node, seq: held!.seq, body: held!.body, token: held!.leaseToken };
      await c.close();
    } finally {
      await killHard(first);
    }
    const second = await spawnServer(dir);
    try {
      const c = await new BusClient({ endpoint: second.endpoint }).connect();
      try {
        const next = await c.publish('after', { ok: true });
        assert.equal(next.seq, lastSeq + 1, 'publish order continues, never restarts');
        assert.equal((await c.progress('s')).length, 1, 'acked progress survived');
        const re = await c.lease('s');
        // The earliest still-claimable version is the one held at kill time.
        assert.equal(re!.seq, pending!.seq, 'unacked version keeps its sequence');
        assert.deepEqual(re!.body, pending!.body, 'unacked version keeps its body');
        assert.notEqual(re!.leaseToken, pending!.token, 're-lease issues a fresh token');
        // The pre-restart token cannot confirm the re-delivered version.
        await assert.rejects(
          () => c.ack('s', pending!.node, pending!.token),
          (err: { code?: string }) => err.code === 'LEASE_TOKEN_MISMATCH',
        );
        const ack = await c.ack('s', re!.node, re!.leaseToken);
        assert.equal(ack.ackedSeq, pending!.seq);
      } finally {
        await c.close();
      }
    } finally {
      await killHard(second.child);
    }
  });
});
