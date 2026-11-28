import assert from 'node:assert/strict';
import net from 'node:net';
import { describe, it } from 'node:test';
import { BusClient } from '../src/client';
import { sleep, startServer } from './helpers';

/** Sends raw newline-delimited JSON frames over a socket. */
async function rawCall(
  endpoint: string,
  frames: Record<string, unknown>[],
): Promise<Record<string, unknown>[]> {
  const path = endpoint.startsWith('unix:') ? endpoint.slice(5) : endpoint;
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ path });
    let buffer = '';
    const responses: Record<string, unknown>[] = [];
    socket.setEncoding('utf8');
    socket.on('error', reject);
    socket.on('data', (chunk: string) => {
      buffer += chunk;
      let idx = buffer.indexOf('\n');
      while (idx >= 0) {
        responses.push(JSON.parse(buffer.slice(0, idx)) as Record<string, unknown>);
        buffer = buffer.slice(idx + 1);
        idx = buffer.indexOf('\n');
      }
      if (responses.length === frames.length) {
        socket.end();
        resolve(responses);
      }
    });
    socket.on('connect', () => {
      for (const frame of frames) socket.write(`${JSON.stringify(frame)}\n`);
    });
  });
}

describe('independent client connections', () => {
  it('many clients publish and subscribe concurrently without interference', async () => {
    const h = await startServer();
    try {
      const publishers = await Promise.all(Array.from({ length: 8 }, () => h.client()));
      // Every subscription opens before any publish, so all of them see every
      // node.  Then publish from every connection in parallel.
      const subs = await Promise.all(
        publishers.map((client, i) => client.subscribe(`sub-${i}`)),
      );
      assert.equal(new Set(subs.map((s) => s.boundarySeq)).size, 1, 'all boundaries identical');
      const results = await Promise.all(
        publishers.map((client, i) =>
          Promise.all(Array.from({ length: 10 }, (_, j) => client.publish(`node-${i}`, { i, j }))),
        ),
      );
      // All seqs across all connections are unique and totally ordered.
      const seqs = results.flat().map((p) => p.seq).sort((a, b) => a - b);
      assert.equal(new Set(seqs).size, seqs.length, 'every publish has a unique seq');
      for (let i = 1; i < seqs.length; i += 1) assert.ok(seqs[i]! > seqs[i - 1]!);
      // Each subscription sees every node published after its boundary, all
      // coalesced to the newest version per node, delivered over whichever
      // connection asks.
      const reader = await h.client();
      for (let i = 0; i < 8; i += 1) {
        const batch = await reader.leaseBatch(`sub-${i}`);
        assert.equal(batch.length, 8, `sub-${i} sees all eight nodes`);
        assert.deepEqual(
          batch.map((m) => m.node).sort(),
          Array.from({ length: 8 }, (_, k) => `node-${k}`).sort(),
        );
        for (const m of batch) {
          const body = m.body as { i: number; j: number };
          assert.equal(body.i, Number(m.node.slice(5)), 'body belongs to its node');
          assert.equal(body.j, 9, 'newest version coalesced');
        }
      }
    } finally {
      await h.stop();
    }
  });

  it('interleaved requests on one connection are matched by id', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const node = 'n';
      const [p1, p2, p3] = await Promise.all([
        c.publish(node, { k: 1 }),
        c.publish(node, { k: 2 }),
        c.publish(node, { k: 3 }),
      ]);
      assert.deepEqual([p1.seq, p2.seq, p3.seq].sort((a, b) => a - b), [p1.seq, p2.seq, p3.seq]);
      const stats = await c.stats();
      assert.ok(stats.publishSeq >= 3);
      const m = await c.lease('s');
      // The newest of the three (p3) is the coalesced claimable version.
      assert.equal(m!.seq, p3.seq);
      assert.deepEqual(m!.body, { k: 3 });
    } finally {
      await h.stop();
    }
  });

  it('a second independent subscription socket progresses separately', async () => {
    const h = await startServer();
    try {
      const c1 = await h.client();
      const c2 = await h.client();
      const s1 = await c1.subscribe('one');
      const s2 = await c2.subscribe('two');
      assert.ok(s2.boundarySeq >= s1.boundarySeq);
      await c1.publish('node-A', { who: 'a' });
      const m1 = await c1.lease('one');
      await c1.ack('one', 'node-A', m1!.leaseToken);
      // c2 never acknowledged: its independent copy is still claimable.
      const m2 = await c2.lease('two');
      assert.equal(m2!.seq, m1!.seq);
      assert.equal((await c1.lease('one')), null);
    } finally {
      await h.stop();
    }
  });

  it('protocol errors are reported per request without dropping the connection', async () => {
    const h = await startServer();
    try {
      const [unknown, badParams, good] = await rawCall(h.server.endpoint, [
        { id: 1, op: 'nope' },
        { id: 2, op: 'publish', params: { body: 1 } },
        { id: 3, op: 'stats' },
      ]);
      assert.equal(unknown!.ok, false);
      assert.equal((unknown!.error as { code: string }).code, 'UNKNOWN_OP');
      assert.equal(badParams!.ok, false);
      assert.equal((badParams!.error as { code: string }).code, 'INVALID_PARAMS');
      assert.equal(good!.ok, true, 'a good request after errors still succeeds');
    } finally {
      await h.stop();
    }
  });

  it('invalid JSON gets an error frame and the next request still works', async () => {
    const h = await startServer();
    try {
      const path = h.server.socketPath!;
      const responses = await new Promise<Record<string, unknown>[]>((resolve, reject) => {
        const socket = net.createConnection({ path });
        let buffer = '';
        const out: Record<string, unknown>[] = [];
        socket.setEncoding('utf8');
        socket.on('error', reject);
        socket.on('data', (chunk: string) => {
          buffer += chunk;
          let idx = buffer.indexOf('\n');
          while (idx >= 0) {
            out.push(JSON.parse(buffer.slice(0, idx)) as Record<string, unknown>);
            buffer = buffer.slice(idx + 1);
            idx = buffer.indexOf('\n');
          }
          if (out.length === 2) {
            socket.end();
            resolve(out);
          }
        });
        socket.on('connect', () => {
          socket.write('this is not json\n');
          socket.write(`${JSON.stringify({ id: 9, op: 'hello' })}\n`);
        });
      });
      assert.equal(responses[0]!.ok, false);
      assert.equal(responses[1]!.ok, true);
    } finally {
      await h.stop();
    }
  });

  it('a lease and ack cannot be conflated across two connections', async () => {
    const h = await startServer();
    try {
      const c1 = await h.client();
      const c2 = await h.client();
      await c1.subscribe('shared');
      await c1.publish('n1', { v: 1 });
      const leased = await c1.lease('shared');
      // c2 trying to ack with c1's token *for the same subscription* is fine
      // (the token is the capability), but it must still be the right token.
      await assert.rejects(
        () => c2.ack('shared', 'n1', 'bogus-token'),
        (err: { code?: string }) => err.code === 'LEASE_TOKEN_MISMATCH',
      );
      const ack = await c2.ack('shared', 'n1', leased!.leaseToken);
      assert.equal(ack.ackedSeq, leased!.seq);
      await sleep(5);
      assert.equal((await c1.progress('shared')).length, 1);
    } finally {
      await h.stop();
    }
  });

  it('unsubscribe removes the subscription and its pending rows and progress', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('gone');
      await c.subscribe('stays');
      await c.publish('n1', { v: 1 });
      const m = await c.lease('gone');
      await c.ack('gone', 'n1', m!.leaseToken);
      const before = await c.stats();
      assert.equal(before.subscriptions, 2);
      assert.equal((await c.unsubscribe('gone')).removed, true);
      assert.equal((await c.unsubscribe('gone')).removed, false);
      await assert.rejects(
        () => c.lease('gone'),
        (err: { code?: string }) => err.code === 'SUBSCRIPTION_NOT_FOUND',
      );
      assert.equal((await c.progress('gone')).length, 0);
      const after = await c.stats();
      assert.equal(after.subscriptions, 1);
      assert.equal(after.progressRows, 0, 'progress rows cascade on unsubscribe');
      const info = await c.subscriptions();
      assert.deepEqual(info.map((s) => s.subscription), ['stays']);
    } finally {
      await h.stop();
    }
  });

  it('rejects bodies over the configured size limit', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await assert.rejects(
        () => c.publish('n1', { pad: 'x'.repeat(2 * 1024 * 1024) }),
        (err: { code?: string }) => err.code === 'BODY_TOO_LARGE',
      );
      // The failed publish consumed no sequence number.
      const ok = await c.publish('n1', { ok: true });
      assert.equal(ok.seq, 1);
    } finally {
      await h.stop();
    }
  });

  it('rejects requests against unknown subscriptions and leases', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await assert.rejects(
        () => c.lease('missing'),
        (err: { code?: string }) => err.code === 'SUBSCRIPTION_NOT_FOUND',
      );
      await c.subscribe('s');
      await assert.rejects(
        () => c.ack('s', 'n1', 'no-such-token'),
        (err: { code?: string }) => err.code === 'LEASE_NOT_FOUND',
      );
    } finally {
      await h.stop();
    }
  });

  it('closing one client does not disturb another', async () => {
    const h = await startServer();
    try {
      const a = await new BusClient({ endpoint: h.server.endpoint }).connect();
      const b = await h.client();
      await a.publish('n1', { v: 1 });
      await a.close();
      const p = await b.publish('n1', { v: 2 });
      assert.ok(p.seq >= 2);
      assert.equal((await b.stats()).publishSeq, p.seq);
    } finally {
      await h.stop();
    }
  });
});
