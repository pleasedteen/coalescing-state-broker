import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { startServer } from './helpers';

// Core ordering / boundary / coalescing / lease semantics, driven through the
// real socket client against an on-disk broker.
describe('ordering, boundaries and delivery rules', () => {
  it('publish order is comparable and strictly increasing', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      const seqs: number[] = [];
      for (let i = 0; i < 20; i += 1) {
        const r = await c.publish(`node-${i % 4}`, { i });
        seqs.push(r.seq);
      }
      for (let i = 1; i < seqs.length; i += 1) {
        assert.ok(seqs[i]! > seqs[i - 1]!, 'seqs increase');
      }
      const again = await c.publish('node-0', { i: 99 });
      assert.equal(again.seq, seqs[seqs.length - 1]! + 1);
    } finally {
      await h.stop();
    }
  });

  it('a new subscription only sees publishes after it opened', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      const before = await c.publish('n1', { v: 'before' });
      const sub = await c.subscribe('late');
      assert.equal(sub.boundarySeq, before.seq);
      // Republishing the *same* nodes after the boundary must be visible.
      const after1 = await c.publish('n1', { v: 'after-1' });
      const after2 = await c.publish('n2', { v: 'after-2' });
      assert.ok(after1.seq > sub.boundarySeq);
      const got = await c.leaseBatch('late');
      const seen = got.map((m) => [m.node, m.seq]).sort();
      assert.deepEqual(seen, [
        ['n1', after1.seq],
        ['n2', after2.seq],
      ]);
      // Version published before the subscription is never delivered.
      assert.ok(!got.some((m) => m.seq === before.seq));
    } finally {
      await h.stop();
    }
  });

  it('a second subscription opened later has its own boundary and progress', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s1');
      await c.publish('n1', { v: 1 });
      const b2 = await c.publish('n2', { v: 2 });
      const s2 = await c.subscribe('s2');
      assert.equal(s2.boundarySeq, b2.seq);
      await c.publish('n1', { v: 3 });
      // s1 sees n1@v1 coalesced away by n1@v3 and n2@v2; s2 only sees n1@v3.
      const m1 = await c.leaseBatch('s1');
      assert.deepEqual(m1.map((m) => m.node).sort(), ['n1', 'n2']);
      const m2 = await c.leaseBatch('s2');
      assert.deepEqual(m2.map((m) => m.node), ['n1']);
      assert.equal((m2[0]!.body as {v:number}).v, 3);
      // Each subscription acknowledges independently.
      for (const m of m1) await c.ack('s1', m.node, m.leaseToken);
      assert.equal((await c.progress('s1')).length, 2);
      assert.equal((await c.progress('s2')).length, 0);
    } finally {
      await h.stop();
    }
  });

  it('coalesces pending versions to the newest for an offline consumer', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      for (let i = 0; i < 50; i += 1) await c.publish('n1', { i });
      const stats = await c.stats();
      assert.equal(stats.ready, 1, 'offline backlog collapses to one row per node');
      await c.reclaim();
      const after = await c.stats();
      assert.equal(after.bodies, 1, 'superseded bodies are reclaimed, not kept per publish');
      const got = await c.leaseBatch('s');
      assert.equal(got.length, 1, 'only the newest pending version is claimable');
      assert.equal((got[0]!.body as { i: number }).i, 49);
    } finally {
      await h.stop();
    }
  });

  it('leases the earliest published claimable version, one node at a time', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const a1 = await c.publish('nA', { v: 1 });
      const b = await c.publish('nB', { v: 2 });
      const a2 = await c.publish('nA', { v: 3 });
      // nA's claimable version is now the newest (seq a2), so the earliest
      // *claimable* version is nB's.
      assert.ok(a2.seq > b.seq && b.seq > a1.seq);
      const first = await c.lease('s');
      assert.equal(first!.node, 'nB');
      assert.equal(first!.seq, b.seq);
      // nA@a2 is still claimable because the lease was on nB.
      const second = await c.lease('s');
      assert.equal(second!.node, 'nA');
      assert.equal(second!.seq, a2.seq);
      assert.equal(await c.lease('s'), null);
    } finally {
      await h.stop();
    }
  });

  it('a leased node holds back its newer versions while other nodes keep flowing', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const a1 = await c.publish('nA', { v: 1 });
      const b = await c.publish('nB', { v: 2 });
      // nA@a1 is the earliest claimable: take it.
      const first = await c.lease('s');
      assert.equal(first!.node, 'nA');
      assert.equal(first!.seq, a1.seq);
      const a2 = await c.publish('nA', { v: 3 });
      const a3 = await c.publish('nA', { v: 4 });
      // nA is blocked by the outstanding lease, so nB is still delivered.
      const second = await c.lease('s');
      assert.equal(second!.node, 'nB');
      assert.equal(second!.seq, b.seq);
      assert.equal(await c.lease('s'), null, 'nA backlog is held while its lease is open');
      const stats = await c.stats();
      assert.equal(stats.leased, 2);
      assert.equal(stats.ready, 1, 'nA newer versions coalesced into one row');
      // Acking the old nA version releases the backlog at its newest version.
      await c.ack('s', first!.node, first!.leaseToken);
      const third = await c.lease('s');
      assert.equal(third!.node, 'nA');
      assert.equal(third!.seq, a3.seq, 'the coalesced newest version is delivered');
      assert.deepEqual(third!.body, { v: 4 });
      assert.ok(third!.seq > a2.seq);
      await c.ack('s', 'nA', third!.leaseToken);
      await c.ack('s', 'nB', second!.leaseToken);
      assert.equal(await c.lease('s'), null);
    } finally {
      await h.stop();
    }
  });

  it('re-lease after expiry returns the same body and seq, and a lease can only be acked while valid', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const pub = await c.publish('n1', { hello: 'world', n: 7 });
      const first = await c.lease('s', { leaseMs: 40 });
      assert.equal(first!.seq, pub.seq);
      await new Promise((r) => setTimeout(r, 70));
      await assert.rejects(
        () => c.ack('s', 'n1', first!.leaseToken),
        (err: { code?: string }) => err.code === 'LEASE_EXPIRED',
      );
      const second = await c.lease('s');
      assert.ok(second, 'expired lease is claimable again');
      assert.equal(second!.seq, first!.seq, 'same publish order');
      assert.deepEqual(second!.body, first!.body, 'same body');
      assert.notEqual(second!.leaseToken, first!.leaseToken, 'fresh token');
      // The stale token must not ack the new lease.
      await assert.rejects(
        () => c.ack('s', 'n1', first!.leaseToken),
        (err: { code?: string }) => err.code === 'LEASE_TOKEN_MISMATCH',
      );
      await c.ack('s', 'n1', second!.leaseToken, second!.seq);
      assert.equal(await c.lease('s'), null);
    } finally {
      await h.stop();
    }
  });

  it('an expired lease is re-delivered before the newer coalesced backlog', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const v1 = await c.publish('n1', { v: 1 });
      const first = await c.lease('s', { leaseMs: 30 });
      assert.equal(first!.seq, v1.seq);
      // Newer versions arrive while v1 is leased and unacknowledged.
      const v2 = await c.publish('n1', { v: 2 });
      const v3 = await c.publish('n1', { v: 3 });
      // Before expiry the newer version is deferred.
      assert.equal(await c.lease('s'), null);
      await new Promise((r) => setTimeout(r, 60));
      // After expiry the *same* v1 is claimable first (smallest seq), not v3.
      const redelivered = await c.lease('s');
      assert.equal(redelivered!.seq, v1.seq, 'expired version re-delivered first');
      assert.deepEqual(redelivered!.body, first!.body);
      // Still no newer version while v1 sits unacknowledged.
      assert.equal(await c.lease('s'), null);
      // Ack v1: the coalesced newest becomes claimable.
      await c.ack('s', 'n1', redelivered!.leaseToken);
      const newest = await c.lease('s');
      assert.equal(newest!.seq, v3.seq);
      assert.deepEqual(newest!.body, { v: 3 });
      assert.ok(v3.seq > v2.seq);
    } finally {
      await h.stop();
    }
  });

  it('ack with a wrong seq is rejected', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      await c.publish('n1', { v: 1 });
      const m = await c.lease('s');
      await assert.rejects(
        () => c.ack('s', 'n1', m!.leaseToken, m!.seq + 100),
        (err: { code?: string }) => err.code === 'LEASE_SEQ_MISMATCH',
      );
      assert.equal((await c.progress('s')).length, 0, 'rejected ack makes no progress');
      await c.ack('s', 'n1', m!.leaseToken, m!.seq);
    } finally {
      await h.stop();
    }
  });

  it('explicit release makes the same version claimable again', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const pub = await c.publish('n1', { v: 1 });
      const m = await c.lease('s');
      const released = await c.release('s', 'n1', m!.leaseToken);
      assert.equal(released.seq, pub.seq);
      const again = await c.lease('s');
      assert.equal(again!.seq, pub.seq);
      await c.ack('s', 'n1', again!.leaseToken);
    } finally {
      await h.stop();
    }
  });

  it('several subscriptions share exactly one stored body per version', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s1');
      await c.subscribe('s2');
      await c.subscribe('s3');
      const pub = await c.publish('n1', { shared: true, pad: 'z'.repeat(4096) });
      const stats = await c.stats();
      assert.equal(stats.bodies, 1, 'one stored body ...');
      assert.equal(stats.bodyReferences, 3, '... referenced by three subscriptions');
      assert.ok(stats.bodyBytes >= 4096);
      const a = await c.lease('s1');
      const b = await c.lease('s2');
      assert.equal(a!.seq, pub.seq);
      assert.equal(b!.seq, pub.seq);
      assert.deepEqual(a!.body, b!.body);
    } finally {
      await h.stop();
    }
  });

  it('duplicate subscribe is idempotent and keeps the original boundary', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      const first = await c.subscribe('s');
      await c.publish('n1', {});
      const second = await c.subscribe('s');
      assert.equal(second.created, false);
      assert.equal(second.boundarySeq, first.boundarySeq);
    } finally {
      await h.stop();
    }
  });
});
