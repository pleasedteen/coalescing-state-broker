import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { directoryBytes } from '../src/fsutil';
import { padBody, startServer } from './helpers';

/** Total bytes on disk under a data directory. */
const diskBytes = (dir: string): number => directoryBytes(dir);

describe('reclamation and bounded disk usage', () => {
  it('reclaim keeps exactly the versions that are still deliverable', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const a = await c.publish('nA', { v: 1 });
      // Coalesce nA's pending version; the body at v:1 becomes unreferenced.
      await c.publish('nA', { v: 2 });
      const b = await c.publish('nB', { v: 2 });
      const before = await c.stats();
      assert.equal(before.bodies, 3, 'one stored body per publish before reclamation');
      const result = await c.reclaim();
      assert.ok(result.bodiesDeleted >= 1, 'coalesced-away body is reclaimed');
      const after = await c.stats();
      assert.equal(after.bodies, 2, 'only deliverable bodies survive');
      assert.ok(before.bodies > after.bodies);
      // Claim both nodes, ack, and confirm the bodies go away with the acks.
      const got = await c.leaseBatch('s');
      const byNode = new Map(got.map((m) => [m.node, m]));
      assert.equal((byNode.get('nA')!.body as { v: number }).v, 2);
      assert.equal(byNode.get('nB')!.seq, b.seq);
      assert.ok(a.seq < byNode.get('nA')!.seq);
      for (const m of got) await c.ack('s', m.node, m.leaseToken);
      await c.reclaim();
      const empty = await c.stats();
      assert.equal(empty.bodies, 0, 'nothing deliverable, nothing kept');
      assert.equal(await c.lease('s'), null);
    } finally {
      await h.stop();
    }
  });

  it('reclaim keeps leased-but-unconfirmed and expired versions', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      await c.subscribe('s');
      const a = await c.publish('nA', { v: 'a' });
      const b = await c.publish('nB', { v: 'b' });
      const ma = await c.lease('s', { leaseMs: 30 }); // nA, live lease
      assert.equal(ma!.seq, a.seq);
      await new Promise((r) => setTimeout(r, 50)); // now expired
      const re = await c.lease('s'); // nB (earliest claimable by seq order? nA expired first)
      // nA's expired lease is re-claimable, and it has the lower seq.
      assert.equal(re!.seq, a.seq, 'expired lease re-delivered before newer claims');
      const mid = await c.lease('s');
      assert.equal(mid!.seq, b.seq);
      // One live lease (nA re-leased), one live lease (nB): both kept.
      const stats = await c.stats();
      assert.equal(stats.bodies, 2);
      const result = await c.reclaim();
      assert.equal(result.bodiesDeleted, 0, 'live leases are never reclaimed');
      assert.equal((await c.stats()).bodies, 2);
    } finally {
      await h.stop();
    }
  });

  it('disk usage after reclaim is independent of how many publishes happened', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      const nodes = ['n1', 'n2', 'n3', 'n4'];
      const bodyBytes = 8192;
      await c.subscribe('dormant'); // stays offline the whole time
      await c.subscribe('active');

      // A shared baseline: one round published and fully consumed + acked.
      for (let round = 0; round < 3; round += 1) {
        for (const node of nodes) await c.publish(node, padBody(`${round}/${node}`, bodyBytes));
        const batch = await c.leaseBatch('active', 100);
        for (const m of batch) await c.ack('active', m.node, m.leaseToken);
      }
      await c.reclaim();
      const baseline = diskBytes(h.dir);

      // Now 400 more publishes while 'dormant' never consumes and 'active'
      // consumes everything.  Measurements happen after a reclaim.
      let last = baseline;
      const measurements: number[] = [];
      for (let round = 0; round < 400; round += 1) {
        await c.publish(nodes[round % nodes.length]!, padBody(`x${round}`, bodyBytes));
        if (round % 20 === 19) {
          const batch = await c.leaseBatch('active', 100);
          for (const m of batch) await c.ack('active', m.node, m.leaseToken);
          const reclaimed = await c.reclaim();
          last = reclaimed.afterBytes;
          measurements.push(last);
        }
      }
      const stats = await c.stats();
      const expectedLive = nodes.length * 2; // dormant + active rows, one body each
      assert.ok(
        stats.bodies <= expectedLive,
        `stored bodies bounded by subscriptions x nodes (${stats.bodies} <= ${expectedLive})`,
      );
      // Allow one segment of slack for SQLite page granularity; crucially the
      // value must not grow with the 400 publishes.
      assert.ok(
        last < baseline + 1_500_000,
        `disk after reclaim stays near baseline (${last} vs ${baseline})`,
      );
      // Growth between early and late measurements must be flat, not linear.
      const early = measurements[1]!;
      const late = measurements[measurements.length - 1]!;
      assert.ok(
        late - early < 400_000,
        `late measurement does not grow with publish count (${early} -> ${late})`,
      );
    } finally {
      await h.stop();
    }
  });

  it('a reclaim with no consumers still bounds a shared body to one copy per version', async () => {
    const h = await startServer();
    try {
      const c = await h.client();
      const subs = ['s1', 's2', 's3', 's4', 's5', 's6'];
      for (const s of subs) await c.subscribe(s);
      for (let i = 0; i < 200; i += 1) {
        await c.publish('worker-1', padBody(`v${i}`, 4096));
      }
      const pre = await c.stats();
      assert.equal(pre.bodyReferences, subs.length, 'newest version referenced by every subscription');
      await c.reclaim();
      const stats = await c.stats();
      assert.equal(stats.bodies, 1, 'one distinct body for the coalesced newest version');
      assert.ok(stats.bodyReferences === subs.length);
      // All six get the identical version.
      for (const s of subs) {
        const m = await c.lease(s);
        assert.ok(m);
        assert.equal((m!.body as { label: string }).label, 'v199');
      }
    } finally {
      await h.stop();
    }
  });
});
