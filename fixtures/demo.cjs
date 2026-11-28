#!/usr/bin/env node
/**
 * Local fixture: a tiny end-to-end walk-through of farmbus.
 *
 *   node fixtures/demo.cjs [--data-dir DIR] [--keep]
 *
 * Starts a broker, opens two independent consumer connections, publishes a
 * burst of node statuses while one consumer is offline, then shows:
 *   - coalescing to the newest version per node
 *   - per-node head-of-line blocking behind an unacked lease
 *   - restart-safe re-delivery and acknowledged-progress recovery
 *   - the bounded data directory after a reclaim
 *
 * It prints a readable transcript and exits non-zero on any failed check.
 */
'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const { serve } = require(path.join(root, 'dist', 'src', 'server.js'));
const { BusClient } = require(path.join(root, 'dist', 'src', 'client.js'));
const { directoryBytes } = require(path.join(root, 'dist', 'src', 'fsutil.js'));

function parseArgs(argv) {
  const out = { dataDir: undefined, keep: false };
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === '--data-dir' && argv[i + 1]) out.dataDir = path.resolve(argv[++i]);
    else if (argv[i] === '--keep') out.keep = true;
  }
  return out;
}

function log(step, detail) {
  process.stdout.write(`\n[${step}] ${detail}\n`);
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const dir = args.dataDir ?? fs.mkdtempSync(path.join(os.tmpdir(), 'farmbus-demo-'));
  fs.mkdirSync(dir, { recursive: true });
  let server = await serve({ dataDir: dir, leaseMs: 300 });
  let client = null;
  const cleanups = [];

  try {
    log('boot', `broker listening on ${server.endpoint}`);
    client = await new BusClient({ endpoint: server.endpoint }).connect();

    const alerting = await client.subscribe('alerting');
    const archiver = await client.subscribe('archiver');
    log(
      'subscribe',
      `alerting boundary=${alerting.boundarySeq}, archiver boundary=${archiver.boundarySeq}`,
    );

    // Both consumers are offline while the farm reports a first round.
    const nodes = ['render-01', 'render-02', 'render-03'];
    for (let i = 0; i < 3; i += 1) {
      await client.publish(nodes[i], { state: 'busy', pct: 0, round: 1 });
    }
    const stats1 = await client.stats();
    log('publish', `published round 1; publishSeq=${stats1.publishSeq}, ready rows=${stats1.ready}`);
    assert.equal(stats1.ready, 6, 'each subscription holds one pending row per node');

    // Take the earliest claimable version on the alerting consumer and hold
    // it unacked.
    const held = await client.lease('alerting', { leaseMs: 300 });
    log('lease', `alerting claimed ${held.node} seq=${held.seq} body=${JSON.stringify(held.body)}`);
    assert.equal(held.node, 'render-01', 'earliest published version is claimed first');

    // While render-01 is held, it keeps reporting; the other nodes flow.
    for (let r = 2; r <= 20; r += 1) {
      await client.publish('render-01', { state: 'busy', pct: r * 5, round: r });
    }
    const others = await client.leaseBatch('alerting');
    log(
      'flow',
      `alerting still claimed ${others.map((m) => `${m.node}@${m.seq}`).join(', ')} ` +
        `while ${held.node} is held`,
    );
    assert.deepEqual(others.map((m) => m.node).sort(), ['render-02', 'render-03']);
    assert.equal((await client.lease('alerting')), null, 'render-01 is blocked, nothing else due');

    // The archiver is untouched: it can claim everything, including the
    // version alerting is holding, because leases are per subscription.
    const archived = await client.leaseBatch('archiver');
    log('isolation', `archiver independently claimed ${archived.length} nodes`);
    assert.equal(archived.length, 3);
    for (const m of archived) await client.ack('archiver', m.node, m.leaseToken);

    // Ack the held version: the coalesced newest render-01 becomes claimable.
    await client.ack('alerting', held.node, held.leaseToken);
    const resumed = await client.lease('alerting');
    log(
      'resume',
      `after ack, alerting claimed ${resumed.node} seq=${resumed.seq} ` +
        `body=${JSON.stringify(resumed.body)} (newest backlog)`,
    );
    assert.equal(resumed.node, 'render-01');
    assert.equal(resumed.body.round, 20, 'the coalesced newest version is delivered');

    // Simulate a crash: close the broker hard and re-open the same data dir.
    const progressBefore = await client.progress('alerting');
    await client.close();
    client = null;
    await server.close();
    server = null;

    server = await serve({ dataDir: dir });
    client = await new BusClient({ endpoint: server.endpoint }).connect();
    const hello = await client.hello();
    const progressAfter = await client.progress('alerting');
    log(
      'restart',
      `publishSeq recovered=${hello.publishSeq}; alerting progress entries ${progressBefore.length} -> ${progressAfter.length}`,
    );
    assert.deepEqual(progressAfter, progressBefore);

    // The unacked version was held by a lease that died with the process; it
    // is claimable again with its original body and publish order.  Several
    // other versions were also left unacked, so drain the subscription.
    const afterRestart = await client.leaseBatch('alerting');
    log(
      'redeliver',
      `claimable after restart: ${afterRestart.map((m) => `${m.node}@${m.seq}`).join(', ')}`,
    );
    const redelivered = afterRestart.find((m) => m.node === resumed.node && m.seq === resumed.seq);
    assert.ok(redelivered, 'the previously leased version is re-delivered');
    assert.deepEqual(redelivered.body, resumed.body, 'same body as first delivery');
    for (const m of afterRestart) await client.ack('alerting', m.node, m.leaseToken);

    // Reclaim and show the data dir does not grow with publish history.
    const before = directoryBytes(dir);
    const reclaimed = await client.reclaim();
    const stats2 = await client.stats();
    log(
      'reclaim',
      `removed ${reclaimed.bodiesDeleted} bodies, ${before} -> ${reclaimed.afterBytes} bytes; ` +
        `live bodies=${stats2.bodies}`,
    );
    assert.equal(stats2.bodies, 0, 'everything was consumed, so nothing is kept');

    log('done', 'all checks passed');
  } finally {
    if (client) await client.close().catch(() => undefined);
    if (server) await server.close().catch(() => undefined);
    for (const fn of cleanups.splice(0)) await fn().catch(() => undefined);
    if (!args.keep && !args.dataDir) fs.rmSync(dir, { recursive: true, force: true });
    else process.stdout.write(`\ndata dir kept at ${dir}\n`);
  }
}

main().catch((error) => {
  process.stderr.write(`\ndemo failed: ${error && error.stack ? error.stack : error}\n`);
  process.exit(1);
});
