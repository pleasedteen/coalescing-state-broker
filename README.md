# farmbus

A local, durable, per-node state bus for a render farm. Multiple processes —
the scheduler, a diagnostics daemon, anything that cares about node state —
each open their own connection and independently publish or consume node
statuses. State lives in a single SQLite file; the process can be force-killed
and restart with publishes, subscriptions and acknowledged progress intact.

Built with Node.js 22, TypeScript and the built-in `node:sqlite` module. No
native dependencies, no network service beyond a local unix socket.

## Quick start

```bash
npm install          # dependencies only (typescript, @types/node); not needed at runtime
npm test             # one command: builds, then runs the whole suite (~2 s)
npm run demo         # readable end-to-end transcript
```

Start a broker and talk to it with the CLI:

```bash
npm run build
node --no-warnings dist/src/cli.js serve --data-dir ./data &
node --no-warnings dist/src/cli.js subscribe --data-dir ./data --subscription scheduler
node --no-warnings dist/src/cli.js publish   --data-dir ./data --node gpu-07 \
     --body '{"state":"busy","tempC":71}'
node --no-warnings dist/src/cli.js lease     --data-dir ./data --subscription scheduler
node --no-warnings dist/src/cli.js stats     --data-dir ./data
```

`npm run serve` is the same as `serve --data-dir ./data`. All commands accept
`--endpoint unix:PATH | tcp:HOST:PORT | DIR` to talk to a broker started
elsewhere; without it they use the endpoint file in `--data-dir`.

## How it behaves

### Publish order

Every successful publish returns a `seq`, a gap-free integer that strictly
increases for the lifetime of a data directory (it survives restarts). It is
assigned in the same transaction that stores the body, so `seq` order is a
total order over all publishes and is the only thing used to decide what is
newer.

### Subscriptions and boundaries

`subscribe` records the current `publishSeq` as that subscription's
**boundary**. A publish is delivered to a subscription only if its `seq` is
greater than the boundary — i.e. only publishes made after the subscription
opened. Each subscription keeps its own boundary, its own pending rows and its
own acknowledged progress; two consumers of the same traffic advance
completely independently. Subscribing again with the same id returns the
original boundary (`created: false`).

### Coalescing to the newest version per node

For one subscription, at most one version of a node waits to be claimed at a
time. When a new version arrives for a node that already has an unclaimed
version, the new one **replaces** it. A consumer that was offline for a
thousand publishes of a node still claims just one message, carrying the
latest body. Bodies that no delivery row references any more are swept
periodically and by `reclaim`.

### Claiming, head-of-line blocking, acknowledgement

`lease` claims the **earliest published** claimable version (smallest `seq`)
across all of the subscription's nodes. "Claimable" means:

- a ready version whose node has **no** outstanding lease, or
- a leased version whose lease validity has passed (expired → re-deliverable).

If a node has a version leased and unacknowledged, that node's newer pending
version is held back, while every other node keeps flowing. When the old
version is acknowledged, the node's coalesced backlog — the newest version —
becomes claimable immediately.

`ack` requires the lease `token` (and, if supplied, the `seq`) and only works
while the lease is still valid. Acknowledge also deletes the body if nothing
else references it. `release` hands a version back without acknowledging it.

A version claimed twice (after expiry, or after a restart) always has the
**same body and the same `seq`**; only the lease token is new.

### Leases and restart

A lease carries a validity window (default 30 s, overridable per call). Past
it, `ack` is rejected (`LEASE_EXPIRED`) and the version is claimable again.

On startup any lease left behind by a dead process is invalidated: the
versions become immediately claimable, with their original bodies and `seq`.
The publish counter, subscriptions, boundaries, pending versions and
acknowledged progress all come back from SQLite. `synchronous = NORMAL` in WAL
mode means the most recent commit can only be lost if the *operating system*
crashes, not if the process is killed.

A lock file (`.farmbus.lock`) in the data directory records the current owner;
a lock left by a dead process is reclaimed. Ownership itself is arbitrated by
an OS-level exclusive lock on a sidecar SQLite file (`farmbus.guard`), which
the kernel releases when the owning process exits for any reason — including
`SIGKILL`. That makes the guard immune to PID reuse: if several processes race
to take over a killed broker's data directory, exactly one wins, and a loser
fails with `DATA_DIR_LOCKED` before it can touch the winner's lock record,
endpoint file or socket. A broker that is still alive keeps the directory
exclusively.

When a takeover happens, the new broker resumes the original subscriptions,
publish order and confirmed progress. A version that was leased but not
confirmed is handed out again with its original `seq` and body under a fresh
token; the token from before the restart can no longer confirm it.

### Startup failures stay isolated

Startup acquires resources in order and, on any failure, releases only what
that attempt acquired — the data directory, any pre-existing file or a live
service is left untouched, and once the fault is cleared the same entry point
can be retried immediately:

- The data directory comes first. If it is owned by a live broker, `serve`
  throws `DATA_DIR_LOCKED` without opening the socket or writing the endpoint
  file.
- A custom socket path (`--socket` / `socketPath`) that is a regular file,
  directory or other non-socket object is never unlinked: startup fails with
  `SOCKET_IN_USE` and the file is preserved. A path still served by a live
  broker is also refused, leaving that broker running. Only a socket with no
  listener (a crashed broker's leftover) is safely replaced.
- If a later listener or the endpoint-file write fails, everything this
  attempt created is torn down: the socket, the endpoint descriptor and the
  data-directory guard are released, and a retry at the original entry point
  succeeds as soon as the fault is removed.

### Sharing bodies and bounded disk usage

A version is stored **once** in `bodies`, keyed by its publish sequence; each
delivery row (per subscription, per node) references it. Six subscriptions
that need the same version share a single blob.

`reclaim` deletes every body that no delivery row references — i.e. everything
that is neither claimable nor re-deliverable — then returns free pages to the
filesystem (`incremental_vacuum` in an incremental-`auto_vacuum` database, plus
a WAL truncate checkpoint).

With the number of nodes, the number of subscriptions and the message size
fixed, the live set is at most `subscriptions × nodes` delivery rows (plus one
stored body per distinct live version). That bound does **not** depend on how
many publishes have happened, including when consumers stay offline the whole
time. Measured over 5 000 publishes of 20 nodes to 2 subscriptions with an
offline consumer, the data directory stayed flat at ~5 MB and fell to 0.26 MB
after a final reclaim.

## Client interface (TypeScript)

```ts
import { connect, serve } from 'farmbus';

const server = await serve({ dataDir: './data' });           // or run the CLI
const client = await connect({ endpoint: server.endpoint });  // or endpoint: './data'

const { subscription, boundarySeq } = await client.subscribe('diagnostics');

const { seq } = await client.publish('gpu-07', { state: 'busy' });

const msg = await client.lease(subscription, { leaseMs: 15_000 });
if (msg) {
  // msg.seq, msg.node, msg.body, msg.publishedAt,
  // msg.leaseToken, msg.leaseExpiresAt, msg.leaseMs
  try {
    handle(msg.body);
    await client.ack(subscription, msg.node, msg.leaseToken, msg.seq);
  } catch {
    await client.release(subscription, msg.node, msg.leaseToken); // or let it expire
  }
}

await client.stats();
await client.reclaim();
await client.progress(subscription);      // [{ node, ackedSeq, ackedAt }]
await client.subscriptions();
await client.close();
```

`BusClient` is a single connection with request/response correlation, so many
clients (or several from one process) operate concurrently without interfering.
Every error is a `BusError` with a stable `code`: `SUBSCRIPTION_NOT_FOUND`,
`LEASE_NOT_FOUND`, `LEASE_EXPIRED`, `LEASE_TOKEN_MISMATCH`,
`LEASE_SEQ_MISMATCH`, `BODY_TOO_LARGE`, `INVALID_PARAMS`, `UNKNOWN_OP`,
`DATA_DIR_LOCKED`, `SOCKET_IN_USE`, `CLIENT_CLOSED`, …

### Wire protocol

Newline-delimited JSON over a unix socket. Request `{"id":1,"op":"lease","params":{"subscription":"s"}}`,
response `{"id":1,"ok":true,"result":…}` or `{"id":1,"ok":false,"error":{"code":"…","message":"…"}}`.
Operations: `hello`, `ping`, `publish`, `subscribe`, `unsubscribe`, `lease`,
`ack`, `release`, `stats`, `reclaim`, `progress`, `subscriptions`. Requests on
one connection may be pipelined; responses are matched by `id`.

## Storage layout

```
data/
  farmbus.sqlite      all state (WAL mode)
  farmbus.sock        unix socket (while a broker runs)
  farmbus.endpoint.json  transport + pid of the running broker
  farmbus.lock        human-readable record of the current owner
  farmbus.guard       OS-level ownership lock (released by the kernel on exit)
```

Tables: `counters` (the publish sequence), `bodies` (one row per stored
version), `subscriptions` (boundary per subscription), `deliveries` (one `ready`
and/or one `leased` row per subscription/node), `progress` (last acknowledged
`seq` per subscription/node). Delivery and progress tables are `WITHOUT ROWID`
and the schema is `STRICT`.

## Tests

`npm test` compiles and runs everything with the built-in test runner in about
two seconds (well inside 80 s; dependency install is separate). The suite
covers:

- `test/semantics.test.ts` — ordering, boundaries, coalescing, earliest-first
  claiming, per-node head-of-line blocking, lease expiry/re-lease, token and
  seq validation, shared bodies.
- `test/durability.test.ts` — real child processes `SIGKILL`ed mid-stream;
  publishes, subscriptions, boundaries and acked progress recover; unacked
  versions are re-delivered with identical body and seq; the publish counter
  never restarts; the lock guard and stale-lock reclaim.
- `test/takeover.test.ts` — concurrent restarters race for a killed broker's
  data directory and exactly one wins, even when the leftover record names a
  recycled PID; a loser never rewrites the lease or removes the winner's
  resources; the new broker resumes subscriptions, publish order and progress,
  re-leases unacked versions by original seq/body and rejects the old token;
  startup failures (a custom socket path holding a regular file or a live
  service, a failed endpoint registration, a partially bound TCP port) release
  only their own resources and can be retried at the original entry point.
- `test/reclaim.test.ts` — reclaim keeps exactly what is claimable or
  re-deliverable, shares bodies, and keeps the data directory flat across
  hundreds of publishes with an offline consumer.
- `test/multiclient.test.ts` — many independent connections, pipelined
  requests, per-request errors, cross-connection acks.
- `test/cli.test.ts` — the CLI round-trip and `fixtures/demo.cjs`.

`fixtures/demo.cjs` is the human-readable local fixture: it prints each step
(subscribe → publish → lease → block → resume → restart → reclaim) and fails
loudly if any guarantee is violated.
