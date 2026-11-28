#!/usr/bin/env node
import { existsSync, mkdirSync } from 'node:fs';
import path from 'node:path';
import { BusClient } from './client';
import { errorMessage } from './errors';
import { serve } from './server';
import type { RunningServer } from './server';

interface ParsedArgs {
  command: string;
  positionals: string[];
  flags: Record<string, string | boolean>;
}

const USAGE = `farmbus - durable per-node state bus

Usage:
  farmbus serve   [--data-dir DIR] [--socket PATH] [--tcp-port N] [--lease-ms N]
  farmbus publish --data-dir DIR --node NAME [--body JSON | --body-file FILE]
  farmbus subscribe --data-dir DIR [--subscription ID]
  farmbus lease   --data-dir DIR --subscription ID [--lease-ms N]
  farmbus ack     --data-dir DIR --subscription ID --node NAME --token TOKEN
  farmbus stats   --data-dir DIR
  farmbus reclaim --data-dir DIR
  farmbus subscriptions --data-dir DIR

Global:
  --data-dir      Directory holding the SQLite database and unix socket (default ./data)
  --endpoint      Talk to an already-running broker (unix:PATH | tcp:HOST:PORT | DIR)
  --json          Print raw JSON

If --endpoint is omitted and the data dir has a live endpoint file, commands
connect to that broker; otherwise they open the store directly (single-process).
`;

function parseArgs(argv: string[]): ParsedArgs {
  const positionals: string[] = [];
  const flags: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === undefined) continue;
    if (arg.startsWith('--')) {
      const eq = arg.indexOf('=');
      if (eq >= 0) {
        flags[arg.slice(2, eq)] = arg.slice(eq + 1);
        continue;
      }
      const name = arg.slice(2);
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        flags[name] = next;
        i += 1;
      } else {
        flags[name] = true;
      }
    } else {
      positionals.push(arg);
    }
  }
  return { command: positionals.shift() ?? 'help', positionals, flags };
}

function flagString(flags: Record<string, string | boolean>, name: string): string | undefined {
  const value = flags[name];
  if (value === true) throw new Error(`--${name} requires a value`);
  if (value === false) return undefined;
  return value;
}

function requiredFlag(flags: Record<string, string | boolean>, name: string): string {
  const value = flagString(flags, name);
  if (value === undefined) throw new Error(`--${name} is required`);
  return value;
}

function flagNumber(flags: Record<string, string | boolean>, name: string): number | undefined {
  const value = flagString(flags, name);
  if (value === undefined) return undefined;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) throw new Error(`--${name} must be a number`);
  return parsed;
}

function resolveDataDir(flags: Record<string, string | boolean>): string {
  return path.resolve(flagString(flags, 'data-dir') ?? './data');
}

async function withClient<T>(
  flags: Record<string, string | boolean>,
  fn: (client: BusClient) => Promise<T>,
): Promise<T> {
  const endpointFlag = flagString(flags, 'endpoint');
  const dataDir = resolveDataDir(flags);
  let target = endpointFlag ?? dataDir;
  if (!endpointFlag) {
    const descriptor = path.join(dataDir, 'farmbus.endpoint.json');
    if (!existsSync(descriptor)) {
      throw new Error(
        `no broker running for ${dataDir}; start "farmbus serve --data-dir ${dataDir}" or pass --endpoint`,
      );
    }
    target = dataDir;
  }
  const client = await new BusClient({ endpoint: target }).connect();
  try {
    return await fn(client);
  } finally {
    await client.close();
  }
}

function printJson(value: unknown): void {
  process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);
}

async function runServe(flags: Record<string, string | boolean>): Promise<void> {
  const dataDir = resolveDataDir(flags);
  mkdirSync(dataDir, { recursive: true });
  const socket = flagString(flags, 'socket');
  const tcpPort = flagNumber(flags, 'tcp-port');
  const leaseMs = flagNumber(flags, 'lease-ms');
  const server: RunningServer = await serve({
    dataDir,
    ...(socket === undefined ? {} : { socketPath: socket }),
    ...(tcpPort === undefined ? {} : { tcpPort }),
    ...(leaseMs === undefined ? {} : { leaseMs }),
  });
  process.stdout.write(`farmbus listening on ${server.endpoint}\n`);
  process.stdout.write(`data dir: ${dataDir}\n`);
  const shutdown = async (signal: string): Promise<void> => {
    process.stdout.write(`\nfarmbus shutting down (${signal})\n`);
    await server.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

async function main(): Promise<void> {
  const { command, flags } = parseArgs(process.argv.slice(2));
  const wantJson = flags.json === true;
  switch (command) {
    case 'help':
    case '--help':
    case '-h':
      process.stdout.write(USAGE);
      return;
    case 'serve':
      await runServe(flags);
      return;
    case 'publish': {
      const node = requiredFlag(flags, 'node');
      let body: unknown;
      const bodyFile = flagString(flags, 'body-file');
      const bodyFlag = flagString(flags, 'body');
      if (bodyFile !== undefined) {
        const { readFileSync } = await import('node:fs');
        body = JSON.parse(readFileSync(bodyFile, 'utf8'));
      } else if (bodyFlag !== undefined) {
        body = JSON.parse(bodyFlag);
      } else {
        throw new Error('publish needs --body JSON or --body-file FILE');
      }
      const result = await withClient(flags, (client) => client.publish(node, body));
      if (wantJson) printJson(result);
      else process.stdout.write(`published ${node} at seq ${result.seq}\n`);
      return;
    }
    case 'subscribe': {
      const subscription = flagString(flags, 'subscription');
      const result = await withClient(flags, (client) => client.subscribe(subscription));
      if (wantJson) printJson(result);
      else
        process.stdout.write(
          `subscription ${result.subscription} boundary seq ${result.boundarySeq}${result.created ? '' : ' (existing)'}\n`,
        );
      return;
    }
    case 'lease': {
      const subscription = requiredFlag(flags, 'subscription');
      const leaseMs = flagNumber(flags, 'lease-ms');
      const result = await withClient(flags, (client) =>
        client.lease(subscription, leaseMs === undefined ? {} : { leaseMs }),
      );
      if (wantJson) printJson(result);
      else if (!result) process.stdout.write('nothing to lease\n');
      else
        process.stdout.write(
          `leased node ${result.node} seq ${result.seq} token ${result.leaseToken} (expires in ${result.leaseMs}ms)\n${JSON.stringify(result.body)}\n`,
        );
      return;
    }
    case 'ack': {
      const result = await withClient(flags, (client) =>
        client.ack(
          requiredFlag(flags, 'subscription'),
          requiredFlag(flags, 'node'),
          requiredFlag(flags, 'token'),
          flagNumber(flags, 'seq'),
        ),
      );
      if (wantJson) printJson(result);
      else process.stdout.write(`acked ${result.node} at seq ${result.ackedSeq}\n`);
      return;
    }
    case 'stats': {
      const result = await withClient(flags, (client) => client.stats());
      if (wantJson) printJson(result);
      else {
        process.stdout.write(
          [
            `publish seq        ${result.publishSeq}`,
            `subscriptions      ${result.subscriptions}`,
            `delivery rows      ${result.deliveryRows} (ready ${result.ready}, leased ${result.leased})`,
            `stored bodies      ${result.bodies} (${result.bodyBytes} bytes, ${result.bodyReferences} refs)`,
            `progress rows      ${result.progressRows}`,
            `data dir bytes     ${result.dataDirBytes}`,
            `default lease ms   ${result.leaseMs}`,
          ].join('\n') + '\n',
        );
      }
      return;
    }
    case 'reclaim': {
      const result = await withClient(flags, (client) => client.reclaim());
      if (wantJson) printJson(result);
      else
        process.stdout.write(
          `reclaim: removed ${result.bodiesDeleted} bodies, ${result.beforeBytes} -> ${result.afterBytes} bytes\n`,
        );
      return;
    }
    case 'subscriptions': {
      const result = await withClient(flags, (client) => client.subscriptions());
      printJson(result);
      return;
    }
    case 'progress': {
      const result = await withClient(flags, (client) => client.progress(requiredFlag(flags, 'subscription')));
      printJson(result);
      return;
    }
    default:
      throw new Error(`unknown command ${command}\n\n${USAGE}`);
  }
}

if (require.main === module) {
  main().catch((error: unknown) => {
    process.stderr.write(`farmbus: ${errorMessage(error)}\n`);
    process.exit(1);
  });
}

export { main, parseArgs };
