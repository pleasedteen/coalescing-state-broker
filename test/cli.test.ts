import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import path from 'node:path';
import { describe, it } from 'node:test';
import { promisify } from 'node:util';
import { removeDir, tempDir } from './helpers';

const run = promisify(execFile);
const CLI_JS = path.resolve(__dirname, '..', 'src', 'cli.js');
const DEMO = path.resolve(__dirname, '..', '..', 'fixtures', 'demo.cjs');

interface CliResult {
  stdout: string;
  stderr: string;
}

async function cli(args: string[]): Promise<CliResult> {
  const { stdout, stderr } = await run(process.execPath, ['--no-warnings', CLI_JS, ...args], {
    timeout: 20_000,
  });
  return { stdout, stderr };
}

describe('local fixture scripts', () => {
  it('the demo fixture walks the whole feature set within the time budget', async () => {
    const started = Date.now();
    const { stdout } = await run(process.execPath, ['--no-warnings', DEMO], { timeout: 60_000 });
    const elapsed = Date.now() - started;
    for (const marker of ['[subscribe]', '[lease]', '[flow]', '[resume]', '[restart]', '[reclaim]', '[done]']) {
      assert.ok(stdout.includes(marker), `demo output contains ${marker}: ${stdout}`);
    }
    assert.ok(elapsed < 30_000, `demo finished in ${elapsed}ms`);
  });

  it('CLI publish/subscribe/lease/ack round-trips through a running broker', async () => {
    const dir = tempDir();
    // Start a broker with the CLI in the background, then talk to it.
    const { spawn } = await import('node:child_process');
    const server = spawn(
      process.execPath,
      ['--no-warnings', CLI_JS, 'serve', '--data-dir', dir, '--lease-ms', '5000'],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let output = '';
    server.stdout.setEncoding('utf8');
    server.stdout.on('data', (chunk: string) => {
      output += chunk;
    });
    try {
      const deadline = Date.now() + 10_000;
      while (!output.includes('farmbus listening')) {
        if (server.exitCode !== null) throw new Error(`cli serve exited: ${output}`);
        if (Date.now() > deadline) throw new Error(`cli serve did not start: ${output}`);
        await new Promise((r) => setTimeout(r, 20));
      }
      const sub = JSON.parse((await cli(['subscribe', '--data-dir', dir, '--subscription', 'cli-sub', '--json'])).stdout);
      assert.equal(sub.subscription, 'cli-sub');
      const pub = JSON.parse(
        (await cli(['publish', '--data-dir', dir, '--node', 'gpu-7', '--body', '{"state":"idle"}', '--json']))
          .stdout,
      );
      assert.ok(pub.seq > 0);
      const leased = JSON.parse(
        (await cli(['lease', '--data-dir', dir, '--subscription', 'cli-sub', '--json'])).stdout,
      );
      assert.equal(leased.node, 'gpu-7');
      assert.deepEqual(leased.body, { state: 'idle' });
      const ack = JSON.parse(
        (
          await cli([
            'ack',
            '--data-dir',
            dir,
            '--subscription',
            'cli-sub',
            '--node',
            'gpu-7',
            '--token',
            leased.leaseToken,
            '--json',
          ])
        ).stdout,
      );
      assert.equal(ack.ackedSeq, leased.seq);
      const stats = JSON.parse((await cli(['stats', '--data-dir', dir, '--json'])).stdout);
      assert.equal(stats.progressRows, 1);
      // Non-JSON output is human readable.
      const text = (await cli(['stats', '--data-dir', dir])).stdout;
      assert.match(text, /publish seq\s+1/);
    } finally {
      await new Promise<void>((resolve) => {
        if (server.exitCode !== null || server.signalCode !== null) return resolve();
        server.once('exit', () => resolve());
        server.kill('SIGTERM');
        setTimeout(() => {
          server.kill('SIGKILL');
          resolve();
        }, 3_000).unref();
      });
      removeDir(dir);
    }
  });
});
