import { once } from 'node:events';
import { tmpdir } from 'node:os';
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { mkdtemp, readdir, readFile, rm, stat } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { fixture } from './fixture.mjs';
import { setup, waitFor } from './helpers.mjs';

const run = promisify(execFile);
test('CLI handles missing inputs and publishes complete archives exactly once', async t => {
  const { address, dir, client } = await setup(t);
  const cli = (...args) => run(process.execPath, ['dist/ctr.js', '-a', address, 'images', ...args]);
  const target = join(dir, 'export.tar');
  await assert.rejects(cli('import', target), { code: 1, stderr: /^ctr: ENOENT: .*export.tar'\n$/ });
  assert.deepEqual((await client.unary('Leases.List', {})).leases, []);
  await assert.rejects(cli('export', target, 'missing'), { code: 1, stderr: /NOT_FOUND/ });
  await assert.rejects(stat(target), { code: 'ENOENT' });
  const layout = join(dir, 'layout');
  const { name } = await fixture(layout);
  const source = join(dir, 'source.tar');
  await run('tar', ['-cf', source, '-C', layout, '.']);
  assert.equal((await cli('import', source, '--no-unpack', '-q')).stdout.trim(), name);
  await cli('export', target, name);
  const contents = await readFile(target);
  assert.match((await run('tar', ['-tf', target])).stdout, /index.json/);
  await assert.rejects(cli('export', target, name), { code: 1, stderr: /EEXIST/ });
  assert.deepEqual(await readFile(target), contents);
  assert.ok((await readdir(dir)).every(file => !file.startsWith('.ctr-export-')));
});

test('daemon resolves the default socket under a relative data root', { timeout: 10000 }, async t => {
  const dir = await mkdtemp(join(tmpdir(), 'cts-cli-'));
  const env = { ...process.env };
  delete env.CONTAINERD_ADDRESS;
  const daemon = spawn(process.execPath, [resolve('dist/daemon.js'), '--metadata-only', '--root', 'data'], {
    cwd: dir,
    env,
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  const exit = once(daemon, 'exit');
  let log = '';
  daemon.stderr.on('data', chunk => (log += chunk));
  t.after(async () => {
    daemon.kill();
    await exit;
    await rm(dir, { recursive: true, force: true });
  });
  const address = join(dir, 'data/state/containerd.sock');
  await waitFor(() => {
    if (daemon.exitCode !== null) throw new Error(log);
    return log.includes('listening on ' + address);
  });
  const { stdout } = await run(process.execPath, ['dist/ctr.js', '-a', address, 'health']);
  assert.equal(JSON.parse(stdout).status, 'SERVING');
});

test('CLI quick start round trips binary stdin and scopes content by namespace', async t => {
  const { address } = await setup(t);
  const env = { ...process.env, CONTAINERD_ADDRESS: address, CONTAINERD_NAMESPACE: 'demo' };
  const cli = (...args) => run(process.execPath, ['dist/ctr.js', ...args], { env, encoding: 'buffer' });
  const { stdout } = await cli('namespaces', 'create', 'demo', 'team=local');
  assert.deepEqual(JSON.parse(stdout).labels, { team: 'local' });
  const input = Buffer.alloc(300_000, 0xff);
  input[10] = 0;
  const ingest = cli('content', 'ingest', 'greeting');
  ingest.child.stdin.end(input);
  const id = (await ingest).stdout.toString().trim();
  assert.match(id, /^sha256:[a-f0-9]{64}$/);
  assert.deepEqual((await cli('content', 'get', id)).stdout, input);
  assert.equal((await cli('content', 'ls', '-q')).stdout.toString().trim(), id);
  assert.equal((await cli('-n', 'copy', 'content', 'ls', '-q')).stdout.length, 0);
  await assert.rejects(cli('ns', 'rm', 'demo'), { code: 1 });
  await cli('content', 'rm', id);
  await cli('ns', 'rm', 'demo');
  assert.deepEqual(JSON.parse((await cli('ns', 'ls')).stdout), []);
});
