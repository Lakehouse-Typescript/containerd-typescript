import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { join } from 'node:path';
import { mkdtemp, readFile, rm, writeFile, rename, stat, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { startContainerd, ContainerdClient } from '../dist/index.js';
import { setup, waitFor } from './helpers.mjs';

test('startup preserves regular files, symlinks and other listeners', async t => {
  const { dir, address, client } = await setup(t);
  const file = join(dir, 'keep');
  await writeFile(file, 'still here');
  const root = join(dir, 'new');
  await assert.rejects(startContainerd({ address: file, root }), /existing file/);
  await symlink(file, file + '.link');
  await assert.rejects(startContainerd({ address: file + '.link', root }), /existing file/);
  assert.equal(await readFile(file, 'utf8'), 'still here');
  await assert.rejects(startContainerd({ address, root }), /in use/);
  assert.equal((await client.version()).revision, 'containerd-typescript');
});

test('startup restores an interrupted layer replacement', async t => {
  const app = await setup(t);
  const { mounts } = await app.client.unary('Snapshots.Prepare', { snapshotter: 'native', key: 'live' });
  const path = mounts[0].source;
  await writeFile(join(path, 'old'), 'intact');
  await app.server.close();
  await rename(path, path + '.previous');
  await app.restart();
  assert.equal(await readFile(join(path, 'old'), 'utf8'), 'intact');
});

test(
  'after forced termination the daemon reclaims stale sockets and committed state',
  { timeout: 30000 },
  async t => {
    const root = await mkdtemp(join(tmpdir(), 'ct-crash-'));
    const address = join(root, 's');
    const child = spawn(process.execPath, ['dist/daemon.js', '--root', root, '-a', address], { stdio: 'ignore' });
    const exited = once(child, 'exit');
    t.after(async () => {
      child.kill('SIGKILL');
      await exited;
      await rm(root, { recursive: true, force: true });
    });
    await waitFor(() =>
      stat(address).then(
        () => true,
        () => false,
      ),
    );
    const first = new ContainerdClient({ address, timeoutMs: 10000 });
    const { uuid } = await first.unary('Introspection.Server', {});
    const { digest } = await first.writeBlob(Buffer.from('committed'));
    first.close();
    child.kill('SIGKILL');
    await exited;
    const app = await startContainerd({ root, address });
    const client = new ContainerdClient({ address, timeoutMs: 10000 });
    try {
      assert.equal((await client.unary('Introspection.Server', {})).uuid, uuid);
      assert.equal((await client.unary('Content.Info', { digest })).info.size, '9');
    } finally {
      client.close();
      await app.close();
    }
  },
);
