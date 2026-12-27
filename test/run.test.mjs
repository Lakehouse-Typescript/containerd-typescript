import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createReadStream } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { importImages, runImage, status, unpack } from '../dist/client.js';
import { fixture } from './fixture.mjs';
import { setup, code, collect } from './helpers.mjs';

async function image(t) {
  const { client, dir } = await setup(t, { runtime: false });
  const layout = join(dir, 'layout');
  const { name } = await fixture(layout, Buffer.from('fixture'));
  const path = join(dir, 'archive');
  await promisify(execFile)('tar', ['-cf', path, '-C', layout, '.']);
  await importImages(client, createReadStream(path), { unpack: true });
  return { client, name };
}

test('runImage validates process settings before creating a disposable snapshot', async t => {
  const { client, name } = await image(t);
  for (const options of [
    { user: { uid: -1, gid: 0 } },
    { user: { uid: 0, gid: 2 ** 32 } },
    { cwd: 'relative' },
    { args: ['echo', 'a\0b'] },
    { env: { 'bad=key': 'value' } },
  ]) {
    await assert.rejects(runImage(client, { image: name, id: 'bad', ...options }), code(status.INVALID_ARGUMENT));
  }
  assert.deepEqual(await client.listContainers(), []);
});

test('failed task creation releases only the temporary resources owned by the run', async t => {
  const { client, name } = await image(t);
  const options = {
    image: name,
    id: 'example',
    cwd: '/work',
    env: { VALUE: 'one=two' },
    user: { uid: 1, gid: 2 },
  };
  const unary = client.unary.bind(client);
  let process;
  client.unary = (key, req, opts) => {
    if (key === 'Containers.Create') process = unpack(req.container.spec).process;
    return unary(key, req, opts);
  };
  await assert.rejects(runImage(client, options), code(status.UNIMPLEMENTED));
  assert.deepEqual(process.args, ['/busybox', 'cat', '/hello']);
  assert.deepEqual(process.user, options.user);
  assert.equal(process.cwd, options.cwd);
  assert.ok(process.env.includes('VALUE=one=two'));
  assert.deepEqual(await client.listContainers(), []);
  const active = client.stream('Snapshots.List', { snapshotter: 'native', filters: ['kind==active'] });
  assert.deepEqual(await collect(active), []);
});
