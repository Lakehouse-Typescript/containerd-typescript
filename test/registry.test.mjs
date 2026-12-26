import test from 'node:test';
import assert from 'node:assert/strict';
import { pullImage, pushImage, status } from '../dist/client.js';
import { registry } from './registry.mjs';
import { setup, code } from './helpers.mjs';
import { digest } from './fixture.mjs';

test('local registry pull selects platform, reuses verified blobs and pushes the manifest last', async t => {
  const { client, dir } = await setup(t);
  const { pull, push, manifest, chain, written, calls } = await registry(t, dir, { auth: true });
  const opts = { plainHTTP: true };
  assert.deepEqual(await pullImage(client, pull, opts), manifest);
  assert.equal(
    (await client.unary('Snapshots.Stat', { key: chain, snapshotter: 'native' })).info.kind,
    'COMMITTED',
  );
  await pullImage(client, pull, opts);
  assert.equal(calls.filter(line => line.includes('/pull/blobs/')).length, 2);
  assert.equal(await pushImage(client, push, { ...opts, name: pull }), manifest.digest);
  assert.equal(written.size, 3);
  assert.equal(digest(written.get('manifest')), manifest.digest);
  assert.equal(calls.at(-1), 'PUT /v2/demo/push/manifests/test');
});

test('wrong bytes, unknown platforms and invalid registry references fail before publishing an image', async t => {
  const { client, dir } = await setup(t);
  const { pull } = await registry(t, dir, { corrupt: true });
  await assert.rejects(pullImage(client, pull, { plainHTTP: true }), code(status.FAILED_PRECONDITION));
  await assert.rejects(
    pullImage(client, pull, { plainHTTP: true, platform: { os: 'none', architecture: 'x' } }),
    code(status.NOT_FOUND),
  );
  for (const ref of ['https://host/repo', 'bad/../repo', 'user@example.com:5000/repo', 'localhost/repo@bad']) {
    await assert.rejects(pullImage(client, ref), code(status.INVALID_ARGUMENT));
  }
  assert.deepEqual(await client.listImages(), []);
  assert.deepEqual((await client.unary('Content.ListStatuses', {})).statuses, []);
});
