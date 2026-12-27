import { createServer } from 'node:http';
import { once } from 'node:events';
import test from 'node:test';
import assert from 'node:assert/strict';
import { ContainerdClient, pullImage, pushImage, status } from '../dist/client.js';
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
  for (const ref of [
    'https://host/repo',
    'bad/../repo',
    'user@example.com:5000/repo',
    'localhost/repo@bad',
    'localhost:99999/repo',
  ]) {
    await assert.rejects(pullImage(client, ref), code(status.INVALID_ARGUMENT));
  }
  assert.deepEqual(await client.listImages(), []);
  assert.deepEqual((await client.unary('Content.ListStatuses', {})).statuses, []);
});

test('nested indexes use the configuration platform when the descriptor omits it', async t => {
  const { client, dir } = await setup(t);
  const { pull, manifest, calls } = await registry(t, dir, {
    entries(entry, blobs) {
      const mediaType = 'application/vnd.oci.image.index.v1+json';
      const nested = Buffer.from(JSON.stringify({ schemaVersion: 2, mediaType, manifests: [entry] }));
      blobs.set(digest(nested), nested);
      return [{ digest: digest(nested), size: nested.length, mediaType }];
    },
  });
  const opts = { plainHTTP: true };
  await assert.rejects(
    pullImage(client, pull, { ...opts, platform: { os: 'other', architecture: 'other' } }),
    code(status.NOT_FOUND),
  );
  assert.deepEqual(await client.listImages(), []);
  assert.equal(calls.filter(line => line.includes('/pull/blobs/')).length, 1);
  assert.deepEqual(await pullImage(client, pull, opts), manifest);
  assert.equal(calls.filter(line => line.includes('/pull/blobs/')).length, 2);
});

test('registry validates index entries before downloading content', async t => {
  const { client, dir } = await setup(t);
  const { pull, calls } = await registry(t, dir, { entries: entry => [{ ...entry, size: -1 }] });
  await assert.rejects(pullImage(client, pull, { plainHTTP: true }), code(status.INVALID_ARGUMENT));
  assert.equal(calls.length, 1);
  assert.deepEqual(await client.listImages(), []);
});

test('a mismatched upload receipt prevents publishing the manifest', async t => {
  const { client, dir } = await setup(t);
  const { pull, push, written } = await registry(t, dir, { wrongAck: true });
  await pullImage(client, pull, { plainHTTP: true, unpack: false });
  await assert.rejects(pushImage(client, push, { name: pull, plainHTTP: true }), code(status.DATA_LOSS));
  assert.equal(written.has('manifest'), false);
});

test(
  'registry requests respect the client deadline and an explicit cancellation signal',
  { timeout: 5000 },
  async t => {
    const { address } = await setup(t);
    const server = createServer(() => {});
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => {
      server.closeAllConnections();
      server.close();
    });
    const ref = '127.0.0.1:' + server.address().port + '/test';
    const client = new ContainerdClient({ address, timeoutMs: 100 });
    t.after(() => client.close());
    await assert.rejects(pullImage(client, ref, { plainHTTP: true }), { name: 'TimeoutError' });
    const controller = new AbortController();
    const reached = once(server, 'request');
    const pull = pullImage(client, ref, { plainHTTP: true, signal: controller.signal, timeoutMs: 2000 });
    await reached;
    controller.abort();
    await assert.rejects(pull, { name: 'AbortError' });
  },
);
