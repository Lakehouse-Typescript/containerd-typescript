import assert from 'node:assert/strict';
import test from 'node:test';
import { buffer } from 'node:stream/consumers';
import { setup, code } from './helpers.mjs';
import { status } from '../dist/client.js';
const snap = { snapshotter: 'native' };

test('collection follows image and label references, protects leased chains, and previews before removal', async t => {
  const { server, client: c } = await setup(t);
  const { digest: leaf } = await c.writeBlob(Buffer.from('layer'));
  const { digest: top } = await c.writeBlob(Buffer.from('index'), {
    labels: { 'containerd.io/gc.ref.content.0': leaf },
  });
  await c.unary('Images.Create', {
    image: { name: 'fixture', target: { size: '5', mediaType: 'test', digest: top } },
  });
  const { digest: shared } = await c.writeBlob(Buffer.from('shared'));
  const other = { namespace: 'other' };
  await c.writeBlob(Buffer.from('shared'), other);
  const { digest: pinned } = await c.writeBlob(Buffer.from('pinned'), {
    labels: { 'containerd.io/gc.root': 'yes' },
  });
  await c.unary('Snapshots.Prepare', { ...snap, key: 'first' });
  await c.unary('Snapshots.Commit', { ...snap, key: 'first', name: 'parent' });
  await c.unary('Leases.Create', { id: 'lease' });
  await c.unary('Snapshots.Prepare', { ...snap, key: 'second', parent: 'parent' }, { lease: 'lease' });
  await c.unary('Snapshots.Commit', { ...snap, key: 'second', name: 'child' }, { lease: 'lease' });
  const preview = await server.collectGarbage('default');
  assert.deepEqual(preview, { namespace: 'default', leases: [], content: [shared], snapshots: [] });
  assert.equal((await buffer(c.readBlob(shared))).toString(), 'shared');
  assert.deepEqual(await server.collectGarbage('default', { dryRun: false }), preview);
  await assert.rejects(buffer(c.readBlob(shared)), code(status.NOT_FOUND));
  assert.equal((await buffer(c.readBlob(shared, other))).toString(), 'shared');
  await c.unary('Leases.Delete', { id: 'lease' });
  assert.deepEqual((await server.collectGarbage('default')).snapshots, ['child', 'parent']);
  await c.unary('Images.Delete', { name: 'fixture', sync: true });
  for (const id of [leaf, top]) await assert.rejects(buffer(c.readBlob(id)), code(status.NOT_FOUND));
  assert.equal((await buffer(c.readBlob(pinned))).toString(), 'pinned');
  assert.deepEqual((await server.collectGarbage('default')).snapshots, []);
});

test('expired lease releases its blob and open views keep their ancestors', async t => {
  const { server, client: c } = await setup(t);
  await c.unary('Leases.Create', { id: 'past', labels: { 'containerd.io/gc.expire': '2000-01-01T00:00:00Z' } });
  const { digest } = await c.writeBlob(Buffer.from('obsolete'), { lease: 'past' });
  await c.unary('Snapshots.Prepare', { ...snap, key: 'first' });
  await c.unary('Snapshots.Commit', { ...snap, key: 'first', name: 'base' });
  await c.unary('Snapshots.View', { ...snap, key: 'view', parent: 'base' });
  assert.deepEqual(await server.collectGarbage('default', { dryRun: false }), {
    namespace: 'default',
    leases: ['past'],
    content: [digest],
    snapshots: [],
  });
  assert.deepEqual((await c.unary('Leases.List', {})).leases, []);
});

test('only complete valid expiration timestamps release leased content', async t => {
  const { client, server } = await setup(t);
  const expires = 'containerd.io/gc.expire';
  for (const value of ['1', '2000-01-01', '2000-02-31T00:00:00Z', '2000-01-01T00:00:00']) {
    await client.unary('Leases.Create', { id: value, labels: { [expires]: value } });
    await client.writeBlob(Buffer.from(value), { lease: value });
  }
  const result = await client.withLease(
    async opts => {
      const { digest } = await client.writeBlob(Buffer.from('expired'), opts);
      const plan = await server.collectGarbage('default', { dryRun: false });
      assert.deepEqual(plan.leases, [opts.lease]);
      assert.deepEqual(plan.content, [digest]);
      return 'released';
    },
    { [expires]: '2000-01-01T01:30:00.123456789+01:30' },
  );
  assert.equal(result, 'released');
  assert.equal((await client.unary('Leases.List', {})).leases.length, 4);
});
