import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { mkdtemp, readFile, stat, writeFile } from 'node:fs/promises';
import { ContainerdClient, startContainerd, status } from '../../dist/index.js';
import { code, collect } from '../helpers.mjs';

// /run is a private tmpfs in the test namespace. Even after a failed assertion,
// exiting the namespace releases mounts without recursively deleting mounted data.
const root = await mkdtemp('/run/mount-test-');
const address = join(root, 's');
const options = { root, address };
const snap = { snapshotter: 'native' };
let service = await startContainerd(options);
let c = new ContainerdClient({ address, timeoutMs: 10000 });
const restart = async () => {
  c.close();
  await service.close();
  service = await startContainerd(options);
  c = new ContainerdClient({ address, timeoutMs: 10000 });
};
try {
  const { mounts } = await c.unary('Snapshots.Prepare', { ...snap, key: 'work' });
  const name = 'temporary',
    request = { name, temporary: true, mounts, labels: { app: 'demo' } };
  const { info } = await c.unary('Mounts.Activate', request);
  const point = info.active[0].mountPoint;
  assert.equal(info.system[0].source, point);
  await writeFile(join(point, 'file'), 'saved');
  assert.equal(await readFile(join(mounts[0].source, 'file'), 'utf8'), 'saved');
  await assert.rejects(c.unary('Mounts.Activate', request), code(status.ALREADY_EXISTS));
  await assert.rejects(c.unary('Mounts.Info', { name }, { namespace: 'elsewhere' }), code(status.NOT_FOUND));
  const commit = { ...snap, key: 'work', name: 'base' };
  await assert.rejects(c.unary('Snapshots.Commit', commit), code(status.FAILED_PRECONDITION));
  await c.unary('Mounts.Update', {
    info: { name, labels: { team: 'dev' } },
    updateMask: { paths: ['labels.team'] },
  });
  await restart();
  assert.deepEqual((await c.unary('Mounts.Info', { name })).info.labels, { app: 'demo', team: 'dev' });
  assert.equal((await collect(c.stream('Mounts.List', { filters: ['labels.team==dev'] })))[0].info.name, name);
  await c.unary('Mounts.Deactivate', { name });
  await assert.rejects(stat(point), { code: 'ENOENT' });
  await c.unary('Snapshots.Commit', commit);
  const view = await c.unary('Snapshots.View', { ...snap, key: 'readonly', parent: 'base' });
  const ro = { ...request, mounts: view.mounts };
  await assert.rejects(c.unary('Mounts.Activate', request), code(status.PERMISSION_DENIED));
  await c.unary('Leases.Create', { id: 'session' });
  const activation = await c.unary('Mounts.Activate', ro, { lease: 'session' });
  const path = activation.info.system[0].source;
  assert.equal(await readFile(join(path, 'file'), 'utf8'), 'saved');
  await assert.rejects(writeFile(join(path, 'file'), 'changed'), { code: 'EROFS' });
  await assert.rejects(
    c.unary('Snapshots.Remove', { ...snap, key: 'readonly' }),
    code(status.FAILED_PRECONDITION),
  );
  assert.equal((await service.collectGarbage('default')).mounts, undefined);
  await c.unary('Leases.Delete', { id: 'session' });
  assert.deepEqual((await service.collectGarbage('default')).mounts, [name]);
  await service.collectGarbage('default', { dryRun: false });
  await assert.rejects(stat(path), { code: 'ENOENT' });
  await c.unary('Leases.Create', { id: 'expired', labels: { 'containerd.io/gc.expire': '2000-01-01T00:00:00Z' } });
  await c.unary('Mounts.Activate', ro, { lease: 'expired' });
  assert.deepEqual((await service.collectGarbage('default', { dryRun: false })).mounts, [name]);
  const stale = await c.unary('Mounts.Activate', ro);
  await promisify(execFile)('umount', ['--', stale.info.system[0].source]);
  await restart();
  assert.deepEqual(await collect(c.stream('Mounts.List', {})), []);
  await c.unary('Snapshots.Remove', { ...snap, key: 'readonly' });
  await c.unary('Snapshots.Remove', { ...snap, key: 'base' });
  console.log('mount checks passed');
} finally {
  c.close();
  await service.close();
}
