import test from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { createReadStream } from 'node:fs';
import { readFile, writeFile, symlink, readlink, stat, link, readdir, rm } from 'node:fs/promises';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { buffer } from 'node:stream/consumers';
import { setup, code, collect } from './helpers.mjs';
import { archive, fixture, digest } from './fixture.mjs';
import { importImages, exportImages, unpackImage, status } from '../dist/index.js';

const snap = { snapshotter: 'native' };
const mediaType = 'application/vnd.oci.image.layer.v1.tar';
async function prepare(c, key, parent) {
  return (await c.unary('Snapshots.Prepare', { ...snap, key, parent })).mounts;
}
async function apply(c, mounts, bytes) {
  const { digest } = await c.writeBlob(bytes);
  return c.unary('Diff.Apply', { mounts, diff: { digest, mediaType, size: String(bytes.length) } });
}
test('snapshots preserve metadata and isolate edits, views and namespaces', async t => {
  const app = await setup(t);
  const c = app.client;
  const [base] = await prepare(c, 'one');
  await writeFile(join(base.source, 'data'), 'a');
  await symlink('data', join(base.source, 'pointer'));
  await link(join(base.source, 'data'), join(base.source, 'hardlink'));
  await assert.rejects(prepare(c, 'two', 'one'), code(status.FAILED_PRECONDITION));
  await c.unary('Snapshots.Commit', { ...snap, name: 'base', key: 'one' });
  const [next] = await prepare(c, 'two', 'base');
  await writeFile(join(next.source, 'data'), 'b');
  assert.equal(await readFile(join(next.source, 'hardlink'), 'utf8'), 'b');
  assert.equal(await readlink(join(next.source, 'pointer')), 'data');
  assert.equal(await readFile(join(base.source, 'pointer'), 'utf8'), 'a');
  const { mounts } = await c.unary('Snapshots.View', { ...snap, key: 'view', parent: 'base' });
  assert.ok(mounts[0].options.includes('ro'));
  await assert.rejects(
    c.unary('Snapshots.Commit', { ...snap, key: 'view', name: 'invalid' }),
    code(status.FAILED_PRECONDITION),
  );
  await assert.rejects(c.unary('Snapshots.Remove', { ...snap, key: 'base' }), code(status.FAILED_PRECONDITION));
  await c.unary('Snapshots.Update', { ...snap, info: { name: 'two', labels: { keep: '1' } } });
  const list = await collect(c.stream('Snapshots.List', { ...snap, filters: ['kind==active,labels.keep'] }));
  assert.equal(list[0].info[0].name, 'two');
  assert.equal((await c.unary('Snapshots.Usage', { ...snap, key: 'two' })).inodes, '3');
  assert.deepEqual(await collect(c.stream('Snapshots.List', snap, { namespace: 'elsewhere' })), []);
  await app.restart();
  for (const key of ['view', 'two', 'base']) await app.client.unary('Snapshots.Remove', { ...snap, key });
  assert.deepEqual(await readdir(join(app.config.root, 'snapshots')), []);
});

test('whiteouts apply to lower layers, even after replacement files', async t => {
  const { client: c } = await setup(t);
  const mounts = await prepare(c, 'target');
  const path = mounts[0].source;
  const first = await archive([
    ['dir/old', 'one'],
    ['gone', 'two'],
    ['original', 'three'],
  ]);
  const { applied } = await apply(c, mounts, first);
  assert.equal(applied.digest, digest(first));
  await apply(
    c,
    mounts,
    await archive([
      ['dir/replacement', 'four'],
      ['dir/.wh..wh..opq', ''],
      ['.wh.gone', ''],
      ['hard', '', { type: 'link', linkname: 'original' }],
    ]),
  );
  assert.deepEqual(await readdir(join(path, 'dir')), ['replacement']);
  assert.equal((await stat(join(path, 'original'))).ino, (await stat(join(path, 'hard'))).ino);
  await assert.rejects(stat(join(path, 'gone')), { code: 'ENOENT' });
});

test('malformed layers roll back changes and keep writes inside an active snapshot', async t => {
  const { client: c, dir } = await setup(t);
  const mounts = await prepare(c, 'test');
  const path = mounts[0].source;
  await writeFile(join(path, 'saved'), 'keep');
  for (const entries of [
    [
      ['saved', 'changed'],
      ['../escape', 'x'],
    ],
    [['/absolute', 'x']],
    [['.wh...', '']],
    [
      ['link', '', { type: 'symlink', linkname: dir }],
      ['link/escape', 'x'],
    ],
    [['link', '', { type: 'link', linkname: '../escape' }]],
  ]) {
    await assert.rejects(apply(c, mounts, await archive(entries)), code(status.INVALID_ARGUMENT));
    assert.equal(await readFile(join(path, 'saved'), 'utf8'), 'keep');
    await assert.rejects(stat(join(dir, 'escape')), { code: 'ENOENT' });
  }
  await assert.rejects(
    apply(c, [{ type: 'bind', source: dir }], await archive([['hello', 'x']])),
    code(status.PERMISSION_DENIED),
  );
});

test('diff and apply round trip plain tar, gzip and zstd, with deletions', async t => {
  const { client: c } = await setup(t);
  const first = await prepare(c, 'seed');
  await writeFile(join(first[0].source, 'old'), 'remove this');
  await c.unary('Snapshots.Commit', { ...snap, key: 'seed', name: 'base' });
  const { mounts: left } = await c.unary('Snapshots.View', { ...snap, key: 'view', parent: 'base' });
  const right = await prepare(c, 'after', 'base');
  await rm(join(right[0].source, 'old'));
  await writeFile(join(right[0].source, 'new'), 'test');
  await symlink('new', join(right[0].source, 'pointer'));
  for (const suffix of ['', '+gzip', '+zstd']) {
    const { diff } = await c.unary('Diff.Diff', {
      left,
      right,
      mediaType: mediaType + suffix,
      sourceDateEpoch: { seconds: '1' },
    });
    const mounts = await prepare(c, 'copy' + suffix, 'base');
    const { applied } = await c.unary('Diff.Apply', { mounts, diff });
    const { info } = await c.unary('Content.Info', { digest: diff.digest });
    assert.equal(info.labels['containerd.io/uncompressed'], applied.digest);
    assert.equal(await readFile(join(mounts[0].source, 'pointer'), 'utf8'), 'test');
    await assert.rejects(stat(join(mounts[0].source, 'old')), { code: 'ENOENT' });
  }
});

test('OCI image graph survives archive import, unpack, export, repeat import and namespace transfer', async t => {
  const { client: c, dir } = await setup(t);
  const src = join(dir, 'layout'),
    path = join(dir, 'image.tar');
  const { name, chain, manifest } = await fixture(src);
  await promisify(execFile)('tar', ['-cf', path, '-C', src, '.']);
  for (let i = 0; i < 2; i++)
    assert.deepEqual(await importImages(c, createReadStream(path), { unpack: true }), [name]);
  assert.equal(await unpackImage(c, name), chain);
  const bytes = await buffer(exportImages(c, [name]));
  const opts = { namespace: 'copy' };
  assert.deepEqual(await importImages(c, [bytes], opts), [name]);
  assert.equal((await c.listImages([], opts))[0].target.digest, manifest.digest);
  assert.equal(await unpackImage(c, name, opts), chain);
  const { mounts } = await c.unary('Snapshots.View', { ...snap, parent: chain, key: 'read' }, opts);
  assert.equal(await readFile(join(mounts[0].source, 'bin/hello'), 'utf8'), 'hello world\n');
  await assert.rejects(importImages(c, [bytes], { maxBytes: 10 }), code(status.RESOURCE_EXHAUSTED));
});

test('mount activation validates snapshot ownership, mode and type before running system tools', async t => {
  const { client: c } = await setup(t);
  const mounts = await prepare(c, 'test');
  const req = { name: 'session', temporary: true, mounts };
  await assert.rejects(c.unary('Mounts.Activate', req, { namespace: 'other' }), code(status.PERMISSION_DENIED));
  await assert.rejects(c.unary('Mounts.Activate', { ...req, temporary: false }), code(status.UNIMPLEMENTED));
  await assert.rejects(
    c.unary('Mounts.Activate', { ...req, mounts: [{ ...mounts[0], options: ['rw', 'ro'] }] }),
    code(status.INVALID_ARGUMENT),
  );
  await assert.rejects(
    c.unary('Mounts.Activate', { ...req, mounts: [{ ...mounts[0], source: '/' }] }),
    code(status.PERMISSION_DENIED),
  );
  assert.deepEqual(await collect(c.stream('Mounts.List', {})), []);
  await c.unary('Snapshots.Remove', { ...snap, key: 'test' });
});
