import { appendFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import assert from 'node:assert/strict';
import { buffer } from 'node:stream/consumers';
import { createHash, randomBytes } from 'node:crypto';
import { setup, code, collect } from './helpers.mjs';
import { status } from '../dist/client.js';
import { digest } from './fixture.mjs';

test('multi-chunk content, ranges, duplicate writes and namespace-specific deletion', async t => {
  const { client: c } = await setup(t);
  const data = randomBytes(1024 * 1024 + 19);
  const id = digest(data);
  const reply = await c.writeBlob(data, { total: data.length, expected: id, labels: { label: 'test' } });
  assert.equal(reply.digest, id);
  assert.equal(reply.offset, String(data.length));
  assert.deepEqual(await buffer(c.readBlob(id)), data);
  assert.deepEqual(await buffer(c.readBlob(id, { offset: 177, size: 300000 })), data.subarray(177, 300177));
  assert.deepEqual(await buffer(c.readBlob(id, { offset: data.length - 20, size: 30 })), data.subarray(-20));
  assert.equal((await buffer(c.readBlob(id, { offset: data.length }))).length, 0);
  await assert.rejects(buffer(c.readBlob(id, { offset: data.length + 1 })), code(status.OUT_OF_RANGE));
  await assert.rejects(c.writeBlob(data, { expected: id }), code(status.ALREADY_EXISTS));
  await assert.rejects(c.writeBlob(data), code(status.ALREADY_EXISTS));
  const other = { namespace: 'two' };
  await assert.rejects(buffer(c.readBlob(id, other)), code(status.NOT_FOUND));
  await c.writeBlob(data, { ...other, expected: id });
  const { info } = await c.unary('Content.Update', {
    info: { digest: id, labels: { 'a.b': 'c' } },
    updateMask: { paths: ['labels.a.b'] },
  });
  assert.deepEqual(info.labels, { 'a.b': 'c', label: 'test' });
  const batches = await collect(c.stream('Content.List', { filters: ['labels.label==test'] }));
  assert.deepEqual(batches[0].info[0], info);
  await c.unary('Content.Delete', { digest: id });
  assert.deepEqual(await buffer(c.readBlob(id, other)), data);
  await c.unary('Content.Delete', { digest: id }, other);
  await assert.rejects(c.unary('Content.Info', { digest: id }), code(status.NOT_FOUND));
});

test('unfinished writes survive restart, resume by offset and exclude a second writer', async t => {
  const app = await setup(t);
  const ref = 'resume/sample';
  const stream = app.client.duplex('Content.Write');
  const iter = stream[Symbol.asyncIterator]();
  stream.write({ action: 'WRITE', ref, data: Buffer.from('one') });
  assert.equal((await iter.next()).value.offset, '3');
  await assert.rejects(app.client.writeBlob(Buffer.from('race'), { ref }), code(status.UNAVAILABLE));
  stream.end();
  await iter.next();
  await app.restart();
  const c = app.client;
  const { statuses } = await c.unary('Content.ListStatuses', { filters: ['ref=="resume/sample"'] });
  assert.equal(statuses[0].offset, '3');
  const resumed = c.duplex('Content.Write');
  const replies = resumed[Symbol.asyncIterator]();
  resumed.write({ ref, action: 'STAT' });
  assert.equal((await replies.next()).value.digest, digest('one'));
  resumed.end({ action: 'COMMIT', offset: '3', data: Buffer.from('two'), total: '6' });
  const { value } = await replies.next();
  assert.equal(value.digest, digest('onetwo'));
  assert.deepEqual(await buffer(c.readBlob(value.digest)), Buffer.from('onetwo'));
  await assert.rejects(c.unary('Content.Status', { ref }), code(status.NOT_FOUND));
});

test('failed commits leave a resumable ingest, zero offset replaces data and abort removes it', async t => {
  const { client: c } = await setup(t);
  await assert.rejects(
    c.writeBlob(Buffer.from('wrong'), { ref: 'a', expected: digest('ok') }),
    code(status.FAILED_PRECONDITION),
  );
  assert.equal((await c.unary('Content.Status', { ref: 'a' })).status.offset, '5');
  assert.equal((await c.writeBlob(Buffer.from('ok'), { ref: 'a' })).digest, digest('ok'));
  await assert.rejects(
    c.writeBlob(Buffer.from('partial'), { ref: 'b', total: 99 }),
    code(status.FAILED_PRECONDITION),
  );
  const bad = c.duplex('Content.Write');
  bad.end({ ref: 'b', action: 'COMMIT', offset: '99' });
  await assert.rejects(collect(bad), code(status.OUT_OF_RANGE));
  await c.unary('Content.Abort', { ref: 'b' });
  assert.deepEqual((await c.unary('Content.ListStatuses', {})).statuses, []);
  await assert.rejects(c.unary('Content.Info', { digest: '../../etc' }), code(status.INVALID_ARGUMENT));
});

test('empty blobs, alternate digest algorithms and automatic lease tracking', async t => {
  const { client: c } = await setup(t);
  assert.equal((await c.writeBlob(Buffer.alloc(0))).digest, digest(''));
  const data = Buffer.from('payload');
  const id = 'sha512:' + createHash('sha512').update(data).digest('hex');
  await c.withLease(async opts => {
    assert.equal((await c.writeBlob(data, { ...opts, expected: id })).digest, id);
    const { resources } = await c.unary('Leases.ListResources', { id: opts.lease });
    assert.deepEqual(resources, [{ id, type: 'content' }]);
  });
});

test('source errors before first write and RPC deadlines reject without an unhandled stream error', async t => {
  const { client: c } = await setup(t);
  async function* failed() {
    throw new Error('input failed');
  }
  async function* idle() {
    await new Promise(resolve => setTimeout(resolve, 200));
    yield Buffer.from('slow');
  }
  await assert.rejects(c.writeBlob(failed()), /input failed/);
  await assert.rejects(c.writeBlob(idle(), { timeoutMs: 10 }), code(status.DEADLINE_EXCEEDED));
  assert.equal((await c.writeBlob(Buffer.from('next'))).digest, digest('next'));
});

test('a failed commit cannot alias a mutable ingest to a published digest', async t => {
  const { client: c } = await setup(t);
  const ref = 'retry';
  await c.unary('Leases.Create', { id: 'short' });
  const stream = c.duplex('Content.Write', { lease: 'short' });
  const replies = stream[Symbol.asyncIterator]();
  stream.write({ ref, action: 'WRITE', data: Buffer.from('one') });
  assert.equal((await replies.next()).value.offset, '3');
  await c.unary('Leases.Delete', { id: 'short' });
  stream.end({ action: 'COMMIT', offset: '3' });
  await assert.rejects(replies.next(), code(status.NOT_FOUND));
  await c.writeBlob(Buffer.from('two'), { ref });
  await c.writeBlob(Buffer.from('one'));
  assert.equal(String(await buffer(c.readBlob(digest('one')))), 'one');
  assert.equal(String(await buffer(c.readBlob(digest('two')))), 'two');
});

test('restart reconciles ingest status with bytes persisted before a crash', async t => {
  const app = await setup(t);
  const ref = 'interrupted';
  const stream = app.client.duplex('Content.Write');
  stream.end({ action: 'WRITE', ref, data: Buffer.from('one') });
  await collect(stream);
  await app.server.close();
  const dir = join(app.config.root, 'content/ingest');
  const [file] = await readdir(dir);
  await appendFile(join(dir, file), 'two');
  await app.restart();
  const c = app.client;
  assert.equal((await c.unary('Content.Status', { ref })).status.offset, '6');
  assert.equal((await c.unary('Content.ListStatuses', {})).statuses[0].offset, '6');
  const resumed = c.duplex('Content.Write');
  resumed.end({ ref, action: 'COMMIT', offset: '6', data: Buffer.from('three'), total: '-1' });
  assert.equal((await collect(resumed))[0].digest, digest('onetwothree'));
});
