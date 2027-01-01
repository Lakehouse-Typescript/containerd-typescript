import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { frames } from '../dist/ttrpc.js';

test('ttrpc preserves frame boundaries across split headers, empty messages and fragmented bodies', async () => {
  const wire = Buffer.from('00000003000000010100616263000000000000000202000000000200000003010000ff', 'hex');
  const expected = [
    { id: 1, type: 1, data: Buffer.from('abc') },
    { id: 2, type: 2, data: Buffer.alloc(0) },
    { id: 3, type: 1, data: Buffer.of(0, 255) },
  ];
  for (let size = 1; size <= wire.length; size++) {
    const pieces = [];
    for (let i = 0; i < wire.length; i += size) pieces.push(wire.subarray(i, i + size));
    assert.deepEqual(await Array.fromAsync(frames(pieces)), expected);
  }
});

test('ttrpc checks the length as soon as the split header is complete', async () => {
  const header = Buffer.alloc(10);
  header.writeUInt32BE(4 * 1024 * 1024 + 1);
  await assert.rejects(frames([header.subarray(0, 9), header.subarray(9)]).next(), {
    code: status.RESOURCE_EXHAUSTED,
  });
});

test('ttrpc assembles a maximum-size frame across a reused read buffer', async () => {
  const size = 4 * 1024 * 1024;
  async function* chunks() {
    const header = Buffer.alloc(10);
    header.writeUInt32BE(size);
    yield header;
    const block = Buffer.alloc(4096);
    for (let i = 0; i < size / block.length; i++) yield block.fill(i & 255);
  }
  const [message] = await Array.fromAsync(frames(chunks()));
  assert.equal(message.data.length, size);
  for (let i = 0; i < size; i += 4096) {
    assert.equal(message.data[i], (i / 4096) & 255);
    assert.equal(message.data[i + 4095], (i / 4096) & 255);
  }
});
