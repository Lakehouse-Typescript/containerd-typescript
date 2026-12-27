import assert from 'node:assert/strict';
import { join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { buffer } from 'node:stream/consumers';
import test from 'node:test';
import { exportImages, pack, status, unpack } from '../dist/client.js';
import { fixture } from './fixture.mjs';
import { setup, code, collect } from './helpers.mjs';

const message = (type, data) => pack('containerd.types.transfer.' + type, data);
const store = name => message('ImageStore', { name });
async function register(client, id, opts) {
  const stream = client.duplex('Streaming.Stream', opts);
  const replies = stream[Symbol.asyncIterator]();
  stream.write(pack('containerd.services.streaming.v1.StreamInit', { id }));
  assert.equal((await replies.next()).value.type_url, 'google.protobuf.Empty');
  return { stream, replies };
}

test('archive transfer honors small receive windows and publishes the image in its namespace', async t => {
  const { client, dir } = await setup(t);
  const layout = join(dir, 'layout');
  const { name } = await fixture(layout);
  const { stdout } = await promisify(execFile)('tar', ['-cf', '-', '-C', layout, '.'], {
    encoding: 'buffer',
  });
  const opts = { namespace: 'copy' };
  const input = await register(client, 'upload', opts);
  const importing = client.unary(
    'Transfer.Transfer',
    {
      source: message('ImageImportStream', { stream: 'upload' }),
      destination: store(''),
    },
    opts,
  );
  const window = unpack((await input.replies.next()).value);
  assert.ok(window.update >= stdout.length);
  input.stream.end(message('Data', { data: stdout }));
  await collect(input.replies);
  await importing;
  assert.deepEqual(await client.listImages(), []);
  const output = await register(client, 'download', opts);
  const exporting = client.unary(
    'Transfer.Transfer',
    {
      source: store(name),
      destination: message('ImageExportStream', { stream: 'download' }),
    },
    opts,
  );
  const chunks = [];
  let remaining = 0;
  for (;;) {
    if (!remaining) {
      remaining = 1000;
      output.stream.write(message('WindowUpdate', { update: remaining }));
    }
    const next = await output.replies.next();
    if (next.done) break;
    const { data } = unpack(next.value);
    assert.ok(data.length > 0 && data.length <= remaining);
    remaining -= data.length;
    chunks.push(data);
  }
  output.stream.end();
  await exporting;
  assert.deepEqual(Buffer.concat(chunks), await buffer(exportImages(client, [name], opts)));
});

test('transfer preserves a nested missing image status and releases its stream', async t => {
  const { client } = await setup(t);
  const { stream, replies } = await register(client, 'download');
  stream.end(message('WindowUpdate', { update: 65536 }));
  await assert.rejects(
    client.unary('Transfer.Transfer', {
      source: store('missing'),
      destination: message('ImageExportStream', { stream: 'download' }),
    }),
    code(status.NOT_FOUND),
  );
  await collect(replies);
});

test(
  'cancelling a stalled transfer releases the stream without waiting for the sender',
  { timeout: 5000 },
  async t => {
    const app = await setup(t);
    const { stream, replies } = await register(app.client, 'idle');
    const controller = new AbortController();
    const transfer = app.client.unary(
      'Transfer.Transfer',
      {
        source: message('ImageImportStream', { stream: 'idle' }),
        destination: store(''),
      },
      { signal: controller.signal },
    );
    assert.equal((await replies.next()).value.type_url, 'containerd.types.transfer.WindowUpdate');
    controller.abort();
    await assert.rejects(transfer, code(status.CANCELLED));
    assert.ok((await replies.next()).done);
    stream.end();
    const retry = await register(app.client, 'idle');
    retry.stream.cancel();
    await assert.rejects(retry.replies.next(), code(status.CANCELLED));
  },
);
