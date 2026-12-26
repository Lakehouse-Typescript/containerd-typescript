import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, type Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { buffer } from 'node:stream/consumers';
import * as tar from 'tar-stream';
import { status } from '@grpc/grpc-js';
import { check, digest, RpcError } from './common.js';
import type { ContainerdClient, CallOptions } from './client.js';
import type { Descriptor } from './api.js';

const indexType = 'application/vnd.oci.image.index.v1+json';
const maxDocument = 16 * 1024 * 1024;
type Platform = { os: string; architecture: string; variant?: string };
export interface ImageDescriptor {
  digest: string;
  mediaType: string;
  size: number;
  annotations?: Record<string, string>;
  platform?: Platform;
}
interface Manifest {
  layers: ImageDescriptor[];
  config: ImageDescriptor;
  manifests?: ImageDescriptor[];
}
interface ImageOptions extends CallOptions {
  snapshotter?: string;
  platform?: Platform;
}
export interface ImportOptions extends ImageOptions {
  indexName?: string;
  prefix?: string;
  labels?: Record<string, string>;
  unpack?: boolean;
  digests?: boolean;
  skipNamedDigest?: boolean;
  maxBytes?: number;
}

function matches(item: ImageDescriptor, platform: Platform) {
  return (
    !item.platform ||
    (item.platform.os === platform.os &&
      item.platform.architecture === platform.architecture &&
      (!platform.variant || item.platform.variant === platform.variant))
  );
}
function descriptor(input: Descriptor): ImageDescriptor {
  return { ...input, size: Number(input.size) };
}
function wire(input: ImageDescriptor) {
  return { ...input, size: String(input.size) };
}
export function hasCode(error: unknown, code: status) {
  return error instanceof Error && 'code' in error && error.code === code;
}
function checksum(data: string | Buffer) {
  return 'sha256:' + createHash('sha256').update(data).digest('hex');
}
function validate(desc: ImageDescriptor) {
  check(desc?.mediaType && Number.isSafeInteger(desc.size) && desc.size >= 0, 'Invalid image descriptor');
  digest(desc.digest);
}
function document(data: Buffer) {
  try {
    return JSON.parse(data.toString());
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid JSON in image');
  }
}
async function readJson(client: ContainerdClient, desc: ImageDescriptor, opts: CallOptions) {
  validate(desc);
  check(desc.size <= maxDocument, 'Image document is too large', status.RESOURCE_EXHAUSTED);
  const data = await buffer(client.readBlob(desc.digest, { ...opts, size: desc.size + 1 }));
  check(data.length === desc.size, 'Image descriptor size mismatch', status.DATA_LOSS);
  return document(data);
}

export async function unpackImage(client: ContainerdClient, name: string, opts: ImageOptions = {}) {
  return (await prepareImage(client, name, opts)).parent;
}

export async function prepareImage(client: ContainerdClient, name: string, opts: ImageOptions = {}) {
  const platform = opts.platform ?? {
    os: process.platform,
    architecture: process.arch === 'x64' ? 'amd64' : process.arch,
  };
  const snapshotter = opts.snapshotter || 'native';
  const { image } = await client.unary('Images.Get', { name }, opts);
  let target = descriptor(image!.target!);
  let manifest: Manifest = await readJson(client, target, opts);
  for (let depth = 0; manifest.manifests; depth++) {
    check(depth < 16, 'Image index nesting exceeds 16');
    const selected = manifest.manifests.find(item => matches(item, platform));
    check(selected, 'No image for ' + platform.os + '/' + platform.architecture, status.NOT_FOUND);
    target = selected;
    manifest = await readJson(client, target, opts);
  }
  const config = await readJson(client, manifest.config, opts);
  const ids = config.rootfs?.diff_ids;
  check(
    Array.isArray(ids) && Array.isArray(manifest.layers) && ids.length === manifest.layers.length,
    'Image layer count mismatch',
  );
  let parent = '';
  for (const [i, layer] of manifest.layers.entries()) {
    const diffId = digest(ids[i]);
    const chain = parent ? checksum(parent + ' ' + diffId) : diffId;
    try {
      const { info } = await client.unary('Snapshots.Stat', { snapshotter, key: chain }, opts);
      check(
        info?.kind === 'COMMITTED' && info.parent === parent,
        'Snapshot chain conflict',
        status.FAILED_PRECONDITION,
      );
    } catch (err) {
      if (!hasCode(err, status.NOT_FOUND)) throw err;
      const key = 'extract-' + randomUUID();
      const { mounts } = await client.unary('Snapshots.Prepare', { snapshotter, key, parent }, opts);
      try {
        const { applied } = await client.unary('Diff.Apply', { mounts, diff: wire(layer) }, opts);
        check(applied?.digest === diffId, 'Layer diff ID mismatch', status.DATA_LOSS);
        await client.unary('Snapshots.Commit', { snapshotter, name: chain, key }, opts);
      } catch (error) {
        await client
          .unary('Snapshots.Remove', { snapshotter, key }, { ...opts, signal: undefined })
          .catch(() => {});
        if (!hasCode(error, status.ALREADY_EXISTS)) throw error;
      }
    }
    parent = chain;
  }
  if (parent) {
    const label = 'containerd.io/gc.ref.snapshot.' + snapshotter;
    await client.unary(
      'Content.Update',
      {
        info: { digest: manifest.config.digest, labels: { [label]: parent } },
        updateMask: { paths: ['labels.' + label] },
      },
      opts,
    );
  }
  return {
    parent,
    config: config.config as
      | {
          User?: string;
          Env?: string[];
          WorkingDir?: string;
          Entrypoint?: string[];
          Cmd?: string[];
        }
      | undefined,
  };
}

async function stage(source: AsyncIterable<Uint8Array>, dir: string, limit: number, signal?: AbortSignal) {
  const input = tar.extract();
  const transfer = pipeline(Readable.from(source), input as unknown as Writable, { signal });
  transfer.catch(() => {});
  const blobs = new Map<string, { file: string; size: number }>();
  let index: Buffer | undefined, layout: Buffer | undefined;
  let size = 0;
  try {
    for await (const entry of input) {
      const h = entry.header;
      const name = h.name.replace(/^(\.\/)+/, '');
      const stream = entry as unknown as Readable;
      size += h.size;
      check(Number.isSafeInteger(size) && size <= limit, 'Archive exceeds byte limit', status.RESOURCE_EXHAUSTED);
      if (name === 'index.json' || name === 'oci-layout') {
        check(h.size <= maxDocument && h.type === 'file', 'Invalid layout metadata');
        if (name === 'index.json') index = await buffer(stream);
        else layout = await buffer(stream);
      } else if (name.startsWith('blobs/') && h.type === 'file') {
        const id = digest(name.slice(6).replace('/', ':'));
        const file = join(dir, randomUUID());
        const hash = createHash(id.split(':')[0]!);
        stream.on('data', data => hash.update(data));
        await pipeline(stream, createWriteStream(file, { flags: 'wx' }), { signal });
        check(id.endsWith(':' + hash.digest('hex')), 'Archive digest mismatch for ' + id, status.DATA_LOSS);
        blobs.set(id, { file, size: h.size });
      } else
        for await (const _ of stream) {
          /* Optional archive members. */
        }
    }
    await transfer;
    check(
      index && layout && document(layout).imageLayoutVersion === '1.0.0',
      'Supply an OCI image-layout archive',
    );
    const indexId = checksum(index);
    blobs.set(indexId, { file: join(dir, 'index'), size: index.length });
    await writeFile(join(dir, 'index'), index);
    const root = { digest: indexId, size: index.length, mediaType: indexType };
    return { blobs, root };
  } finally {
    input.destroy();
    await transfer.catch(() => {});
  }
}

export async function importImages(
  client: ContainerdClient,
  source: AsyncIterable<Uint8Array>,
  opts: ImportOptions = {},
) {
  const dir = await mkdtemp(join(tmpdir(), 'oci-import-'));
  try {
    const { blobs, root } = await stage(source, dir, opts.maxBytes ?? 16 * 1024 ** 3, opts.signal);
    const targets = new Map<string, ImageDescriptor>();
    const records = new Map<string, Record<string, string>>();
    async function visit(desc: ImageDescriptor, depth: number) {
      validate(desc);
      const item = blobs.get(desc.digest);
      check(
        item && item.size === desc.size,
        'Missing or incomplete archive blob ' + desc.digest,
        status.DATA_LOSS,
      );
      check(depth <= 16, 'Image index nesting exceeds 16');
      if (records.has(desc.digest)) return;
      const labels: Record<string, string> = {};
      records.set(desc.digest, labels);
      if (!/(index|manifest|manifest\.list)\.v[12]\+json$/.test(desc.mediaType)) return;
      check(item.size <= maxDocument, 'Image document is too large', status.RESOURCE_EXHAUSTED);
      const json = document(await readFile(item.file));
      check(json?.schemaVersion === 2, 'Expected image schema version 2');
      const children: ImageDescriptor[] = json.manifests ?? [json.config, ...(json.layers ?? [])];
      check(Array.isArray(children) && children.length, 'Image document is empty');
      for (const [i, child] of children.entries()) {
        await visit(child, depth + 1);
        labels['containerd.io/gc.ref.content.' + i] = child.digest;
        if (depth === 0) {
          const ref = child.annotations?.['org.opencontainers.image.ref.name'];
          const full = child.annotations?.['io.containerd.image.name'];
          const prefix = opts.prefix || 'import-' + new Date().toISOString().slice(0, 10);
          const name = full || (ref && (ref.includes('/') || ref.includes(':') ? ref : prefix + ':' + ref));
          if (name) targets.set(name, child);
          if (opts.digests && !(opts.skipNamedDigest && name)) targets.set(prefix + '@' + child.digest, child);
        }
      }
    }
    await visit(root, 0);
    if (opts.indexName) targets.set(opts.indexName, root);
    check(targets.size, 'Supply an index name for an untagged archive');
    for (const [id, labels] of [...records].reverse()) {
      if (id === root.digest && !opts.indexName) continue;
      const item = blobs.get(id)!;
      try {
        const reply = await client.writeBlob(createReadStream(item.file), {
          ...opts,
          labels,
          total: item.size,
          expected: id,
        });
        check(reply.digest === id, 'Committed digest mismatch', status.DATA_LOSS);
      } catch (error) {
        if (!hasCode(error, status.ALREADY_EXISTS)) throw error;
        if (Object.keys(labels).length)
          await client.unary(
            'Content.Update',
            {
              info: { digest: id, labels },
              updateMask: { paths: Object.keys(labels).map(key => 'labels.' + key) },
            },
            opts,
          );
      }
    }
    for (const [name, target] of targets) {
      const image = { name, target: wire(target), labels: opts.labels };
      try {
        await client.unary('Images.Create', { image }, opts);
      } catch (error) {
        if (!hasCode(error, status.ALREADY_EXISTS)) throw error;
        await client.unary(
          'Images.Update',
          { image, updateMask: { paths: opts.labels ? ['target', 'labels'] : ['target'] } },
          opts,
        );
      }
      if (opts.unpack && (!opts.platform || matches(target, opts.platform))) await unpackImage(client, name, opts);
    }
    return [...targets.keys()];
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

export async function* exportImages(
  client: ContainerdClient,
  names: string[],
  opts: CallOptions = {},
): AsyncGenerator<Buffer> {
  check(names.length, 'Select at least one image');
  const output = tar.pack();
  const exported = new Set<string>();
  async function append(desc: ImageDescriptor, depth: number) {
    validate(desc);
    if (exported.has(desc.digest)) return;
    check(depth <= 16, 'Image index nesting exceeds 16');
    exported.add(desc.digest);
    if (/(index|manifest|manifest\.list)\.v[12]\+json$/.test(desc.mediaType)) {
      const json = await readJson(client, desc, opts);
      for (const child of json.manifests ?? [json.config, ...json.layers]) await append(child, depth + 1);
    }
    const sink = output.entry({
      name: 'blobs/' + desc.digest.replace(':', '/'),
      size: desc.size,
      mtime: new Date(0),
    });
    await pipeline(Readable.from(client.readBlob(desc.digest, opts)), sink as unknown as Writable);
  }
  async function produce() {
    const manifests = [];
    output.entry({ name: 'oci-layout', mtime: new Date(0) }, JSON.stringify({ imageLayoutVersion: '1.0.0' }));
    for (const name of names) {
      const { image } = await client.unary('Images.Get', { name }, opts);
      const target = descriptor(image!.target!);
      await append(target, 0);
      manifests.push({
        ...target,
        annotations: {
          ...target.annotations,
          'io.containerd.image.name': name,
          'org.opencontainers.image.ref.name': name.split(':').at(-1),
        },
      });
    }
    output.entry(
      { name: 'index.json', mtime: new Date(0) },
      JSON.stringify({ schemaVersion: 2, mediaType: indexType, manifests }),
    );
    output.finalize();
  }
  const done = produce().catch(error => {
    output.destroy(error);
    throw error;
  });
  done.catch(() => {});
  try {
    for await (const chunk of output as unknown as Readable) yield chunk;
    await done;
  } finally {
    output.destroy();
    await done.catch(() => {});
  }
}
