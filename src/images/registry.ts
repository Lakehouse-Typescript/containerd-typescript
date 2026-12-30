import { createHash, randomUUID } from 'node:crypto';
import { Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { status } from '@grpc/grpc-js';
import type { ContainerdClient, CallOptions } from '../client.js';
import { digest, check, RpcError } from '../common.js';
import { hasCode, readJson, unpackImage } from './images.js';
import {
  childrenOf,
  document,
  hostPlatform,
  isManifest,
  maxDocument,
  parseManifest,
  selectManifest,
  validate,
  type ImageDescriptor,
  type Platform,
} from './image-document.js';

export interface RegistryOptions extends CallOptions {
  plainHTTP?: boolean;
  /** Sent to the selected registry origin over HTTPS. */
  authorization?: string;
  platform?: Platform;
  snapshotter?: string;
  unpack?: boolean;
  name?: string;
  labels?: Record<string, string>;
}
const accept = [
  'application/vnd.oci.image.index.v1+json',
  'application/vnd.oci.image.manifest.v1+json',
  'application/vnd.docker.distribution.manifest.list.v2+json',
  'application/vnd.docker.distribution.manifest.v2+json',
].join(', ');

function parseReference(value: string, http: boolean) {
  check(!/[\s\\?#]/.test(value), 'Invalid image reference');
  const parts = value.split('/');
  const host =
    parts.length > 1 && (/[.:]/.test(parts[0]!) || parts[0] === 'localhost') ? parts.shift()! : 'docker.io';
  check(/^(?:[\w.-]+|\[[a-fA-F0-9:]+\])(?::\d{1,5})?$/.test(host), 'Invalid registry host');
  if (host === 'docker.io' && parts.length === 1) parts.unshift('library');
  const [repo, pinned, extra] = parts.join('/').split('@');
  check(repo && extra === undefined && pinned !== '', 'Invalid image reference');
  const [path, tag, tail] = repo.split(':');
  check(
    path && tail === undefined && path.split('/').every(s => /^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*$/.test(s)),
    'Invalid repository',
  );
  check(tag === undefined || /^[\w][\w.-]{0,127}$/.test(tag), 'Invalid registry tag');
  const ref = pinned ? digest(pinned) : tag || 'latest';
  const origin = (http ? 'http://' : 'https://') + (host === 'docker.io' ? 'registry-1.docker.io' : host);
  check(URL.canParse(origin), 'Invalid registry address');
  const base = new URL('/v2/' + path + '/', origin);
  return { base, path, ref };
}

async function bytes(response: Response, max: number) {
  check(response.body, 'Registry returned an empty response', status.DATA_LOSS);
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const raw of response.body) {
    size += raw.length;
    check(size <= max, 'Registry document too large', status.RESOURCE_EXHAUSTED);
    chunks.push(Buffer.from(raw));
  }
  return Buffer.concat(chunks);
}
function verify(data: Buffer, expected?: string) {
  const algo = expected ? digest(expected).split(':')[0]! : 'sha256';
  const id = algo + ':' + createHash(algo).update(data).digest('hex');
  check(!expected || expected === id, 'Registry digest mismatch', status.DATA_LOSS);
  return id;
}

class Registry {
  readonly location;
  private authorization?: string;
  constructor(
    reference: string,
    private readonly options: RegistryOptions,
    private readonly timeoutMs?: number,
  ) {
    this.location = parseReference(reference, !!options.plainHTTP);
    check(!options.plainHTTP || !options.authorization, 'Use HTTPS for registry authorization');
    this.authorization = options.authorization;
  }

  private signal() {
    const { signal, timeoutMs = this.timeoutMs } = this.options;
    if (timeoutMs == null) return signal;
    check(Number.isFinite(timeoutMs) && timeoutMs >= 0 && timeoutMs <= 2 ** 31 - 1, 'Invalid registry timeout');
    const deadline = AbortSignal.timeout(Math.ceil(timeoutMs));
    return signal ? AbortSignal.any([signal, deadline]) : deadline;
  }

  private async authorize(challenge: string) {
    const fields = new Map([...challenge.matchAll(/([\w-]+)="([^"]*)"/g)].map(m => [m[1]!, m[2]!]));
    const realm = fields.get('realm');
    check(/^Bearer /i.test(challenge) && realm, 'Registry authorization required', status.UNAUTHENTICATED);
    const url = new URL(realm);
    check(url.protocol === 'https:' || url.origin === this.location.base.origin, 'Token endpoint requires HTTPS');
    if (fields.has('service')) url.searchParams.set('service', fields.get('service')!);
    url.searchParams.set('scope', fields.get('scope') ?? 'repository:' + this.location.path + ':pull');
    const response = await fetch(url, { signal: this.signal(), redirect: 'error' });
    if (!response.ok) await response.body?.cancel();
    check(response.ok, 'Token request failed', status.UNAUTHENTICATED);
    const data = JSON.parse((await bytes(response, 1024 * 1024)).toString());
    const token = data.token || data.access_token;
    check(typeof token === 'string' && token, 'Missing bearer token', status.UNAUTHENTICATED);
    this.authorization = 'Bearer ' + token;
  }

  async request(path: string | URL, init: RequestInit = {}, allowMissing = false): Promise<Response> {
    const url = new URL(path, this.location.base);
    check(url.origin === this.location.base.origin, 'Upload location changed registry origin');
    const request = () => {
      const headers = new Headers(init.headers);
      headers.set('Accept-Encoding', 'identity');
      if (this.authorization) headers.set('Authorization', this.authorization);
      return fetch(url, {
        ...init,
        headers,
        signal: this.signal(),
        redirect: !init.method || init.method === 'GET' ? 'follow' : 'error',
      });
    };
    let result = await request();
    if (result.status === 401 && !this.authorization && !init.body) {
      await result.body?.cancel();
      await this.authorize(result.headers.get('www-authenticate') ?? '');
      result = await request();
    }
    if (!result.ok && !(allowMissing && result.status === 404)) {
      await result.body?.cancel();
      const code =
        result.status === 404
          ? status.NOT_FOUND
          : result.status === 401
            ? status.UNAUTHENTICATED
            : result.status === 403
              ? status.PERMISSION_DENIED
              : status.UNAVAILABLE;
      throw new RpcError(code, 'Registry returned HTTP ' + result.status + ' for ' + url.pathname);
    }
    return result;
  }
}

export async function pullImage(client: ContainerdClient, reference: string, opts: RegistryOptions = {}) {
  const registry = new Registry(reference, opts, client.timeoutMs);
  const lease = opts.lease ?? client.lease;
  const name = opts.name || reference;
  async function save(
    desc: ImageDescriptor,
    source: Uint8Array | AsyncIterable<Uint8Array>,
    labels?: Record<string, string>,
  ) {
    const ref = 'pull-' + randomUUID();
    try {
      const reply = await client.writeBlob(source, {
        ...opts,
        ref,
        total: desc.size,
        expected: desc.digest,
        labels,
      });
      check(
        reply.digest === desc.digest && Number(reply.offset) === desc.size,
        'Registry size or digest mismatch',
        status.DATA_LOSS,
      );
    } catch (err) {
      if (!hasCode(err, status.ALREADY_EXISTS)) {
        await client
          .unary('Content.Abort', { ref }, { namespace: opts.namespace, lease: '', timeoutMs: 5000 })
          .catch(() => {});
        throw err;
      }
      if (labels)
        await client.unary(
          'Content.Update',
          {
            info: { digest: desc.digest, labels },
            updateMask: { paths: Object.keys(labels).map(k => 'labels.' + k) },
          },
          opts,
        );
    }
  }
  async function load(desc?: ImageDescriptor) {
    const ref = desc?.digest ?? registry.location.ref;
    const response = await registry.request('manifests/' + ref, { headers: { Accept: accept } });
    const data = await bytes(response, maxDocument);
    const headerDigest = response.headers.get('docker-content-digest');
    if (headerDigest) verify(data, headerDigest);
    const id = verify(data, ref.includes(':') ? ref : undefined);
    check(!desc || data.length === desc.size, 'Registry manifest size mismatch', status.DATA_LOSS);
    const json = document(data);
    const mediaType = json.mediaType || desc?.mediaType || response.headers.get('content-type')?.split(';')[0];
    check(typeof mediaType === 'string', 'Expected a registry manifest media type');
    const target = { mediaType, digest: id, size: data.length };
    return { manifest: parseManifest(json, mediaType), value: { target, data } };
  }
  async function fetchBlob(child: ImageDescriptor) {
    const blob = child.digest;
    try {
      const { info } = await client.unary('Content.Info', { digest: blob }, opts);
      check(Number(info!.size) === child.size, 'Existing blob size mismatch', status.DATA_LOSS);
      if (lease)
        await client.unary('Leases.AddResource', { id: lease, resource: { type: 'content', id: blob } }, opts);
      return;
    } catch (err) {
      if (!hasCode(err, status.NOT_FOUND)) throw err;
    }
    const response = await registry.request('blobs/' + blob);
    check(response.body, 'Expected a registry blob', status.DATA_LOSS);
    async function* bounded() {
      let count = 0;
      for await (const chunk of response.body!) {
        count += chunk.length;
        check(count <= child.size, 'Registry blob too large', status.DATA_LOSS);
        yield chunk;
      }
      check(count === child.size, 'Truncated registry blob', status.DATA_LOSS);
    }
    await save(child, bounded());
  }
  const {
    manifest,
    value: { target, data },
  } = await selectManifest(opts.platform ?? hostPlatform, load, async desc => {
    check(desc.size <= maxDocument, 'Image configuration is too large', status.RESOURCE_EXHAUSTED);
    await fetchBlob(desc);
    return readJson(client, desc, opts);
  });
  const labels: Record<string, string> = {};
  for (const [i, child] of childrenOf(manifest).entries()) {
    labels['containerd.io/gc.ref.content.' + i] = child.digest;
    await fetchBlob(child);
  }
  await save(target, data, labels);
  const image = { name, target: { ...target, size: String(target.size) }, labels: opts.labels };
  try {
    await client.unary('Images.Create', { image }, opts);
  } catch (err) {
    if (!hasCode(err, status.ALREADY_EXISTS)) throw err;
    await client.unary(
      'Images.Update',
      { image, updateMask: { paths: opts.labels ? ['target', 'labels'] : ['target'] } },
      opts,
    );
  }
  if (opts.unpack !== false) await unpackImage(client, name, opts);
  return target;
}

async function confirmUpload(response: Response, expected: string) {
  await response.body?.cancel();
  const id = response.headers.get('docker-content-digest');
  check(!id || id === expected, 'Registry acknowledged a different digest', status.DATA_LOSS);
}

export async function pushImage(client: ContainerdClient, reference: string, opts: RegistryOptions = {}) {
  const registry = new Registry(reference, opts, client.timeoutMs);
  const { image } = await client.unary('Images.Get', { name: opts.name || reference }, opts);
  const target = image!.target!;
  check(
    !registry.location.ref.includes(':') || target.digest === registry.location.ref,
    'Destination digest differs from the local image',
  );
  const uploaded = new Set<string>();
  async function send(desc: ImageDescriptor, ref: string, depth: number) {
    check(depth <= 16, 'Image index nesting exceeds 16');
    validate(desc);
    const id = desc.digest;
    if (uploaded.has(id)) return;
    uploaded.add(id);
    if (isManifest(desc.mediaType)) {
      check(desc.size <= maxDocument, 'Manifest exceeds the size limit');
      const data = await buffer(client.readBlob(id, { ...opts, size: desc.size + 1 }));
      check(data.length === desc.size, 'Manifest size mismatch', status.DATA_LOSS);
      verify(data, id);
      const json = parseManifest(document(data), desc.mediaType);
      for (const child of childrenOf(json)) await send(child, child.digest, depth + 1);
      const res = await registry.request('manifests/' + ref, {
        method: 'PUT',
        headers: { 'Content-Type': desc.mediaType },
        body: new Uint8Array(data),
      });
      await confirmUpload(res, id);
      return;
    }
    const head = await registry.request('blobs/' + id, { method: 'HEAD' }, true);
    if (head.ok) return;
    const session = await registry.request('blobs/uploads/', {
      method: 'POST',
      headers: { 'Content-Length': '0' },
    });
    const location = session.headers.get('location');
    await session.body?.cancel();
    check(location, 'Missing registry upload location', status.UNAVAILABLE);
    const destination = new URL(location, session.url);
    destination.searchParams.set('digest', id);
    const body = Readable.from(client.readBlob(id, opts));
    const init = {
      method: 'PUT',
      body: body as unknown as BodyInit,
      duplex: 'half',
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(desc.size) },
    };
    const res = await registry.request(destination, init);
    await confirmUpload(res, id);
  }
  await send({ ...target, size: Number(target.size) }, registry.location.ref, 0);
  return target.digest;
}
