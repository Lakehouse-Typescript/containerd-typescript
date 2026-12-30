import { status } from '@grpc/grpc-js';
import { check, digest, RpcError } from '../common.js';

export const maxDocument = 16 * 1024 * 1024;
export const hostPlatform = {
  os: process.platform,
  architecture: ({ x64: 'amd64', ia32: '386' } as Record<string, string>)[process.arch] ?? process.arch,
};
export type Platform = { os: string; architecture: string; variant?: string };
export interface ImageDescriptor {
  digest: string;
  mediaType: string;
  size: number;
  annotations?: Record<string, string>;
  platform?: Platform;
}
interface Manifest {
  config: ImageDescriptor;
  layers: ImageDescriptor[];
}
interface Index {
  manifests: ImageDescriptor[];
}

type Document = Record<string, unknown>;
function isObject(value: unknown): value is Document {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}
export function validate(desc: unknown): asserts desc is ImageDescriptor {
  check(
    isObject(desc) &&
      typeof desc.mediaType === 'string' &&
      desc.mediaType &&
      typeof desc.size === 'number' &&
      Number.isSafeInteger(desc.size) &&
      desc.size >= 0 &&
      typeof desc.digest === 'string',
    'Invalid image descriptor',
  );
  digest(desc.digest);
  if (desc.platform !== undefined) {
    check(
      isObject(desc.platform) &&
        typeof desc.platform.os === 'string' &&
        typeof desc.platform.architecture === 'string' &&
        (desc.platform.variant === undefined || typeof desc.platform.variant === 'string'),
      'Invalid image platform',
    );
  }
  if (desc.annotations !== undefined) {
    check(
      isObject(desc.annotations) && Object.values(desc.annotations).every(value => typeof value === 'string'),
      'Invalid image annotations',
    );
  }
}

export function document(data: Buffer) {
  let json: unknown;
  try {
    json = JSON.parse(data.toString());
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid JSON in image');
  }
  check(isObject(json), 'Expected an image document');
  return json;
}

export function isManifest(type: string) {
  return /(index|manifest|manifest\.list)\.v[12]\+json$/.test(type);
}

export function parseManifest(json: Document, mediaType: string): Index | Manifest {
  check(json.schemaVersion === 2, 'Expected image schema version 2');
  if (/(index|manifest\.list)\.v[12]\+json$/.test(mediaType)) {
    check(Array.isArray(json.manifests), 'Expected an image index');
    for (const child of json.manifests) validate(child);
    return { manifests: json.manifests };
  }
  check(isManifest(mediaType) && Array.isArray(json.layers), 'Expected an image manifest');
  validate(json.config);
  for (const layer of json.layers) validate(layer);
  return { config: json.config, layers: json.layers };
}

export function childrenOf(json: Index | Manifest) {
  return 'manifests' in json ? json.manifests : [json.config, ...json.layers];
}

export function matches(actual: Platform | Document, wanted: Platform) {
  return (
    actual.os === wanted.os &&
    actual.architecture === wanted.architecture &&
    (!wanted.variant || actual.variant === wanted.variant)
  );
}

export interface ProcessConfig {
  User?: string;
  Env?: string[];
  WorkingDir?: string;
  Entrypoint?: string[];
  Cmd?: string[];
}
export function parseConfig(json: Document, layerCount: number) {
  const ids = isObject(json.rootfs) && json.rootfs.diff_ids;
  check(Array.isArray(ids) && ids.length === layerCount, 'Image layer count mismatch');
  for (const id of ids) {
    check(typeof id === 'string', 'Expected a layer diff ID');
    digest(id);
  }
  const config = json.config ?? {};
  check(isObject(config), 'Invalid image configuration');
  for (const key of ['User', 'WorkingDir']) {
    check(config[key] == null || typeof config[key] === 'string', 'Invalid image ' + key);
  }
  for (const key of ['Cmd', 'Entrypoint', 'Env']) {
    const value = config[key];
    check(
      value == null || (Array.isArray(value) && value.every(v => typeof v === 'string')),
      'Invalid image ' + key,
    );
  }
  return { ids: ids as string[], config: config as ProcessConfig };
}

// Prefer an explicitly matching descriptor. An unqualified entry can be a
// nested index or a manifest whose platform is in its configuration.
export async function selectManifest<T>(
  platform: Platform,
  load: (desc?: ImageDescriptor) => Promise<{ manifest: Index | Manifest; value: T }>,
  readConfig: (desc: ImageDescriptor) => Promise<Document>,
) {
  const visited = new Set<string>();
  type Selection = { manifest: Manifest; value: T; config?: Document };
  async function visit(depth: number, desc?: ImageDescriptor): Promise<Selection | undefined> {
    check(depth <= 16, 'Image index nesting exceeds 16');
    const { manifest, value } = await load(desc);
    if (!('manifests' in manifest)) {
      const config = desc && !desc.platform ? await readConfig(manifest.config) : undefined;
      if (config && !matches(config, platform)) return;
      return { manifest, value, config };
    }
    const explicit = manifest.manifests.filter(item => item.platform && matches(item.platform, platform));
    const unspecified = manifest.manifests.filter(item => !item.platform);
    for (const candidate of [...explicit, ...unspecified]) {
      const key = (candidate.platform ? 'explicit:' : 'unknown:') + candidate.digest;
      if (visited.has(key)) continue;
      visited.add(key);
      const selected = await visit(depth + 1, candidate);
      if (selected) return selected;
    }
  }
  const selected = await visit(0);
  check(selected, 'No image for ' + platform.os + '/' + platform.architecture, status.NOT_FOUND);
  return selected;
}
