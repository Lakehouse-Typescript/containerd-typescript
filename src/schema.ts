import { readdirSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import pb from 'protobufjs';

const base = fileURLToPath(new URL('../spec/', import.meta.url));
export const schema = new pb.Root();
schema.resolvePath = (_, target) => {
  if (target === 'google/protobuf/descriptor.proto') {
    return fileURLToPath(import.meta.resolve('protobufjs/google/protobuf/descriptor.proto'));
  }
  return isAbsolute(target) || target.startsWith('google/protobuf/') ? target : join(base, target);
};
schema
  .loadSync(
    readdirSync(base, { recursive: true, encoding: 'utf8' })
      .filter(name => name.endsWith('.proto'))
      .sort(),
  )
  .resolveAll();

export const services = new Map<string, pb.Service>();
function collect(parent: pb.Namespace) {
  for (const child of parent.nestedArray) {
    if (child instanceof pb.Service) {
      if (/^\.(containerd\.services\.(?!events\.ttrpc)|grpc\.health\.)/.test(child.fullName)) {
        services.set(child.name, child);
      }
    } else if (child instanceof pb.Namespace) collect(child);
  }
}
collect(schema);

export function encode(type: pb.Type | string, data: object): Buffer {
  const t = typeof type === 'string' ? schema.lookupType(type) : type;
  return Buffer.from(t.encode(t.fromObject(data)).finish());
}

export function decode(type: pb.Type | string, data: Uint8Array) {
  const t = typeof type === 'string' ? schema.lookupType(type) : type;
  return t.toObject(t.decode(data), { longs: String, enums: String, defaults: true });
}
