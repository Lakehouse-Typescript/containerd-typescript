import { createRequire } from 'node:module';
import { randomUUID } from 'node:crypto';
import { statSync } from 'node:fs';
import { status } from '@grpc/grpc-js';
import type { ContainersContainer, ImagesImage, LeasesResource, Sandbox } from './api.js';
import { check, digest, identifier, now, update, validateLabels, type Handlers } from './common.js';
import { compileFilter, filter } from './filters.js';
import { hostPlatform as platform } from './images/image-document.js';
import type { Store, Tables } from './store.js';
import type { Events } from './events.js';

function validateContainer(record: ContainersContainer) {
  identifier(record.id);
  check(record.runtime?.name && record.spec, 'Container requires runtime.name and spec');
  check(!record.snapshotKey || record.snapshotter, 'A snapshot key requires a snapshotter');
  check(!Object.hasOwn(record.extensions, ''), 'Empty extension key');
  validateLabels(record.labels);
}
function validateImage(record: ImagesImage) {
  check(
    record.name && record.target?.mediaType && Number(record.target.size) > 0,
    'Image requires a name, media type and positive size',
  );
  digest(record.target.digest);
  validateLabels(record.labels);
}
function validateSandbox(sandbox: Sandbox) {
  identifier(sandbox.sandboxId);
  check(sandbox.sandboxer && sandbox.runtime?.name, 'Sandbox requires sandboxer and runtime.name');
  validateLabels(sandbox.labels);
}
function resource(value: LeasesResource | null): LeasesResource {
  check(value?.id && /^(content|images|ingests|snapshots\/[^/]+)$/.test(value.type), 'Invalid lease resource');
  if (value.type === 'content') digest(value.id);
  return value;
}
const { version } = createRequire(import.meta.url)('../package.json') as { version: string };

export function metadata(
  db: Store,
  events: Events,
  runtime: boolean,
  collect: (ns: string) => Promise<unknown>,
): Handlers {
  function list<K extends 'container' | 'image' | 'lease'>(ns: string, kind: K, filters: string[]): Tables[K][] {
    if (!filters.length) return db.list(ns, kind);
    const { matches, id } = compileFilter(filters, kind);
    if (id === undefined) return db.list(ns, kind).filter(matches);
    const record = db.find(ns, kind, id);
    return record && matches(record) ? [record] : [];
  }

  const plugins = [
    ...[
      'containers',
      'content',
      'diff',
      'events',
      'images',
      'introspection',
      'leases',
      'namespaces',
      'snapshots',
      'streaming',
      'transfer',
      'version',
      ...(runtime ? ['tasks', 'mounts'] : []),
    ].map(id => ({ type: 'io.containerd.grpc.v1', id })),
    {
      type: 'io.containerd.snapshotter.v1',
      id: 'native',
      platforms: [platform],
      exports: { root: db.root + '/snapshots' },
    },
    { type: 'io.containerd.content.v1', id: 'local' },
    { type: 'io.containerd.metadata.v1', id: 'sqlite' },
    { type: 'io.containerd.differ.v1', id: 'walking', platforms: [platform] },
    ...(runtime ? [{ type: 'io.containerd.runtime.v2', id: 'task', platforms: [platform] }] : []),
  ];
  return {
    'Version.Version': () => ({ version, revision: 'containerd-typescript' }),
    'Introspection.Server': () => ({
      uuid: db.uuid,
      pid: String(process.pid),
      pidns: String(statSync('/proc/self/ns/pid').ino),
    }),
    'Introspection.Plugins': ({ filters }) => ({ plugins: plugins.filter(filter(filters)) }),
    'Introspection.PluginInfo': ({ type, id }) => {
      const plugin = plugins.find(p => p.type === type && p.id === id);
      check(plugin, 'Plugin not found', status.NOT_FOUND);
      return { plugin };
    },
    'Namespaces.Create': ({ namespace }) => {
      check(namespace, 'Namespace required');
      const name = identifier(namespace.name);
      validateLabels(namespace.labels);
      db.available('', 'namespace', name);
      db.put('', 'namespace', name, namespace);
      events.publish(name, '/namespaces/create', 'NamespaceCreate', namespace);
      return { namespace };
    },
    'Namespaces.List': req => ({ namespaces: db.list('', 'namespace').filter(filter(req.filter)) }),
    'Namespaces.Get': ({ name }) => ({ namespace: db.get('', 'namespace', name) }),
    'Namespaces.Update': ({ namespace: patch, updateMask }) => {
      check(patch, 'Namespace required');
      const namespace = update(db.get('', 'namespace', patch.name), patch, updateMask?.paths);
      db.put('', 'namespace', patch.name, namespace);
      events.publish(patch.name, '/namespaces/update', 'NamespaceUpdate', namespace);
      return { namespace };
    },
    'Namespaces.Delete': ({ name }) => {
      db.removeNamespace(identifier(name));
      events.publish(name, '/namespaces/delete', 'NamespaceDelete', { name });
      return {};
    },
    'Containers.Get': ({ id }, { ns }) => ({ container: db.get(ns, 'container', id) }),
    'Containers.List': ({ filters }, { ns }) => ({ containers: list(ns, 'container', filters) }),
    async *'Containers.ListStream'({ filters }, { ns }) {
      for (const container of list(ns, 'container', filters)) yield { container };
    },
    'Containers.Create': ({ container }, { ns }) => {
      check(container, 'Container required');
      validateContainer(container);
      db.available(ns, 'container', container.id);
      container.createdAt = container.updatedAt = now();
      db.put(ns, 'container', container.id, container);
      events.publish(ns, '/containers/create', 'ContainerCreate', container);
      return { container };
    },
    'Containers.Update': ({ container: patch, updateMask }, { ns }) => {
      check(patch, 'Container required');
      const old = db.get(ns, 'container', patch.id);
      if (!updateMask?.paths.length) {
        check(
          old.snapshotter === patch.snapshotter && old.runtime?.name === patch.runtime?.name,
          'Runtime name and snapshotter are immutable',
        );
      }
      const container = update(old, patch, updateMask?.paths, [
        'labels',
        'extensions',
        'image',
        'spec',
        'snapshotKey',
      ]);
      validateContainer(container);
      check(
        old.snapshotKey === container.snapshotKey || !db.find(ns, 'task', container.id),
        'Delete the task before changing its snapshot',
        status.FAILED_PRECONDITION,
      );
      container.updatedAt = now();
      db.put(ns, 'container', container.id, container);
      events.publish(ns, '/containers/update', 'ContainerUpdate', container);
      return { container };
    },
    'Containers.Delete': ({ id }, { ns }) => {
      check(!db.find(ns, 'task', id), 'Delete the task first', status.FAILED_PRECONDITION);
      db.remove(ns, 'container', id);
      events.publish(ns, '/containers/delete', 'ContainerDelete', { id });
      return {};
    },
    'Images.Get': ({ name }, { ns }) => ({ image: db.get(ns, 'image', name) }),
    'Images.List': ({ filters }, { ns }) => ({ images: list(ns, 'image', filters) }),
    'Images.Create': ({ image, sourceDateEpoch }, ctx) => {
      check(image, 'Image required');
      validateImage(image);
      db.available(ctx.ns, 'image', image.name);
      image.createdAt = image.updatedAt = sourceDateEpoch ?? now();
      db.transaction(() => {
        db.track(ctx, 'images', image.name);
        db.put(ctx.ns, 'image', image.name, image);
      });
      events.publish(ctx.ns, '/images/create', 'ImageCreate', image);
      return { image };
    },
    'Images.Update': ({ image: patch, updateMask, sourceDateEpoch }, ctx) => {
      check(patch, 'Image required');
      const image = update(db.get(ctx.ns, 'image', patch.name), patch, updateMask?.paths, ['labels', 'target']);
      validateImage(image);
      image.updatedAt = sourceDateEpoch ?? now();
      db.transaction(() => {
        db.track(ctx, 'images', image.name);
        db.put(ctx.ns, 'image', image.name, image);
      });
      events.publish(ctx.ns, '/images/update', 'ImageUpdate', image);
      return { image };
    },
    'Images.Delete': async ({ name, target, sync }, { ns }) => {
      const image = db.get(ns, 'image', name);
      check(!target || target.digest === image.target?.digest, 'Image target changed', status.NOT_FOUND);
      db.transaction(() => {
        db.remove(ns, 'image', name);
        db.forget(ns, 'images', name);
      });
      events.publish(ns, '/images/delete', 'ImageDelete', { name });
      if (sync) await collect(ns);
      return {};
    },
    'Leases.Create': ({ id, labels }, { ns }) => {
      id = id || randomUUID();
      db.available(ns, 'lease', id);
      validateLabels(labels);
      const lease = { id, labels, createdAt: now(), resources: [] };
      db.put(ns, 'lease', id, lease);
      return { lease };
    },
    'Leases.List': ({ filters }, { ns }) => ({ leases: list(ns, 'lease', filters) }),
    'Leases.Delete': async ({ id, sync }, { ns }) => {
      db.remove(ns, 'lease', id);
      if (sync) await collect(ns);
      return {};
    },
    'Leases.AddResource': ({ id, resource: input }, { ns }) => {
      const { type, id: ref } = resource(input);
      check(id, 'Lease ID required');
      db.track({ ns, lease: id }, type, ref);
      return {};
    },
    'Leases.DeleteResource': ({ id, resource: input }, { ns }) => {
      const { type, id: ref } = resource(input);
      check(id, 'Lease ID required');
      db.track({ ns, lease: id }, type, ref, false);
      return {};
    },
    'Leases.ListResources': ({ id }, { ns }) => ({ resources: db.get(ns, 'lease', id).resources }),
    'Store.Create': ({ sandbox }, { ns }) => {
      check(sandbox, 'Sandbox required');
      validateSandbox(sandbox);
      db.available(ns, 'sandbox', sandbox.sandboxId);
      sandbox.createdAt = sandbox.updatedAt = now();
      db.put(ns, 'sandbox', sandbox.sandboxId, sandbox);
      return { sandbox };
    },
    'Store.Update': ({ sandbox: patch, fields }, { ns }) => {
      check(patch, 'Sandbox required');
      const sandbox = update(db.get(ns, 'sandbox', patch.sandboxId), patch, fields, [
        'labels',
        'extensions',
        'spec',
      ]);
      validateSandbox(sandbox);
      sandbox.updatedAt = now();
      db.put(ns, 'sandbox', sandbox.sandboxId, sandbox);
      return { sandbox };
    },
    'Store.Get': ({ sandboxId }, { ns }) => ({ sandbox: db.get(ns, 'sandbox', sandboxId) }),
    'Store.List': ({ filters }, { ns }) => ({ list: db.list(ns, 'sandbox').filter(filter(filters)) }),
    'Store.Delete': ({ sandboxId }, { ns }) => {
      db.remove(ns, 'sandbox', sandboxId);
      return {};
    },
  };
}
