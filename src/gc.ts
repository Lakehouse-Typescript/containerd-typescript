import { rmSync } from 'node:fs';
import type { Mounts } from './mounts.js';
import type { Content } from './content.js';
import type { Events } from './events.js';
import type { Snapshots } from './snapshots.js';
import type { Store } from './store.js';
import { identifier } from './common.js';

export interface CollectionPlan {
  namespace: string;
  leases: string[];
  content: string[];
  snapshots: string[];
  mounts?: string[];
}

function hasExpired(value: string | undefined, now: number) {
  // Date.parse also accepts short numbers and normalizes invalid calendar days.
  // Only a complete RFC 3339 timestamp should release a lease.
  if (
    !value ||
    !/^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.test(value)
  )
    return false;
  const date = value.slice(0, 10);
  const time = Date.parse(value);
  return time < now && new Date(date).toISOString().startsWith(date);
}

function plan(db: Store, ns: string, collectMounts: boolean): CollectionPlan {
  const now = Date.now();
  const expired = new Set<string>();
  const edges = new Map<string, Set<string>>();
  const retained = new Set<string>();
  function link(from: string, to: string) {
    if (!edges.has(from)) edges.set(from, new Set());
    edges.get(from)!.add(to);
  }
  function labels(source: string, entries: Record<string, string>) {
    for (const [key, value] of Object.entries(entries)) {
      if (key === 'containerd.io/gc.root') retained.add(source);
      const match = /^containerd\.io\/gc\.(b?ref)\.(content|image|container|snapshot\.native)(?:[./]|$)/.exec(key);
      if (!match || !value) continue;
      const target = (match[2] === 'snapshot.native' ? 'snapshot' : match[2]) + ':' + value;
      if (match[1] === 'bref') link(target, source);
      else link(source, target);
    }
  }
  for (const lease of db.list(ns, 'lease')) {
    if (hasExpired(lease.labels['containerd.io/gc.expire'], now)) {
      expired.add(lease.id);
      continue;
    }
    for (const item of lease.resources) {
      if (item.type === 'content') retained.add('content:' + item.id);
      if (item.type === 'snapshots/native') retained.add('snapshot:' + item.id);
    }
  }
  for (const image of db.list(ns, 'image')) {
    const key = 'image:' + image.name;
    retained.add(key);
    if (image.target) link(key, 'content:' + image.target.digest);
    labels(key, image.labels);
  }
  for (const container of db.list(ns, 'container')) {
    const key = 'container:' + container.id;
    retained.add(key);
    if (container.snapshotter === 'native' && container.snapshotKey)
      link(key, 'snapshot:' + container.snapshotKey);
    labels(key, container.labels);
  }
  for (const sandbox of db.list(ns, 'sandbox')) {
    const key = 'sandbox:' + sandbox.sandboxId;
    retained.add(key);
    labels(key, sandbox.labels);
  }
  const mounts = db.list(ns, 'mount');
  for (const mount of mounts) {
    const key = 'mount:' + mount.name;
    if (!collectMounts || !mount.lease || (!expired.has(mount.lease) && db.find(ns, 'lease', mount.lease)))
      retained.add(key);
    if (mount.info) labels(key, mount.info.labels);
  }
  const content = db.list(ns, 'content');
  for (const blob of content) labels('content:' + blob.digest, blob.labels);
  const snapshots = db.list(ns, 'snapshot');
  for (const snapshot of snapshots) {
    const key = 'snapshot:' + snapshot.name;
    if (snapshot.kind !== 'COMMITTED') retained.add(key);
    if (snapshot.parent) link(key, 'snapshot:' + snapshot.parent);
    labels(key, snapshot.labels);
  }
  // Set iteration visits newly retained nodes once and terminates on cycles.
  for (const key of retained) for (const ref of edges.get(key) ?? []) retained.add(ref);
  const unused = mounts.filter(m => !retained.has('mount:' + m.name)).map(m => m.name);
  return {
    namespace: ns,
    ...(unused.length ? { mounts: unused } : {}),
    leases: [...expired],
    content: content.map(c => c.digest).filter(id => !retained.has('content:' + id)),
    snapshots: snapshots.map(s => s.name).filter(id => !retained.has('snapshot:' + id)),
  };
}

export function collector(db: Store, content: Content, snapshots: Snapshots, events: Events, mounts?: Mounts) {
  return (namespace: string, options: { dryRun?: boolean } = {}) =>
    snapshots.serial.run(async () => {
      const ns = identifier(namespace);
      let result = plan(db, ns, !!mounts);
      if (options.dryRun !== false) return result;
      if (mounts && result.mounts) {
        const released = result.mounts;
        for (const name of released) await mounts.deactivate(db.get(ns, 'mount', name));
        // References may have changed while unmounting. Recompute synchronously before deletion.
        result = { ...plan(db, ns, false), mounts: released };
      }
      db.transaction(() => {
        for (const lease of result.leases) db.remove(ns, 'lease', lease);
        for (const id of result.content) db.remove(ns, 'content', id);
        for (const id of result.snapshots) db.remove(ns, 'snapshot', id);
      });
      for (const id of result.content) {
        if (!db.hasId('content', id)) rmSync(content.path(id), { force: true });
        events.publish(ns, '/content/delete', 'ContentDelete', { digest: id });
      }
      for (const key of result.snapshots)
        events.publish(ns, '/snapshot/remove', 'SnapshotRemove', { key, snapshotter: 'native' });
      if (result.snapshots.length) await snapshots.cleanup();
      return result;
    });
}
