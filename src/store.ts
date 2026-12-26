import { DatabaseSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { status } from '@grpc/grpc-js';
import type * as api from './api.js';
import { check, type Context } from './common.js';

export interface Tables {
  namespace: api.NamespacesNamespace;
  container: api.ContainersContainer;
  image: api.ImagesImage;
  sandbox: api.Sandbox;
  lease: api.LeasesLease & { resources: api.LeasesResource[] };
  snapshot: api.SnapshotsInfo & { dir: string };
  content: api.ContentInfo;
  ingest: api.ContentStatus & { file: string };
  task: { id: string; address: string; bundle: string; socketDir: string };
  mount: {
    name: string;
    ns: string;
    source: string;
    point: string;
    snapshot: string;
    lease: string;
    info?: api.ActivationInfo;
  };
  settings: { uuid: string };
}
type Table = keyof Tables;

export class Store {
  private readonly db: DatabaseSync;
  readonly uuid: string;
  constructor(readonly root: string) {
    this.db = new DatabaseSync(join(root, 'metadata.db'));
    try {
      this.db.exec(`PRAGMA locking_mode=EXCLUSIVE;
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY AUTOINCREMENT);
        CREATE TABLE IF NOT EXISTS records (
          ns TEXT, kind TEXT, id TEXT, data BLOB NOT NULL,
          PRIMARY KEY (ns, kind, id)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS records_by_id ON records(kind, id);`);
      this.uuid = this.find('', 'settings', 'server')?.uuid ?? randomUUID();
      this.put('', 'settings', 'server', { uuid: this.uuid });
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  close() {
    this.db.close();
  }
  transaction<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }
  find<K extends Table>(ns: string, kind: K, id: string): Tables[K] | undefined {
    const row = this.db.prepare('SELECT data FROM records WHERE ns=? AND kind=? AND id=?').get(ns, kind, id);
    return row && deserialize(row.data as Uint8Array);
  }
  get<K extends Table>(ns: string, kind: K, id: string): Tables[K] {
    const record = this.find(ns, kind, id);
    check(record, kind + ' ' + id + ' not found', status.NOT_FOUND);
    return record;
  }
  available(ns: string, kind: Table, id: string) {
    check(id && !id.includes('\0'), 'A nonempty key is required');
    check(!this.find(ns, kind, id), kind + ' ' + id + ' already exists', status.ALREADY_EXISTS);
  }
  list<K extends Table>(ns: string, kind: K): Tables[K][] {
    return this.db
      .prepare('SELECT data FROM records WHERE ns=? AND kind=? ORDER BY id')
      .all(ns, kind)
      .map(row => deserialize(row.data as Uint8Array));
  }
  nextId() {
    const { lastInsertRowid } = this.db.prepare('INSERT INTO sequence DEFAULT VALUES').run();
    this.db.exec('DELETE FROM sequence');
    return String(lastInsertRowid);
  }
  hasId(kind: Table, id: string) {
    return !!this.db.prepare('SELECT 1 FROM records WHERE kind=? AND id=? LIMIT 1').get(kind, id);
  }
  all<K extends Table>(kind: K): Tables[K][] {
    return this.db
      .prepare('SELECT data FROM records WHERE kind=?')
      .all(kind)
      .map(row => deserialize(row.data as Uint8Array));
  }
  put<K extends Table>(ns: string, kind: K, id: string, record: Tables[K]) {
    if (ns && !this.find('', 'namespace', ns)) this.put('', 'namespace', ns, { name: ns, labels: {} });
    this.db.prepare('INSERT OR REPLACE INTO records VALUES(?, ?, ?, ?)').run(ns, kind, id, serialize(record));
  }
  remove(ns: string, kind: Table, id: string) {
    const { changes } = this.db.prepare('DELETE FROM records WHERE ns=? AND kind=? AND id=?').run(ns, kind, id);
    check(changes, kind + ' ' + id + ' not found', status.NOT_FOUND);
  }
  removeNamespace(name: string) {
    check(
      !this.db.prepare('SELECT 1 FROM records WHERE ns=? LIMIT 1').get(name),
      'Namespace ' + name + ' still has resources',
      status.FAILED_PRECONDITION,
    );
    this.remove('', 'namespace', name);
  }
  track({ ns, lease }: Pick<Context, 'ns' | 'lease'>, type: string, id: string, add = true) {
    if (!lease) return;
    const record = this.get(ns, 'lease', lease);
    record.resources = record.resources.filter(r => r.type !== type || r.id !== id);
    if (add) record.resources.push({ type, id });
    this.put(ns, 'lease', lease, record);
  }
  forget(ns: string, type: string, id: string) {
    for (const lease of this.list(ns, 'lease')) {
      if (lease.resources.some(r => r.type === type && r.id === id))
        this.track({ ns, lease: lease.id }, type, id, false);
    }
  }
}
