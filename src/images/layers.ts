import { createReadStream, createWriteStream, type Stats } from 'node:fs';
import {
  chmod,
  lchown,
  link,
  lstat,
  lutimes,
  mkdir,
  mkdtemp,
  readdir,
  readlink,
  rename,
  rm,
  symlink,
} from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { basename, dirname, join } from 'node:path';
import { PassThrough, Transform, type Readable, type Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createGunzip, createGzip, createZstdCompress, createZstdDecompress } from 'node:zlib';
import { status } from '@grpc/grpc-js';
import * as tar from 'tar-stream';
import { check, digest, RpcError, type Handlers } from '../common.js';
import { copyTree, type Snapshots } from '../snapshots.js';
import type { Content } from '../content.js';
import type { Store } from '../store.js';

const layerType = 'application/vnd.oci.image.layer.v1.tar';
function compression(type: string, unpack: boolean) {
  if (type.endsWith('+gzip') || type.endsWith('.gzip')) return unpack ? createGunzip() : createGzip();
  if (type.endsWith('+zstd')) return unpack ? createZstdDecompress() : createZstdCompress();
  check(type.endsWith('.tar'), 'Unsupported layer media type ' + type, status.UNIMPLEMENTED);
  return new PassThrough();
}
function meter(limit = Infinity) {
  const hash = createHash('sha256');
  let size = 0;
  const stream = new Transform({
    transform(data, _encoding, done) {
      size += data.length;
      if (size > limit) return done(new RpcError(status.RESOURCE_EXHAUSTED, 'Layer exceeds its byte limit'));
      hash.update(data);
      done(null, data);
    },
  });
  return { stream, result: () => ({ digest: 'sha256:' + hash.digest('hex'), size: String(size) }) };
}

async function info(path: string): Promise<Stats | undefined> {
  try {
    return await lstat(path);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e;
  }
}

// Every component is resolved in the private staging tree. Symlinks can be
// archived as data, but cannot be directories for subsequent writes.
async function safePath(root: string, name: string) {
  const parts = name.split('/').filter(s => s !== '.' && s !== '');
  check(!name.startsWith('/') && !name.includes('\0') && !parts.includes('..'), 'Invalid layer path ' + name);
  let dir = root;
  for (const part of parts.slice(0, -1)) {
    dir = join(dir, part);
    const parent = await info(dir);
    if (!parent) await mkdir(dir);
    else check(parent.isDirectory(), 'Expected directory in ' + name);
  }
  return parts.length ? join(dir, parts.at(-1)!) : root;
}

async function consume(path: string, visit: (h: tar.Header, entry: Readable) => Promise<void>) {
  const archive = tar.extract();
  const transfer = pipeline(createReadStream(path), archive as unknown as Writable);
  transfer.catch(() => {});
  try {
    for await (const stream of archive) {
      const entry = stream as unknown as Readable;
      await visit(stream.header, entry);
      if (!entry.readableEnded)
        for await (const _ of entry) {
          /* Drain ignored entries. */
        }
    }
    await transfer;
  } finally {
    archive.destroy();
    await transfer.catch(() => {});
  }
}
async function setAttributes(path: string, h: tar.Header) {
  if (process.getuid?.() === 0) await lchown(path, h.uid, h.gid);
  if (h.type !== 'symlink') await chmod(path, h.mode & 0o7777);
  if (h.mtime) await lutimes(path, h.mtime, h.mtime);
}
async function applyArchive(path: string, root: string, sync: boolean) {
  // Whiteouts affect only lower layers, regardless of their order in the tar.
  await consume(path, async h => {
    const name = basename(h.name);
    if (!name.startsWith('.wh.')) return;
    const parent = dirname(await safePath(root, h.name));
    if (name === '.wh..wh..opq') {
      for (const child of await readdir(parent)) await rm(join(parent, child), { recursive: true, force: true });
    } else {
      const target = name.slice(4);
      check(target && target !== '.' && target !== '..', 'Invalid whiteout');
      await rm(join(parent, target), { recursive: true, force: true });
    }
  });
  const directories = new Map<string, tar.Header>();
  await consume(path, async (h, entry) => {
    if (basename(h.name).startsWith('.wh.')) return;
    const dest = await safePath(root, h.name);
    check(dest !== root || h.type === 'directory', 'Invalid layer root');
    const old = await info(dest);
    if (old && !(old.isDirectory() && h.type === 'directory')) {
      await rm(dest, { recursive: true, force: true });
      for (const dir of directories.keys())
        if (dir === dest || dir.startsWith(dest + '/')) directories.delete(dir);
    }
    switch (h.type) {
      case 'directory':
        if (!old?.isDirectory()) await mkdir(dest);
        directories.set(dest, h);
        return;
      case 'file':
      case 'contiguous-file':
        await pipeline(entry, createWriteStream(dest, { flags: 'wx', mode: 0o600, flush: sync }));
        break;
      case 'symlink':
        check(h.linkname, 'Missing symlink target');
        await symlink(h.linkname, dest);
        break;
      case 'link': {
        const target = await safePath(root, h.linkname);
        check((await info(target))?.isFile(), 'Hard link must refer to a regular file');
        await link(target, dest);
        return;
      }
      default:
        throw new RpcError(status.UNIMPLEMENTED, 'Unsupported layer entry ' + h.type);
    }
    await setAttributes(dest, h);
  });
  for (const [dir, header] of [...directories].sort(([a], [b]) => b.length - a.length))
    await setAttributes(dir, header);
}

async function hashFile(path: string) {
  const hash = createHash('sha256');
  for await (const bytes of createReadStream(path)) hash.update(bytes);
  return hash.digest('hex');
}
async function equal(left: string, right: string, a: Stats, b: Stats) {
  if (
    a.mode !== b.mode ||
    a.uid !== b.uid ||
    a.gid !== b.gid ||
    Math.floor(a.mtimeMs / 1000) !== Math.floor(b.mtimeMs / 1000)
  )
    return false;
  if (a.isDirectory()) return true;
  if (a.isSymbolicLink()) return (await readlink(left)) === (await readlink(right));
  return a.isFile() && a.size === b.size && (await hashFile(left)) === (await hashFile(right));
}
async function writeDiff(archive: tar.Pack, left: string | undefined, right: string, epoch?: Date) {
  // Inodes change across snapshot copies. Compare the first surviving path
  // in each link group, including paths whose bytes are unchanged.
  const previous = new Map<number, string>();
  const links = new Map<number, { name: string; changed: boolean }>();
  async function walk(before: string | undefined, after: string, prefix: string) {
    const prior = new Set(before ? await readdir(before) : []);
    const names = (await readdir(after)).sort();
    const present = new Set(names);
    for (const entry of [...prior].sort()) {
      if (!present.has(entry))
        archive.entry({ name: prefix + '.wh.' + entry, mode: 0, mtime: epoch ?? new Date(0) }, Buffer.alloc(0));
    }
    for (const entry of names) {
      const name = prefix + entry;
      const file = join(after, entry);
      const b = await lstat(file);
      const old = before && prior.has(entry) ? join(before, entry) : undefined;
      const a = old ? await lstat(old) : undefined;
      const priorTarget = a?.isFile() ? previous.get(a.ino) : undefined;
      if (a?.isFile() && a.nlink > 1 && !priorTarget) previous.set(a.ino, name);
      const target = b.isFile() ? links.get(b.ino) : undefined;
      const changed = target
        ? target.changed || target.name !== priorTarget
        : !!priorTarget || !old || !a || !(await equal(old, file, a, b));
      if (b.isFile() && b.nlink > 1 && !target) links.set(b.ino, { name, changed });
      if (changed) {
        check(!entry.startsWith('.wh.'), 'Reserved whiteout name ' + name, status.FAILED_PRECONDITION);
        const h = { name, mode: b.mode & 0o7777, uid: b.uid, gid: b.gid, mtime: epoch ?? b.mtime };
        if (b.isDirectory()) archive.entry({ ...h, type: 'directory' });
        else if (b.isSymbolicLink()) archive.entry({ ...h, type: 'symlink', linkname: await readlink(file) });
        else if (b.isFile()) {
          if (target) archive.entry({ ...h, type: 'link', linkname: target.name });
          else {
            const sink = archive.entry({ ...h, type: 'file', size: b.size });
            await pipeline(createReadStream(file), sink as unknown as Writable);
          }
        } else throw new RpcError(status.UNIMPLEMENTED, 'Unsupported file type ' + name);
      }
      if (b.isDirectory()) await walk(a?.isDirectory() ? old : undefined, file, name + '/');
    }
  }
  await walk(left, right, '');
  archive.finalize();
}

export function layers(db: Store, content: Content, snapshots: Snapshots, limit: number): Handlers {
  return {
    'Diff.Apply': (req, ctx) =>
      snapshots.serial.run(async () => {
        const diff = req.diff;
        check(diff, 'Expected a layer descriptor');
        const blob = db.get(ctx.ns, 'content', digest(diff.digest));
        check(blob.size === diff.size, 'Descriptor size mismatch', status.FAILED_PRECONDITION);
        const root = snapshots.resolve(ctx.ns, req.mounts, true);
        const temp = await mkdtemp(join(snapshots.dir, '.apply-'));
        const path = join(temp, 'layer.tar'),
          staged = join(temp, 'tree'),
          backup = root + '.previous';
        try {
          const plain = meter(limit);
          await pipeline(
            createReadStream(content.path(diff.digest)),
            compression(diff.mediaType, true),
            plain.stream,
            createWriteStream(path),
            { signal: ctx.signal },
          );
          await mkdir(staged);
          await copyTree(root, staged);
          await applyArchive(path, staged, req.syncFs);
          ctx.signal.throwIfAborted();
          await rename(root, backup);
          try {
            await rename(staged, root);
          } catch (err) {
            await rename(backup, root);
            throw err;
          }
          await rm(backup, { recursive: true, force: true });
          return { applied: { mediaType: layerType, ...plain.result() } };
        } finally {
          await rm(temp, { recursive: true, force: true });
        }
      }),
    'Diff.Diff': (req, ctx) =>
      snapshots.serial.run(async () => {
        const left = req.left.length ? snapshots.resolve(ctx.ns, req.left, false) : undefined;
        const right = snapshots.resolve(ctx.ns, req.right, false);
        const mediaType = req.mediaType || layerType + '+gzip';
        const epoch = req.sourceDateEpoch ? new Date(Number(req.sourceDateEpoch.seconds) * 1000) : undefined;
        const temp = await mkdtemp(join(db.root, '.diff-'));
        const path = join(temp, 'blob');
        const archive = tar.pack();
        const plain = meter(limit),
          compressed = meter();
        try {
          const transfer = pipeline(
            archive as unknown as Readable,
            plain.stream,
            compression(mediaType, false),
            compressed.stream,
            createWriteStream(path, { flush: true }),
            { signal: ctx.signal },
          );
          const write = writeDiff(archive, left, right, epoch);
          try {
            await Promise.all([transfer, write]);
          } catch (err) {
            archive.destroy();
            await Promise.allSettled([transfer, write]);
            throw err;
          }
          const diff = { mediaType, ...compressed.result() };
          content.commit(ctx, path, diff.digest, {
            ...req.labels,
            'containerd.io/uncompressed': plain.result().digest,
          });
          return { diff };
        } finally {
          await rm(temp, { recursive: true, force: true });
        }
      }),
  };
}
