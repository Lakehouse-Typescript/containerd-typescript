import { createHash } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { gzipSync } from 'node:zlib';
import { pack } from 'tar-stream';
import { buffer } from 'node:stream/consumers';

export function digest(data) {
  return 'sha256:' + createHash('sha256').update(data).digest('hex');
}
export async function archive(entries) {
  const tar = pack();
  const result = buffer(tar);
  for (const [name, data, opts = {}] of entries) tar.entry({ name, mtime: new Date(0), ...opts }, data);
  tar.finalize();
  return result;
}

export async function fixture(dir, executable) {
  const prefix = 'application/vnd.oci.image.';
  await mkdir(join(dir, 'blobs/sha256'), { recursive: true });
  async function blob(type, data) {
    const id = digest(data);
    await writeFile(join(dir, 'blobs', ...id.split(':')), data);
    return { digest: id, size: data.length, mediaType: prefix + type };
  }
  const layer = await archive([
    ...(executable ? [['busybox', executable, { mode: 0o755 }]] : []),
    ['hello', 'hello world\n'],
    ['bin', '', { type: 'directory', mode: 0o755 }],
    ['bin/hello', '', { type: 'symlink', linkname: '../hello' }],
  ]);
  const layers = [await blob('layer.v1.tar+gzip', gzipSync(layer))];
  const platform = { os: 'linux', architecture: process.arch === 'x64' ? 'amd64' : process.arch };
  const config = await blob(
    'config.v1+json',
    Buffer.from(
      JSON.stringify({
        ...platform,
        config: executable ? { Cmd: ['/busybox', 'cat', '/hello'] } : {},
        rootfs: { type: 'layers', diff_ids: [digest(layer)] },
      }),
    ),
  );
  const manifest = await blob(
    'manifest.v1+json',
    Buffer.from(JSON.stringify({ schemaVersion: 2, mediaType: prefix + 'manifest.v1+json', config, layers })),
  );
  const name = 'example.local/testing/fixture:latest';
  const index = {
    schemaVersion: 2,
    mediaType: prefix + 'index.v1+json',
    manifests: [
      {
        ...manifest,
        platform,
        annotations: { 'org.opencontainers.image.ref.name': name, 'io.containerd.image.name': name },
      },
    ],
  };
  await writeFile(join(dir, 'index.json'), JSON.stringify(index));
  await writeFile(join(dir, 'oci-layout'), JSON.stringify({ imageLayoutVersion: '1.0.0' }));
  return { manifest, name, chain: digest(layer) };
}
