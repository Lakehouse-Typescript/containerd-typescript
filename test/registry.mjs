import { createServer } from 'node:http';
import { once } from 'node:events';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { buffer } from 'node:stream/consumers';
import { fixture, digest } from './fixture.mjs';

export async function registry(t, dir, { auth = false, corrupt = false, entries, wrongAck = false } = {}) {
  const layout = join(dir, 'registry');
  const { manifest, chain } = await fixture(layout);
  const blobs = new Map();
  for (const id of await readdir(join(layout, 'blobs/sha256'))) {
    blobs.set('sha256:' + id, await readFile(join(layout, 'blobs/sha256', id)));
  }
  const index = Buffer.from(
    JSON.stringify({
      schemaVersion: 2,
      mediaType: 'application/vnd.oci.image.index.v1+json',
      manifests: entries
        ? entries(manifest, blobs)
        : [
            {
              ...manifest,
              platform: { os: 'linux', architecture: process.arch === 'x64' ? 'amd64' : process.arch },
            },
          ],
    }),
  );
  const written = new Map();
  const calls = [];
  let origin;
  const server = createServer((req, res) => {
    async function handle() {
      const { pathname, searchParams } = new URL(req.url, origin);
      calls.push(req.method + ' ' + pathname);
      if (pathname === '/token') return res.end(JSON.stringify({ token: 'local-only' }));
      if (auth && req.headers.authorization !== 'Bearer local-only') {
        res.writeHead(401, { 'WWW-Authenticate': 'Bearer realm="' + origin + '/token",service="test"' });
        return res.end();
      }
      if (pathname.startsWith('/v2/demo/pull/manifests/')) {
        const data = pathname.endsWith('/latest') ? index : blobs.get(pathname.split('/').at(-1));
        if (data) {
          res.setHeader('Content-Type', JSON.parse(data).mediaType);
          res.setHeader('Docker-Content-Digest', digest(data));
          return res.end(data);
        }
      }
      if (pathname.startsWith('/v2/demo/pull/blobs/')) {
        const data = blobs.get(pathname.split('/').at(-1));
        if (data) return res.end(corrupt ? Buffer.alloc(data.length) : data);
      }
      if (req.method === 'POST' && pathname === '/v2/demo/push/blobs/uploads/') {
        res.writeHead(202, { Location: '/upload?state=1' });
        return res.end();
      }
      if (req.method === 'PUT') {
        const data = await buffer(req);
        const id = pathname === '/upload' ? searchParams.get('digest') : 'manifest';
        if (pathname === '/upload' && (id !== digest(data) || searchParams.get('state') !== '1'))
          res.writeHead(400);
        else {
          written.set(id, data);
          res.writeHead(201, { 'Docker-Content-Digest': wrongAck ? digest('wrong') : digest(data) });
        }
        return res.end();
      }
      res.writeHead(404);
      res.end();
    }
    handle().catch(error => res.destroy(error));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const host = '127.0.0.1:' + server.address().port;
  origin = 'http://' + host;
  return { pull: host + '/demo/pull:latest', push: host + '/demo/push:test', chain, manifest, written, calls };
}
