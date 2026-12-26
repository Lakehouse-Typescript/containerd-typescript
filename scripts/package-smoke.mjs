import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, writeFile, rm, readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { promisify } from 'node:util';

const run = promisify(execFile);
const root = await mkdtemp(join(tmpdir(), 'cts-consumer-'));
const pkg = JSON.parse(await readFile('package.json', 'utf8'));
try {
  const pack = await run('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', root]);
  const [info] = JSON.parse(pack.stdout);
  const included = new Set(info.files.map(item => item.path));
  for (const file of [
    'README.md',
    'FEATURES.md',
    'LICENSE',
    'THIRD_PARTY_NOTICES',
    'dist/api.d.ts',
    'spec/services/tasks/v1/tasks.proto',
    'spec/health.proto',
    'dist/client.js',
    'dist/index.js',
  ]) {
    assert.ok(included.has(file), 'Missing ' + file);
  }
  assert.ok(![...included].some(file => /^(test|node_modules|src)\//.test(file)));
  await writeFile(join(root, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  await run(
    'npm',
    ['install', '--no-fund', '--no-audit', '--ignore-scripts', '--prefer-offline', join(root, info.filename)],
    { cwd: root },
  );
  for (const name of Object.keys(pkg.bin)) {
    const bin = join(root, 'node_modules/.bin', name);
    assert.equal((await run(bin, ['--version'], { cwd: root })).stdout.trim(), name + ' ' + pkg.version);
    assert.ok((await run(bin, ['--help'], { cwd: root })).stdout.includes('Usage: ' + name));
  }
  const example = `
    import { startContainerd, type ContainerdServer } from 'containerd-typescript';
    import { ContainerdClient, type Request, type Response } from 'containerd-typescript/client';
    import assert from 'node:assert/strict';
    const address = process.cwd() + '/app.sock';
    await using server: ContainerdServer = await startContainerd({ root: process.cwd() + '/data', address, runtime: false });
    using client = new ContainerdClient({ address, timeoutMs: 10000 });
    const input: Request<'Namespaces.Create'> = { namespace: { name: 'smoke' } };
    const result: Response<'Namespaces.Create'> = await client.unary('Namespaces.Create', input);
    assert.equal(result.namespace?.name, 'smoke');
    for await (const batch of client.stream('Content.List', {})) {
      const id: string | undefined = batch.info[0]?.digest;
      assert.ok(id);
      // @ts-expect-error The stream yields typed content records.
      batch.missingField;
    }
    if (false) {
      // @ts-expect-error Streaming calls have a separate transport.
      await client.unary('Content.Read', {});
      // @ts-expect-error Container IDs are strings.
      await client.unary('Containers.Get', { id: 1 });
    }
  `;
  await writeFile(join(root, 'example.ts'), example);
  await run(
    resolve('node_modules/.bin/tsc'),
    ['--target', 'ES2022', '--module', 'NodeNext', '--types', 'node', '--strict', 'example.ts'],
    { cwd: root },
  );
  await run(process.execPath, ['example.js'], { cwd: root });
  console.log(
    'Verified',
    info.filename,
    'with',
    included.size,
    'files and',
    Object.keys(pkg.bin).length,
    'commands',
  );
} catch (error) {
  if (error.stdout) console.error(error.stdout);
  throw error;
} finally {
  await rm(root, { recursive: true, force: true });
}
