#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { link, mkdtemp, readFile, rm } from 'node:fs/promises';
import { createWriteStream, createReadStream } from 'node:fs';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { tmpdir } from 'node:os';
import { pipeline } from 'node:stream/promises';
import { once } from 'node:events';
import { commandName, printVersion, reportError } from './cli.js';

const cli = commandName('ctr');
const commands = [
  'version',
  'health',
  'plugins list',
  'events [FILTER...]',
  'namespaces list | create NAME [KEY=VALUE...] | info NAME | remove NAME',
  'leases list | create ID | resources ID | remove ID',
  'containers list | info ID | create --config FILE ID | remove ID',
  'tasks list | info ID | start ID | wait ID | kill ID [SIGNAL] | remove ID',
  'run IMAGE ID [-- COMMAND ARG...] | run --config FILE ID',
  'content list | info DIGEST | get DIGEST | ingest REF [FILE] | remove DIGEST',
  'images list | info NAME | import TAR [--no-unpack] | export TAR NAME...',
  'images pull REF [--no-unpack] | push REF [LOCAL] [--plain-http]',
  'images tag SOURCE TARGET | unpack NAME | remove NAME',
  'snapshots list | prepare KEY [PARENT] | view KEY PARENT | commit NAME KEY',
  'snapshots info KEY | usage KEY | mounts KEY | remove KEY',
];

function help(group?: string) {
  const matches = group ? commands.filter(line => line.split(' ')[0] === group) : commands;
  if (!matches.length) throw new Error(`Unknown command "${group}". Run ${cli} --help for usage.`);
  const usage = group ? matches.map(line => `  ${cli} ${line}`).join('\n') : matches.map(line => '  ' + line).join('\n');
  console.log(`Usage: ${cli} [options] ${group ?? 'COMMAND'} [arguments]

Commands:
${usage}

Options:
  -a, --address SOCKET    Connect to the daemon socket
  -n, --namespace NAME    Choose the containerd namespace
  --timeout MS            Set the request timeout in milliseconds
  -q, --quiet             Print one key per line for lists
  -h, --help              Show this help
  -v, --version           Print the local client version`);
  if (!group || group === 'images') console.log(`
Image options:
  --base-name PREFIX      Set the import name prefix
  --index-name NAME       Name the imported index
  --no-unpack             Skip unpacking on import or pull
  --plain-http            Use HTTP for registry transfers
  --snapshotter NAME      Choose a snapshotter (default native)

Use - for an archive on stdin or stdout.`);
  if (!group) console.log(`
Examples:
  ${cli} --address "$PWD/demo.sock" health
  ${cli} --namespace default images list`);
  if (!group || group === 'version') console.log(`\nUse ${cli} version to query the daemon version.`);
}

function required(arg: string | undefined, what: string) {
  if (!arg) throw new Error(`Expected ${what}. Run ${cli} --help for usage.`);
  return arg;
}
function print(value: unknown) { console.log(JSON.stringify(value, null, 2)); }
async function output(bytes: AsyncIterable<Buffer>) {
  for await (const chunk of bytes) if (!process.stdout.write(chunk)) await once(process.stdout, 'drain');
}
async function* input(file?: string) {
  yield* file && file !== '-' ? createReadStream(file) : process.stdin;
}
async function saveArchive(file: string, archive: AsyncIterable<Buffer>) {
  if (file === '-') return output(archive);
  const dir = await mkdtemp(join(dirname(file), '.ctr-export-'));
  try {
    const temp = join(dir, 'archive');
    await pipeline(archive, createWriteStream(temp, { flags: 'wx' }));
    // Publish only complete archives and preserve any existing destination.
    await link(temp, file);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
async function main() {
  const { values: flags, positionals } = parseArgs({ allowPositionals: true, options: {
    address: { type: 'string', short: 'a' }, namespace: { type: 'string', short: 'n' },
    version: { type: 'boolean', short: 'v' },
    timeout: { type: 'string' }, config: { type: 'string', short: 'c' }, help: { type: 'boolean', short: 'h' },
    quiet: { type: 'boolean', short: 'q' }, snapshotter: { type: 'string', default: 'native' },
    'plain-http': { type: 'boolean' }, 'no-unpack': { type: 'boolean' }, 'index-name': { type: 'string' }, 'base-name': { type: 'string' },
  } });
  if (flags.version) return printVersion(cli);
  const aliases: Record<string, string> = { ns: 'namespaces', i: 'images', c: 'containers', t: 'tasks',
    s: 'snapshots', ls: 'list', rm: 'remove', delete: 'remove', inspect: 'info' };
  const topic = positionals[0] === 'help' ? positionals[1] : positionals[0];
  const group = topic && Object.hasOwn(aliases, topic) ? aliases[topic] : topic;
  if (!group || flags.help || positionals[0] === 'help') return help(group);
  const sub = positionals[1] ?? '';
  const args = positionals.slice(2);
  const verb = aliases[sub] ?? sub;
  const key = () => required(args[0], 'resource name');
  const snap = { snapshotter: flags.snapshotter };
  const timeoutMs = flags.timeout ? Number(flags.timeout) : undefined;
  if (timeoutMs !== undefined && (!Number.isFinite(timeoutMs) || timeoutMs <= 0)) throw new Error('Use a positive timeout in milliseconds');
  const { ContainerdClient, importImages, exportImages, pullImage, pushImage, unpackImage, unpack, runContainer, runImage, ociSpec } = await import('./client.js');
  const client = new ContainerdClient({ address: flags.address, namespace: flags.namespace, timeoutMs });
  const list = <T>(rows: T[], id: (row: T) => string) => {
    if (flags.quiet) for (const row of rows) console.log(id(row));
    else print(rows);
  };
  const config = async () => JSON.parse(await readFile(required(flags.config, '--config FILE'), 'utf8'));
  try {
    switch (group) {
      case 'version': return print(await client.version());
      case 'health': return print(await client.unary('Health.Check', {}));
      case 'plugins': return list((await client.unary('Introspection.Plugins', { filters: args })).plugins, p => p.type + '.' + p.id);
      case 'events': {
        const filters = positionals.slice(1);
        const ns = 'namespace==' + JSON.stringify(client.namespace);
        const stream = client.stream('Events.Subscribe', { filters: filters.length ? filters.map(f => ns + ',' + f) : [ns] });
        for await (const event of stream) {
          let data;
          try { data = event.event && unpack(event.event); } catch { data = event.event; }
          console.log(JSON.stringify({ ...event, event: data }));
        }
        return;
      }
      case 'run': {
        const id = required(flags.config ? sub : args[0], 'container ID');
        const dir = await mkdtemp(join(tmpdir(), 'ctr-output-'));
        const file = join(dir, 'log');
        const uri = pathToFileURL(file).href;
        const controller = new AbortController();
        const abort = () => controller.abort();
        process.on('SIGINT', abort);
        process.on('SIGTERM', abort);
        try {
          const settings = { id, stdout: uri, stderr: uri, signal: controller.signal };
          const result = flags.config ? await runContainer(client, { ...settings, spec: await config() })
            : await runImage(client, { ...settings, ...snap, image: sub, args: args.slice(1) });
          await output(createReadStream(file));
          process.exitCode = result.exitStatus;
          return;
        } finally {
          process.off('SIGINT', abort);
          process.off('SIGTERM', abort);
          await rm(dir, { recursive: true, force: true });
        }
      }
    }
    switch (group + ' ' + verb) {
      case 'namespaces list': return list((await client.unary('Namespaces.List', { filter: args.join(',') })).namespaces, r => r.name);
      case 'namespaces info': return print((await client.unary('Namespaces.Get', { name: key() })).namespace);
      case 'namespaces create': {
        const labels = Object.fromEntries(args.slice(1).map(s => {
          const split = s.indexOf('=');
          if (split < 1) throw new Error('Expected KEY=VALUE');
          return [s.slice(0, split), s.slice(split + 1)];
        }));
        return print((await client.unary('Namespaces.Create', { namespace: { name: key(), labels } })).namespace);
      }
      case 'namespaces remove': await client.unary('Namespaces.Delete', { name: key() }); return;
      case 'leases list': return list((await client.unary('Leases.List', { filters: args })).leases, r => r.id);
      case 'leases create': return print((await client.unary('Leases.Create', { id: key() })).lease);
      case 'leases resources': return print((await client.unary('Leases.ListResources', { id: key() })).resources);
      case 'leases remove': await client.unary('Leases.Delete', { id: key() }); return;
      case 'containers list': return list(await client.listContainers(args), r => r.id);
      case 'containers info': {
        const { container } = await client.unary('Containers.Get', { id: key() });
        return print({ ...container, spec: container?.spec && unpack(container.spec) });
      }
      case 'containers create': await client.unary('Containers.Create', { container: { id: key(), runtime: { name: 'io.containerd.runc.v2' }, spec: ociSpec(await config()) } }); return;
      case 'containers remove': await client.unary('Containers.Delete', { id: key() }); return;
      case 'tasks list': return list((await client.unary('Tasks.List', { filter: args.join(',') })).tasks, r => r.id);
      case 'tasks info': return print((await client.unary('Tasks.Get', { containerId: key() })).process);
      case 'tasks start': {
        const containerId = key();
        await client.unary('Tasks.Create', { containerId });
        return print(await client.unary('Tasks.Start', { containerId }));
      }
      case 'tasks wait': return print(await client.unary('Tasks.Wait', { containerId: key() }));
      case 'tasks kill': {
        const signal = Number(args[1] ?? 15);
        if (!Number.isInteger(signal) || signal < 1 || signal > 64) throw new Error('Expected a signal number between 1 and 64');
        await client.unary('Tasks.Kill', { containerId: key(), signal }); return;
      }
      case 'tasks remove': return print(await client.unary('Tasks.Delete', { containerId: key() }));
      case 'content list': {
        const rows = [];
        for await (const batch of client.stream('Content.List', { filters: args })) rows.push(...batch.info);
        return list(rows, r => r.digest);
      }
      case 'content info': return print((await client.unary('Content.Info', { digest: key() })).info);
      case 'content ingest': {
        const result = await client.writeBlob(input(args[1]), { ref: key() });
        return console.log(result.digest);
      }
      case 'content get': return await output(client.readBlob(key()));
      case 'content remove': await client.unary('Content.Delete', { digest: key() }); return;
      case 'images list': return list(await client.listImages(args), r => r.name);
      case 'images info': return print((await client.unary('Images.Get', { name: key() })).image);
      case 'images pull': return print(await client.withLease(opts => pullImage(client, key(), { ...opts, ...snap,
        plainHTTP: flags['plain-http'], unpack: !flags['no-unpack'] })));
      case 'images push': return console.log(await pushImage(client, key(), { name: args[1], plainHTTP: flags['plain-http'] }));
      case 'images import': {
        const source = input(key());
        const names = await client.withLease(opts => importImages(client, source, { ...opts, ...snap,
          unpack: !flags['no-unpack'], prefix: flags['base-name'], indexName: flags['index-name'] }));
        return list(names, name => name);
      }
      case 'images export': {
        return await saveArchive(key(), exportImages(client, args.slice(1)));
      }
      case 'images unpack': return console.log(await unpackImage(client, key(), snap));
      case 'images tag': {
        const { image } = await client.unary('Images.Get', { name: key() });
        await client.unary('Images.Create', { image: { ...image, name: required(args[1], 'target name') } }); return;
      }
      case 'images remove': await client.unary('Images.Delete', { name: key() }); return;
      case 'snapshots list': {
        const rows = [];
        for await (const batch of client.stream('Snapshots.List', { ...snap, filters: args })) rows.push(...batch.info);
        return list(rows, r => r.name);
      }
      case 'snapshots info': return print((await client.unary('Snapshots.Stat', { ...snap, key: key() })).info);
      case 'snapshots usage': return print(await client.unary('Snapshots.Usage', { ...snap, key: key() }));
      case 'snapshots mounts': return print((await client.unary('Snapshots.Mounts', { ...snap, key: key() })).mounts);
      case 'snapshots prepare': case 'snapshots view':
        return print((await client.unary(verb === 'view' ? 'Snapshots.View' : 'Snapshots.Prepare', { ...snap, key: key(), parent: args[1] })).mounts);
      case 'snapshots commit': await client.unary('Snapshots.Commit', { ...snap, name: key(), key: required(args[1], 'active snapshot') }); return;
      case 'snapshots remove': await client.unary('Snapshots.Remove', { ...snap, key: key() }); return;
      default: throw new Error(`Unknown command ${JSON.stringify([group, sub].filter(Boolean).join(' '))}. Run ${cli} --help for usage.`);
    }
  } finally { client.close(); }
}
main().catch(error => reportError(cli, error));
