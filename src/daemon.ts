#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { join, resolve } from 'node:path';
import { homedir } from 'node:os';
import { commandName, printVersion, reportError } from './cli.js';

const cli = commandName('containerd');
const help = `Usage: ${cli} [options]

Start the containerd service.

Options:
  -a, --address PATH  Listen on a Unix socket (or set CONTAINERD_ADDRESS)
  --root DIR          Store persistent data here
  --state DIR         Store runtime state here
  --metadata-only     Serve metadata without starting a runtime
  --debug             Print diagnostic messages to stderr
  -h, --help          Show this help
  -v, --version       Print the installed version

Example:
  ${cli} --metadata-only --root ./demo-data --address "$PWD/demo.sock"`;

async function run() {
  const { values } = parseArgs({ options: {
    address: { type: 'string', short: 'a' }, root: { type: 'string' }, state: { type: 'string' },
    debug: { type: 'boolean' }, 'metadata-only': { type: 'boolean' },
    version: { type: 'boolean', short: 'v' }, help: { type: 'boolean', short: 'h' },
  } });
  if (values.help) return console.log(help);
  if (values.version) return printVersion(cli);
  const root = values.root ?? join(process.env.XDG_DATA_HOME ?? join(homedir(), '.local/share'), 'containerd-typescript');
  const state = values.state ?? join(root, 'state');
  const address = values.address ?? process.env.CONTAINERD_ADDRESS ?? resolve(state, 'containerd.sock');
  const { startContainerd } = await import('./server.js');
  const server = await startContainerd({ root, state, address, runtime: !values['metadata-only'],
    debug: values.debug ? message => console.error(message) : undefined });
  console.error(cli + ' listening on ' + server.address);
  const stop = () => { void server.close().catch(err => { console.error(err); process.exitCode = 1; }); };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}
run().catch(error => reportError(cli, error));
