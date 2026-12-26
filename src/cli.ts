import { createRequire } from 'node:module';
import { basename } from 'node:path';

export function commandName(name: 'containerd' | 'ctr'): string {
  const invoked = basename(process.argv[1] ?? '');
  return invoked === name + '-ts' || invoked === name + '-typescript' ? invoked : name;
}

export function printVersion(name: string): void {
  const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
  console.log(`${name} ${version}`);
}

export function reportError(name: string, error: unknown): void {
  const message = error instanceof Error ? error.message : String(error);
  const usage = error instanceof Error && 'code' in error && String(error.code).startsWith('ERR_PARSE_ARGS_');
  if (usage) {
    console.error(`${name}: ${message.split('. To specify a positional argument')[0]}\nRun ${name} --help for usage.`);
  } else {
    console.error(`${name}: ${message}`);
  }
  process.exitCode = 1;
}
