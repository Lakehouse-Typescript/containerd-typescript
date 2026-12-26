import { createConnection } from 'node:net';
import { lstat, unlink } from 'node:fs/promises';
import { once } from 'node:events';
import { status } from '@grpc/grpc-js';
import { check } from './common.js';

export async function prepareSocket(path: string) {
  const before = await lstat(path).catch(error => {
    if (error.code !== 'ENOENT') throw error;
  });
  if (!before) return;
  check(before.isSocket(), 'Address is an existing file: ' + path, status.ALREADY_EXISTS);
  const test = createConnection(path);
  try {
    await once(test, 'connect', { signal: AbortSignal.timeout(2000) });
    throw new Error('Socket is in use: ' + path);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ECONNREFUSED') throw error;
  } finally {
    test.destroy();
  }
  // A daemon killed before shutdown can leave its unbound socket on disk.
  const after = await lstat(path);
  check(after.isSocket() && before.ino === after.ino && before.dev === after.dev, 'Socket changed during startup');
  await unlink(path);
}
