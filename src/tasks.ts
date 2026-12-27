import { execFile } from 'node:child_process';
import { join, dirname } from 'node:path';
import { mkdir, mkdtemp, rm, rmdir, writeFile } from 'node:fs/promises';
import { status } from '@grpc/grpc-js';
import type { Store, Tables } from './store.js';
import type { Any, Process, TasksCreateTaskRequest } from './api.js';
import { check, identifier, now, RpcError, type Context, type Handlers } from './common.js';
import { pack } from './protocol.js';
import { encode, decode } from './schema.js';
import { filter } from './filters.js';
import { callShim } from './ttrpc.js';

async function removeBundle(bundle: string) {
  // A busy rootfs can still be a live bind. Never recurse into that mount.
  await rmdir(join(bundle, 'rootfs')).catch(error => {
    if (error.code !== 'ENOENT') throw error;
  });
  await rm(bundle, { recursive: true, force: true });
}

export class Tasks {
  private readonly starting = new Set<string>();
  constructor(
    private readonly db: Store,
    private readonly state: string,
    private readonly address: string,
    private readonly eventPath: string,
    private readonly debug?: (message: string) => void,
  ) {}

  private async launch(ns: string, id: string, bundle: string, socketDir: string, options: Any) {
    const input = encode('containerd.runtime.bootstrap.v1.BootstrapParams', {
      instanceId: id,
      namespace: ns,
      socketDir,
      containerdVersion: 'v2.4.2',
      containerdGrpcAddress: this.address,
      containerdTtrpcAddress: this.eventPath,
      containerdBinary: process.execPath,
      extensions: [{ value: options }],
    });
    const output = await new Promise<Buffer>((resolve, reject) => {
      const proc = execFile(
        'containerd-shim-runc-v2',
        ['-namespace', ns, '-address', this.address, '-id', id, 'start'],
        {
          cwd: bundle,
          timeout: 15000,
          encoding: 'buffer',
          env: {
            ...process.env,
            TTRPC_ADDRESS: this.eventPath,
            GRPC_ADDRESS: this.address,
            NAMESPACE: ns,
            MAX_SHIM_VERSION: '2',
            GOMAXPROCS: '2',
          },
        },
        (error, stdout, stderr) => {
          if (error) reject(new RpcError(status.FAILED_PRECONDITION, stderr.toString().trim() || error.message));
          else resolve(stdout);
        },
      );
      proc.stdin!.on('error', () => {});
      proc.stdin!.end(input);
    });
    const result = decode('containerd.runtime.bootstrap.v1.BootstrapResult', output);
    check(
      result.version === 3 &&
        result.protocol === 'ttrpc' &&
        result.address.startsWith('unix://' + socketDir + '/'),
      'Expected the containerd 2.4 runtime-v2 shim with ttrpc v3',
      status.UNIMPLEMENTED,
    );
    return result.address as string;
  }

  private async create(req: TasksCreateTaskRequest, { ns, signal }: Context) {
    const id = identifier(req.containerId);
    const c = this.db.get(ns, 'container', id);
    check(
      c.runtime?.name === 'io.containerd.runc.v2' && !req.runtimePath && !req.taskApiAddress && !req.checkpoint,
      'Task creation requires the local io.containerd.runc.v2 runtime',
      status.UNIMPLEMENTED,
    );
    check(c.spec?.value?.length, 'Missing OCI spec');
    this.db.available(ns, 'task', id);
    const key = ns + '/' + id;
    check(!this.starting.has(key), 'Task is starting', status.ALREADY_EXISTS);
    const provided = req.options ?? c.runtime.options;
    check(!provided || provided.type_url.endsWith('containerd.runc.v1.Options'), 'Unsupported runtime options');
    const options = pack('containerd.runc.v1.Options', {
      ...(provided ? decode('containerd.runc.v1.Options', provided.value) : {}),
      root: join(this.state, 'runc'),
    });
    const bundle = join(this.state, 'tasks', ns, id);
    this.starting.add(key);
    let address: string | undefined, socketDir: string | undefined;
    let created = false;
    try {
      await mkdir(dirname(bundle), { recursive: true, mode: 0o700 });
      await mkdir(bundle, { mode: 0o700 });
      created = true;
      await mkdir(join(bundle, 'rootfs'));
      await writeFile(join(bundle, 'config.json'), c.spec.value, { mode: 0o600 });
      await writeFile(join(bundle, 'log'), '', { mode: 0o600 });
      // The shim appends a 64-character socket name. Keep the full path inside sun_path.
      socketDir = await mkdtemp(join(Buffer.byteLength(this.state) < 30 ? this.state : '/tmp', 'cts-'));
      signal.throwIfAborted();
      address = await this.launch(ns, id, bundle, socketDir, options);
      signal.throwIfAborted();
      const record = { id, bundle, address, socketDir };
      this.db.get(ns, 'container', id);
      this.db.put(ns, 'task', id, record);
      const response = await callShim(address, ns, 'Create', { ...req, checkpoint: '', bundle, id, options });
      return { containerId: id, pid: response.pid };
    } catch (error) {
      if (address) {
        if (this.db.find(ns, 'task', id)) this.db.remove(ns, 'task', id);
        await callShim(address, ns, 'Shutdown', { id, now: true }).catch(() => {});
      }
      if (socketDir) await rm(socketDir, { recursive: true, force: true });
      if (created) await removeBundle(bundle);
      throw error;
    } finally {
      this.starting.delete(key);
    }
  }

  private async remove(record: Tables['task'], ns: string) {
    const { id, address, bundle, socketDir } = record;
    await callShim(address, ns, 'Shutdown', { id }).catch(err => this.debug?.(err.message));
    this.db.remove(ns, 'task', id);
    await removeBundle(bundle);
    await rm(socketDir, { recursive: true, force: true });
  }

  handlers(): Handlers {
    const ready = (ns: string, id: string) => !this.starting.has(ns + '/' + id);
    const records = (ns: string, filters: string | string[]) =>
      this.db
        .list(ns, 'task')
        .filter(task => ready(ns, task.id))
        .filter(filter(filters));
    const call = (method: string, req: { containerId: string; execId?: string }, ctx: Context) => {
      const id = identifier(req.containerId);
      if (req.execId) identifier(req.execId);
      check(ready(ctx.ns, id), 'Task is starting', status.FAILED_PRECONDITION);
      const task = this.db.get(ctx.ns, 'task', id);
      return callShim(task.address, ctx.ns, method, { ...req, id }, ctx.signal);
    };
    const state = async (req: { containerId: string; execId?: string }, ctx: Context): Promise<Process> => {
      const result = await call('State', req, ctx);
      return { ...result, containerId: req.containerId } as Process;
    };
    return {
      'Tasks.Create': (req, ctx) => this.create(req, ctx),
      'Tasks.Get': async (req, ctx) => ({ process: await state(req, ctx) }),
      'Tasks.List': async (req, ctx) => {
        const tasks = records(ctx.ns, req.filter);
        return { tasks: await Promise.all(tasks.map(({ id }) => state({ containerId: id }, ctx))) };
      },
      'Tasks.Start': (req, ctx) => call('Start', req, ctx),
      'Tasks.Wait': (req, ctx) => call('Wait', req, ctx),
      'Tasks.Kill': (req, ctx) => call('Kill', req, ctx),
      'Tasks.Exec': (req, ctx) => {
        identifier(req.execId);
        check(req.spec, 'Process spec required');
        return call('Exec', req, ctx);
      },
      'Tasks.DeleteProcess': async (req, ctx) => {
        identifier(req.execId);
        return { ...(await call('Delete', req, ctx)), id: req.execId };
      },
      'Tasks.Delete': async (req, ctx) => {
        const task = this.db.get(ctx.ns, 'task', req.containerId);
        const result = await call('Delete', req, ctx);
        await this.remove(task, ctx.ns);
        return { ...result, id: req.containerId };
      },
      'Tasks.Pause': (req, ctx) => call('Pause', req, ctx),
      'Tasks.Resume': (req, ctx) => call('Resume', req, ctx),
      'Tasks.ResizePty': (req, ctx) => call('ResizePty', req, ctx),
      'Tasks.CloseIO': (req, ctx) => call('CloseIO', req, ctx),
      'Tasks.ListPids': (req, ctx) => call('Pids', req, ctx),
      'Tasks.Update': (req, ctx) => call('Update', req, ctx),
      'Tasks.Metrics': async (req, ctx) => {
        return {
          metrics: await Promise.all(
            records(ctx.ns, req.filters).map(async ({ id }) => {
              const { stats } = await call('Stats', { containerId: id }, ctx);
              return { id, data: stats, timestamp: now() };
            }),
          ),
        };
      },
    };
  }
}
