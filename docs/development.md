# Development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Run `npm ci` from the checkout. The package uses strict TypeScript with
NodeNext resolution and native ECMAScript modules.

| Command | Coverage |
| --- | --- |
| `npm run typecheck` | Public and internal types, unused imports and parameters |
| `npm test` | Isolated daemon, client, persistence, leases, content, native snapshots, layers, archives and loopback registry |
| `npm run coverage` | Local Node test coverage for the default suite |
| `npm run test:interop` | Go ctr in both transfer modes, Go daemon, Linux runtime, task restart, exec, temporary mounts and registry transfer |
| `npm run test:package` | Clean tarball installation, six command names, public declarations and an embedded client example |
| `npm run generate` | Regenerate `src/api.ts` from the packaged protocol files |

The default suite uses temporary directories, Unix sockets, GNU coreutils,
tar and loopback HTTP. Node 22.15 prints an experimental warning for its
built-in SQLite module. The interoperability suite additionally uses
`unshare`, `mount`, `umount`, static BusyBox, containerd 2.4, its runtime-v2 shim and
`runc`. It starts a separate daemon and mounts a private runtime directory
inside user, mount and PID namespaces. Set `CTR_BINARY`, `CONTAINERD_BINARY`
or `BUSYBOX_PATH` to select tools outside `/usr/bin`. The package smoke
check uses npm's cache and configured registry.

## Protocol sources

The checkout vendors the upstream API v1.12.0 proto files from
`github.com/containerd/containerd/api`. See [third-party notices](../THIRD_PARTY_NOTICES)
for provenance. The runtime and generator share one schema loader.
After changing the definitions, run `npm run generate`, inspect the public
signature changes, and repeat the build and interoperability suite.
