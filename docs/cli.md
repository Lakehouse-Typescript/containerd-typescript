# Command line

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `containerd` to start the daemon and `ctr` to talk to it. The package also
provides `containerd-ts`, `containerd-typescript`, `ctr-ts` and `ctr-typescript`.
Help and usage hints use the name you ran.

For a local metadata session, start the daemon in one terminal.

```sh
containerd --metadata-only --root "$PWD/data" --address "$PWD/containerd.sock"
```

From a second terminal in the same directory, check the client and the running daemon.

```sh
ctr --version
ctr --address "$PWD/containerd.sock" version
ctr --address "$PWD/containerd.sock" namespaces list
```

`ctr --version` reports the installed client version. `ctr version` queries the daemon.
Run `containerd --help` and `ctr --help` for the full option lists.

## Move images between namespaces

Use a fresh output filename in a writable directory. The CLI stages the archive
beside the destination and links it into place after the export completes.
Existing files stay intact. Use `-` to stream an archive through a pipe.

```sh
export CONTAINERD_ADDRESS="$PWD/containerd.sock"
ctr -n demo images export ./backup.tar example.local/busybox:latest
ctr -n copy images import ./backup.tar --no-unpack
ctr -n copy images list --quiet
```

For registry transfers, `--timeout 30000` gives each HTTP request and each
daemon RPC a 30-second deadline.
