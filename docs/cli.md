# Command line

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
