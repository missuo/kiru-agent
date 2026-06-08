# kiru-agent

Lightweight, snell-only node agent for the [Kiru](https://github.com/missuo/Kiru)
panel. It runs OpenSnell's multi-user server, pulls its user list / config from
the panel, meters per-user traffic, and reports it back.

Public binaries are published to **Releases** so the panel's `install.sh` can
download them anonymously; the Kiru panel itself stays private.

## Install (managed by the panel)

In the Kiru panel, open a node → **Install**, and paste the generated command
on a fresh server (Linux + systemd, as root):

```sh
bash <(curl -Ls https://<panel>/install.sh) \
  --api-host https://<panel> --node-id <N> --token <NODE_TOKEN>
```

It downloads the matching binary from this repo's Releases, writes
`/etc/kiru/config.json`, installs a `kiru-agent` systemd service, and starts it.

## Build from source

```sh
go build -o kiru-agent .
```

Requires Go 1.24+. Depends on `github.com/missuo/opensnell`.

## License

GPL-3.0
