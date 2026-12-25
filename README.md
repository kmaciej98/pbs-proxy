# pbs-proxy

A small service that speaks the Proxmox Backup Server protocol and stores the
backups on any SFTP server.

> **Unofficial project.** Not affiliated with, endorsed by or supported by
> Proxmox Server Solutions GmbH.

> **Status: early experiment.** It cannot store backups yet. Do not use it.

## Goals

- Works as a regular `pbs` storage in Proxmox VE, without a real Proxmox Backup
  Server and without mounting anything on the host.
- An unreachable SFTP server fails the backup; it never hangs Proxmox VE.
- Backups are encrypted by Proxmox VE before they reach the proxy.
- Chunks are streamed to the SFTP server and never stored locally.

## Development

Requires Docker with the Compose plugin:

```bash
scripts/test.sh
```
