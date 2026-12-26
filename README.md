# pbs-proxy

A small service that speaks the Proxmox Backup Server protocol and stores the
backups on any SFTP server.

> **Unofficial project.** Not affiliated with, endorsed by or supported by
> Proxmox Server Solutions GmbH.

> **Status: early development.** Full and incremental backups and restores of VMs
> and containers work in tests, as do notes, protection and retention. Restoring
> single files and freeing space do not work yet. Do not rely on it, and keep
> your regular backups.

## Goals

- Works as a regular `pbs` storage in Proxmox VE, without a real Proxmox Backup
  Server and without mounting anything on the host.
- An unreachable SFTP server fails the backup; it never hangs Proxmox VE.
- Backups are encrypted by Proxmox VE before they reach the proxy.
- Chunks are streamed to the SFTP server and never stored locally.

## Setup

Requires Docker with the Compose plugin and an SFTP account that accepts an SSH
key.

1. Create the configuration and the secrets. The container runs as user 65532,
   which must be able to read them.

   ```bash
   cp config.example.toml config.toml
   mkdir secrets
   ssh-keygen -t ed25519 -N "" -C pbs-proxy -f secrets/ssh_key
   openssl rand -hex 24 > secrets/login_password
   chown -R 65532:65532 secrets && chmod 700 secrets
   ```

2. Add `secrets/ssh_key.pub` to the SFTP account and fill in `config.toml`.
   The host key is mandatory; compare it with what your provider publishes.

3. Start the proxy and print the fingerprint of its certificate.

   ```bash
   docker compose up -d --build
   docker compose exec pbs-proxy /usr/local/bin/pbs-proxy fingerprint
   docker compose logs
   ```

4. In Proxmox VE, add a storage of the type *Proxmox Backup Server* with the
   user, password, datastore and fingerprint from above. Create an encryption
   key in the same dialog and **keep a copy of it somewhere else**.

Turn on *fleecing* in the backup job. Without it, writes of the running VM have
to wait for the SFTP server.

### Encryption

Proxmox VE encrypts the backups; the proxy never sees the key and refuses
unencrypted backups by default. What stays readable on the SFTP server are VM
numbers, dates, sizes, file names and notes. **Without the key, nothing can be
restored.**

### Incremental backups

Only data that the previous backup of the same machine does not have is sent.
While a VM keeps running, Proxmox VE even knows what was written since the last
backup and reads nothing else. After a restart of the VM, a failed backup or the
deletion of the last one, it reads the whole disk once, but still sends only the
changes. Each backup is complete: deleting older ones does not affect it.

### Deleting and retention

Retention rules of Proxmox VE (*keep-last* and so on) are applied by the proxy,
in its own time zone. Set `TZ`, for example `TZ=Europe/Berlin` in the file `.env`
next to `compose.yaml`; the default is UTC. Protected backups and those being
restored are never deleted.

Deleting a backup does not free any space yet: its chunks may belong to other
backups, and removing unused ones is not implemented.

### If the SFTP server is away

Lists and status keep working from a local index. New backups and changes fail
within seconds, running ones after 30 seconds without a response. The proxy
reconnects by itself.

### Messages that block backups

- *another installation of pbs-proxy uses this repository*: only one proxy may
  write to a repository. If the other one is gone for good, delete the file
  `.proxy/lock` in the repository.
- *the repository and the local index do not match*, *the local index knows
  nothing about*: the data directory or the SFTP side was replaced or restored
  from an older copy. Rebuilding the index is not implemented yet; use another
  `sftp.path` for now.

### Limits

Disk images up to 8 TiB, containers up to about 6 TiB. The proxy trusts that the SFTP server keeps what it has
confirmed; checking all stored chunks is not implemented yet.

## Development

Requires Docker with the Compose plugin:

```bash
scripts/test.sh
```

It runs the unit tests, integration tests against two different SFTP servers
with simulated outages, and backups with the official `proxmox-backup-client` and
with QEMU of Proxmox VE. The test images take about 2.5 GB.
