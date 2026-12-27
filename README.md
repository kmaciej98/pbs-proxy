# pbs-proxy

A small service that speaks the Proxmox Backup Server protocol and stores the
backups on any SFTP server.

> **Unofficial project.** Not affiliated with, endorsed by or supported by
> Proxmox Server Solutions GmbH.

> **Status: early development.** It has all the features described here, but little
> practical experience. Do not rely on it alone, and keep your regular backups.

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
   cp config.example.yaml config.yaml
   mkdir secrets
   ssh-keygen -t ed25519 -N "" -C pbs-proxy -f secrets/ssh_key
   openssl rand -hex 24 > secrets/login_password
   cat secrets/ssh_key.pub secrets/login_password
   sudo chown -R 65532:65532 secrets && sudo chmod 700 secrets
   ```

2. Add the public key to the SFTP account and fill in `config.yaml`.
   The host key is mandatory; compare it with what your provider publishes.

3. Start the proxy and print the fingerprint of its certificate.

   ```bash
   docker compose up -d --build
   docker compose exec pbs-proxy pbs-proxy fingerprint
   docker compose logs
   ```

4. In Proxmox VE, add a storage of the type *Proxmox Backup Server*. The server is
   the address of the Docker host, which must be reachable on port 8007. Enter the
   user, password, datastore and fingerprint from above. Create an encryption
   key in the same dialog and **keep a copy of it somewhere else**.

5. Keep a copy of `config.yaml`, `.env` and `secrets` somewhere else, too. With
   them and the encryption key everything can be set up again, see
   [After losing the server](#after-losing-the-server).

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

### Restoring single files

*File Restore* in Proxmox VE works for containers and for disks of VMs. For a disk,
Proxmox VE starts a small VM that reads only what is needed, so the first list
takes a while. That VM stays for ten minutes after the last access. Until then the
backup cannot be deleted, and retention keeps it.

### Deleting and retention

Retention rules of Proxmox VE (*keep-last* and so on) are applied by the proxy,
in its own time zone. Set `TZ`, for example `TZ=Europe/Berlin` in the file `.env`
next to `compose.yaml`; the default is UTC. Protected backups and those being
restored are never deleted.

Deleting a backup does not free any space at once, because other backups may use
the same chunks.

### Freeing space

```bash
docker compose exec pbs-proxy pbs-proxy gc
docker compose exec pbs-proxy pbs-proxy gc --delete
```

The first command only shows how much no backup needs any more, the second one
deletes it. It reads the indexes of all backups from the SFTP server. If a single
one cannot be read, it deletes nothing. Chunks younger than 24 hours always stay.

Nothing does this by itself. To run it regularly, use cron on the Docker host at
a time without backups, with `docker compose exec -T`.

### Checking the stored data

```bash
docker compose exec pbs-proxy pbs-proxy check
docker compose exec pbs-proxy pbs-proxy check --read-data
```

`check` compares the files on the SFTP server with what the backups need. With
`--read-data` it also downloads and checks everything. Without the key it can only
tell whether encrypted data was damaged by accident, so **restore a backup from
time to time**. If chunks are missing or damaged, the next backup sends them again
as long as the machine still has the same data. That also repairs older backups.

`gc`, `check` and `reindex` fail if a backup is running. If one starts later, they
stop and leave everything in order; just start them again. They also stop if you
close them. Their exit code is not 0 if anything is wrong. `check --read-data`
starts from the beginning each time, so with much data or a slow connection it may
never get to the end between two backups.

### If the SFTP server is away

Lists and status keep working from a local index. New backups and changes fail
within seconds, running ones after 30 seconds without a response. The proxy
reconnects by itself.

### Messages that block backups

- *another installation of pbs-proxy uses this repository*: only one proxy may
  write to a repository. If the other one is gone for good, run
  `pbs-proxy reindex --take-over`, see below.
- *the repository and the local index do not match*, *the local index knows
  nothing about*: the data directory or the SFTP side was replaced or restored
  from an older copy. If this is the right repository, run `pbs-proxy reindex`.

### After losing the server

Everything that matters is on the SFTP server. To continue on a new machine:

1. Set up the proxy as above, with your old `config.yaml`, `.env` and `secrets`.
   With a new SSH key, add that to the SFTP account.
2. Rebuild the local index. This only reads the backups. `--take-over` replaces the
   lock of the old installation, **which must never run again** with its old data.

   ```bash
   docker compose up -d --build --wait
   docker compose exec pbs-proxy pbs-proxy reindex --take-over
   docker compose exec pbs-proxy pbs-proxy check
   docker compose exec pbs-proxy pbs-proxy fingerprint
   ```

3. In Proxmox VE, enter the new fingerprint, and the encryption key if the host is
   new as well. Restore a backup to see that it works.

The same helps if only the data volume is lost or was restored from an older copy.
If the lock is still yours, leave out `--take-over`. If the proxy does not start
because `index.db` is damaged, remove the data volume with `docker compose down -v`
and follow the same steps.

### Moving to a real Proxmox Backup Server

The repository has the layout of a datastore. Create an empty datastore on a disk of
the server and stop the proxy. Then copy everything except `.proxy` from the
repository into the directory of the datastore, for example with `sftp`, and check
it:

```bash
chown -R backup:backup /mnt/datastore/backup
proxmox-backup-manager verify backup
```

The backups belong to the user that the proxy was configured with. Create the same
one on the server, or change the owner of the backup groups there.

### Limits

Disk images up to 8 TiB, containers up to about 6 TiB. The memory limit in
`compose.yaml` is meant for machines of up to about 3 TiB; raise `mem_limit` and
`memswap_limit` to 512m for larger ones. The proxy trusts that the
SFTP server keeps what it has confirmed. Only `check` finds out if it does not.

## Development

Requires Docker with the Compose plugin:

```bash
scripts/test.sh
```

It runs the unit tests, integration tests against two different SFTP servers
with simulated outages, and backups and restores with the official
`proxmox-backup-client`, `proxmox-file-restore` and QEMU of Proxmox VE. A real
Proxmox Backup Server then gets a copy of the stored data and has to verify and
restore it. The test images take about 3 GB. The small VM for restoring files from
disks needs KVM and is not tested.
