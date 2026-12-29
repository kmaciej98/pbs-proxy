<p align="center">
  <img src="assets/icon.svg" width="128" height="128" alt="pbs-proxy icon">
</p>

<h1 align="center">pbs-proxy</h1>

<p align="center">
  <b>Backups of Proxmox VE on any SFTP server, without a Proxmox Backup Server.</b>
</p>

<p align="center">
  <img alt="Proxmox VE 9" src="https://img.shields.io/badge/for%20Proxmox%20VE-9-4338ca">
  <img alt="Docker, linux/amd64" src="https://img.shields.io/badge/Docker-linux%2Famd64-0d9488">
  <img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-4c6ef5">
</p>

<p align="center">
  Made with 🤖 Claude and ☕ coffee
</p>

---

A small service that speaks the protocol of Proxmox Backup Server and stores the
backups on an SFTP server. It is an unofficial project, see [Licence](#licence).

- Works as a regular *Proxmox Backup Server* storage in Proxmox VE. Nothing is
  mounted on the host.
- Incremental backups of VMs and containers, restoring of single files, retention,
  notes and protection
- An unreachable SFTP server fails the backup; it never hangs Proxmox VE.
- Backups are encrypted by Proxmox VE before they reach the proxy.
- The data goes straight to the SFTP server and is never stored locally.
- The data on the SFTP server and your key are all that is needed to restore, with
  this proxy or with a real Proxmox Backup Server.

> [!WARNING]
> **No warranty.** The program is provided as is. The author accepts no liability for
> any malfunction of it or for lost data. You use it at your own risk.

> [!NOTE]
> **How this project is made**
>
> I build this project together with Claude, an AI model. That does not mean it runs
> on autopilot. I set the direction, choose the architecture and make the decisions,
> and I question what Claude proposes until it makes sense to me. The result is
> tested, and goes back to the drawing board if it does not work the way it should.
>
> If you prefer to stay away from software made like this, that is perfectly fine. I
> would rather tell you now than have you find out later.

## Requirements

- Proxmox VE 9
- A machine with Docker and the Compose plugin (`linux/amd64`, 256 MB of memory)
- An SFTP account with an SSH key, a password, or both

## Install

1. Get the two files and create an SSH key. If the SFTP server only takes a
   password, leave out the last two commands.

   ```bash
   mkdir pbs-proxy && cd pbs-proxy
   curl -fLO https://raw.githubusercontent.com/kmaciej98/pbs-proxy/main/compose.yaml
   curl -fL -o config.yaml https://raw.githubusercontent.com/kmaciej98/pbs-proxy/main/config.example.yaml
   chmod 600 config.yaml
   mkdir secrets
   ssh-keygen -t ed25519 -N "" -C pbs-proxy -f secrets/ssh_key
   cat secrets/ssh_key.pub
   ```

2. Add the public key to the SFTP account and fill in `config.yaml`. Under `login`,
   choose a long password; Proxmox VE uses it to log in to the proxy. Under `sftp`,
   set what the server wants: `key_file`, `password` or both. Without a key, remove
   the line `key_file`. The host key is mandatory; compare it with what your
   provider publishes.

   Then hand both over to user 65532, as which the container runs. Later changes to
   `config.yaml` need `sudo`.

   ```bash
   sudo chown -R 65532:65532 config.yaml secrets
   sudo chmod 700 secrets
   ```

3. Start the proxy and print the fingerprint of its certificate.

   ```bash
   docker compose up -d
   docker compose logs
   docker compose exec pbs-proxy pbs-proxy fingerprint
   ```

4. In Proxmox VE, add a storage of the type *Proxmox Backup Server*. The server is
   the address of the Docker host, which must be reachable on port 8007. Enter the
   user, password, datastore and fingerprint from above. Create an encryption
   key in the same dialog and **keep a copy of it somewhere else**.

5. Keep a copy of `config.yaml`, `secrets` and, if you have made one, `.env`
   somewhere else, too. With them and the encryption key everything can be set up
   again, see [After losing the server](#after-losing-the-server).

Turn on *fleecing* in the backup job. Without it, writes of the running VM have
to wait for the SFTP server.

### Changing the password

Change `login.password` in `config.yaml` and restart the proxy while no backup is
running. This also ends all logins with the old password.

```bash
docker compose restart
```

Then enter the new password in Proxmox VE, in the settings of the storage.

### Updating

```bash
docker compose pull
docker compose up -d
```

Do this while no backup is running. The image `latest` is the newest release; to
stay with one version, write its number instead in `compose.yaml`. The versions are
on the [releases](https://github.com/kmaciej98/pbs-proxy/releases) page.

## Use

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
the same chunks. The next `gc` does.

### Freeing space

Every day at 14:00 the proxy deletes what no backup needs any more. Change the time
with `gc` in `config.yaml`, for example `sun 14:00` or `mon,thu 14:00`, or turn it
off with `off`. The time zone is the same as for retention.

Choose a time without backups, which mostly run at night. A backup always goes
first: if one is running or starts meanwhile, or the SFTP server is away, `gc` tries
again every half an hour. If the proxy is restarted meanwhile, it waits for the next
regular time. The log shows that time and the result:

```bash
docker compose logs
```

It reads the indexes of all backups from the SFTP server. If a single one cannot be
read, it deletes nothing. Chunks younger than 24 hours always stay.

You can also start it by hand. The first command only shows how much it would delete:

```bash
docker compose exec pbs-proxy pbs-proxy gc
docker compose exec pbs-proxy pbs-proxy gc --delete
```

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

If started by hand, `gc`, `check` and `reindex` fail while a backup or the regular
`gc` is running. If a backup starts later, they stop and leave everything in order;
just start them again. They also stop if you close them. Their exit code is not 0 if anything is wrong. `check --read-data`
starts from the beginning each time, so with much data or a slow connection it may
never get to the end between two backups.

### If the SFTP server is away

Lists and status keep working from a local index. New backups and changes fail
within seconds, running ones after 30 seconds without a response. The proxy
reconnects by itself.

If the server refuses the login, the proxy waits 15 minutes before it tries again,
because many servers block those who keep trying. After correcting the settings,
restart the proxy with `docker compose restart`.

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
   docker compose up -d --wait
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

## Privacy and security

- Proxmox VE encrypts the backups; the proxy never sees the key and refuses
  unencrypted backups by default. **Without the key, nothing can be restored.**
- What stays readable on the SFTP server are VM numbers, dates, sizes, file names
  and notes.
- Whoever can write to the SFTP account can delete or damage the backups. The same
  goes for the password of the proxy. Use an account of its own for the backups, and
  snapshots of the SFTP server if there are any.
- Proxmox VE recognizes the proxy by the fingerprint of its certificate, and the
  proxy recognizes the SFTP server by its host key.
- Do not open port 8007 to the internet.
- The container runs without root rights and with a read-only file system.
- The program collects nothing and talks to nobody but Proxmox VE and the SFTP server.
- The published image is built by GitHub Actions. This shows from which commit:
  `gh attestation verify oci://ghcr.io/kmaciej98/pbs-proxy:latest --repo kmaciej98/pbs-proxy`

Please report problems as described in [SECURITY.md](SECURITY.md).

## Build

```bash
docker build -t ghcr.io/kmaciej98/pbs-proxy:latest .
```

The result is a development build with the version 0.0.0, under the name that
`compose.yaml` uses. `--build-arg VERSION=1.2.3` builds a numbered version.

All tests run in Docker as well:

```bash
sudo scripts/test.sh
```

This runs the unit tests, integration tests against two different SFTP servers
with simulated outages, and backups and restores with the official
`proxmox-backup-client`, `proxmox-file-restore` and QEMU of Proxmox VE. A real
Proxmox Backup Server then gets a copy of the stored data and has to verify and
restore it. The test images take about 3 GB. The small VM for restoring files from
disks needs KVM and is not tested.

### Releases and versions

The version is never written into the code: the files in the repository say 0.0.0,
and the build sets the real one.

1. On GitHub, create a release with a new tag `X.Y.Z` (for example `1.0.0`, without a
   `v`) and publish it.
2. The *Release* workflow builds and tests that version and pushes the image to
   `ghcr.io/kmaciej98/pbs-proxy`, as `X.Y.Z` and as `latest`. The `compose.yaml` above
   always uses the newest release.

Every push to `main` and every pull request runs the *CI* workflow.

## Licence

Copyright 2026 kmaciej98

Licensed under the [Apache License 2.0](LICENSE). If you pass the program on, changed
or not, keep the [NOTICE](NOTICE) file with the name of the author. The licences of
the libraries in it are in the image:

```bash
docker compose cp pbs-proxy:/usr/share/doc/pbs-proxy/THIRD-PARTY-LICENSES.txt .
```

This is an unofficial project. It is not affiliated with, endorsed or supported by
Proxmox Server Solutions GmbH. Proxmox is a registered trademark of Proxmox Server
Solutions GmbH.
