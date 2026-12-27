# SPDX-License-Identifier: Apache-2.0

# QEMU of Proxmox VE, which has the backup code that VMs use. Takes about 1 GB.
FROM debian:trixie-slim
ADD https://enterprise.proxmox.com/debian/proxmox-archive-keyring-trixie.gpg /usr/share/keyrings/proxmox.gpg
RUN chmod 644 /usr/share/keyrings/proxmox.gpg \
    && printf 'deb [signed-by=/usr/share/keyrings/proxmox.gpg] http://download.proxmox.com/debian/%s\n' \
        'pve trixie pve-no-subscription' 'pbs-client trixie main' \
        > /etc/apt/sources.list.d/proxmox.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        jq proxmox-backup-client proxmox-backup-file-restore pve-qemu-kvm python3 zstd \
    && rm -rf /var/lib/apt/lists/*
COPY backup.py files.sh /usr/local/bin/
