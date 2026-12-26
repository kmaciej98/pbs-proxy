# QEMU of Proxmox VE, which has the backup code that VMs use. Takes about 1 GB.
FROM debian:trixie-slim
ADD https://enterprise.proxmox.com/debian/proxmox-archive-keyring-trixie.gpg /usr/share/keyrings/proxmox.gpg
RUN chmod 644 /usr/share/keyrings/proxmox.gpg \
    && printf 'deb [signed-by=/usr/share/keyrings/proxmox.gpg] http://download.proxmox.com/debian/%s\n' \
        'pve trixie pve-no-subscription' 'pbs-client trixie main' \
        > /etc/apt/sources.list.d/proxmox.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        proxmox-backup-client pve-qemu-kvm python3-minimal \
    && rm -rf /var/lib/apt/lists/*
COPY backup.py /usr/local/bin/backup.py
