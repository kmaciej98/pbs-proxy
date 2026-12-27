# SPDX-License-Identifier: Apache-2.0

# The official proxmox-backup-client on plain Debian.
FROM debian:trixie-slim
ADD https://enterprise.proxmox.com/debian/proxmox-archive-keyring-trixie.gpg /usr/share/keyrings/proxmox.gpg
RUN chmod 644 /usr/share/keyrings/proxmox.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/proxmox.gpg] http://download.proxmox.com/debian/pbs-client trixie main" \
        > /etc/apt/sources.list.d/pbs-client.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends jq proxmox-backup-client \
    && rm -rf /var/lib/apt/lists/*
