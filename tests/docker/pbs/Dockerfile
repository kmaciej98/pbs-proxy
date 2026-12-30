# SPDX-License-Identifier: Apache-2.0

# A real Proxmox Backup Server, to prove that it can use the stored data. Takes
# about 430 MB.
FROM debian:trixie-slim
ADD https://enterprise.proxmox.com/debian/proxmox-archive-keyring-trixie.gpg /usr/share/keyrings/proxmox.gpg
RUN chmod 644 /usr/share/keyrings/proxmox.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/proxmox.gpg] http://download.proxmox.com/debian/pbs trixie pbs-no-subscription" \
        > /etc/apt/sources.list.d/pbs.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends proxmox-backup-server \
    && rm -rf /var/lib/apt/lists/*
COPY start.sh /start.sh
CMD ["/bin/bash", "/start.sh"]
