# SPDX-License-Identifier: Apache-2.0

# Both services, without systemd.
set -e
services=/usr/lib/x86_64-linux-gnu/proxmox-backup
install -d -o backup -g backup /run/proxmox-backup
"$services/proxmox-backup-api" &
sleep 3
exec setpriv --reuid backup --regid backup --init-groups "$services/proxmox-backup-proxy"
