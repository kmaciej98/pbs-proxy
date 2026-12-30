#!/bin/bash
# SPDX-License-Identifier: Apache-2.0

# Both services, without systemd.
set -e
services=/usr/lib/x86_64-linux-gnu/proxmox-backup
install -d -o backup -g backup /run/proxmox-backup
"$services/proxmox-backup-api" &
api=$!
# The second one needs what the first one creates on its first start. Wait until it
# is ready, like systemd, and end with its error if it fails.
until : 2>/dev/null > /dev/tcp/127.0.0.1/82; do
    kill -0 "$api"
    sleep 0.2
done
exec setpriv --reuid backup --regid backup --init-groups "$services/proxmox-backup-proxy"
