#!/bin/bash
# SPDX-License-Identifier: Apache-2.0

# Restores single files like the web interface of Proxmox VE does. For disks of
# VMs that starts a small VM, which needs KVM. Here only its access to the
# backup is tested, through the same driver of QEMU.
set -euo pipefail
cd "$(mktemp -d)"

key=$PWD/key.json
PBS_PASSWORD=$(cat "$PBS_PASSWORD_FILE")
export PBS_PASSWORD
# As in the API of Proxmox VE.
limit=25

fail() {
    echo "FAILED: $*" >&2
    exit 1
}

# toxiproxy <method> <path> <body>
toxiproxy() {
    python3 - "$@" <<'PY'
import sys, urllib.request
method, path, body = sys.argv[1:]
url = "http://toxiproxy:8474/proxies/openssh" + path
urllib.request.urlopen(urllib.request.Request(url, body.encode(), method=method), timeout=10)
PY
}

# list <snapshot> <path>: prints type and path of all entries.
list() {
    proxmox-file-restore list "$1" "$(printf %s "$2" | base64 -w0)" --base64 1 \
        --keyfile "$key" --output-format json --timeout "$limit" |
        python3 -c '
import base64, json, sys
for entry in json.load(sys.stdin):
    print(entry["type"], base64.b64decode(entry["filepath"]).decode())
' | sort
}

# get <snapshot> <path> <options>
get() {
    local snapshot=$1 path=$2
    shift 2
    proxmox-file-restore extract "$snapshot" "$(printf %s "$path" | base64 -w0)" - \
        --base64 1 --keyfile "$key" "$@"
}

# backup <type> <id> <archive> <options>: sets "snapshot".
backup() {
    local type=$1 id=$2 archive=$3 time
    shift 3
    time=$(date +%s)
    proxmox-backup-client backup "$archive" --backup-type "$type" --backup-id "$id" \
        --backup-time "$time" --keyfile "$key" "$@" 2>/dev/null
    snapshot=$type/$id/$(date -u -d "@$time" +%Y-%m-%dT%H:%M:%SZ)
}

# check_files <snapshot> <archive>
check_files() {
    [ "$(list "$1" /)" = "d /$2" ] || fail "archives: $(list "$1" /)"
    list "$1" "/$2/dir" > listed
    printf '%s\n' "d $2/dir/deep" "f $2/dir/large" "f $2/dir/name with zażółć \$x" > expected
    diff expected listed || fail "wrong list"
    for file in large 'name with zażółć $x' deep/small; do
        get "$1" "/$2/dir/$file" | cmp - "root/dir/$file" || fail "$file differs"
    done
    get "$1" "/$2/dir" > dir.zip
    get "$1" "/$2/dir" --format tar --zstd 1 | python3 -c '
import shutil, subprocess, sys
subprocess.run(["zstd", "-dc"], stdout=open("dir.tar", "wb"), check=True)
shutil.unpack_archive("dir.tar", "from-tar", filter="data")
shutil.unpack_archive("dir.zip", "from-zip")
'
    diff -r root/dir from-tar/dir || fail "tar differs"
    diff -r root/dir from-zip/dir || fail "zip differs"
    rm -r from-tar from-zip dir.zip dir.tar
}

proxmox-backup-client key create "$key" --kdf none
mkdir -p root/dir/deep
cp -r /usr/share/doc root/doc
head -c 30M /dev/urandom > root/dir/large
echo small > root/dir/deep/small
echo name > 'root/dir/name with zażółć $x'
# Data in the first and last of 80 chunks and in some between.
truncate -s 320M disk
for offset in 0 60 100 160 200 316; do
    dd if=/dev/urandom of=disk bs=1M count=4 seek=$offset conv=notrunc status=none
done

echo "containers"
backup ct 140 root.pxar:root
container=$snapshot
check_files "$container" root.pxar.didx
backup ct 141 root.pxar:root --change-detection-mode metadata
check_files "$snapshot" root.mpxar.didx

echo "disks"
backup vm 142 drive-scsi0.img:disk
[ "$(list "$snapshot" /)" = "v /drive-scsi0.img.fidx" ] || fail "disks"
older=$snapshot
sleep 1
backup vm 142 drive-scsi0.img:disk
drive="driver=pbs,repository=$PBS_REPOSITORY,archive=drive-scsi0.img.fidx,keyfile=$key"
qemu-img compare --image-opts "$drive,snapshot=$snapshot" \
    driver=raw,file.driver=file,file.filename=disk || fail "disk differs"

echo "a far away server"
toxiproxy POST /toxics '{"name":"far","type":"latency","stream":"downstream","attributes":{"latency":150}}'
start=$(date +%s%3N)
list "$container" /root.pxar.didx/dir | grep -q large || fail "no list"
echo "list after $(($(date +%s%3N) - start)) ms"
start=$(date +%s%3N)
qemu-io -r --image-opts "$drive,snapshot=$snapshot" -c "read 0 4k" -c "read 60M 4k" \
    -c "read 100M 4k" -c "read 160M 4k" -c "read 200M 4k" -c "read 319M 4k" > /dev/null
echo "six places of a disk after $(($(date +%s%3N) - start)) ms"
toxiproxy DELETE /toxics/far ''

echo "a disk that is still open"
qemu-nbd --persistent --read-only --socket "$PWD/nbd" --image-opts "$drive,snapshot=$older" &
for _ in $(seq 50); do [ -S nbd ] || sleep 0.1; done
nbd=driver=nbd,server.type=unix,server.path=$PWD/nbd
qemu-io -r --image-opts "$nbd" -c "read 0 4k" > /dev/null
if proxmox-backup-client snapshot forget "$older" 2> output; then
    fail "deleted"
fi
grep "in use" output || fail "no reason"
# Retention goes on without it.
proxmox-backup-client prune vm/142 --keep-last 1 2>/dev/null
[ "$(proxmox-backup-client snapshot list vm/142 --output-format json | jq length)" = 2 ] ||
    fail "deleted by retention"
sleep 1
backup vm 142 drive-scsi0.img:disk

# Reading fails without a server, but works again later.
toxiproxy POST '' '{"enabled":false}'
start=$(date +%s)
if qemu-io -r --image-opts "$nbd" -c "read 160M 4k" > output 2>&1 && ! grep -q error output; then
    fail "read without a server"
fi
if list "$container" /root.pxar.didx/dir > output 2>&1; then
    fail "list without a server"
fi
echo "errors after $(($(date +%s) - start)) s"
[ $(($(date +%s) - start)) -lt "$limit" ] || fail "too slow"
toxiproxy POST '' '{"enabled":true}'
qemu-img compare --image-opts "$nbd" driver=raw,file.driver=file,file.filename=disk ||
    fail "disk differs after an outage"
kill %1
sleep 1
proxmox-backup-client prune vm/142 --keep-last 1 2>/dev/null
[ "$(proxmox-backup-client snapshot list vm/142 --output-format json | jq length)" = 1 ] ||
    fail "not deleted"
