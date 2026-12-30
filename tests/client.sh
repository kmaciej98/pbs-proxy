#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Backups and restores with the official client against the production image.
# Needs the services from compose.test.yaml; started by scripts/test.sh.
set -eu
cd "$(dirname "$0")/.."

compose="docker compose -f compose.test.yaml --profile client"
image=/tmp/disk.img
key=/tmp/key.json

fail() {
    echo "FAILED: $*" >&2
    $compose logs --no-log-prefix --tail 30 "proxy-$target" >&2
    exit 1
}

# run_in <service> <command>: runs it connected to the server "$host".
run_in() {
    $compose exec -T \
        -e PBS_REPOSITORY="$user@$host:backup" \
        -e PBS_FINGERPRINT="$fingerprint" \
        "$@"
}

client() {
    run_in pbs-client "$@"
}

use() {
    target=$1
    host=proxy-$target
    user=$2
    fingerprint=$($compose exec -T "proxy-$target" /usr/local/bin/pbs-proxy fingerprint)
}

# The time of a backup has no fractions, and each must be newer than the last one
# of the same machine.
wait_for_next_second() {
    second=$(date +%s)
    while [ "$(date +%s)" = "$second" ]; do
        sleep 0.1
    done
}

# backup <id> <client options>
backup() {
    id=$1
    shift
    wait_for_next_second
    client proxmox-backup-client backup "drive-scsi0.img:$image" "qemu-server.conf:/etc/hostname" \
        --backup-type vm --backup-id "$id" "$@"
}

# restore <snapshot> <client options>: restores the disk and compares it.
restore() {
    snapshot=$1
    shift
    client rm -f /tmp/restored.img
    client proxmox-backup-client restore "$snapshot" drive-scsi0.img /tmp/restored.img "$@"
    client cmp "$image" /tmp/restored.img || fail "$snapshot differs"
    client sha256sum "$image" /tmp/restored.img
    client rm /tmp/restored.img
}

# Prints the names of all backups of a machine, oldest first.
snapshots() {
    client proxmox-backup-client snapshot list --output-format json |
        client jq -r --arg id "$1" '.[] | select(."backup-id" == $id)
            | "\(."backup-type")/\(."backup-id")/\(."backup-time" | todate)"'
}

count() {
    snapshots "$1" | wc -l
}

toxic() {
    $compose exec -T toxiproxy /toxiproxy-cli "$@" >/dev/null
}

# Swallows all data between the proxy and its SFTP server.
silence() {
    toxic toxic add -n silent-up -t timeout -a timeout=0 -u "$target"
    toxic toxic add -n silent-down -t timeout -a timeout=0 -d "$target"
}

unsilence() {
    toxic toxic remove -n silent-up "$target"
    toxic toxic remove -n silent-down "$target"
}

# Time since the start of the machine. `date +%s%3N` of Ubuntu 26.04 drops leading
# zeros of the fraction, so its clock seems to jump.
now_ms() {
    read -r uptime _ < /proc/uptime
    echo "${uptime%.*}${uptime#*.}0"
}

# Fails if a command takes longer than a second.
quick() {
    start=$(now_ms)
    "$@" >/dev/null || fail "$*"
    elapsed=$(($(now_ms) - start))
    echo "$elapsed ms: $*"
    [ "$elapsed" -lt 1000 ] || fail "too slow"
}

# After a restart. The SFTP server may still be away.
wait_started() {
    for _ in $(seq 60); do
        if $compose exec -T "proxy-$target" pbs-proxy healthcheck >/dev/null 2>&1; then
            return
        fi
        sleep 0.5
    done
    fail "the proxy did not start"
}

wait_online() {
    for _ in $(seq 30); do
        case $($compose exec -T "proxy-$target" /usr/local/bin/pbs-proxy healthcheck) in
            *'"online"'*) return ;;
        esac
        sleep 1
    done
    fail "the proxy did not reconnect"
}

# Peak memory of the proxy including its page cache, in MiB.
peak_memory() {
    container=$($compose ps -q "proxy-$target")
    peak=$(cat /sys/fs/cgroup/docker/"$container"/memory.peak \
        /sys/fs/cgroup/system.slice/docker-"$container".scope/memory.peak 2>/dev/null) ||
        [ -n "$peak" ] || fail "cannot measure memory"
    echo $((peak >> 20))
}

# Size of the data volume in KiB. The image has no shell of its own.
data_size() {
    docker run --rm --volumes-from "$($compose ps -q "proxy-$target")" \
        --entrypoint du pbs-proxy-test-pbs-client -sk /data | cut -f1
}

# container <id> <client options>: backs up a directory like a container.
container() {
    id=$1
    shift
    wait_for_next_second
    client proxmox-backup-client backup root.pxar:/tmp/root pct.conf:/etc/hostname \
        --backup-type ct --backup-id "$id" "$@"
}

# restore_container <snapshot> <client options>: restores and compares it.
restore_container() {
    snapshot=$1
    shift
    client rm -rf /tmp/restored
    client proxmox-backup-client restore "$snapshot" "$@" /tmp/restored --keyfile "$key"
    client diff -r --no-dereference /tmp/root /tmp/restored || fail "$snapshot differs"
    for directory in root restored; do
        client sh -c "cd /tmp/$directory && find . -type d -printf '%p %m %U:%G %T@\n' \
            -o -printf '%p %m %U:%G %T@ %s %l\n' | sort" \
            > ".testenv/$directory"
    done
    cmp .testenv/root .testenv/restored || fail "$snapshot has other attributes"
    client rm -rf /tmp/restored
}

client_setup() {
    use openssh backup@pbs
    client sh -ec "
        # 200 MiB that cannot be compressed, empty space, text, and an odd end.
        head -c 200M /dev/urandom > $image
        truncate -s 260M $image
        yes 'some text' | head -c 20M >> $image
        head -c 1536 /dev/urandom >> $image
        proxmox-backup-client key create $key --kdf none
    "
}

echo "-- test data"
client_setup
client proxmox-backup-client version

echo "-- benchmark, which uses a session without a backup"
client proxmox-backup-client benchmark --output-format json-pretty | grep -A3 '"tls"'

echo "-- wrong password"
if client env PBS_PASSWORD=wrong PBS_PASSWORD_FILE= proxmox-backup-client status; then
    fail "wrong password accepted"
fi

echo "-- 1: backup and restore, encrypted"
wait_online
before=$(data_size)
backup 100 --keyfile "$key"
restore "$(snapshots 100)" --keyfile "$key"
client proxmox-backup-client snapshot list
client proxmox-backup-client status
after=$(data_size)

echo "-- 13: disk and memory"
echo "data volume: $before KiB before, $after KiB after, peak memory $(peak_memory) MiB"
[ $((after - before)) -lt 8192 ] || fail "too much local data"

echo "-- 1: unencrypted backups are refused by default"
if backup 101; then
    fail "unencrypted backup accepted"
fi
[ "$(count 101)" = 0 ] || fail "refused backup is listed"

echo "-- 1: backup and restore, not encrypted, API token, plain SFTP"
use sftpgo 'backup@pbs!test'
wait_online
backup 100
restore "$(snapshots 100)"
$compose logs proxy-sftpgo | grep "time zone: Europe/Berlin" || fail "time zone not known"
$compose logs proxy-small | grep "next gc: .* 03:33 UTC" || fail "gc is not scheduled"
echo "-- the same data again"
backup 100
[ "$(count 100)" = 2 ] || fail "second backup is missing"
restore "$(snapshots 100 | tail -1)"

echo "-- 13: memory with a slow SFTP server"
use openssh backup@pbs
toxic toxic add -n slow -t bandwidth -a rate=4096 -u openssh
client sh -c "head -c 200M /dev/urandom | dd of=$image conv=notrunc status=none"
backup 102 --keyfile "$key"
restore "$(snapshots 102)" --keyfile "$key"

echo "-- 13: two backups and a restore at once"
client sh -c "head -c 200M /dev/urandom | dd of=$image conv=notrunc status=none"
backup 105 --keyfile "$key" &
first=$!
backup 106 --keyfile "$key" &
second=$!
client proxmox-backup-client restore "$(snapshots 102)" drive-scsi0.img - --keyfile "$key" |
    wc -c
wait "$first" || fail "first backup"
wait "$second" || fail "second backup"
toxic toxic remove -n slow openssh
restore "$(snapshots 105)" --keyfile "$key"
restore "$(snapshots 106)" --keyfile "$key"
memory=$(peak_memory)
echo "peak memory $memory MiB"
[ "$memory" -lt 240 ] || fail "too much memory"

echo "-- 3: the SFTP server goes silent during a backup"
client sh -c "head -c 200M /dev/urandom | dd of=$image conv=notrunc status=none"
toxic toxic add -n slow -t bandwidth -a rate=4096 -u openssh
(
    sleep 4
    silence
    now_ms > .testenv/silent
) &
if backup 103 --keyfile "$key" > .testenv/output 2>&1; then
    fail "backup succeeded without a server"
fi
end=$(now_ms)
tail -n 2 .testenv/output
grep -q "no response within" .testenv/output || fail "the client does not show the reason"
wait
elapsed=$((end - $(cat .testenv/silent)))
echo "failed $elapsed ms after the server went silent"
[ "$elapsed" -gt 0 ] || fail "the backup ended before the outage"
[ "$elapsed" -lt 60000 ] || fail "too late"
[ "$(count 103)" = 0 ] || fail "failed backup is listed"
quick client proxmox-backup-client snapshot list
unsilence
toxic toxic remove -n slow openssh
wait_online
backup 103 --keyfile "$key"
restore "$(snapshots 103)" --keyfile "$key"

echo "-- 4: the SFTP server is away from the start"
toxic toggle openssh
$compose restart proxy-openssh
wait_started
quick client proxmox-backup-client snapshot list
quick client proxmox-backup-client status
[ "$(count 100)" = 1 ] || fail "the list is incomplete"
start=$(now_ms)
if backup 104 --keyfile "$key"; then
    fail "backup succeeded without a server"
fi
echo "failed after $(($(now_ms) - start)) ms"
[ $(($(now_ms) - start)) -lt 5000 ] || fail "too slow"
[ "$(count 104)" = 0 ] || fail "failed backup is listed"
toxic toggle openssh
wait_online
silence
$compose restart proxy-openssh
wait_started
quick client proxmox-backup-client snapshot list
start=$(now_ms)
if backup 104 --keyfile "$key"; then
    fail "backup succeeded without a server"
fi
echo "failed after $(($(now_ms) - start)) ms without any answer"
[ $(($(now_ms) - start)) -lt 15000 ] || fail "too slow"
unsilence
wait_online
backup 104 --keyfile "$key"
restore "$(snapshots 104)" --keyfile "$key"

echo "-- containers"
client sh -ec "
    cp -a /etc /tmp/root
    mkdir -p /tmp/root/empty/deep
    head -c 40M /dev/urandom > /tmp/root/random
    truncate -s 30M /tmp/root/sparse
    ln -s /nowhere /tmp/root/link
    ln /tmp/root/random /tmp/root/hardlink
    touch '/tmp/root/name with spaces \$x'
    chown 1234:2345 /tmp/root/random
    chmod 4711 /tmp/root/sparse
"
container 200 --keyfile "$key"
snapshot=$(snapshots 200)
restore_container "$snapshot" root.pxar
client proxmox-backup-client restore "$snapshot" pct.conf - --keyfile "$key" |
    client cmp - /etc/hostname || fail "configuration differs"
client proxmox-backup-client catalog dump "$snapshot" --keyfile "$key" > .testenv/output 2>&1
grep -q 'name with spaces' .testenv/output || fail "catalog"
sleep 1
echo "-- containers with separate metadata"
container 200 --keyfile "$key" --change-detection-mode data
snapshot=$(snapshots 200 | tail -1)
client proxmox-backup-client snapshot files "$snapshot"
restore_container "$snapshot" root.pxar
container 201 --keyfile "$key" --change-detection-mode metadata
restore_container "$(snapshots 201)" root.pxar
if container 202; then
    fail "unencrypted container accepted"
fi

echo "-- notes and task log"
snapshot=$(snapshots 200 | head -1)
notes=$(printf 'first line, za\305\274\303\263\305\202\304\207 & 100%%\nsecond line')
client proxmox-backup-client snapshot notes update "$snapshot" "$notes"
[ "$(client proxmox-backup-client snapshot notes show "$snapshot")" = "$notes" ] || fail "notes"
client proxmox-backup-client snapshot upload-log "$snapshot" /etc/passwd --keyfile "$key"
client proxmox-backup-client snapshot files "$snapshot" | grep client.log || fail "no log"
# The signature of the manifest is still valid.
restore_container "$snapshot" root.pxar

echo "-- 12: protected backups"
client proxmox-backup-client snapshot protected update "$snapshot" true
if client proxmox-backup-client snapshot forget "$snapshot"; then
    fail "protected backup deleted"
fi
client proxmox-backup-client prune ct/200 --keep-last 1 --dry-run
client proxmox-backup-client prune ct/200 --keep-last 1
[ "$(count 200)" = 2 ] || fail "retention removed a protected backup"
client proxmox-backup-client snapshot protected update "$snapshot" false
client proxmox-backup-client prune ct/200 --keep-last 1 --dry-run
[ "$(count 200)" = 2 ] || fail "dry run deleted something"
client proxmox-backup-client prune ct/200 --keep-last 1
[ "$(snapshots 200)" != "$snapshot" ] && [ "$(count 200)" = 1 ] || fail "retention"
restore_container "$(snapshots 200)" root.pxar
client proxmox-backup-client snapshot forget "$(snapshots 201)"
[ "$(count 201)" = 0 ] || fail "deleted backup is listed"
$compose exec -T sftp-openssh sh -c '! ls /srv/sftp/data/pbs-proxy/ct/201/*T*' || fail "files left"

echo "-- deleting while the SFTP server is away"
toxic toggle openssh
snapshot=$(snapshots 200)
start=$(now_ms)
if client proxmox-backup-client snapshot forget "$snapshot"; then
    fail "deleted without a server"
fi
elapsed=$(($(now_ms) - start))
echo "failed after $elapsed ms"
[ "$elapsed" -lt 12000 ] || fail "too slow"
[ "$(count 200)" = 1 ] || fail "backup is missing from the list"
toxic toggle openssh
wait_online

echo "-- 11: backups of a VM and a container at once"
client sh -c "head -c 200M /dev/urandom | dd of=$image conv=notrunc status=none"
client sh -c "head -c 40M /dev/urandom > /tmp/root/random"
backup 110 --keyfile "$key" &
first=$!
container 210 --keyfile "$key" &
second=$!
wait "$first" || fail "VM"
wait "$second" || fail "container"
restore "$(snapshots 110)" --keyfile "$key"
restore_container "$(snapshots 210)" root.pxar

echo "-- 2: only changes are sent"
# sent <archive> <limit>: checks how many MiB of it were sent.
sent() {
    cat .testenv/output
    size=$(sed -n "s/^$1: had to backup .*(compressed \(.*\)) in .*/\1/p" .testenv/output)
    case $size in
        *" B" | *" KiB") ;;
        *" MiB") [ "${size%%[. ]*}" -le "$2" ] || fail "$1: sent too much" ;;
        *) fail "$1: size unknown" ;;
    esac
}
# Two chunks in the middle and the short one at the end.
client sh -ec "
    head -c 4096 /dev/urandom | dd of=$image bs=1M seek=10 conv=notrunc status=none
    head -c 4096 /dev/urandom | dd of=$image bs=1M seek=100 conv=notrunc status=none
    head -c 512 /dev/urandom | dd of=$image bs=512 seek=573440 conv=notrunc status=none
"
backup 110 --keyfile "$key" > .testenv/output 2>&1 || fail "second backup"
sent drive-scsi0.img 9
restore "$(snapshots 110 | tail -1)" --keyfile "$key"
container 211 --keyfile "$key" --change-detection-mode metadata
client sh -c "echo changed > /tmp/root/changed; date > /tmp/root/hostname"
container 210 --keyfile "$key" > .testenv/output 2>&1 || fail "second container backup"
sent root.pxar 24
container 211 --keyfile "$key" --change-detection-mode metadata > .testenv/output 2>&1 ||
    fail "second container backup with metadata"
grep "from previous snapshot for unchanged files" .testenv/output || fail "read all files again"
sent root.ppxar 24
# They must not depend on the backups before them.
for group in vm/110 ct/210 ct/211; do
    client proxmox-backup-client prune "$group" --keep-last 1
    [ "$(count "${group#*/}")" = 1 ] || fail "retention"
done
restore "$(snapshots 110)" --keyfile "$key"
restore_container "$(snapshots 210)" root.pxar
restore_container "$(snapshots 211)" root.pxar

echo "-- 2: QEMU sends only what the VM has written"
run_in qemu backup.py 130 || fail "QEMU"

echo "-- single files"
run_in qemu files.sh || fail "single files"

echo "-- 5: the proxy is killed during a backup"
checksum=$(client sha256sum "$image" | cut -d' ' -f1)
client sh -c "head -c 200M /dev/urandom | dd of=$image conv=notrunc status=none"
toxic toxic add -n slow -t bandwidth -a rate=1024 -u openssh
before=$(client proxmox-backup-client snapshot list --output-format json)
older=$(snapshots 110)
(
    sleep 5
    # Proxmox VE waits 7 seconds, whatever else is going on.
    start=$(now_ms)
    client proxmox-backup-client snapshot protected update "$older" true
    client proxmox-backup-client snapshot protected update "$older" false
    echo "$(($(now_ms) - start))" > .testenv/elapsed
    now_ms > .testenv/killed
    docker kill --signal KILL "$($compose ps -q proxy-openssh)" >/dev/null
) &
if backup 111 --keyfile "$key"; then
    fail "backup succeeded without a proxy"
fi
end=$(now_ms)
wait
[ "$end" -gt "$(cat .testenv/killed)" ] || fail "the backup ended before that"
elapsed=$(cat .testenv/elapsed)
echo "two changes during a slow backup took $elapsed ms"
[ "$elapsed" -lt 5000 ] || fail "too slow"
toxic toxic remove -n slow openssh
$compose up -d proxy-openssh
wait_online
[ "$(client proxmox-backup-client snapshot list --output-format json)" = "$before" ] ||
    fail "the list changed"
[ "$(client proxmox-backup-client restore "$(snapshots 110)" drive-scsi0.img - \
    --keyfile "$key" | sha256sum | cut -d' ' -f1)" = "$checksum" ] || fail "an older backup differs"
restore_container "$(snapshots 210)" root.pxar
backup 111 --keyfile "$key"
restore "$(snapshots 111)" --keyfile "$key"

# proxy <command>: runs a command of the proxy.
proxy() {
    $compose exec -T "proxy-$target" pbs-proxy "$@"
}

# Runs a command in the repository on the SFTP server "openssh".
on_server() {
    $compose exec -T sftp-openssh sh -ec "cd /srv/sftp/data/pbs-proxy && $1"
}

# Restores everything that is left of the last tests.
restore_all() {
    [ "$(client proxmox-backup-client restore "$(snapshots 110)" drive-scsi0.img - \
        --keyfile "$key" | sha256sum | cut -d' ' -f1)" = "$checksum" ] || fail "110 differs"
    restore_container "$(snapshots 210)" root.pxar
    restore "$(snapshots 111)" --keyfile "$key"
}

echo "-- 7: deleting backups and freeing the space"
# The data of 106 is still needed by 105, that of 107 is not.
client sh -c "head -c 200M /dev/urandom > /tmp/other.img"
image=/tmp/other.img
backup 107 --keyfile "$key"
image=/tmp/disk.img
client rm /tmp/other.img
client proxmox-backup-client snapshot forget "$(snapshots 106)"
client proxmox-backup-client snapshot forget "$(snapshots 107)"
proxy check --read-data
proxy gc
proxy gc | grep "too new to be deleted" || fail "new chunks are not protected"
size=$(on_server "du -sm . | cut -f1")
on_server "find .chunks -type f -exec touch -d '2 days ago' {} +"
proxy gc | grep "would delete" || fail "nothing to delete"
[ "$(on_server "du -sm . | cut -f1")" = "$size" ] || fail "deleted without being asked to"
proxy gc --delete
echo "$size MiB before, $(on_server "du -sm . | cut -f1") MiB after"
[ "$(on_server "du -sm . | cut -f1")" -lt $((size - 190)) ] || fail "too little deleted"
proxy check --read-data
restore_all

echo "-- 8: an index cannot be read"
index=$(on_server "ls vm/104/*/drive-scsi0.img.fidx")
on_server "cp $index /tmp/index; printf x | dd of=$index bs=1 seek=5000 conv=notrunc status=none"
client proxmox-backup-client snapshot forget "$(snapshots 105)"
files=$(on_server "find .chunks -type f | wc -l")
if proxy gc --delete > .testenv/output 2>&1; then
    fail "went on without an index"
fi
grep "nothing was deleted" .testenv/output || fail "no reason given"
[ "$(on_server "find .chunks -type f | wc -l")" = "$files" ] || fail "chunks deleted"
on_server "cp /tmp/index $index"
proxy gc --delete
restore_all

echo "-- 10: damaged and missing chunks"
# The first chunks of the disk, in the order of the index.
damaged=$(on_server "tail -c +4097 vm/111/*/drive-scsi0.img.fidx | head -c 64 | od -An -v -tx1" |
    tr -d ' \n' | fold -w 64 | sed 's,^....,.chunks/&/&,')
missing=${damaged#*
}
damaged=${damaged%%
*}
on_server "cp $damaged /tmp/chunk
    printf x | dd of=$damaged bs=1 seek=5000 conv=notrunc status=none"
for step in damaged missing; do
    client rm -f /tmp/bad.img
    if client proxmox-backup-client restore "$(snapshots 111)" drive-scsi0.img /tmp/bad.img \
        --keyfile "$key" > .testenv/output 2>&1; then
        fail "restored without an error"
    fi
    tail -n 1 .testenv/output
    on_server "cp /tmp/chunk $damaged; rm -f $missing"
    grep "chunk .* is damaged\|no such file\|No such file" .testenv/output ||
        fail "the client does not show that a chunk is $step"
done
if proxy check > .testenv/output 2>&1; then
    fail "missing chunk not found"
fi
cat .testenv/output
grep -q "vm/111/.*1 chunks are missing" .testenv/output || fail "wrong report"
# The next backup sends it again, which repairs the older one.
backup 111 --keyfile "$key"
proxy check --read-data
for snapshot in $(snapshots 111); do restore "$snapshot" --keyfile "$key"; done
client proxmox-backup-client prune vm/111 --keep-last 1

echo "-- 9: the proxy has lost its data directory"
list=$(client proxmox-backup-client snapshot list --output-format json)
$compose rm --stop --force --volumes proxy-openssh
$compose up -d proxy-openssh
wait_started
use openssh backup@pbs
if backup 111 --keyfile "$key" > .testenv/output 2>&1; then
    fail "backup without an index"
fi
grep "pbs-proxy reindex" .testenv/output || fail "no advice"
if proxy reindex > .testenv/output 2>&1; then
    fail "took over without being asked to"
fi
grep -e "--take-over" .testenv/output || fail "no advice"
proxy reindex --take-over
[ "$(client proxmox-backup-client snapshot list --output-format json)" = "$list" ] ||
    fail "the list changed"
restore_all
backup 111 --keyfile "$key" > .testenv/output 2>&1 || fail "backup after reindex"
sent drive-scsi0.img 0
proxy gc --delete
proxy check --read-data
client proxmox-backup-client prune vm/111 --keep-last 1

echo "-- a real Proxmox Backup Server takes over"
for id in 102 103 104; do
    client proxmox-backup-client snapshot forget "$(snapshots $id)"
done
proxy gc --delete
$compose up -d pbs
if ! $compose exec -T pbs timeout 120 bash -c \
    'until : 2>/dev/null > /dev/tcp/127.0.0.1/8007; do sleep 0.5; done'; then
    $compose logs --no-log-prefix --tail 30 pbs >&2
    fail "it did not start"
fi
$compose exec -T sftp-openssh tar -C /srv/sftp/data/pbs-proxy --exclude ./.proxy -cf - . |
    $compose exec -T pbs sh -ec '
        proxmox-backup-manager datastore create backup /datastore
        tar -xf - -C /datastore
        chown -R backup:backup /datastore
        proxmox-backup-manager user create backup@pbs --password "$(cat /testenv/password)"
        proxmox-backup-manager acl update / Admin --auth-id backup@pbs
        proxmox-backup-manager verify backup
    ' > .testenv/output 2>&1 || { cat .testenv/output; fail "not accepted"; }
tail -n 5 .testenv/output
# Prints what both servers should agree on. The size differs, because verifying
# adds its result to the manifest.
listed() {
    client proxmox-backup-client snapshot list --output-format json | client jq -cS \
        'map({"backup-type", "backup-id", "backup-time", owner, comment, protected})
            | sort_by(."backup-type", ."backup-id", ."backup-time") | .[]'
}
listed > .testenv/mine
fingerprint=$($compose exec -T pbs proxmox-backup-manager cert info |
    sed -n 's/^Fingerprint (sha256): //p')
host=pbs
listed > .testenv/theirs
diff .testenv/mine .testenv/theirs || fail "it lists other backups"
restore_all
$compose rm --stop --force --volumes pbs

echo "-- 6: the SFTP server has no space left"
use small backup@pbs
wait_online
disk=/srv/sftp/data/small
$compose exec -T sftp-openssh sh -c "head -c 40M /dev/zero > $disk/other-data"
big=$image
image=/tmp/small.img
client sh -c "head -c 10M /dev/urandom > $image"
backup 120 --keyfile "$key"
image=$big
if backup 121 --keyfile "$key" > .testenv/output 2>&1; then
    fail "backup succeeded without space"
fi
tail -n 2 .testenv/output
grep -q "no space left" .testenv/output || fail "the client does not show the reason"
[ "$(count 121)" = 0 ] || fail "failed backup is listed"
$compose exec -T sftp-openssh df -k "$disk"
image=/tmp/small.img
restore "$(snapshots 120)" --keyfile "$key"
client proxmox-backup-client snapshot forget "$(snapshots 120)"
[ "$(count 120)" = 0 ] || fail "deleted backup is listed"
# Freeing space must work even without room for a single small file.
$compose exec -T sftp-openssh sh -c "cd $disk
    find pbs-proxy/.chunks -type f -exec touch -d '2 days ago' {} +
    cat /dev/zero > filler" || true
$compose exec -T sftp-openssh df -k "$disk"
proxy gc --delete
left=$($compose exec -T sftp-openssh find "$disk/pbs-proxy/.chunks" -type f)
[ -z "$left" ] || fail "chunks left: $left"
$compose exec -T sftp-openssh rm "$disk/filler"
$compose exec -T sftp-openssh rm "$disk/other-data"
client sh -c "head -c 10M /dev/urandom > $image"
backup 122 --keyfile "$key"
restore "$(snapshots 122)" --keyfile "$key"
image=$big

echo "-- nothing left behind"
use openssh backup@pbs
for directory in /srv/sftp/data/pbs-proxy; do
    left=$($compose exec -T sftp-openssh ls "$directory/.proxy/tmp")
    [ -z "$left" ] || fail "temporary files: $left"
done
$compose exec -T sftp-openssh sh -c 'cd /srv/sftp/data/pbs-proxy && ls -a . vm/100 vm/100/*T*'
