#!/bin/sh
# Runs all tests in Docker. The test servers and their data are removed
# afterwards; the build cache is kept.
set -eu
cd "$(dirname "$0")/.."

compose="docker compose -f compose.test.yaml --profile client"
env=.testenv

# Stop before the disk fills up. The build needs most of this.
free_kb=$(df -Pk . | awk 'NR == 2 { print $4 }')
if [ "$free_kb" -lt $((3 * 1024 * 1024)) ]; then
    echo "less than 3 GB of free disk space, aborting" >&2
    exit 1
fi

# Throwaway keys, shared by both test servers.
if [ ! -f "$env/sftpgo.json" ]; then
    rm -rf "$env"
    mkdir "$env" # sshd reads the public key as the test user
    for key in host_key client_key other_key; do
        ssh-keygen -q -t ed25519 -N "" -C "$key" -f "$env/$key"
    done
    cat > "$env/sftpgo.json" <<JSON
{"version": 17, "users": [{
  "username": "proxytest", "status": 1, "home_dir": "/srv/sftpgo/data/proxytest",
  "permissions": {"/": ["*"]}, "public_keys": ["$(cat "$env/client_key.pub")"]
}]}
JSON
fi

cleanup() {
    $compose --profile tools down -v --remove-orphans >/dev/null 2>&1
}
trap cleanup EXIT
trap 'exit 1' INT TERM

docker volume create pbs-proxy-target >/dev/null
docker volume create pbs-proxy-cargo >/dev/null

echo "== build"
$compose run --rm rust cargo build --locked --tests --examples

echo "== start test servers"
$compose up -d --build sftp-openssh sftp-sftpgo toxiproxy
sleep 3

echo "== unit and integration tests"
$compose run --rm rust cargo test --locked -- --include-ignored --show-output --test-threads=2

echo "== official client: session upgrade"
$compose up -d --build upgrade-server
sleep 1
server=$($compose ps -q upgrade-server)
fingerprint=$(docker logs "$server" 2>/dev/null | awk '$1 == "fingerprint" { print $2 }')
[ -n "$fingerprint" ] || { echo "upgrade server did not start" >&2; exit 1; }
$compose run --rm \
    -e PBS_FINGERPRINT="$fingerprint" \
    -e PBS_PASSWORD=00000000-0000-0000-0000-000000000000 \
    pbs-client sh -ec '
        proxmox-backup-client version
        proxmox-backup-client benchmark --repository "backup@pbs!test@upgrade-server:test"
    '
docker logs "$server" > "$env/upgrade-server.log" 2>&1
echo "4 MiB blocks received: $(grep -c "received 4194304 bytes" "$env/upgrade-server.log")"

echo "== all tests passed"
