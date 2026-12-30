#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Runs all tests in Docker, as root because of the owner of the test key. The
# test servers and their data are removed afterwards; the build cache is kept.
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
if [ ! -f "$env/toxiproxy.json" ]; then
    rm -rf "$env"
    mkdir "$env" # sshd reads the public key as the test user
    for key in host_key client_key other_key; do
        ssh-keygen -q -t ed25519 -N "" -C "$key" -f "$env/$key"
    done
    cat > "$env/sftpgo.json" <<JSON
{"version": 17, "users": [{
  "username": "proxytest", "status": 1, "home_dir": "/srv/sftpgo/data/proxytest",
  "permissions": {"/": ["*"]}, "public_keys": ["$(cat "$env/client_key.pub")"]
}, {
  "username": "password", "status": 1, "home_dir": "/srv/sftpgo/data/password",
  "permissions": {"/": ["*"]}, "password": "sftp password 100%"
}, {
  "username": "both", "status": 1, "home_dir": "/srv/sftpgo/data/both",
  "permissions": {"/": ["*"]}, "password": "sftp password 100%",
  "public_keys": ["$(cat "$env/client_key.pub")"],
  "filters": {"denied_login_methods": ["publickey", "password-over-SSH", "keyboard-interactive"]}
}]}
JSON
    # The proxy runs as another user.
    install -o 65532 -m 600 "$env/client_key" "$env/proxy_key"
    echo "test password 100%" > "$env/password"
    cat > "$env/proxy.yaml" <<YAML
gc: off
login:
  user: backup@pbs
  password: '$(cat "$env/password")'
sftp:
  host: toxiproxy
  user: proxytest
  key_file: /testenv/proxy_key
  host_key: $(cut -d' ' -f1,2 "$env/host_key.pub")
YAML
    cat > "$env/toxiproxy.json" <<JSON
[{"name": "openssh", "listen": "0.0.0.0:23001", "upstream": "sftp-openssh:22", "enabled": true},
 {"name": "sftpgo", "listen": "0.0.0.0:23002", "upstream": "sftp-sftpgo:2022", "enabled": true}]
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
$compose run --rm rust cargo build --locked --tests
# A release sets the version and publishes exactly this image.
docker build -t pbs-proxy --build-arg VERSION="${VERSION:-0.0.0}" .

echo "== start test servers"
$compose up -d --build sftp-openssh sftp-sftpgo toxiproxy
$compose run --rm rust timeout 60 bash -c '
    for address in sftp-openssh/22 sftp-sftpgo/2022 toxiproxy/8474; do
        until : 2>/dev/null > "/dev/tcp/$address"; do sleep 0.2; done
    done
'

echo "== unit and integration tests"
$compose run --rm rust cargo test --locked -- --include-ignored --show-output --test-threads=2

echo "== official client"
$compose up -d --build proxy-openssh proxy-sftpgo proxy-small pbs-client qemu
$compose build pbs
sh tests/client.sh

echo "== all tests passed"
