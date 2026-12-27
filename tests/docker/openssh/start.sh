# SPDX-License-Identifier: Apache-2.0

# One extra server per key exchange that older servers are limited to.
set -e
port=2201
for kex in ecdh-sha2-nistp256 ecdh-sha2-nistp521 \
    diffie-hellman-group14-sha256 diffie-hellman-group16-sha512; do
    /usr/sbin/sshd -p "$port" -o "KexAlgorithms=$kex"
    port=$((port + 1))
done
exec /usr/sbin/sshd -D -e
