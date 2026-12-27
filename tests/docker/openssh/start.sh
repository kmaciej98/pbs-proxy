# SPDX-License-Identifier: Apache-2.0

# One extra server per key exchange that older servers are limited to, and per
# way to log in.
set -e
port=2201
for kex in ecdh-sha2-nistp256 ecdh-sha2-nistp521 \
    diffie-hellman-group14-sha256 diffie-hellman-group16-sha512; do
    /usr/sbin/sshd -p "$port" -o "KexAlgorithms=$kex"
    port=$((port + 1))
done

/usr/sbin/sshd -p 2211 -o PubkeyAuthentication=no -o PasswordAuthentication=yes
/usr/sbin/sshd -p 2212 -o PasswordAuthentication=yes -o AuthenticationMethods=publickey,password
/usr/sbin/sshd -p 2213 -o PasswordAuthentication=yes -o AuthenticationMethods=password,publickey
dialog="-o UsePAM=yes -o KbdInteractiveAuthentication=yes"
/usr/sbin/sshd -p 2214 $dialog -o PubkeyAuthentication=no
/usr/sbin/sshd -p 2215 $dialog -o AuthenticationMethods=publickey,keyboard-interactive
exec /usr/sbin/sshd -D -e
