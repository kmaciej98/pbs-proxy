# SPDX-License-Identifier: Apache-2.0

# OpenSSH that offers nothing but SFTP.
FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends openssh-server \
    && rm -rf /var/lib/apt/lists/* /etc/ssh/ssh_host_* \
    && useradd --no-create-home --home-dir / --shell /usr/sbin/nologin proxytest \
    && echo "proxytest:sftp password 100%" | chpasswd \
    && mkdir -p /run/sshd /srv/sftp/data \
    && chown proxytest /srv/sftp/data
COPY sshd_config /etc/ssh/sshd_config
COPY start.sh /start.sh
CMD ["/bin/sh", "/start.sh"]
