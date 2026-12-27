# syntax=docker/dockerfile:1
# SPDX-License-Identifier: Apache-2.0

FROM rust:1-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock LICENSE ./
COPY scripts/licenses.py scripts/
COPY src src
# Releases are built with the version from their tag.
ARG VERSION=0.0.0
# The cache survives between builds, so only changed code is compiled again.
# Cargo goes by file times, which may be older than the cache.
RUN --mount=type=cache,target=/target --mount=type=cache,target=/usr/local/cargo/registry \
    find src -name '*.rs' -exec touch {} + \
    && export CARGO_TARGET_DIR=/target PBS_PROXY_VERSION="$VERSION" \
    && cargo build --locked --release --jobs 2 \
    && cp /target/release/pbs-proxy /pbs-proxy \
    && cargo metadata --locked --format-version 1 --filter-platform x86_64-unknown-linux-gnu > /metadata.json \
    && scripts/licenses.py < /metadata.json > /THIRD-PARTY-LICENSES.txt \
    && mkdir /data

FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.title="pbs-proxy" \
      org.opencontainers.image.description="Speaks the Proxmox Backup Server protocol and stores backups on any SFTP server" \
      org.opencontainers.image.source="https://github.com/kmaciej98/pbs-proxy" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY LICENSE NOTICE /usr/share/doc/pbs-proxy/
COPY --from=build /THIRD-PARTY-LICENSES.txt /usr/share/doc/pbs-proxy/
COPY --from=build /pbs-proxy /usr/local/bin/pbs-proxy
# A new volume takes over the owner of this directory.
COPY --from=build --chown=65532:65532 /data /data
# Return freed chunks to the system instead of keeping them for later.
ENV MALLOC_ARENA_MAX=2 MALLOC_MMAP_THRESHOLD_=262144
USER 65532:65532
VOLUME /data
EXPOSE 8007
HEALTHCHECK --interval=30s --timeout=10s --start-period=10s CMD ["/usr/local/bin/pbs-proxy", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/pbs-proxy"]
CMD ["serve"]
