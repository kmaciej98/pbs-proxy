# syntax=docker/dockerfile:1
FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
# The cache survives between builds, so only changed code is compiled again.
# Cargo goes by file times, which may be older than the cache.
RUN --mount=type=cache,target=/target --mount=type=cache,target=/usr/local/cargo/registry \
    find src -name '*.rs' -exec touch {} + \
    && CARGO_TARGET_DIR=/target cargo build --locked --release --jobs 2 \
    && cp /target/release/pbs-proxy /pbs-proxy \
    && mkdir /data

FROM gcr.io/distroless/cc-debian13:nonroot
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
