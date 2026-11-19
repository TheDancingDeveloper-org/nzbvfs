# nzbvfs container image: build the workspace, then run the binary on a slim
# Debian with FUSE available.
FROM rust:1.100.0-bookworm AS builder

# Atlas, par-rs and nntmux-yenc are git dependencies; ca-certificates is needed
# for the TLS fetches. The build does not invoke the git CLI (see
# CARGO_NET_GIT_FETCH_WITH_CLI), so git is only here for cargo's own tooling.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Cargo.lock and the path patch (vendor/tiny_http) must be present for the
# workspace to resolve, so the whole source set is copied before the build.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY vendor/ ./vendor/
COPY crates/ ./crates/

# Cargo fetches git dependencies itself rather than through the git CLI; the
# same setting the CI workflow uses keeps the Atlas fetch anonymous.
ENV CARGO_NET_GIT_FETCH_WITH_CLI=false

RUN cargo build --release --locked -p nzbvfs

FROM debian:bookworm-slim

# The mount uses allow_other so Plex and the Sonarr containers, which are not
# the mounting user, can traverse it; fusermount3 refuses that option for a
# non-root user unless /etc/fuse.conf says so, and the runtime user is `abc`.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        fuse3 ca-certificates curl jq \
    && rm -rf /var/lib/apt/lists/* \
    && printf 'user_allow_other\n' >> /etc/fuse.conf

RUN groupadd --gid 1000 abc \
    && useradd --uid 1000 --gid 1000 --no-create-home \
        --shell /usr/sbin/nologin abc

RUN install -d -o abc -g abc -m 0755 \
        /var/lib/nzbvfs /var/cache/nzbvfs /run/nzbvfs /mnt/nzbvfs

COPY --from=builder /src/target/release/nzbvfs /usr/local/bin/nzbvfs
COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

ENV NZBVFS_CONFIG=/run/nzbvfs/config.json \
    NZBVFS_LISTEN=0.0.0.0:8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
USER abc
