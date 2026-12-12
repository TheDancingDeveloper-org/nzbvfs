# nzbvfs container image: build the workspace, then run the binary on a slim
# Debian with FUSE available.
FROM rust:1.100.0-bookworm AS builder

# Atlas, par-rs and nntmux-yenc are git dependencies; ca-certificates is needed
# for the TLS fetches. Cargo fetches them through the git CLI (see
# CARGO_NET_GIT_FETCH_WITH_CLI below), so git is required here.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Cargo.lock and the path patch (vendor/tiny_http) must be present for the
# workspace to resolve, so the whole source set is copied before the build.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY vendor/ ./vendor/
COPY crates/ ./crates/

# Cargo fetches git dependencies through the git CLI, so the Appz4Fun
# credential rule below applies to them. The token is a BuildKit secret (see
# image.yml), mounted for this one RUN only. The rule goes in a file outside
# the global git config and is deleted in the same RUN, so no layer keeps the
# token. Only Appz4Fun/ URLs are rewritten.
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true

# The commit the image is built from. The binary reads it at compile time
# (option_env!("NZBVFS_GIT_SHA") in nzbvfs-sab) for nzbvfs_build_info{sha=..}.
# Declared after the dependency-independent layers so a new sha only
# invalidates the build step; empty falls back to "unknown" in the binary.
ARG GIT_SHA=""
ENV NZBVFS_GIT_SHA=${GIT_SHA}

RUN --mount=type=secret,id=APPZ4FUN_CI_READ_TOKEN \
    cfg=/tmp/appz4fun-git.gitconfig; \
    if [ ! -s /run/secrets/APPZ4FUN_CI_READ_TOKEN ]; then \
        echo "APPZ4FUN_CI_READ_TOKEN build secret is missing or empty" >&2; exit 1; \
    fi; \
    ( umask 077; \
      printf '[url "https://x-access-token:%s@github.com/Appz4Fun/"]\n\tinsteadOf = https://github.com/Appz4Fun/\n' \
          "$(cat /run/secrets/APPZ4FUN_CI_READ_TOKEN)" > "$cfg" ); \
    GIT_CONFIG_GLOBAL="$cfg" cargo build --release --locked -p nzbvfs; \
    rc=$?; rm -f "$cfg"; exit $rc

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

# The binary is set to 0755 explicitly: the runtime user is `abc`, and a
# non-root user must be able to execute it whatever umask the build used.
COPY --chmod=0755 --from=builder /src/target/release/nzbvfs /usr/local/bin/nzbvfs
COPY --chmod=0755 --from=builder /src/target/release/nzbvfs-probe /usr/local/bin/nzbvfs-probe
COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

ENV NZBVFS_CONFIG=/run/nzbvfs/config.json \
    NZBVFS_LISTEN=0.0.0.0:8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
USER abc
