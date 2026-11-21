FROM python:3.12-slim-bookworm AS build

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /src
COPY pyproject.toml README.md ./
COPY nzbvfs_bench ./nzbvfs_bench
RUN python -m pip install --no-cache-dir --prefix=/install .

FROM python:3.12-slim-bookworm

# Links the GHCR package to the repo, so its access (and the estate pull
# secret) follows the repository rather than a private unlinked package.
LABEL org.opencontainers.image.source=https://github.com/TheDancingDeveloper-org/nzbvfs

# ffprobe gives each release its real bitrate (design §3.3); without it the
# harness falls back to --bitrate-mbps.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# The Job runs with a read-only root filesystem: no bytecode writes, unbuffered
# output so the summary and the delimited report reach the pod log at once.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    NZBVFS_BENCH_MOUNT=/mnt/nzbvfs \
    NZBVFS_BENCH_OUT=/out

COPY --from=build /install /usr/local

# uid/gid 1000 owns the FUSE mount on Node B (user_id=1000, allow_other).
USER 1000:1000
WORKDIR /out

ENTRYPOINT ["nzbvfs-bench"]
CMD ["run"]
