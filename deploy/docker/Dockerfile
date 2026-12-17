# syntax=docker/dockerfile:1.7
# =============================================================================
# Multi-stage production Dockerfile for doris-sync-engine
# Builds: dse-server, dse (CLI), and dse-worker (worker binary).
#
# Pinned base images (override via --build-arg for offline company mirror):
#   - RUST_IMAGE=rust:1.95.0-bookworm
#       Matches workspace rust-version = "1.95" and Debian 12 (bookworm) glibc
#       so dynamically linked binaries match the runtime stage ABI.
#   - DEBIAN_IMAGE=debian:12.10-slim
#       Minimal Debian 12 runtime compatible with Oracle Instant Client 23ai
#       (requires glibc >= 2.28 and libaio1).
#
# Oracle Instant Client:
#   Downloaded from the official Oracle distribution URL (or overridden with
#   an internal mirror URL via ORACLE_IC_URL) and verified against the caller-
#   supplied SHA-256 checksum (ORACLE_IC_SHA256).
#
# Security:
#   - No secrets, credentials, or .env files are baked into any layer.
#   - Runtime executes as non-root UID/GID 10001 (user `dse`) with binaries
#     marked 0555 and supports Kubernetes readOnlyRootFilesystem: true.
# =============================================================================

ARG RUST_IMAGE=rust:1.95.0-bookworm
ARG DEBIAN_IMAGE=debian:12.10-slim

# -----------------------------------------------------------------------------
# Stage 1: Rust workspace builder
# -----------------------------------------------------------------------------
FROM ${RUST_IMAGE} AS builder

# Set to "--offline" when building inside an air-gapped network with vendored
# crates configured in .cargo/config.toml.
ARG CARGO_OFFLINE=""
# Name of the worker binary target in the Cargo workspace.
ARG WORKER_BIN=dse-worker

WORKDIR /src

# Copy manifests first to leverage Docker layer caching for dependencies.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

# Build dse-server, dse (CLI), and the worker binary (once present in workspace).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    set -eu; \
    mkdir -p /out; \
    cargo build --release --locked ${CARGO_OFFLINE} --bin dse-server --bin dse; \
    install -m 0555 target/release/dse-server /out/dse-server; \
    install -m 0555 target/release/dse /out/dse; \
    if cargo metadata --no-deps --format-version 1 \
        | grep -q "\"name\":\"${WORKER_BIN}\""; then \
        cargo build --release --locked ${CARGO_OFFLINE} --bin "${WORKER_BIN}"; \
        install -m 0555 "target/release/${WORKER_BIN}" "/out/${WORKER_BIN}"; \
    else \
        echo "NOTE: binary target '${WORKER_BIN}' not yet present in workspace; skipping." >&2; \
    fi

# -----------------------------------------------------------------------------
# Stage 2: Official Oracle Instant Client fetcher & checksum verifier
# -----------------------------------------------------------------------------
FROM ${DEBIAN_IMAGE} AS oracle-ic

# Official Oracle Instant Client 23ai Basic Lite for Linux x86_64.
# For air-gapped environments, host the exact zip on an internal HTTPS mirror
# and pass --build-arg ORACLE_IC_URL=https://mirror.corp.local/...
ARG ORACLE_IC_URL="https://download.oracle.com/otn_software/linux/instantclient/2360000/instantclient-basiclite-linux.x64-23.6.0.24.10.zip"
# REQUIRED: Fill in the official SHA-256 digest verified from Oracle before building.
# Example:
#   docker build --build-arg ORACLE_IC_SHA256=<64-hex-sha256> -f deploy/docker/Dockerfile .
ARG ORACLE_IC_SHA256="REPLACE_WITH_OFFICIAL_ORACLE_SHA256"

RUN set -eu; \
    if [ -z "${ORACLE_IC_SHA256}" ] || [ "${ORACLE_IC_SHA256}" = "REPLACE_WITH_OFFICIAL_ORACLE_SHA256" ]; then \
        echo "ERROR: You must pass a verified ORACLE_IC_SHA256 build-arg matching ORACLE_IC_URL." >&2; \
        exit 1; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl unzip; \
    rm -rf /var/lib/apt/lists/*; \
    curl -fsSL "${ORACLE_IC_URL}" -o /tmp/instantclient.zip; \
    echo "${ORACLE_IC_SHA256}  /tmp/instantclient.zip" | sha256sum -c -; \
    mkdir -p /opt/oracle; \
    unzip -q /tmp/instantclient.zip -d /opt/oracle; \
    rm -f /tmp/instantclient.zip; \
    ic_dir="$(find /opt/oracle -maxdepth 1 -mindepth 1 -type d -name 'instantclient_*' | head -n 1)"; \
    if [ -z "${ic_dir}" ]; then \
        echo "ERROR: Expected instantclient_* directory inside zip." >&2; \
        exit 1; \
    fi; \
    mv "${ic_dir}" /opt/oracle/instantclient; \
    chmod -R a+rX,go-w /opt/oracle/instantclient

# -----------------------------------------------------------------------------
# Stage 3: Minimal non-root runtime image (read-only rootfs ready)
# -----------------------------------------------------------------------------
FROM ${DEBIAN_IMAGE} AS runtime

LABEL org.opencontainers.image.title="doris-sync-engine" \
      org.opencontainers.image.description="Oracle to Apache Doris CDC & batch sync engine (dse-server, dse-worker, dse CLI)" \
      org.opencontainers.image.source="https://internal.example.invalid/doris-sync-engine"

RUN set -eu; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates libaio1 tzdata; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --gid 10001 --system dse; \
    useradd --uid 10001 --gid 10001 --system --home-dir /nonexistent --no-create-home --shell /usr/sbin/nologin dse; \
    mkdir -p /opt/oracle/instantclient /etc/dse/tns /tmp /var/run/dse; \
    chown 10001:10001 /tmp /var/run/dse; \
    chmod 1777 /tmp; \
    chmod 0750 /var/run/dse

# Install verified Oracle Instant Client shared libraries and register with ldconfig.
COPY --from=oracle-ic /opt/oracle/instantclient /opt/oracle/instantclient
RUN echo "/opt/oracle/instantclient" > /etc/ld.so.conf.d/oracle-instantclient.conf && ldconfig

# Install compiled Rust binaries as read-only executables (0555).
COPY --from=builder /out/ /usr/local/bin/

ENV LD_LIBRARY_PATH=/opt/oracle/instantclient \
    TNS_ADMIN=/etc/dse/tns \
    TMPDIR=/tmp

# HTTP console/API/metrics (8080) and internal K8s leader RPC (18081).
EXPOSE 8080 18081

USER 10001:10001
WORKDIR /

ENTRYPOINT ["/usr/local/bin/dse-server"]
