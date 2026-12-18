# dse Oracle integration-test image: Linux arm64 Rust toolchain plus Oracle Instant Client 23
# (Basic Light) for ODPI-C (`oracle` / `odpic-sys` crates). macOS arm64 has no Instant Client,
# so `dev/it/run-oracle-it.sh` runs `cargo test --features it` inside this image.
#
# Build: dev/it/build-image.sh   (tag dse-oracle-it:dev)
#
# Pins:
# - Rust 1.95.0 (workspace rust-version), Debian bookworm, arm64 manifest digests below.
# - Instant Client 23.26.4.0.0 Basic Light for Linux ARM64, verified against the SHA-256 that
#   Oracle publishes on https://www.oracle.com/database/technologies/instant-client/linux-arm-aarch64-downloads.html
# Bookworm is used (not trixie) because Instant Client 23 links against libaio.so.1, which
# trixie renamed to libaio.so.1t64.

ARG IC_VERSION=23.26.4.0.0
ARG IC_DIR_VERSION=2326400
ARG IC_SHA256=61d55b028e9ba5792fbf497e9bcb8f2f14116ed81fc7a8625afc3dd5d0f28c27

# --- Stage 1: download and verify Instant Client (curl and unzip stay out of the final image)
FROM debian:bookworm-slim@sha256:2c7d65beae867ab7d97e2dac88cd42dc17224fe1bc8e763c350bc2ce34962a1f AS instantclient
ARG IC_VERSION
ARG IC_DIR_VERSION
ARG IC_SHA256
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /tmp/ic
RUN curl -fL --retry 3 -o ic.zip \
        "https://download.oracle.com/otn_software/linux/instantclient/${IC_DIR_VERSION}/instantclient-basiclite-linux.arm64-${IC_VERSION}.zip" \
    && echo "${IC_SHA256}  ic.zip" | sha256sum -c - \
    && unzip -q ic.zip \
    && mkdir -p /opt/oracle \
    && mv instantclient_23_* /opt/oracle/ic23 \
    && rm -rf /opt/oracle/ic23/META-INF ic.zip

# --- Stage 2: Rust build and test image
FROM rust:1.95.0-slim-bookworm@sha256:d81582a30689ffafaa04e2a9e117d39cc5032cb12eee8d6a5f26b1f215c1e3e8
# gcc and libc6-dev come with rust:slim; the rest is for build scripts (odpic-sys, ring,
# zstd-sys, libz-sys, libsqlite3-sys) and for Instant Client at run time (libaio1).
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        libaio1 \
        libsqlite3-dev \
        make \
        pkg-config \
        zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
COPY --from=instantclient /opt/oracle/ic23 /opt/oracle/ic23
ENV LD_LIBRARY_PATH=/opt/oracle/ic23 \
    ORACLE_IC_VERSION=23.26.4.0.0 \
    CARGO_BUILD_JOBS=3
# Fail the build if the client library cannot resolve its dependencies.
RUN ldd /opt/oracle/ic23/libclntsh.so | (! grep "not found")
WORKDIR /src
