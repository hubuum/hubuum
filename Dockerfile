# syntax=docker/dockerfile:1
FROM docker.io/library/rust:1.100.0-alpine3.24@sha256:8d0e82abfdf9a38071e07cabc5afba4ddbe077631a80e4e742a760c38beadc33 AS builder

ARG CARGO_BUILD_FLAGS="-F tls-rustls -F tls-openssl --locked --release"
# Keep both build steps on the same optimized profile with a smaller link working set.
ARG CARGO_PROFILE_RELEASE_LTO=thin

WORKDIR /usr/src/hubuum

# Rust's Alpine target produces static executables. pq-sys builds its bundled
# libpq source, and the static OpenSSL archives retain TLS support for both the
# server and embedded migration runner.
RUN apk add --no-cache build-base openssl-dev openssl-libs-static perl pkgconf

# Copy manifests first for dependency-layer caching. Keep this list in exact
# parity with the workspace members in Cargo.toml.
COPY Cargo.toml Cargo.lock ./
COPY crates/hubuum-artifacts/Cargo.toml ./crates/hubuum-artifacts/Cargo.toml
COPY crates/hubuum-budget/Cargo.toml ./crates/hubuum-budget/Cargo.toml
COPY crates/hubuum-event-rendering/Cargo.toml ./crates/hubuum-event-rendering/Cargo.toml
COPY crates/hubuum-auth-core/Cargo.toml ./crates/hubuum-auth-core/Cargo.toml
COPY crates/hubuum-auth-ldap/Cargo.toml ./crates/hubuum-auth-ldap/Cargo.toml
COPY crates/hubuum-auth-oidc/Cargo.toml ./crates/hubuum-auth-oidc/Cargo.toml
COPY crates/hubuum-auth-oauth/Cargo.toml ./crates/hubuum-auth-oauth/Cargo.toml
COPY crates/hubuum-computed-fields/Cargo.toml ./crates/hubuum-computed-fields/Cargo.toml
COPY crates/hubuum-domain/Cargo.toml ./crates/hubuum-domain/Cargo.toml
COPY crates/hubuum-event-sink-amqp/Cargo.toml ./crates/hubuum-event-sink-amqp/Cargo.toml
COPY crates/hubuum-event-sink-email/Cargo.toml ./crates/hubuum-event-sink-email/Cargo.toml
COPY crates/hubuum-event-sink-valkey/Cargo.toml ./crates/hubuum-event-sink-valkey/Cargo.toml
COPY crates/hubuum-event-sink-webhook/Cargo.toml ./crates/hubuum-event-sink-webhook/Cargo.toml
COPY crates/hubuum-event-sinks-common/Cargo.toml ./crates/hubuum-event-sinks-common/Cargo.toml
COPY crates/hubuum-events-core/Cargo.toml ./crates/hubuum-events-core/Cargo.toml
COPY crates/hubuum-outbound-http/Cargo.toml ./crates/hubuum-outbound-http/Cargo.toml
COPY crates/hubuum-query/Cargo.toml ./crates/hubuum-query/Cargo.toml
COPY crates/hubuum-regex/Cargo.toml ./crates/hubuum-regex/Cargo.toml
COPY crates/hubuum-scale-benchmark/Cargo.toml ./crates/hubuum-scale-benchmark/Cargo.toml
COPY crates/hubuum-scale-core/Cargo.toml ./crates/hubuum-scale-core/Cargo.toml
COPY crates/hubuum-secrets/Cargo.toml ./crates/hubuum-secrets/Cargo.toml
COPY crates/hubuum-schema-diagnostics/Cargo.toml ./crates/hubuum-schema-diagnostics/Cargo.toml
COPY crates/hubuum-storage-core/Cargo.toml ./crates/hubuum-storage-core/Cargo.toml
COPY crates/hubuum-storage-conformance/Cargo.toml ./crates/hubuum-storage-conformance/Cargo.toml
COPY crates/hubuum-storage-memory/Cargo.toml ./crates/hubuum-storage-memory/Cargo.toml
COPY crates/hubuum-storage-postgres/Cargo.toml ./crates/hubuum-storage-postgres/Cargo.toml
COPY crates/hubuum-task-core/Cargo.toml ./crates/hubuum-task-core/Cargo.toml
COPY crates/hubuum-templates/Cargo.toml ./crates/hubuum-templates/Cargo.toml

# Build dependencies against dummy targets. Benchmark targets are removed from
# the copied manifests because benchmark sources are not present in this layer.
# Keep Cargo sources and compiled dependencies in the exported layer: cache
# mounts are not restored by GitHub Actions' remote BuildKit cache.
RUN find . -name Cargo.toml -exec sh -c ' \
    for manifest do \
        awk '\'' \
            /^\[\[bench\]\]$/ { skip = 1; next } \
            /^\[\[/ { skip = 0 } \
            /^\[/ && !/^\[\[/ { skip = 0 } \
            !skip { print } \
        '\'' "$manifest" > "$manifest.docker" && mv "$manifest.docker" "$manifest"; \
    done \
    ' sh {} + && \
    mkdir -p src/bin && \
    find crates -mindepth 2 -maxdepth 2 -name Cargo.toml \
        -exec sh -c 'mkdir -p "$(dirname "$1")/src" && echo "pub fn dummy() { }" > "$(dirname "$1")/src/lib.rs"' sh {} \; && \
    echo "fn main() {}" > src/main.rs && \
    echo "pub fn dummy() {}" > src/lib.rs && \
    echo "fn main() {}" > src/bin/admin.rs && \
    echo "fn main() {}" > src/bin/openapi.rs && \
    mkdir -p crates/hubuum-templates/src/bin && \
    echo "fn main() {}" > crates/hubuum-templates/src/bin/hubuum-template-worker.rs && \
    cargo build ${CARGO_BUILD_FLAGS} --features embedded-migrations \
        --bin hubuum-server --bin hubuum-admin --bin hubuum-template-worker && \
    rm -rf src && \
    find crates -mindepth 2 -maxdepth 2 -type d -name src -exec rm -rf {} +

COPY . .

RUN find . -name Cargo.toml -exec sh -c ' \
    for manifest do \
        awk '\'' \
            /^\[\[bench\]\]$/ { skip = 1; next } \
            /^\[\[/ { skip = 0 } \
            /^\[/ && !/^\[\[/ { skip = 0 } \
            !skip { print } \
        '\'' "$manifest" > "$manifest.docker" && mv "$manifest.docker" "$manifest"; \
    done \
    ' sh {} +

# Link one release binary at a time. Keep the dependency cache stage parallel.
ARG CARGO_BUILD_JOBS=1
ARG HUBUUM_BUILD_GIT_SHA="unknown"
RUN find ./src ./crates -path '*/src/*' -type f -exec touch {} + && \
    HUBUUM_BUILD_GIT_SHA="${HUBUUM_BUILD_GIT_SHA}" \
    cargo build ${CARGO_BUILD_FLAGS} --features embedded-migrations \
        --bin hubuum-server --bin hubuum-admin --bin hubuum-template-worker && \
    cp target/release/hubuum-server /tmp/ && \
    cp target/release/hubuum-admin /tmp/ && \
    cp target/release/hubuum-template-worker /tmp/

RUN strip /tmp/hubuum-server /tmp/hubuum-admin /tmp/hubuum-template-worker

FROM scratch AS release-artifacts

COPY --from=builder /tmp/hubuum-server /hubuum-server
COPY --from=builder /tmp/hubuum-admin /hubuum-admin
COPY --from=builder /tmp/hubuum-template-worker /hubuum-template-worker

FROM docker.io/library/alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG HUBUUM_UID="10001"
ARG HUBUUM_GID="10001"

RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates && \
    addgroup -S -g "${HUBUUM_GID}" hubuum && \
    adduser -S -D -H -u "${HUBUUM_UID}" -G hubuum hubuum

COPY --from=builder /tmp/hubuum-server /usr/local/bin/hubuum-server
COPY --from=builder /tmp/hubuum-admin /usr/local/bin/hubuum-admin
COPY --from=builder /tmp/hubuum-template-worker /usr/local/bin/hubuum-template-worker
COPY entrypoint.sh /entrypoint.sh
RUN chmod 0755 /entrypoint.sh

EXPOSE 8080

USER hubuum:hubuum

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD xargs -0 /entrypoint.sh --container-healthcheck < /proc/1/cmdline

ENTRYPOINT ["/entrypoint.sh"]
