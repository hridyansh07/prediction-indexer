FROM rust:1.85-bookworm AS builder

# Laid out as in the repository: the recorder reads the ingester's envelope and
# seal crates by relative path.
WORKDIR /build/splices/txline
COPY ingester/Cargo.toml /build/ingester/Cargo.toml
COPY ingester/crates/ /build/ingester/crates/
COPY encoder/rust/ /build/encoder/rust/
COPY splices/txline/ ./
RUN cargo build --locked --release

FROM debian:bookworm-slim

ARG APP_UID=10001
ARG APP_GID=10001

RUN groupadd --gid "${APP_GID}" indexer \
    && useradd --uid "${APP_UID}" --gid "${APP_GID}" \
        --create-home --shell /usr/sbin/nologin indexer \
    && mkdir -p /var/lib/prediction-indexer \
    && chown indexer:indexer /var/lib/prediction-indexer

COPY --from=builder /build/splices/txline/target/release/txline-capture /usr/local/bin/txline-capture

USER indexer:indexer
ENTRYPOINT ["/usr/local/bin/txline-capture"]
