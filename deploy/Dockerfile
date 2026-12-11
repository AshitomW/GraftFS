# Build from the parent directory containing sibling `graft/` and `graftfs/`:
#   docker build -f graftfs/deploy/Dockerfile -t graftfs:latest .

FROM rust:1.93-bookworm AS builder
WORKDIR /src

COPY graft ./graft
COPY graftfs ./graftfs

WORKDIR /src/graftfs
RUN cargo build --release -p graftfs-cli --bin graftfs --bin graftfs-bench

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates procps && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/graftfs/target/release/graftfs /usr/local/bin/graftfs
COPY --from=builder /src/graftfs/target/release/graftfs-bench /usr/local/bin/graftfs-bench

ENTRYPOINT ["/usr/local/bin/graftfs"]

