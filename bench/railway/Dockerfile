FROM rust:1.100-bookworm AS build
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
COPY engine/Cargo.toml engine/Cargo.lock ./
COPY engine/crates/ crates/
COPY bench/railway/ bench/railway/
RUN sh bench/railway/attach-workspace.sh \
    && cargo build --locked --release -p defuse-bench-railway

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /build/target/release/defuse-bench-railway /usr/local/bin/
COPY --chmod=755 bench/railway/worker.sh /usr/local/bin/defuse-bench-worker
USER 65534:65534
CMD ["/usr/local/bin/defuse-bench-worker"]
