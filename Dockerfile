# syntax=docker/dockerfile:1

FROM rust:1.100-bookworm AS chef
WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

RUN cargo install cargo-chef --version 0.1.78 --locked

FROM chef AS planner

COPY engine/Cargo.toml engine/Cargo.lock ./
COPY engine/crates/ crates/
RUN cargo chef prepare --recipe-path /recipe.json

FROM chef AS build

COPY --from=planner /recipe.json ./recipe.json
RUN cargo chef cook --locked --release -p defuse-broker --bin defuse-broker --features phase-timings --recipe-path recipe.json

COPY engine/Cargo.toml engine/Cargo.lock ./
COPY engine/crates/ crates/
RUN cargo build --locked --release -p defuse-broker --bin defuse-broker --features phase-timings \
    && install -D -m 0755 -s target/release/defuse-broker /out/defuse-broker

FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=build /out/defuse-broker /usr/local/bin/defuse-broker
COPY engine/LICENSES/AGPL-3.0-only.txt /usr/share/licenses/defuse-broker/LICENSE

ENV HOME=/home/nonroot
WORKDIR /etc/defuse
COPY config/production.toml /etc/defuse/config/production.toml
USER 65532:65532
EXPOSE 7200

RUN ["/usr/local/bin/defuse-broker", "--version"]
ENTRYPOINT ["/usr/local/bin/defuse-broker"]
CMD ["--config", "/etc/defuse/config/production.toml"]
