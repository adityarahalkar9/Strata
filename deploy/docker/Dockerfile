# Multi-stage production container build for Strata broker, CLI, and benchmark harness
FROM rust:1.100-slim-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY configs ./configs
COPY proto ./proto

RUN cargo build --release --locked \
    -p strata-broker \
    -p strata-cli \
    -p strata-bench

FROM debian:bookworm-slim AS runtime

RUN useradd --system --uid 10001 --create-home strata \
    && mkdir -p /var/lib/strata /etc/strata \
    && chown -R strata:strata /var/lib/strata /etc/strata

COPY --from=builder /src/target/release/strata-broker /usr/local/bin/strata-broker
COPY --from=builder /src/target/release/stratactl /usr/local/bin/stratactl
COPY --from=builder /src/target/release/strata-bench /usr/local/bin/strata-bench
COPY configs/prod-broker.toml /etc/strata/broker.toml

USER strata
EXPOSE 9092 9093 9100
VOLUME ["/var/lib/strata"]

ENTRYPOINT ["/usr/local/bin/strata-broker"]
CMD ["/etc/strata/broker.toml"]
