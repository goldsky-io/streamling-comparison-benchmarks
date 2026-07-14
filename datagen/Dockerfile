# ---- build ----
FROM rust:1-bookworm AS build

# librdkafka is built from source (via rdkafka-sys) and the `ssl` feature links OpenSSL.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake libssl-dev libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release

# ---- runtime ----
# ponytail: debian-slim + system OpenSSL is the reliable path; distroless/cc +
# features=["ssl-vendored"] gives a smaller image if that ever matters. MSK SASL/SCRAM
# needs no cyrus libsasl at runtime (librdkafka implements SCRAM natively).
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --user-group --no-create-home datagen

COPY --from=build /app/target/release/datagen /usr/local/bin/datagen

USER 65532:65532

ENTRYPOINT ["/usr/local/bin/datagen"]
