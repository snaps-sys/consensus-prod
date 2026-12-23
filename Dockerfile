FROM rust:1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY src ./src

RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=consensus-target,target=/src/target \
    cargo build --release --locked --bin consensus-rs \
    && install -m 0755 /src/target/release/consensus-rs /usr/local/bin/consensus-rs \
    && mkdir -p /data \
    && chown 1000:1000 /data

FROM gcr.io/distroless/cc-debian12

COPY --from=builder --chown=1000:1000 /data /data
COPY --from=builder /usr/local/bin/consensus-rs /usr/local/bin/consensus-rs

USER 1000:1000

ENTRYPOINT ["/usr/local/bin/consensus-rs"]
