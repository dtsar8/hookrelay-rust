FROM rust:1-bookworm AS builder
WORKDIR /app

# Cache dependency build in its own layer: stub main/lib until sources land.
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src \
 && echo 'fn main() {}' > src/main.rs \
 && touch src/lib.rs \
 && cargo build --release \
 && rm -rf src target/release/deps target/release/.fingerprint

COPY . .
# Touch sources: context files keep host mtimes older than the stub binary
# built above, and Cargo would otherwise consider the stub "fresh".
RUN find src -name '*.rs' -exec touch {} + \
 && cargo build --release \
 && strip target/release/rusthook \
 && cp target/release/rusthook /usr/local/bin/rusthook

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home rusthook

COPY --from=builder /usr/local/bin/rusthook /usr/local/bin/rusthook

USER rusthook
EXPOSE 8080
ENTRYPOINT ["rusthook"]
