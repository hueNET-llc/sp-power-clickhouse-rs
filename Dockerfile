FROM rust:1-alpine AS builder

RUN apk add --no-cache musl-dev

WORKDIR /app

# Cache dependency builds separately from the source
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && \
    echo "fn main() {}" > src/main.rs && \
    cargo build --release && \
    rm -rf src

# tables.sql is compiled into the binary
COPY tables.sql ./
COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata

COPY --from=builder /app/target/release/sp-power-clickhouse-rs /usr/local/bin/sp-power-clickhouse-rs
COPY tables.sql /usr/share/sp-power-clickhouse-rs/tables.sql

ENTRYPOINT ["/usr/local/bin/sp-power-clickhouse-rs"]
