FROM rust:1.94-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY migrations migrations
COPY src src
COPY tests tests
RUN cargo test --locked && cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /app/target/release/event-ledger /usr/local/bin/event-ledger
WORKDIR /data
ENV EVENT_BIND=0.0.0.0:3000
VOLUME ["/data"]
EXPOSE 3000
ENTRYPOINT ["/usr/local/bin/event-ledger"]
