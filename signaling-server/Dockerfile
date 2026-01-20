FROM rust:latest as builder

WORKDIR /usr/src/app
COPY . .
RUN cargo install --path signaling-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/cargo/bin/signaling-server /usr/local/bin/signaling-server
COPY --from=builder /usr/src/app/frontend /usr/src/app/frontend

WORKDIR /usr/src/app
CMD ["signaling-server"]
