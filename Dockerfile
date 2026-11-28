# Build the raftkv binaries, then copy them into a small runtime image.
FROM rust:1-slim AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --bins

FROM debian:bookworm-slim
COPY --from=build /src/target/release/raftkv-server \
                  /src/target/release/raftkv-cli \
                  /src/target/release/raftkv-bench \
                  /usr/local/bin/
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["raftkv-server"]
