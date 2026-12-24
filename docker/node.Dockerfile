# agentnet-node: one node of a development network.
# Built from the workspace root: docker build -f docker/node.Dockerfile .
FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p chain-node

FROM debian:bookworm-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin agentnet
COPY --from=build /src/target/release/agentnet-node /usr/local/bin/agentnet-node
# Mount point for --data-dir; a named volume takes this owner the first time.
RUN mkdir /data && chown agentnet /data
USER agentnet
EXPOSE 7000
ENTRYPOINT ["agentnet-node"]
CMD ["--listen", "0.0.0.0:7000"]
