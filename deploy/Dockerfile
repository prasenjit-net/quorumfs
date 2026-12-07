# The quorumfs demo node (deploy/demo). Build from the repository root:
#
#   docker build -f deploy/Dockerfile -t quorumfs-demo:local .

# A fixed Rust version, so a rebuild uses the same compiler.
FROM rust:1.100-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked --manifest-path deploy/demo/Cargo.toml \
    && cp deploy/demo/target/release/quorumfs-demo /quorumfs-demo \
    && mkdir /empty

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /quorumfs-demo /quorumfs-demo
# A mount point the nonroot user owns, so a fresh named volume there is writable
# (`quorumfs-demo certs /certs` in compose.yaml).
COPY --from=build --chown=nonroot:nonroot /empty /certs
# Gossip (UDP), data (QUIC, UDP) and the HTTP API.
EXPOSE 7946/udp 7947/udp 8080/tcp
ENTRYPOINT ["/quorumfs-demo"]
