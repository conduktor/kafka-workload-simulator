FROM rust:1.100.1-alpine AS build
RUN apk add --no-cache cmake g++ make jq pkgconf openssl-dev openssl-libs-static ca-certificates
WORKDIR /src
COPY Cargo.toml Cargo.lock LICENSE notices.sh demo.json ./
COPY src/ src/
COPY scenarios/ scenarios/
COPY tests/ tests/
ARG TARGETARCH
ENV OPENSSL_DIR=/usr OPENSSL_STATIC=1
RUN --mount=type=cache,id=simulator-registry-${TARGETARCH},target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=simulator-git-${TARGETARCH},target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=simulator-build-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --release --locked && cargo build --release --locked \
    && cp target/release/kafka-workload-simulator /simulator && sh notices.sh

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/conduktor/kafka-workload-simulator" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.title="Kafka Workload Simulator"
COPY --from=build /etc/ssl/cert.pem /etc/ssl/cert.pem
ENV SSL_CERT_FILE=/etc/ssl/cert.pem
COPY --from=build /licenses /licenses
COPY --from=build /simulator /simulator
USER 65532:65532
ENTRYPOINT ["/simulator"]
