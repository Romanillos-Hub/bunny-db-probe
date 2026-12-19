FROM rust:1.100.0-slim-bookworm AS build
WORKDIR /src
ENV CARGO_NET_RETRY=10
# The commit goes into every report, so a result can be traced to its code.
ARG PROBE_COMMIT
ENV PROBE_COMMIT=${PROBE_COMMIT}
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
 && cp target/release/bunny-db-probe /probe

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /probe /app/server
EXPOSE 8080
ENTRYPOINT ["/app/server"]
