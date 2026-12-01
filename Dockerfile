# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS build

WORKDIR /src

# Cache dependency compilation separately from application sources
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src \
    && echo '' > src/lib.rs \
    && echo 'fn main() {}' > src/main.rs \
    && cargo build --release \
    && rm -rf src

COPY src ./src
COPY starters ./starters
COPY rules ./rules
COPY functions ./functions
# The AI builder embeds these guides with include_str!("../FUNCTIONS.md"/"../RULES.md").
COPY FUNCTIONS.md RULES.md ./
RUN touch src/lib.rs src/main.rs && (cargo build --release --locked 2>/dev/null || cargo build --release)

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 65532 --no-create-home nonroot

COPY --from=build /src/target/release/m-dash /usr/local/bin/m-dash

WORKDIR /app
ENV MDASH_PORT=8090
EXPOSE 8090

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:${MDASH_PORT}/healthz || exit 1

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/m-dash"]
