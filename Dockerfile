# Release image for asaroton. Build from the repository root:
#   docker build -t asaroton .
# It runs on PostgreSQL, SQLite or MySQL, as the configuration says.
# The binary links rustls and sqlx (pure Rust), so the runtime image only needs CA roots.

FROM rust:1-bookworm AS builder
WORKDIR /src
COPY . .
# Cargo compares source timestamps with artifacts in the shared target cache. A checkout
# with older timestamps still needs its own workspace crates rebuilt. Hold the cache
# until the binary has been copied out, as in the Complement build.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target,sharing=locked \
    find crates -type f -exec touch {} + \
    && cargo build --locked --release -p asaroton --message-format=json-render-diagnostics > /tmp/build.jsonl \
    && sync target/release/asaroton \
    && cp target/release/asaroton /asaroton \
    && cmp target/release/asaroton /asaroton \
    && python3 scripts/copy-dependency-notices.py /licenses < /tmp/build.jsonl \
    && rust_docs="$(rustc --print sysroot)/share/doc/rust" \
    && mkdir -p /licenses/rust-std \
    && cp -R "$rust_docs/COPYRIGHT-library.html" "$rust_docs/licenses" /licenses/rust-std/ \
    && install -m 0644 LICENSE NOTICE /licenses/ \
    && chmod -R a+rX /licenses \
    && rm /tmp/build.jsonl

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /asaroton /usr/local/bin/asaroton
# Keep Asaroton's licence with the binary and the dependency notices from this build.
COPY --from=builder /licenses/ /usr/share/doc/asaroton/
# Mount the configuration, media and optional SQLite database here.
VOLUME ["/data"]
EXPOSE 8008 8448
ENTRYPOINT ["/usr/local/bin/asaroton"]
CMD ["--config", "/data/asaroton.toml", "serve"]
