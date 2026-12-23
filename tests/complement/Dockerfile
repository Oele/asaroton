# Complement conformance image for asaroton.
# Built from the repository root:  docker build -t complement-asaroton -f tests/complement/Dockerfile .
#
# Complement contract (see complement/README.md "Image requirements"):
#  - EXPOSE 8008 (client, plain HTTP) and 8448 (federation, HTTPS)
#  - SERVER_NAME env var at runtime; CMD may run multiple times
#  - trust the CA at /complement/ca/ca.crt and present a cert signed by /complement/ca/ca.key
#  - HEALTHCHECK until GET /_matrix/client/versions returns 200
#  - registration shared secret "complement" for /_synapse/admin/v1/register (optional)

# The storage the entrypoint configures: postgres, or sqlite or mysql with the build feature it
# needs. scripts/complement.sh sets both arguments from COMPLEMENT_DATABASE.
ARG ASAROTON_DATABASE=postgres

FROM rust:1-bookworm AS builder
# Cargo features of the homeserver: "sqlite-pilot" or "mysql-pilot".
ARG ASAROTON_FEATURES=""
WORKDIR /src
COPY . .
# A copy taken right after linking can come out with zeroes where the binary's data should be
# (the kernel still reports the unwritten pages as a hole and cp skips them); the server then
# dies at its first random number. Flush the file before copying it and compare the copy.
# The target cache is shared by every checkout that builds this image, and COPY keeps the
# files' times: a crate built from another checkout more recently than this one's sources
# were changed would pass for up to date, and the server would be built against it (it did:
# "no method named ..." on 2026-11-28). The workspace's own sources get the time of this build
# first, so they are always compiled from what was copied; the dependencies stay cached.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target,sharing=locked \
    find crates -type f -exec touch {} + \
    && cargo build --locked --release -p asaroton ${ASAROTON_FEATURES:+--features "$ASAROTON_FEATURES"} \
    && sync target/release/asaroton \
    && cp target/release/asaroton /asaroton \
    && cmp target/release/asaroton /asaroton

FROM debian:bookworm-slim AS server
# scripts/complement.sh removes the untagged images this label marks.
LABEL org.asaroton.complement=1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl openssl \
    && rm -rf /var/lib/apt/lists/*

# One stage per storage; only the one that is asked for is built.
FROM server AS storage-postgres
RUN apt-get update && apt-get install -y --no-install-recommends postgresql postgresql-contrib \
    && rm -rf /var/lib/apt/lists/*

FROM server AS storage-sqlite
RUN apt-get update && apt-get install -y --no-install-recommends eatmydata \
    && rm -rf /var/lib/apt/lists/*

# Debian has no MySQL 8.4. Take the server out of Oracle's image, with the libraries it uses
# other than glibc's own: Debian's glibc is newer than the one it was built for.
FROM mysql:8.4 AS mysql-files
RUN lib=/opt/mysql/lib64/mysql \
    && mkdir -p /opt/mysql/bin /opt/mysql/share $lib/plugin $lib/private \
    && cp /usr/sbin/mysqld /opt/mysql/bin/ \
    && cp -r /usr/share/mysql-8.4 /opt/mysql/share/ \
    && cp /usr/lib64/mysql/plugin/component_reference_cache.so $lib/plugin/ \
    && cp -r /usr/lib64/mysql/private/icudt* $lib/private/ \
    && ldd /usr/sbin/mysqld | awk '$3 ~ /^\// { print $3 }' \
         | grep -vE '/lib(c|m|dl|rt|pthread)\.so' | xargs -I{} cp -L {} $lib/private/

FROM server AS storage-mysql
COPY --from=mysql-files /opt/mysql /opt/mysql
# The data directory is made here, so that a homeserver starts as fast as the others.
RUN useradd --system --home-dir /var/lib/mysql --create-home mysql \
    && LD_LIBRARY_PATH=/opt/mysql/lib64/mysql/private /opt/mysql/bin/mysqld --no-defaults --user=mysql \
         --basedir=/opt/mysql --datadir=/var/lib/mysql/data --initialize-insecure

FROM storage-${ASAROTON_DATABASE}
COPY --from=builder /asaroton /usr/local/bin/asaroton
COPY tests/complement/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENV SERVER_NAME=localhost
ARG ASAROTON_DATABASE
ENV ASAROTON_DATABASE=$ASAROTON_DATABASE
EXPOSE 8008 8448
HEALTHCHECK --interval=1s --timeout=1s --start-period=1s --retries=60 \
  CMD curl -fsS http://localhost:8008/_matrix/client/versions || exit 1
ENTRYPOINT ["/entrypoint.sh"]
