# The pinned pgvector image with pg_textsearch 1.3.1 preloaded: the Postgres of every CI service
# and test container (.github/ci-images.yaml's pgvector-textsearch row). The
# pgvector-textsearch-image job in ci.yaml calls ci-image-build.yaml to publish it, for linux/amd64
# and linux/arm64, since CI's jobs run on runners of both. The base is a multi-platform index,
# so each FROM below resolves to the base of the platform the leg builds.
#
# The builder contains the toolchain. The final image keeps only the base, the extension
# files, their license and the preload setting. initdb copies postgresql.conf.sample into each
# new cluster. A server that overrides shared_preload_libraries with `-c` must include
# pg_textsearch.
#
# The commit below is packages/daemon/docker/worker.Dockerfile's ARG PG_TEXTSEARCH_COMMIT copied
# across, as .github/docker/browser.Dockerfile holds it too.

FROM ghcr.io/cybermonklabs/legion/ci@sha256:2358fcba361ed2233a5ed81b5fe4ca779ccb304120ce531a3bf51c0ed7e2bc11 AS builder

# The base's pgdg source provides postgresql-server-dev-18; with_llvm=no skips PGXS's clang bitcode.
# The headers are the base server's own version ($PG_VERSION): a module built against an older
# minor release works on a newer server, not the reverse. When pgdg drops that version, this build
# fails and the base row moves.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential postgresql-server-dev-18="$PG_VERSION" git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src/pg_textsearch
# v1.3.1. Fetch the commit directly so a moved tag cannot change the source.
RUN git init \
    && git fetch --depth 1 https://github.com/timescale/pg_textsearch.git 578ff529894992fb9e67cae4c69424e65c84868e \
    && git checkout --detach FETCH_HEAD \
    && make PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config with_llvm=no \
    && make PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config install with_llvm=no DESTDIR=/install

FROM ghcr.io/cybermonklabs/legion/ci@sha256:2358fcba361ed2233a5ed81b5fe4ca779ccb304120ce531a3bf51c0ed7e2bc11

COPY --from=builder /install/usr/lib/postgresql/18/lib/pg_textsearch.so /usr/lib/postgresql/18/lib/
COPY --from=builder /install/usr/share/postgresql/18/extension/pg_textsearch.control /install/usr/share/postgresql/18/extension/pg_textsearch--*.sql /usr/share/postgresql/18/extension/
# The PostgreSQL License asks that its notice go with every copy; this image is public.
COPY --from=builder /src/pg_textsearch/LICENSE /usr/share/doc/pg_textsearch/copyright

# initdb copies this sample into each new cluster. Appending follows the base image's symlink.
RUN <<'SH'
set -eu
sample=/usr/share/postgresql/18/postgresql.conf.sample
preload="shared_preload_libraries = 'pg_textsearch'"
printf '\n%s\n' "$preload" >> "$sample"

grep -Eq "^default_version[[:space:]]*=[[:space:]]*'1[.]3[.]1'[[:space:]]*$" /usr/share/postgresql/18/extension/pg_textsearch.control \
    || { echo 'pg_textsearch.control: expected default_version 1.3.1' >&2; exit 1; }
test -f /usr/lib/postgresql/18/lib/pg_textsearch.so \
    || { echo 'pg_textsearch.so: missing from pkglibdir' >&2; exit 1; }
grep -Fxq "$preload" "$sample" \
    || { echo 'postgresql.conf.sample: missing pg_textsearch in shared_preload_libraries' >&2; exit 1; }

scratch=$(mktemp -d)
trap 'gosu postgres pg_ctl -D "$scratch/data" -m immediate -w stop >/dev/null 2>&1 || true; rm -rf "$scratch"' EXIT
chown postgres:postgres "$scratch"
gosu postgres initdb -D "$scratch/data"
# Do not override shared_preload_libraries: the smoke test must read the copied sample.
gosu postgres pg_ctl -D "$scratch/data" -l "$scratch/postgres.log" -o "-c listen_addresses='' -k $scratch" -w start \
    || { cat "$scratch/postgres.log" || true; echo 'pg_textsearch: PostgreSQL failed to start' >&2; exit 1; }
query() {
    gosu postgres psql -XAt -v ON_ERROR_STOP=1 -h "$scratch" -d postgres -c "$1"
}
loaded=$(query 'SHOW shared_preload_libraries')
[ "$loaded" = pg_textsearch ] \
    || { echo "shared_preload_libraries: expected pg_textsearch, got '$loaded'" >&2; exit 1; }
version=$(query "SELECT default_version FROM pg_available_extensions WHERE name = 'pg_textsearch'")
[ "$version" = 1.3.1 ] \
    || { echo "pg_available_extensions: expected pg_textsearch 1.3.1, got '$version'" >&2; exit 1; }
query 'CREATE EXTENSION pg_textsearch'
gosu postgres pg_ctl -D "$scratch/data" -m fast -w stop
rm -rf "$scratch"
trap - EXIT
SH
