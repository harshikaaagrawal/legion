# The image every CI job that can launch WebKit or Firefox runs in: Playwright's own browser
# host image, with the few tools the Dispatch end-to-end harness needs added at image-build
# time, so that no CI job installs a browser host package from Ubuntu's apt mirror pool
# (dispatch://INFRA-1443).
#
# .github/workflows/ci-image-build.yaml builds and publishes it, and .github/ci-images.yaml holds
# its row: `built: .github/docker/browser.Dockerfile` where a copied row holds `upstream:`, with
# the digest the two `container:` jobs of .github/workflows/dispatch-browser.yaml pin, `shard`
# and `alone`. They are named and not numbered: a line number in another file goes stale at the
# next edit there, and a job name is what a reader greps for anyway. ci.yaml declares no
# `container:` of its own: it reaches those jobs by calling that workflow.
#
# The base bakes the browsers and every host package they need under /ms-playwright, with
# PLAYWRIGHT_BROWSERS_PATH pointing at it, and its Playwright version is the one bun.lock
# resolves (1.64.1: `bun.lock#"@playwright/test@1.64.1"` and `bun.lock#"playwright@1.64.1"`).
# .github/scripts/check-playwright-version.sh refuses a
# head where the two disagree: it reads the base FROM below, finds that digest's row, and takes
# the Playwright release out of that row's upstream tag. The base is this repository's own copy
# of mcr.microsoft.com/playwright:v1.64.1-noble, row playwright-v1.64.1-noble-2f05f8a7;
# 990,220,611 bytes compressed in 7 layers for linux/amd64.
#
# PostgreSQL 18 carries pgvector and pg_textsearch 1.3.1, and the server's postgresql.conf.sample
# preloads pg_textsearch, so every cluster the Dispatch browser harness's own initdb makes
# preloads it (packages/dispatch/e2e/harness-postgres.ts).
#
# The file store the Dispatch browser suite uploads through, which CI ran as a `docker run` of
# chrislusf/seaweedfs:3.97 published on 127.0.0.1:18333. A job inside a container cannot reach a
# container the job started, so the binary is baked in below and the job starts it on that same
# address. The source is this repository's own copy of that image, row seaweedfs-3.97-bb05d66d
# of .github/ci-images.yaml; `weed` lives at /usr/bin/weed there and is a static ELF, so it
# needs nothing else copied with it.
#
# The SHA-256 of apt.postgresql.org's armored signing key, checked in both stages that read that
# repository (textsearch-build and the final stage) before apt reads one index signed by it: apt
# trusts every package the key signs, so a rotated or re-exported key has to fail this build and
# be read by a person rather than be trusted as served. It is the same key, from the same URL,
# that packages/daemon/docker/worker.Dockerfile fetches, and this value is that file's own ARG
# PGDG_KEY_SHA256 copied across; its header records which key it stands for, RSA-4096 B97B 0AFC
# AA1A 47F0 44F2 44A0 7FCC 7D46 ACCC 4CF8, uid "PostgreSQL Debian Repository". It is declared
# before the first FROM so both stages take one value.
ARG PGDG_KEY_SHA256=0144068502a1eddd2a0280ede10ef607d1ec592ce819940991203941564e8e76

# A named stage, and never `COPY --from=<a registry reference>`:
# .github/scripts/check-ci-images.sh reads a FROM argument and does not read a COPY --from, so
# the second form would take this digest past the gate that holds every CI image to a row of
# .github/ci-images.yaml.
FROM ghcr.io/cybermonklabs/legion/ci@sha256:bb05d66d2963b1cc48073190781c3dd29e2c4c88a2ae2986bf58e38c86d89c6e AS weed

# pg_textsearch is built from source in a stage of its own, so the final image carries only its
# installed files and none of postgresql-server-dev-18 or the source tree. The stage starts from
# the same Playwright base, whose git and curl it uses, and builds against noble-pgdg's 18, the
# server the final stage installs.
FROM ghcr.io/cybermonklabs/legion/ci@sha256:2f05f8a734509a7b3f26a912639488ee08f58a7b292d14d62271bcff9038768f AS textsearch-build
ARG PGDG_KEY_SHA256
# Use the same noble-pgdg headers and checked key as the server below.
# hadolint ignore=DL3008
RUN set -eu; \
    install -d /usr/share/postgresql-common/pgdg; \
    curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
      -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc; \
    printf '%s  %s\n' "$PGDG_KEY_SHA256" \
      /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc > /tmp/pgdg-key.sha256; \
    sha256sum --check --strict /tmp/pgdg-key.sha256; \
    rm -f /tmp/pgdg-key.sha256; \
    echo 'deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt noble-pgdg main' \
      > /etc/apt/sources.list.d/pgdg.list; \
    apt-get update; \
    apt-get install -y --no-install-recommends build-essential postgresql-server-dev-18; \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src/pg_textsearch
# v1.3.1, packages/daemon/docker/worker.Dockerfile's ARG PG_TEXTSEARCH_COMMIT copied across. Fetch
# the commit, not a movable tag, and skip PGXS's LLVM bitcode.
RUN git init \
    && git fetch --depth 1 https://github.com/timescale/pg_textsearch.git 578ff529894992fb9e67cae4c69424e65c84868e \
    && git checkout --detach FETCH_HEAD \
    && make PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config with_llvm=no \
    && make PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config with_llvm=no install DESTDIR=/install

FROM ghcr.io/cybermonklabs/legion/ci@sha256:2f05f8a734509a7b3f26a912639488ee08f58a7b292d14d62271bcff9038768f

LABEL org.opencontainers.image.source=https://github.com/cybermonklabs/legion
LABEL org.opencontainers.image.description="Playwright v1.64.1-noble with PostgreSQL 18, pgvector and pg_textsearch 1.3.1, weed, jq, python3 with PyYAML, flock, a C/C++ toolchain and a DejaVu core font: the image every CI job that can launch WebKit or Firefox runs in"

# What the base image already carries, read from its own config history and then from the built
# image rather than guessed: node 26 and npm (NODE_VERSION=26, not 24), yarn, curl, wget, gpg,
# ca-certificates (so the openssl CLI too, which `packages/dispatch/e2e/run-server.sh#openssl genrsa`
# needs), git,
# openssh-client, zstd, `flock` (util-linux is an Ubuntu base package), a `pwuser` at
# **uid 1001, gid 1001** -- not 1000 -- and the browsers at /ms-playwright. Its apt sources
# point at azure.archive.ubuntu.com, which this build inherits. A stalled mirror here fails one
# image build and no test job, which is the whole point of installing at build time.
# What it does not carry is a toolchain: its own build installs curl, wget, gpg,
# ca-certificates, nodejs, git, openssh-client and zstd, adds yarn through npm, and then runs
# `playwright-core install-deps`, which is the browsers' runtime libraries and no compiler.
# Read rather than inferred from an error: mcr.microsoft.com/playwright:v1.64.1-noble answers
# today with this base's own digest, none of the seven layers of its linux/amd64 manifest holds
# usr/bin/make, gcc, g++, cc or c++, and the 515 packages of its dpkg status hold no make, gcc,
# g++, binutils or libc6-dev. build-essential below is what answers for that, and says why.
ARG DEBIAN_FRONTEND=noninteractive

# PostgreSQL's own apt repository (apt.postgresql.org), because Ubuntu noble carries 16 and the
# harness's migration 0072 needs a `vector` extension built against the server it runs
# (packages/dispatch/e2e/harness-postgres.ts). noble-pgdg carries postgresql-18 18.6 and
# postgresql-18-pgvector 0.8.7.
# pg_textsearch is built above for the same server major.
ARG PG_MAJOR=18
ARG PGDG_KEY_SHA256
# The uid GitHub's ubuntu-24.04 runner runs as, and the uid that owns $GITHUB_WORKSPACE and
# every bind mount a `container:` job gets. `initdb` refuses to run as root, so the job runs the
# container as this uid -- and `initdb` refuses a uid with no passwd entry too. This base
# already answers for uid 1001: it is `pwuser`, created by the base image's own `adduser
# pwuser`. Nothing here creates that user, so the assertion block below is what holds the
# promise: a future base that numbers pwuser differently fails the build by name instead of
# publishing an image whose steps run as somebody else.
ARG RUNNER_UID=1001

# One layer for everything that is installed. The apt lists are removed in the same layer, so
# they never reach the pushed image.
RUN set -eux; \
    # postgresql-common's postinst runs `pg_createcluster` and so a whole `initdb` for a cluster
    # at /var/lib/postgresql/18/main that nothing here ever starts: the harness makes its own
    # under the run's temporary directory. Turning it off keeps both the build and the image
    # smaller.
    install -d /etc/postgresql-common; \
    echo 'create_main_cluster = false' > /etc/postgresql-common/createcluster.conf; \
    install -d /usr/share/postgresql-common/pgdg; \
    curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
      -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc; \
    # The key is checked before the source that trusts it is written, so no index signed by an
    # unexpected key is ever read. The ARG above says what the value is and where it came from.
    printf '%s  %s\n' "$PGDG_KEY_SHA256" \
      /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc > /tmp/pgdg-key.sha256; \
    sha256sum --check --strict /tmp/pgdg-key.sha256; \
    rm -f /tmp/pgdg-key.sha256; \
    echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt noble-pgdg main" \
      > /etc/apt/sources.list.d/pgdg.list; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      "postgresql-${PG_MAJOR}" \
      "postgresql-client-${PG_MAJOR}" \
      "postgresql-${PG_MAJOR}-pgvector" \
      python3 \
      # yaml, which .github/scripts/ci-tools.sh imports to read a row of
      # .github/ci-tools.yaml (its functions ci_tools__row and ci_tools_rows). GitHub's
      # ubuntu-24.04 runner carries PyYAML in its system python, so the second source every
      # tool install reads was written against an interpreter that has it; this base's python3
      # has it not. Without this package ./.github/actions/setup-bun dies with
      # `ModuleNotFoundError: No module named 'yaml'` in its second-source step, which runs
      # before any browser step of the jobs this image serves -- measured in runs 42564330394
      # and 42564284422, where all seven container legs of each died there.
      python3-yaml \
      util-linux \
      jq \
      # fc-list and fc-match, and the font the runner image resolves `sans-serif` to.
      # Measured: on ubuntu-24.04 `fc-match sans-serif` answers the system's DejaVuSans.ttf,
      # family "DejaVu Sans", style "Book", and in this base, which carries Playwright's
      # `tools` fonts and no DejaVu at all, it answers wqy-zenhei.ttc, family
      # "WenQuanYi Zen Hei", style "Regular" -- a CJK face with different metrics.
      # Every layout row of the suite measures text, and one of them, the reasoning link's padded
      # box (`packages/dispatch/e2e/agent-view.e2e.ts#on a phone the live view keeps a reasoning link's padded box off the line above`), failed by 0.8 px in runs
      # 42338254048, 42339402235 and 42340825955 for exactly that reason. fonts-dejavu-core is
      # 1.1 MB and makes the two machines resolve the same family. The assertion block below is
      # what holds the answer where it has to be.
      fontconfig \
      fonts-dejavu-core \
      # oven-sh/setup-bun extracts Bun's release zip with @actions/tool-cache, whose
      # extractZip execs `unzip` on Linux (dist/setup/index.js, extractZipNix). Without it
      # ./.github/actions/setup-bun fails in a container before anything else runs.
      unzip \
      # A C and C++ toolchain, for the dependency whose prebuilt binary is not there to be
      # downloaded: `bun install --frozen-lockfile` falls back to building that package from
      # source with node-gyp, which runs make and a compiler. The bare ubuntu-24.04 runner
      # these jobs ran on until this image carries build-essential, so that fallback compiled
      # there and nobody had to think about it. This container had nothing to fall back to:
      # job 128723749461 died inside `bun install` with
      # `gyp ERR! stack Error: not found: make` before a browser started, because
      # better-sqlite3 12.11.1's prebuilt download was answering 5xx through that run. No
      # green leg's log holds `node-gyp` at all, so the source build is the exception -- which
      # is what makes it worth carrying here rather than reading again at the next 5xx, since
      # an image that is occasionally less survivable than the runner it replaces is this
      # issue's own failure mode in a new coat.
      #
      # build-essential and not a hand-picked `make gcc g++`: gcc pulls libc6-dev and g++
      # pulls libstdc++-13-dev either way, so the trio is 41 new packages and 236 MiB
      # installed where the metapackage is 48 and 240 MiB -- 4.4 MiB for the name the runner
      # itself carries. Those figures are summed from noble's own package indexes against this
      # base's dpkg status rather than measured in a built image, which no machine outside CI
      # here can build.
      build-essential \
      # gst-inspect-1.0, which Playwright's own dependency list does not install: it ships the
      # GStreamer libraries and plugins WebKit links and loads, not the command-line tools. The
      # registry assertion below is the thing that needs it.
      gstreamer1.0-tools; \
    apt-get clean; \
    rm -rf /var/lib/apt/lists/*

# The `weed` of the stage above, in the one place a PATH lookup finds it.
COPY --from=weed /usr/bin/weed /usr/local/bin/weed
COPY --from=textsearch-build /install/usr/lib/postgresql/18/lib/pg_textsearch.so /usr/lib/postgresql/18/lib/
COPY --from=textsearch-build /install/usr/share/postgresql/18/extension/pg_textsearch.control /install/usr/share/postgresql/18/extension/pg_textsearch--*.sql /usr/share/postgresql/18/extension/
COPY --from=textsearch-build /src/pg_textsearch/LICENSE /usr/share/doc/pg_textsearch/copyright

# initdb copies this sample into each new cluster, including the harness's template.
RUN set -eu; \
    sharedir=$(/usr/lib/postgresql/18/bin/pg_config --sharedir); \
    printf "\nshared_preload_libraries = 'pg_textsearch'\n" >> "$sharedir/postgresql.conf.sample"

# initdb and pg_ctl live only in the version directory (the DISPATCH_E2E_PG_BIN the suite
# names); psql, pg_config and the rest are also reachable through postgresql-common's wrappers
# in /usr/bin. Appended, so nothing here shadows a runner tool of the same name.
ENV PATH="${PATH}:/usr/lib/postgresql/${PG_MAJOR}/bin"

# What this image promises, asserted at build time rather than in a CI step: a base or package
# change fails the build with the thing's own name rather than a browser row a day later.
RUN set -eux; \
    # The five GStreamer decoders WebKit plays media through, each `--exists`, which answers
    # from the registry this very command builds. All five are already in the base:
    # matroskademux and vp8dec from gstreamer1.0-plugins-good, h264parse from
    # gstreamer1.0-plugins-bad, avdec_h264 from gstreamer1.0-libav and vorbisdec from
    # gstreamer1.0-plugins-base, every one of them installed by the base image's own
    # `playwright-core install-deps`. Only gst-inspect-1.0 itself had to be added
    # (gstreamer1.0-tools, above).
    for element in matroskademux vp8dec h264parse avdec_h264 vorbisdec; do \
      gst-inspect-1.0 --exists "$element" \
        || { echo "::error::the GStreamer registry holds no $element"; exit 1; }; \
      echo "gst-inspect-1.0 --exists $element: present"; \
    done; \
    # Every tool the Dispatch end-to-end harness and run-server.sh reach for, and the toolchain
    # a source build of a dependency reaches for, proven here so a missing one fails the build
    # rather than a job. make, gcc and g++ are what build-essential installs; cc and c++ are the
    # update-alternatives links gcc's and g++'s own postinst registers. A node-gyp build reaches
    # for both kinds: the Makefile gyp writes leaves CC and CXX to make's built-in rules, which
    # are `cc` and `g++`, and its host compilers default to the literal `gcc` and `g++`
    # (node-gyp's gyp/pylib/gyp/generator/make.py). All five, so the build fails on a package
    # that went missing and on an alternative that was never registered alike.
    for tool in psql initdb pg_ctl pg_config python3 flock jq weed git openssl unzip tar curl \
      node fc-match make gcc g++ cc c++; do \
      command -v "$tool" >/dev/null || { echo "::error::the image holds no $tool"; exit 1; }; \
      printf '%-10s %s\n' "$tool" "$(command -v "$tool")"; \
    done; \
    # The uid every `container:` job of .github/workflows/dispatch-browser.yaml runs as
    # (`--user 1001`), which the base's own `adduser pwuser` answers for. Nothing in this file
    # creates it, so this read is what holds that promise: a base numbering pwuser differently
    # fails the build here by name, rather than publishing an image whose steps run as a uid
    # with no passwd entry -- which `initdb` refuses outright.
    getent passwd "${RUNNER_UID}" \
      || { echo "::error::no passwd entry holds uid ${RUNNER_UID}, which every container: job runs as"; exit 1; }; \
    # The generic family the docs site's screenshots and the suite's layout rows measure text
    # in. This image must answer it as GitHub's ubuntu-24.04 runner does, which is the whole
    # reason fonts-dejavu-core is installed above; without it fontconfig falls through to
    # Playwright's own CJK faces, whose metrics differ.
    expected='DejaVuSans.ttf: "DejaVu Sans" "Book"'; \
    answer=$(fc-match sans-serif); \
    echo "fc-match sans-serif: $answer"; \
    [ "$answer" = "$expected" ] \
      || { echo "::error::fc-match sans-serif answered '$answer', not '$expected'"; exit 1; }; \
    pg_config --version; \
    python3 --version; \
    # The module above, since `python3 --version` passes without it and setup-bun's
    # second-source step, which runs before any browser step, needs it.
    python3 -c 'import yaml; print("python3 yaml", yaml.__version__)'; \
    weed version

# Boot from the sample as the same user as the browser jobs, with no TCP listener.
RUN set -eu; \
    pgbin=/usr/lib/postgresql/18/bin; \
    sharedir=$("$pgbin/pg_config" --sharedir); \
    grep -Eq "^default_version[[:space:]]*=[[:space:]]*'1[.]3[.]1'[[:space:]]*$" \
      "$sharedir/extension/pg_textsearch.control" \
      || { echo 'pg_textsearch.control: expected default_version 1.3.1' >&2; exit 1; }; \
    test -f "$("$pgbin/pg_config" --pkglibdir)/pg_textsearch.so"; \
    grep -Fx "shared_preload_libraries = 'pg_textsearch'" "$sharedir/postgresql.conf.sample"; \
    test "$(id -u pwuser)" = "$RUNNER_UID"; \
    scratch=$(mktemp -d /tmp/pg-textsearch.XXXXXXXX); \
    trap 'runuser -u pwuser -- "$pgbin/pg_ctl" -D "$scratch/data" -m immediate -w stop >/dev/null 2>&1 || true; rm -rf "$scratch"' EXIT; \
    chown "$RUNNER_UID" "$scratch"; \
    runuser -u pwuser -- "$pgbin/initdb" -D "$scratch/data"; \
    runuser -u pwuser -- "$pgbin/pg_ctl" -D "$scratch/data" -l "$scratch/postgres.log" \
      -o "-c listen_addresses='' -k $scratch" -w start \
      || { cat "$scratch/postgres.log"; exit 1; }; \
    loaded=$(runuser -u pwuser -- "$pgbin/psql" -XAt -v ON_ERROR_STOP=1 -h "$scratch" -d postgres \
      -c 'show shared_preload_libraries'); \
    test "$loaded" = pg_textsearch \
      || { echo "shared_preload_libraries: expected pg_textsearch, got '$loaded'" >&2; exit 1; }; \
    runuser -u pwuser -- "$pgbin/psql" -X -v ON_ERROR_STOP=1 -h "$scratch" -d postgres \
      -c 'create extension pg_textsearch'; \
    runuser -u pwuser -- "$pgbin/pg_ctl" -D "$scratch/data" -m fast -w stop; \
    rm -rf "$scratch"; \
    trap - EXIT
