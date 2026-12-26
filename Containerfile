# walgit container image — one binary in front of an object store.
#
#   podman build -t walgit -f Containerfile .
#   podman run --rm -p 8080:8080 \
#       -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
#       -v ./walgit.toml:/etc/walgit/walgit.toml:ro \
#       -v walgit-cache:/var/lib/walgit \
#       walgit
#
# The image carries git from its source archive (upload-pack, repack, index-pack run as subprocesses),
# git-lfs, an ssh client, GNU coreutils (bounded sort/comm), CA certificates and tini. Config comes from /etc/walgit/walgit.toml or
# WALGIT__SECTION__KEY environment overrides; the local cache (materialized repositories,
# a self-signed TLS cert) lives under /var/lib/walgit and can be wiped at any time — the
# bucket is the only durable state. `nix build .#image` produces the same thing from flake.nix.

# ---- 1. web UI (embedded into the binary at compile time) ---------------------------
FROM docker.io/library/node:24-bookworm-slim AS web
RUN corepack enable && corepack prepare pnpm@10 --activate
WORKDIR /src/web
COPY web/package.json web/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY web/ ./
RUN pnpm run build && test -f dist/index.html && test -f dist/repos.js

# ---- 2. rust build ------------------------------------------------------------------------
FROM docker.io/library/rust:1.97-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev pkg-config cmake perl python3 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY --from=web /src/web/dist ./web/dist
ARG WALGIT_BUILD_SHA=dev
ENV WALGIT_BUILD_SHA=${WALGIT_BUILD_SHA}
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p walgit-cli \
    && install -D target/release/walgit /out/bin/walgit \
    && install -D target/release/walgit-server /out/bin/walgit-server

# ---- 3. git ---------------------------------------------------------------------------------
# Debian has no package of this version. For a new version, change the two ARG lines. Take the
# hash from sha256sums.asc of the same directory, and check the signature of the archive one time.
# Compare Documentation/githooks.adoc with HOOK_EVENTS in crates/walgit-git/src/git_command.rs.
FROM docker.io/library/debian:trixie-slim AS git
ARG GIT_VERSION=2.98.0
ARG GIT_SHA256=e47d8a27b093a7f1c3bb7dd0b11af9a9f187b14b62349033f45e7e3c7ad15725
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc make libc6-dev libcurl4-gnutls-dev zlib1g-dev libexpat1-dev xz-utils ca-certificates curl
WORKDIR /src
RUN curl -fsSL --retry 3 -o git.tar.xz "https://mirrors.edge.kernel.org/pub/software/scm/git/git-${GIT_VERSION}.tar.xz" \
    && echo "${GIT_SHA256}  git.tar.xz" | sha256sum -c - \
    && tar -xf git.tar.xz --strip-components=1 \
    && make -s -j"$(nproc)" prefix=/usr NO_RUST=1 NO_GETTEXT=1 NO_TCLTK=1 NO_PERL=1 NO_PYTHON=1 \
        NO_INSTALL_HARDLINKS=1 INSTALL_STRIP=-s DESTDIR=/out install
# The package git-lfs depends on the package git, so only its program goes into the image.
RUN mkdir /lfs && cd /lfs && apt-get download git-lfs && dpkg-deb -x git-lfs_*.deb . \
    && install -D usr/bin/git-lfs /out/usr/bin/git-lfs

# ---- 4. runtime -----------------------------------------------------------------------------
# walgit wants git >= 2.47 on the server (pack.writeReverseIndex, `index-pack --rev-index`);
# clients need >= 2.46. openssh-client is for a remote with a deploy key. The three libraries
# are for git. A package that installs the git of Debian again stops the build.
FROM docker.io/library/debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        openssh-client coreutils ca-certificates tini curl libcurl3t64-gnutls libexpat1 zlib1g \
    && rm -rf /var/lib/apt/lists/*
COPY --from=git /out/usr/ /usr/
RUN git --version && git lfs install --system --skip-repo && ! dpkg-query -W git 2>/dev/null
RUN useradd --uid 1000 --create-home --shell /bin/sh walgit \
    && mkdir -p /etc/walgit /var/lib/walgit && chown walgit:walgit /var/lib/walgit
COPY --from=build /out/bin/walgit /out/bin/walgit-server /usr/local/bin/
COPY walgit.example.toml /etc/walgit/walgit.toml
ENV RUST_LOG=info,walgit=debug \
    WALGIT_CONFIG=/etc/walgit/walgit.toml \
    WALGIT__CACHE__DIR=/var/lib/walgit \
    WALGIT__SERVER__LISTEN=0.0.0.0:8080
USER walgit
WORKDIR /home/walgit
EXPOSE 8080
VOLUME ["/var/lib/walgit"]
HEALTHCHECK --interval=30s --timeout=5s CMD curl -fsS http://127.0.0.1:8080/readyz || exit 1
ENTRYPOINT ["tini", "--", "walgit"]
CMD ["serve"]
