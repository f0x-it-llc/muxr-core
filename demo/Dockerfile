# ─────────────────────────────────────────────────────────────────────────────
# Muxr — PUBLIC DEMO server (App Store / Play Store review sandbox)
#
# A locked-down, multi-tenant-safe muxrd instance whose ONLY purpose is to let
# a store reviewer (or anyone with the published pairing link) attach the
# mobile app and drive a real — but heavily sandboxed — terminal. muxrd serves
# zellij, herdr and tmux (all three installed here and seeded by the
# entrypoint), plus rex when the entrypoint could fetch it at start (see the
# rex note in demo/entrypoint.sh: the rex binary is never part of this image),
# so every session type shows up in the app's session list.
#
# Like the muxr-core dev rig, this image does NOT build from source. It
# installs the official prebuilt `muxrd` release via the published install.sh
# (checksum-verified), so no Rust toolchain is needed at build time. The BUILD
# CONTEXT is this directory only (like `website/`, unlike `docker/` whose
# compose sets `context: ..`): every COPY below names a file that lives in
# demo/, and everything else is downloaded or cloned at build time.
#
# Threat model: an anonymous reviewer (or member of the public, once the
# pairing link is shared) pairs the app and gets an interactive shell inside
# this container. Everything below assumes that shell is HOSTILE:
#   • runs as an unprivileged user (uid 10001) — never root
#   • NO sudo, NO su, NO sshd, NO setuid/setgid binaries (stripped at build time)
#   • NO compilers, NO package managers usable by the demo user
#   • the muxr-core clone is read-only (nvim opens it but `:w` fails)
#   • writable state is tmpfs (HOME) except one persisted volume for the TLS
#     cert + auth token DB, mounted at $XDG_DATA_HOME — see demo/entrypoint.sh
#   • capabilities dropped, no-new-privileges, pids/mem/cpu capped — compose.yaml
#   • egress must be firewalled at the VM — see README.md
#
#   docker compose -f demo/compose.yaml up --build
# ─────────────────────────────────────────────────────────────────────────────
FROM debian:trixie-slim AS demo

ENV DEBIAN_FRONTEND=noninteractive \
    TERM=xterm-256color \
    LANG=C.UTF-8 \
    EDITOR=nvim

# Pin the muxr-core release the demo clones + installs. Bump alongside the app.
#
# 0.5.8 is the release this image is built for: the tmux backend and host
# monitoring arrived in 0.5.6, split direction and the rex backend in 0.5.7,
# and the demo shows all of them (tmux and rex sessions are seeded by the
# entrypoint, monitoring is on — see MUXRD_MONITORING in the ENV block below).
# An older muxrd would silently leave out what it does not know.
#
# ZELLIJ_VERSION follows MUXR_VERSION, never the other way round: a muxrd
# release refuses to drive a zellij it does not support and silently drops the
# backend rather than failing (`backend: zellij not in served set`, a demo
# without its zellij session). Releases 0.4.2 to 0.5.3 require zellij exactly
# 0.45.1; 0.5.8 accepts zellij 0.45.1 (and newer 0.45.x) and 0.46.x. If you
# change either value, keep the pair supported and re-check at startup that
# muxrd reports every backend the entrypoint brought up.
ARG MUXR_VERSION="0.5.8"

# The zellij release the image installs (released 2026-11-24). Supported by
# MUXR_VERSION 0.5.8 above; do not move it to a zellij that the pinned muxrd
# does not accept.
ARG ZELLIJ_VERSION="0.46.1"

# Pin the herdr release (released 2026-10-14): 0.9.5 is the newest herdr
# release muxrd is TESTED against, and it speaks the same wire protocol 22 as
# the earlier 0.9.x releases (HERDR_MAX_TESTED_PROTOCOL in
# muxrd/src/multiplexer/herdr/wire.rs), so nothing about the wire changed.
ARG HERDR_VERSION="0.9.5"

# Pin neovim >= 0.12 (release tarball, NOT apt — see the install step below for
# why apt's 0.10.4 breaks NvChad). NvChad's starter itself only floors at
# 0.11, but NvChad `branch = "v2.5"` pulls nvim-treesitter's rewritten "main"
# branch, whose lua/nvim-treesitter/config.lua calls vim.list.unique() — an
# API only present from nvim 0.12. 0.11.x satisfies NvChad's own stated floor
# but fails THIS build with "attempt to index field 'list' (a nil value)";
# verified empirically against both 0.11.4 and 0.12.5 before picking this pin.
ARG NVIM_VERSION="0.12.5"

# Pin the tree-sitter CLI. nvim-treesitter's rewritten install path shells out
# to `tree-sitter build` to compile each parser (the classic direct-`cc`
# invocation, and the `:TSInstallSync` command entirely, are both gone from
# this branch) — build-time only, purged with the C compiler once parsers
# are built.
ARG TREE_SITTER_VERSION="0.27.0"

# Pin opencode (release tarball; latest at time of writing). Self-contained
# ~60MB binary that embeds Bun — no node/bun needed.
ARG OPENCODE_VERSION="1.18.29"

# Pin the rex download: the SHA-256 of the publisher's server TARBALL for each
# architecture, for Rex 1.0.1 (control API revision 31). Nothing is downloaded
# at build time — the image stays free of the rex binary; both values are
# exported into the image environment below and the entrypoint picks the one
# for the architecture it runs on, then checks the tarball against it on every
# start. The publisher serves only a "latest" address, so when it ships a new
# Rex the download stops matching and the demo runs without rex until this pin
# is bumped on purpose, like the other pins (a tarball already cached and
# verified on the volume keeps working). DEMO_REX_SHA256 in the compose files
# overrides the pin for the running architecture.
ARG REX_SHA256_AMD64="5edbd023e837b88cc376b547ac0c8408091930ba61cb941e5b429da1e22a19ac"
ARG REX_SHA256_ARM64="8668f9a895c444e18c6df83094e290cdb920c5ae7cbc92eb4d3e12fc10d05cea"

# ── Curated VIEW-ONLY toolset (permanent) ────────────────────────────────────
# Deliberately EXCLUDED (attack-surface reduction): openssh-server, sudo,
# build-essential, python3-pip, nodejs, npm, wget. Neovim is installed
# from a release tarball below, NOT apt (trixie's apt neovim is 0.10.4, too
# old for NvChad — see the NVIM_VERSION comment above).
#
# tmux is the third backend muxrd serves (the entrypoint seeds a session);
# trixie ships 3.5a, the oldest tmux muxrd accepts — checked below.
#
# curl stays in the final image (it used to be build-time only): the
# entrypoint fetches the rex binary with it at container START, because the
# rex binary may not be redistributed inside this image (see
# demo/entrypoint.sh). It adds no capability a visitor lacks: a read-only token
# cannot run a command at all, and a read-write shell already has openssl
# s_client and bash's /dev/tcp; the VM egress rule in README.md is what
# actually stops outbound traffic.
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates coreutils \
      locales procps iproute2 less \
      bash \
      btop htop \
      tmux \
      curl \
      ripgrep fd-find fzf bat tree jq ncdu \
      git \
      qrencode openssl \
      cmatrix sl cowsay fortune-mod fastfetch \
    && ln -sf /usr/bin/batcat /usr/local/bin/bat \
    && ln -sf /usr/bin/fdfind /usr/local/bin/fd \
    && rm -rf /var/lib/apt/lists/*

# ── tmux version floor (third backend) ───────────────────────────────────────
# muxrd refuses a tmux older than 3.5a and silently leaves the backend out, so
# fail the build instead. `sort -V -C` succeeds only when the floor sorts
# before (or equals) the installed version.
RUN set -eux; \
    tmux -V; \
    tmux_ver="$(tmux -V | awk '{print $2}')"; \
    printf '%s\n%s\n' 3.5a "${tmux_ver}" | sort -V -C \
      || { echo "ERROR: tmux ${tmux_ver} is older than 3.5a, which muxrd requires" >&2; exit 1; }

# ── Build-time-only toolchain (purged near the end of this file) ────────────
# xz-utils extracts releases below; build-essential compiles treesitter
# parsers (via the tree-sitter CLI, which shells out to `cc`). curl, which
# fetches every release below, is installed with the permanent toolset above
# and is NOT purged — the entrypoint needs it at start (see above).
#
# NOTE on `tar`: the retired demo's own header comment claimed curl/tar/xz are
# "purged afterwards", but `tar` is a Debian Essential:yes package — dpkg
# itself depends on it, and `apt-get purge tar` refuses outright ("dpkg:
# Depends: tar (>= 1.28-1) but it is not going to be installed"), verified
# against this exact base image. So unlike xz-utils/build-essential,
# `tar` is never installed here as a "build-time-only" package to begin with —
# it ships with the base image and stays, matching Debian's own constraint
# rather than the stale claim.
RUN apt-get update && apt-get install -y --no-install-recommends \
      xz-utils build-essential \
    && rm -rf /var/lib/apt/lists/*

# ── Zellij (ZELLIJ_VERSION, declared with the other version arguments) ───────
# The installed muxrd release decides which zellij versions are usable: up to
# 0.5.3 exactly 0.45.1, after 0.5.3 also 0.46.x. Do not change the default
# without a MUXR_VERSION that supports the new value. The argument is in scope
# here without a second declaration: the image has a single build stage.
#
# Architecture-aware: `TARGETARCH` is `amd64`/`arm64`, while zellij names its
# assets after Rust target triples — hence the mapping to `x86_64`/`aarch64`.
#
# Checksum: each release asset has a `.sha256sum` asset beside it. Its name and
# what it hashes (the tarball, or the `zellij` binary inside it) are not pinned
# down here, so the step accepts `zellij-<triple>.sha256sum` or
# `zellij-<triple>.tar.gz.sha256sum` and a match against either the tarball or
# the extracted binary — and FAILS the build when no checksum file can be
# fetched or nothing matches. The log line says which one matched.
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
      amd64) zj_arch=x86_64 ;; \
      arm64) zj_arch=aarch64 ;; \
      *) echo "ERROR: unsupported TARGETARCH '${TARGETARCH}'" >&2; exit 1 ;; \
    esac; \
    zj_base="https://github.com/zellij-org/zellij/releases/download/v${ZELLIJ_VERSION}/zellij-${zj_arch}-unknown-linux-musl"; \
    zj_tmp="$(mktemp -d)"; \
    curl -fsSL -o "${zj_tmp}/zellij.tar.gz" "${zj_base}.tar.gz"; \
    curl -fsSL -o "${zj_tmp}/zellij.sha256sum" "${zj_base}.sha256sum" \
      || curl -fsSL -o "${zj_tmp}/zellij.sha256sum" "${zj_base}.tar.gz.sha256sum"; \
    zj_want="$(awk 'NR==1 {print tolower($1)}' "${zj_tmp}/zellij.sha256sum")"; \
    mkdir "${zj_tmp}/x"; \
    tar -xzf "${zj_tmp}/zellij.tar.gz" -C "${zj_tmp}/x"; \
    zj_tar_sum="$(sha256sum "${zj_tmp}/zellij.tar.gz" | awk '{print $1}')"; \
    zj_bin_sum="$(sha256sum "${zj_tmp}/x/zellij" | awk '{print $1}')"; \
    if [ -n "${zj_want}" ] && [ "${zj_want}" = "${zj_tar_sum}" ]; then \
      echo "zellij ${ZELLIJ_VERSION}: tarball sha256 verified"; \
    elif [ -n "${zj_want}" ] && [ "${zj_want}" = "${zj_bin_sum}" ]; then \
      echo "zellij ${ZELLIJ_VERSION}: binary sha256 verified"; \
    else \
      echo "ERROR: zellij ${ZELLIJ_VERSION} checksum mismatch (published '${zj_want}', tarball ${zj_tar_sum}, binary ${zj_bin_sum})" >&2; \
      exit 1; \
    fi; \
    install -m 0755 "${zj_tmp}/x/zellij" /usr/local/bin/zellij; \
    rm -rf "${zj_tmp}"; \
    zellij --version; \
    zellij --version | grep -qx "zellij ${ZELLIJ_VERSION}" || { echo "ERROR: zellij version is not ${ZELLIJ_VERSION}" >&2; exit 1; }

# ── herdr PINNED $HERDR_VERSION (second backend; muxrd serves all of them) ───
# herdr spells its ARM asset `aarch64` (like zellij, unlike lazygit — not used
# in this image, but see docker/Dockerfile for that contrast).
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
      amd64) herdr_arch=x86_64 ;; \
      arm64) herdr_arch=aarch64 ;; \
      *) echo "ERROR: unsupported TARGETARCH '${TARGETARCH}'" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /usr/local/bin/herdr \
      "https://github.com/herdrdev/herdr/releases/download/v${HERDR_VERSION}/herdr-linux-${herdr_arch}"; \
    chmod +x /usr/local/bin/herdr; \
    head -c 64 /usr/local/bin/herdr | grep -q ELF; \
    echo "herdr ${HERDR_VERSION} installed (wire protocol negotiated at runtime)"

# ── Neovim PINNED $NVIM_VERSION (release tarball; neovim spells its ARM asset
# `arm64`, NOT `aarch64` like zellij/herdr — mapped on its own, per the
# per-download idiom) ────────────────────────────────────────────────────────
# Extracted to /opt/nvim (stripping the arch-named top-level directory the
# tarball ships) rather than unpacked over /usr, so the whole install — and
# the NvChad config baked onto it below — lives at one predictable, read-only
# path unaffected by anything under /usr.
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
      amd64) nvim_arch=x86_64 ;; \
      arm64) nvim_arch=arm64 ;; \
      *) echo "ERROR: unsupported TARGETARCH '${TARGETARCH}'" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/nvim.tar.gz \
      "https://github.com/neovim/neovim/releases/download/v${NVIM_VERSION}/nvim-linux-${nvim_arch}.tar.gz"; \
    mkdir -p /opt/nvim; \
    tar -xzf /tmp/nvim.tar.gz -C /opt/nvim --strip-components=1; \
    rm -f /tmp/nvim.tar.gz; \
    /opt/nvim/bin/nvim --version; \
    /opt/nvim/bin/nvim --version | grep -q "NVIM v${NVIM_VERSION}" || { echo "ERROR: nvim version is not ${NVIM_VERSION}" >&2; exit 1; }

# ── tree-sitter CLI PINNED $TREE_SITTER_VERSION (build-time only) ───────────
# tree-sitter spells its ARM asset `arm64` (like neovim), and ships a plain
# gzipped binary (no tar wrapper) rather than a tarball.
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
      amd64) ts_arch=x64 ;; \
      arm64) ts_arch=arm64 ;; \
      *) echo "ERROR: unsupported TARGETARCH '${TARGETARCH}'" >&2; exit 1 ;; \
    esac; \
    curl -fsSL \
      "https://github.com/tree-sitter/tree-sitter/releases/download/v${TREE_SITTER_VERSION}/tree-sitter-linux-${ts_arch}.gz" \
      | gunzip -c > /usr/local/bin/tree-sitter; \
    chmod +x /usr/local/bin/tree-sitter; \
    tree-sitter --version

# ── opencode PINNED $OPENCODE_VERSION (release tarball) ──────────────────────
# NO API key shipped, NO egress exception added for it (Ed's explicit
# decision) — opencode shows its login/onboarding screen when launched with no
# network and no key configured; that is expected sandboxing, not a bug.
# opencode spells its ARM asset `arm64` and its x86_64 asset `x64`.
#
# Extracted to /opt/opencode (not /usr/local/bin directly) because the real
# binary needs a wrapper — see the wrapper comment further down for why.
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-amd64}" in \
      amd64) oc_arch=x64 ;; \
      arm64) oc_arch=arm64 ;; \
      *) echo "ERROR: unsupported TARGETARCH '${TARGETARCH}'" >&2; exit 1 ;; \
    esac; \
    mkdir -p /opt/opencode; \
    curl -fsSL \
      "https://github.com/sst/opencode/releases/download/v${OPENCODE_VERSION}/opencode-linux-${oc_arch}.tar.gz" \
      | tar -xz -C /opt/opencode; \
    chmod +x /opt/opencode/opencode; \
    /opt/opencode/opencode --version

# ── muxrd + muxrctl (via the official, checksum-verified install.sh) ────────
# Unchanged mechanism from the retired demo: install.sh supports --version and
# MUXR_INSTALL_DIR (and arm64 natively). It ERRORS if muxrctl is not
# executable post-install, so `rm -f muxrctl` must run AFTER install.sh
# completes — the demo has no control surface by design (no muxrctl, no SSH).
RUN MUXR_INSTALL_DIR=/usr/local/bin bash -c \
      'curl -fsSL https://raw.githubusercontent.com/f0x-it-llc/muxr-core/main/install.sh \
         | bash -s -- ${MUXR_VERSION:+--version "$MUXR_VERSION"}' \
    && rm -f /usr/local/bin/muxrctl \
    && muxrd --version

# ── nvim wrapper: point neovim's config AND data resolution at the read-only,
# baked NvChad install instead of $XDG_CONFIG_HOME / $XDG_DATA_HOME ──────────
# $XDG_CONFIG_HOME is tmpfs (/run/demo/.config, wiped every restart — see the
# ENV block below), so NvChad's config can't live there: it would need a full
# `Lazy sync` + treesitter parser build on every container restart, which is
# both slow and impossible with no runtime egress. This wrapper overrides
# $XDG_CONFIG_HOME to /opt/demo (giving `stdpath("config")` = /opt/demo/nvim,
# where NvChad is cloned below) for nvim ONLY, leaving the container-wide
# $XDG_CONFIG_HOME untouched for zellij. Verified empirically: a plain
# `set runtimepath^=...` + manual `:source init.lua` (no env override) does
# NOT survive lazy.nvim's own setup(), which resets 'runtimepath' back to
# whatever `stdpath("config")` already says — so the override has to happen
# before nvim resolves stdpath, not after, via a manually-extended rtp.
#
# The SAME trick is applied here to $XDG_DATA_HOME, pointed at
# /opt/demo/nvim-data (lazy.nvim's plugin installs + nvim-treesitter's parser
# builds — baked in below) instead of the container-wide $XDG_DATA_HOME
# (/var/lib/demo). /var/lib/demo is a PERSISTED named volume — it survives
# container recreation on purpose, so muxrd's cert and zellij's token DB (and
# a published pairing QR pinned to that cert) keep working across restarts.
# But Docker only prepopulates a named volume the FIRST time it's created
# empty; once it holds content, a later `docker compose pull && up` reuses
# that same volume unchanged — verified empirically (built two images writing
# different content to the same path, ran v1 against a fresh volume, then v2
# against that same non-empty volume: v2 still saw v1's content). Baking
# NvChad's plugins/parsers into that path would mean every image upgrade ships
# a NEW nvim paired with STALE plugins/parsers from whatever image first
# created the volume — the exact class of silent version-skew bug this whole
# rebaseline exists to fix, reintroduced through the upgrade door. Keeping
# nvim's data on the read-only, always-matches-this-image /opt/demo/nvim-data
# instead avoids that entirely, and leaves $XDG_DATA_HOME holding only what
# actually needs to persist: the cert + token DB.
RUN printf '%s\n' \
      '#!/bin/sh' \
      '# Muxr demo nvim wrapper — see demo/Dockerfile for why this exists.' \
      'export XDG_CONFIG_HOME=/opt/demo' \
      'export XDG_DATA_HOME=/opt/demo/nvim-data' \
      'exec /opt/nvim/bin/nvim "$@"' \
      > /usr/local/bin/nvim \
    && chmod 0755 /usr/local/bin/nvim

# ── opencode wrapper: redirect its data dir off $XDG_DATA_HOME too ───────────
# Same root cause as the nvim wrapper above, different shape of fix. opencode
# honours the container-wide $XDG_DATA_HOME (/var/lib/demo) and writes to it
# immediately, verified empirically: even a bare `opencode --version` creates
# /var/lib/demo/opencode/{log,repos}. /var/lib/demo is the persisted volume
# documented to hold ONLY muxrd's cert, zellij's token DB and the verified rex
# tarball (see below) — anything else
# there accumulates across restarts and reintroduces the same
# stale-across-upgrade class of problem the nvim fix above closes.
#
# UNLIKE nvim's plugin/parser data, opencode's data is not pre-baked — it
# writes on first run and needs a genuinely WRITABLE directory at that point,
# so it cannot go on the read-only /opt/demo tree the nvim fix uses. It
# belongs on the tmpfs HOME instead (ephemeral is correct here: nothing under
# it needs to survive a restart). Verified empirically: with $XDG_DATA_HOME
# unset, opencode already falls back to $HOME/.local/share on its own — the
# container's own $HOME (/run/demo, tmpfs) is otherwise untouched by this
# image's XDG overrides, so pointing $XDG_DATA_HOME at "$HOME/.local/share"
# reproduces that default explicitly rather than leaving it to chance, and
# confirmed empirically to leave /var/lib/demo completely untouched.
RUN printf '%s\n' \
      '#!/bin/sh' \
      '# Muxr demo opencode wrapper — see demo/Dockerfile for why this exists.' \
      'export XDG_DATA_HOME="${HOME}/.local/share"' \
      'exec /opt/opencode/opencode "$@"' \
      > /usr/local/bin/opencode \
    && chmod 0755 /usr/local/bin/opencode

# ── Unprivileged demo user (HOME on tmpfs at runtime — see compose.yaml) ─────
RUN groupadd -g 10001 demo \
    && useradd -u 10001 -g 10001 -M -d /run/demo -s /bin/bash demo

# ── Read-only muxr-core clone (real public repo; root-owned, chmod a-w below)
# FULL clone (not shallow) — the whole point is a real `git log`/`git show`,
# and the .git directory is a couple MB over 53 commits. Replaces the old
# demo's synthetic /opt/demo/projects/api entirely.
RUN git clone https://github.com/f0x-it-llc/muxr-core /opt/demo/muxr-core

# git refuses to operate on a repository it doesn't own ("detected dubious
# ownership") once the EUID reading it differs from the owner on disk — and
# this clone is root-owned by contract (see the shared path/env comment
# above), while `git log`/`git show` here run as the unprivileged demo user
# (layout.kdl's "logs" tab). A per-user `~/.gitconfig` exception can't work
# either, since $HOME is the tmpfs wiped every restart. `--system` writes
# /etc/gitconfig instead: root-owned, world-readable, survives restarts,
# and doesn't touch the clone's own required ownership or permissions.
RUN git config --system --add safe.directory /opt/demo/muxr-core

# ── NvChad pre-bootstrapped + treesitter parsers pre-installed ──────────────
# FAILS THE BUILD ON ERROR — no `2>/dev/null`, no `|| true`. The dev rig's
# `nvim --headless "+Lazy! sync" +qa 2>/dev/null || true` (docker/Dockerfile)
# is precisely how an incompatible neovim/NvChad pairing shipped unnoticed;
# every command below is checked and the RUN fails loudly on any Lua error.
#
# XDG_DATA_HOME is overridden to /opt/demo/nvim-data for these commands only
# (matching the nvim wrapper above), NOT the container-wide $XDG_DATA_HOME —
# see the wrapper comment for why baking nvim's plugins/parsers onto the
# persisted volume would go stale across an image upgrade instead.
RUN git clone --depth 1 https://github.com/NvChad/starter /opt/demo/nvim \
    && rm -rf /opt/demo/nvim/.git
RUN set -eu; \
    run_nvim_checked() { \
      desc="$1"; shift; \
      out="$(XDG_CONFIG_HOME=/opt/demo XDG_DATA_HOME=/opt/demo/nvim-data HOME=/root /opt/nvim/bin/nvim --headless "$@" 2>&1)"; \
      printf '%s\n' "$out"; \
      if printf '%s' "$out" | grep -qiE 'error detected|error in command line|E[0-9]{3,4}:|lua: '; then \
        echo "ERROR: $desc reported a Lua/startup error (see output above)" >&2; \
        exit 1; \
      fi; \
    }; \
    run_nvim_checked "NvChad Lazy sync" "+Lazy! sync" +qa; \
    run_nvim_checked "treesitter parser install" \
      -c "lua require('nvim-treesitter.config').setup({})" \
      -c "lua require('nvim-treesitter.install').install({'rust','lua','bash','markdown'}, {summary=true}):wait()" \
      -c qa; \
    run_nvim_checked "checkhealth" '+checkhealth' +qa

# ── Bar-less zellij config + demo layout + login profile + entrypoint (from
# this directory; the image is self-contained — no muxr-core checkout needed
# for these). Staged root-owned/a-w; the entrypoint installs them into the
# tmpfs config volume on every boot (they can't live there permanently — see
# the nvim wrapper comment above for why the same is true of NvChad).
COPY config.kdl /opt/demo/config/config.kdl
COPY layout.kdl /opt/demo/config/layout.kdl
COPY demo.bashrc /opt/demo/config/demo.bashrc
COPY entrypoint.sh /usr/local/bin/demo-entrypoint.sh
RUN chmod 0755 /usr/local/bin/demo-entrypoint.sh

# ── Purge build-time-only tooling (xz-utils/build-essential/tree-sitter CLI)
# now that every download and parser build above is done. curl stays: the
# entrypoint fetches rex with it at start ──────────────────────────────────
RUN apt-get purge -y xz-utils build-essential \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/* \
    && rm -f /usr/local/bin/tree-sitter

# $XDG_DATA_HOME (/var/lib/demo, set in the ENV block below) is the ONE
# writable-by-demo PERSISTED path — muxrd's cert + zellij's token DB, both
# minted by the entrypoint as the demo user, plus the rex tarball the
# entrypoint downloads and checks against REX_SHA256_* (demo-rex/; the binary
# is extracted from it afresh at every start), and NOTHING else (see the nvim
# wrapper comment above for why NvChad's data deliberately does not live
# here). Nothing bakes content into it at build time any more, so create it
# empty and hand it to the demo user; compose's named volume mounts here and
# Docker prepopulates a fresh volume from this empty, correctly-owned
# directory on first run.
RUN mkdir -p /var/lib/demo \
    && chown 10001:10001 /var/lib/demo

# ── HARDENING: lock down every staged/cloned path, remove su, then neutralise
# every setuid/setgid binary in the image (run last, after every install
# above) ──────────────────────────────────────────────────────────────────
# This covers /opt/demo/nvim-data too (NvChad's baked plugins/parsers), which
# only ever needs to be read by nvim at runtime, never written.
#
# /usr/bin/su ships as part of util-linux, an Essential:yes package — the
# PACKAGE can't be removed (dpkg itself and half the base system depend on
# it: apt-get remove util-linux warns "essential packages will be removed";
# same class of constraint as `tar` above), but the single binary file is not
# essential to anything else. Verified: deleting just the file (not going
# through dpkg) leaves `apt-get install/purge/autoremove` fully functional
# for every other package, and nothing under /etc references
# /usr/bin/su by path. Preferred over leaving it and relying solely on
# setuid-stripping (below) to make it inert, per this file's own threat-model
# comment ("NO su") — removed, not just neutered.
RUN chmod -R a-w /opt/demo \
    && rm -f /usr/bin/su \
    && find / -xdev \( -perm -4000 -o -perm -2000 \) -type f -exec chmod ug-s {} +

# XDG_DATA_HOME is the persisted named volume mountpoint (compose.yaml) —
# cert + token DB + the verified rex tarball ONLY, see above. HOME + the
# remaining XDG paths point under the tmpfs mount so a read-only rootfs is
# possible. XDG_RUNTIME_DIR is created 0700 by the entrypoint; the rex server
# and muxrd meet on its rex/server.sock.
#
# MUXRD_MONITORING=1 turns host monitoring on (muxrd/src/config.rs reads this
# variable; the compose files override it with DEMO_MONITORING). It is
# acceptable on a public demo because a read-only token gets vitals and the
# process list WITHOUT command lines and cannot send signals (SignalProcess is
# refused with PERMISSION_DENIED); inside a container the process list holds
# only the container's own processes.
#
# REX_SHA256_AMD64 / REX_SHA256_ARM64 carry the rex tarball pins (the build
# arguments above) to the entrypoint.
ENV HOME=/run/demo \
    XDG_DATA_HOME=/var/lib/demo \
    XDG_CONFIG_HOME=/run/demo/.config \
    XDG_CACHE_HOME=/run/demo/.cache \
    XDG_RUNTIME_DIR=/run/demo/xdg \
    DEMO_BIND=0.0.0.0:50051 \
    DEMO_SESSION=demo \
    DEMO_READ_ONLY=1 \
    DEMO_REX=1 \
    REX_SHA256_AMD64=${REX_SHA256_AMD64} \
    REX_SHA256_ARM64=${REX_SHA256_ARM64} \
    MUXRD_UPDATE_CHECK=0 \
    MUXRD_MONITORING=1

USER demo
WORKDIR /opt/demo/muxr-core

EXPOSE 50051
ENTRYPOINT ["/usr/local/bin/demo-entrypoint.sh"]
