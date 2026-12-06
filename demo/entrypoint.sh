#!/usr/bin/env bash
# Headless entrypoint for the Muxr PUBLIC DEMO server.
#
# Runs as the unprivileged `demo` user (uid 10001; see the sibling Dockerfile's
# `USER demo`). Provisions a TLS cert + two stable named auth tokens (minted
# ONCE and reused across restarts — see below), starts a bar-less zellij
# session, a headless herdr space, a tmux session and (when DEMO_REX=1 and the
# publisher's rex tarball matched its pinned SHA-256) a rex session, so every
# backend shows up in the app's session list, prints the pairing URI(s) + an
# ANSI QR (to the container log AND to $HOME/pairing.txt), then runs muxrd in
# the foreground.
#
# There is NO interactive control surface (no muxrctl, no SSH). Everything the
# reviewer/checkout user can reach is the sandboxed terminal(s) the app
# attaches to.
#
# ── Why mint-once / cert-reuse, not "regenerate every boot" ─────────────────
# Ed's requirement is a single auth token reusable by many users who "check
# out" the demo. muxrd already supports many independent session tokens from
# one auth token (Login is repeatable) — what breaks reuse across a restart is
# DURABILITY of two things, not one:
#   (a) the auth token, if minted fresh every boot;
#   (b) the TLS cert, if regenerated every boot — the pairing URI PINS its
#       fingerprint (tm=pin&fp=<sha256>), so a published QR dies on ANY
#       restart regardless of the token.
# Both are fixed by persisting $XDG_DATA_HOME (the volume) and making this
# script mint-once/reuse instead of throwaway-every-boot:
#   - the TLS cert is REUSED whenever `muxrd init`'s own idempotency (the SAN
#     sidecar check in muxrd/src/tls.rs) finds the on-disk cert still covers
#     the requested SAN set — we never delete it first;
#   - each named token is minted ONCE; its plaintext secret (only ever printed
#     once, at mint time) is persisted to a 0600 file alongside tokens.db so a
#     later boot can recover it instead of re-minting under the same name
#     (which `create-token` would refuse — token names are unique).
set -euo pipefail

# ── Two TLS modes ────────────────────────────────────────────────────────────
# PIN (default, DEMO_PROXIED=0): muxrd terminates TLS itself with a self-signed
#   cert and the QR carries tm=pin&fp=<sha256 of that cert>. The app will ONLY
#   talk to a server presenting exactly that cert — so nothing may sit between
#   the app and this container (no reverse proxy, no edge/CDN proxy). The gRPC
#   port is published directly and DNS must point straight at this host.
# PROXIED (DEMO_PROXIED=1): a TLS-terminating reverse proxy with a
#   publicly-trusted certificate owns TLS. muxrd speaks PLAINTEXT
#   HTTP/2 (h2c) on the container network and the QR carries tm=ca with no
#   fingerprint — the app trusts the proxy's publicly-issued cert via the
#   system CA store. The port must NOT be published to the internet in this
#   mode; only the proxy may reach it. Cert durability stops mattering here
#   (there is no pinned cert); token durability still does.
# The two are not mixable: a pinned QR cannot survive a proxy, and a tm=ca QR
# against a self-signed direct server fails CA validation.

# ── Env vars ──────────────────────────────────────────────────────────────
SESSION="${DEMO_SESSION:-demo}"
# DEMO_HOST — the public IP/DNS the reviewer's app will dial. Injected into the
# TLS cert SAN (via `muxrd init --san`) so the self-signed cert validates for
# that address. Empty = loopback-only cert (fine for local testing). Changing
# this across a restart forces a cert REGENERATION (see step 2 below) — every
# previously published QR then goes stale, which is why we log it loudly.
DEMO_HOST="${DEMO_HOST:-}"
# Bind address, passed to `muxrd start --bind`. Using the CLI flag (not an env
# var) keeps the demo decoupled from muxrd's env-var names across versions.
BIND="${DEMO_BIND:-0.0.0.0:50051}"
PORT="${DEMO_PORT:-50051}"
# DEMO_READ_ONLY=1 (default) mints `demo-public` read-only — the published
# checkout token is view-only unless an operator explicitly opts in to
# read-write by setting this to 0.
READ_ONLY="${DEMO_READ_ONLY:-1}"
# DEMO_REVIEWER_TOKEN=1 additionally mints a read-write `demo-reviewer` token
# for store reviewers who need to type. Off by default — the published
# `demo-public` token is the only one most checkouts ever see.
REVIEWER_ENABLED="${DEMO_REVIEWER_TOKEN:-0}"
# DEMO_PROXIED=1 selects PROXIED mode (see the TLS-modes block above): h2c to
# a TLS-terminating proxy, tm=ca QR. Default 0 = PIN mode, unchanged.
PROXIED="${DEMO_PROXIED:-0}"
# The port the APP dials in proxied mode — the proxy's public port, normally
# 443 — which is what goes into the QR's p=. Unrelated to BIND/PORT, which are
# the container-side h2c listener the proxy forwards to. Ignored in pin mode.
PUBLIC_PORT="${DEMO_PUBLIC_PORT:-443}"
case "${PROXIED}" in
  0|1) ;;
  *) echo "[demo] FATAL: DEMO_PROXIED must be 0 or 1 (got '${PROXIED}')" >&2; exit 1 ;;
esac
if [ "${PROXIED}" = "1" ] && [ -z "${DEMO_HOST}" ]; then
  # Behind a proxy the QR's h= must be the public hostname the proxy serves;
  # there is no sane default, and 127.0.0.1 would produce a QR that pairs
  # nothing. Refuse rather than publish a broken URI.
  echo "[demo] FATAL: DEMO_PROXIED=1 requires DEMO_HOST (the public hostname the proxy serves, e.g. demo.muxr.app)" >&2
  exit 1
fi
# Optional expiry applied to any token minted THIS boot (existing/reused
# tokens are unaffected). Same syntax as `muxrd create-token --expires-in`:
# `<n>s`/`m`/`h`/`d`, bare seconds, or unset (never expires).
DEMO_TOKEN_EXPIRES_IN="${DEMO_TOKEN_EXPIRES_IN:-}"
# DEMO_REX=1 (default) runs rex from its publisher's tarball, checked against
# a pinned SHA-256 on every start (downloaded only when no verified copy is
# cached on the persisted volume), starts a rex server and seeds a session.
# 0 skips rex entirely. See start_rex_backend below. DEMO_REX_SHA256, when
# set, replaces the image's pin (REX_SHA256_AMD64 / REX_SHA256_ARM64) for the
# running architecture.
REX_ENABLED="${DEMO_REX:-1}"

# Fixed image-layout paths (the shared contract with the sibling Dockerfile —
# not operator-configurable).
readonly DEMO_CLONE_DIR="/opt/demo/muxr-core"

# ── 0. Materialise the writable HOME tree on the tmpfs mount ─────────────────
umask 077
mkdir -p \
  "${XDG_DATA_HOME}/zellij" \
  "${XDG_DATA_HOME}/zellij/demo-secrets" \
  "${XDG_CONFIG_HOME}/zellij/layouts" \
  "${XDG_CACHE_HOME}" \
  "${XDG_RUNTIME_DIR}"
chmod 0700 "${XDG_RUNTIME_DIR}" "${XDG_DATA_HOME}/zellij/demo-secrets"

# Bar-less zellij config (no tab-bar/status-bar plugins), demo layout, + prompt.
cp /opt/demo/config/config.kdl "${XDG_CONFIG_HOME}/zellij/config.kdl"
cp /opt/demo/config/layout.kdl "${XDG_CONFIG_HOME}/zellij/layouts/muxr.kdl"
cp /opt/demo/config/demo.bashrc "${HOME}/.bashrc"

# ── 1. Wipe non-essential zellij state on the PERSISTED volume ──────────────
# Only the cert (muxrd/), the token DB (tokens.db / tokens_for_dev.db) and our
# own secret store (demo-secrets/) are meant to survive a restart. Anything
# else that might land directly under $XDG_DATA_HOME/zellij (e.g. a future
# zellij version's own session-resurrection cache — today that state lives
# under the cache dir, which is tmpfs here and already resets on its own) is
# wiped on every boot so "restarting resets session state" holds regardless.
find "${XDG_DATA_HOME}/zellij" -mindepth 1 -maxdepth 1 \
  ! -name muxrd ! -name tokens.db ! -name tokens_for_dev.db ! -name demo-secrets \
  -exec rm -rf {} +

# `muxrd/` itself is deliberately protected wholesale above (it holds
# server.crt/server.key/server.san.json — deleting those would regenerate the
# cert and invalidate every published pairing QR, exactly what this design
# exists to prevent). But that SAME directory is also where muxrd keeps its
# own RUNTIME state — muxrd.pid (muxrd/src/bin/muxrd.rs: PIDFILE_NAME,
# pidfile_path()) and control.sock (muxrd/src/control.rs: SOCKET_NAME,
# socket_path()) — and a container boot is BY DEFINITION a fresh process, so
# any pidfile/control socket found here is stale by construction. Left in
# place, this crash-loops the container: container PID namespaces restart
# numbering at 1, `exec muxrd start` below makes muxrd PID 1, so a leftover
# muxrd.pid containing "1" names a PID that IS alive on every next boot —
# muxrd's own (correct) staleness guard then refuses to start next to what it
# reads as an already-running daemon (start_staleness_decision(...) ->
# RefuseLiveDaemon(1), muxrd/src/bin/muxrd.rs:1037-1048) and exits 1, forever.
#
# Remove ONLY these two known runtime files, BY NAME. Do not wildcard this
# directory and do not `rm -rf` it — that would take the cert with it.
MUXRD_DATA_DIR="${XDG_DATA_HOME}/zellij/muxrd"
rm -f "${MUXRD_DATA_DIR}/muxrd.pid" "${MUXRD_DATA_DIR}/control.sock"

# ── 2. TLS cert — REUSED across restarts unless the SAN set changes ─────────
san_args=()
if [ -n "${DEMO_HOST}" ]; then
  # Comma-separated list accepted; muxrd treats each as IP-or-DNS.
  IFS=',' read -ra _sans <<< "${DEMO_HOST}"
  for s in "${_sans[@]}"; do
    s="$(echo "$s" | xargs)"   # trim
    [ -n "$s" ] && san_args+=(--san "$s")
  done
fi
if [ "${PROXIED}" = "1" ]; then
  # PROXIED: no cert at all. `muxrd init --insecure-h2c` still creates the data
  # dir and config file but resolves CertSource::H2c and skips cert generation
  # (muxrd/src/bin/muxrd.rs cmd_init: "TLS is handled by the reverse proxy").
  # A leftover server.crt from an earlier PIN-mode boot on the same volume is
  # simply unused.
  echo "[demo] TLS mode: PROXIED (h2c) — no cert provisioned; the reverse proxy in front of this container owns TLS."
  muxrd init --insecure-h2c
else
  echo "[demo] TLS mode: PIN — provisioning self-signed TLS cert (SAN: ${DEMO_HOST:-<loopback only>})…"
  # `muxrd init` is idempotent (muxrd/src/tls.rs: load_or_generate_identity
  # reuses the on-disk cert+key whenever the SAN sidecar still covers the
  # request); we never delete the cert first. Capture its own log line so we can
  # re-state the reused/regenerated decision unmistakably — an operator who
  # changes DEMO_HOST invalidates every previously published QR and must see it.
  CERT_INIT_LOG="${XDG_RUNTIME_DIR}/muxrd-init.log"
  muxrd init "${san_args[@]}" 2>&1 | tee "${CERT_INIT_LOG}"
  if grep -q "loading existing cert" "${CERT_INIT_LOG}"; then
    echo "[demo] cert: REUSED — on-disk cert already covers this SAN set; the pairing fingerprint is UNCHANGED from the last boot."
  elif grep -q "generating self-signed cert" "${CERT_INIT_LOG}"; then
    echo "[demo] cert: REGENERATED (first boot, or DEMO_HOST changed) — every previously published pairing QR is now INVALID."
  else
    echo "[demo] cert: could not determine reuse/regenerate status from 'muxrd init' output above — treat the fingerprint below as authoritative."
  fi
fi

# ── 3. API tokens — MINT ONCE; secrets persist so restarts reuse them ───────
DEMO_SECRETS_DIR="${XDG_DATA_HOME}/zellij/demo-secrets"

# Is `name` already a row in `muxrd list-tokens`? Checked against the listing
# captured once below (data rows only — skip the 2-line header; a lone
# "No tokens found." line also skips clean via the same `tail`).
token_exists() {
  printf '%s\n' "${TOKENS_LISTING}" | tail -n +3 | awk '{print $1}' | grep -Fxq "$1"
}

# Mint `name` (read-only iff `$2` = "1") the first time it is seen, or recover
# its secret from the persisted store on every later boot. Prints the token
# secret to stdout (or an empty string if it exists but the secret cannot be
# recovered); all narration goes to stderr so command substitution stays clean.
mint_or_reuse_token() {
  local name="$1" ro="$2"
  local secret_file="${DEMO_SECRETS_DIR}/${name}.token"

  if token_exists "${name}"; then
    if [ -r "${secret_file}" ]; then
      echo "[demo] token '${name}': REUSED (secret recovered from ${secret_file})" >&2
      cat "${secret_file}"
    else
      echo "[demo] WARNING: token '${name}' already exists in the token DB but its persisted secret is missing at ${secret_file} — 'create-token' only prints a secret once, at mint time. Skipping the pairing URI for '${name}' this boot; run 'muxrd revoke-token ${name}' and restart to mint a fresh one." >&2
      printf ''
    fi
    return 0
  fi

  echo "[demo] token '${name}': minting (first time this name has been seen)…" >&2
  local ro_flag=()
  [ "${ro}" = "1" ] && ro_flag=(--read-only)
  local expires_flag=()
  [ -n "${DEMO_TOKEN_EXPIRES_IN}" ] && expires_flag=(--expires-in "${DEMO_TOKEN_EXPIRES_IN}")
  # `create-token` prints "  TOKEN: <uuid>" once (leading whitespace); capture it.
  local create_output
  create_output="$(muxrd create-token -n "${name}" "${ro_flag[@]}" "${expires_flag[@]}")"
  local token
  token="$(printf '%s\n' "${create_output}" | sed -n 's/^[[:space:]]*TOKEN: //p' | tail -1)"
  if [ -z "${token}" ]; then
    echo "[demo] FATAL: could not mint token '${name}'" >&2
    exit 1
  fi
  printf '%s' "${token}" > "${secret_file}"
  chmod 0600 "${secret_file}"
  echo "[demo] token '${name}': minted and persisted to ${secret_file}" >&2
  echo "${token}"
}

TOKENS_LISTING="$(muxrd list-tokens 2>/dev/null || true)"

PUBLIC_TOKEN="$(mint_or_reuse_token "demo-public" "${READ_ONLY}")"

REVIEWER_TOKEN=""
if [ "${REVIEWER_ENABLED}" = "1" ]; then
  REVIEWER_TOKEN="$(mint_or_reuse_token "demo-reviewer" "0")"
fi

# ── 4. Trust anchor + pairing URI(s) (v2) — byte-identical across restarts ──
# base64url(no pad) of the token bytes, matching muxrctl's payload encoding.
b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

HOST_PARAM="${DEMO_HOST%%,*}"   # first entry is the advertised host
[ -z "${HOST_PARAM}" ] && HOST_PARAM="127.0.0.1"

if [ "${PROXIED}" = "1" ]; then
  # tm=ca: the app validates the PROXY's publicly-issued cert against the
  # system CA store. No fingerprint — there is no pinned cert. The port the app
  # dials is the proxy's public one, not this container's h2c listener.
  FP=""
  URI_PORT="${PUBLIC_PORT}"
  TRUST_LINE="ca (TLS terminates at the reverse proxy; nothing pinned)"
  # $1=token $2=ro("1"/"0") $3=URL-encoded display name → prints the v2 URI.
  build_pair_uri() {
    local token="$1" ro="$2" name="$3" token_b64
    token_b64="$(printf '%s' "${token}" | b64url)"
    printf 'muxr://pair?v=2&h=%s&p=%s&t=%s&ro=%s&n=%s&tm=ca' \
      "${HOST_PARAM}" "${URI_PORT}" "${token_b64}" "${ro}" "${name}"
  }
else
  # tm=pin: the app pins exactly this container's self-signed cert. The
  # fingerprint is lowercase hex SHA-256 of the leaf DER, matching
  # muxrd/src/tls.rs cert_sha256_fingerprint and the app's 64-hex validator.
  CERT="${XDG_DATA_HOME}/zellij/muxrd/server.crt"
  FP="$(openssl x509 -in "${CERT}" -outform DER 2>/dev/null | openssl dgst -sha256 -hex | sed 's/^.*= //')"
  URI_PORT="${PORT}"
  TRUST_LINE="pin (self-signed, fingerprint ${FP})"
  # $1=token $2=ro("1"/"0") $3=URL-encoded display name → prints the v2 URI.
  build_pair_uri() {
    local token="$1" ro="$2" name="$3" token_b64
    token_b64="$(printf '%s' "${token}" | b64url)"
    printf 'muxr://pair?v=2&h=%s&p=%s&t=%s&ro=%s&n=%s&tm=pin&fp=%s' \
      "${HOST_PARAM}" "${URI_PORT}" "${token_b64}" "${ro}" "${name}" "${FP}"
  }
fi

PUBLIC_URI=""
[ -n "${PUBLIC_TOKEN}" ] && PUBLIC_URI="$(build_pair_uri "${PUBLIC_TOKEN}" "${READ_ONLY}" "Muxr%20Demo")"

REVIEWER_URI=""
if [ -n "${REVIEWER_TOKEN}" ]; then
  REVIEWER_URI="$(build_pair_uri "${REVIEWER_TOKEN}" "0" "Muxr%20Demo%20Reviewer")"
fi

# Persist for `docker exec cat /run/demo/pairing.txt` retrieval.
{
  echo "Muxr demo pairing"
  echo "host        : ${HOST_PARAM}:${URI_PORT}"
  echo "tls mode    : $([ "${PROXIED}" = 1 ] && echo proxied || echo pin)"
  echo "trust       : ${TRUST_LINE}"
  echo
  if [ -n "${PUBLIC_TOKEN}" ]; then
    echo "[demo-public] read-only=${READ_ONLY}"
    echo "  token       : ${PUBLIC_TOKEN}"
    echo "  pairing URI : ${PUBLIC_URI}"
  else
    echo "[demo-public] secret unavailable this boot — see WARNING above"
  fi
  if [ "${REVIEWER_ENABLED}" = "1" ]; then
    echo
    if [ -n "${REVIEWER_TOKEN}" ]; then
      echo "[demo-reviewer] read-write"
      echo "  token       : ${REVIEWER_TOKEN}"
      echo "  pairing URI : ${REVIEWER_URI}"
    else
      echo "[demo-reviewer] secret unavailable this boot — see WARNING above"
    fi
  fi
} > "${HOME}/pairing.txt"

# ── 5. Seed every backend before muxrd starts, so each appears in the app ───
ZELLIJ_UP=0
HERDR_UP=0
TMUX_UP=0
REX_UP=0

# The commit-history loop every backend's "logs" view runs (the same loop as
# layout.kdl's "logs" tab), as one script for `bash -c`.
LOG_LOOP_SCRIPT="while true; do clear; echo \"[\$(date +%T)] ${DEMO_CLONE_DIR} git log\"; git -C ${DEMO_CLONE_DIR} --no-pager log --oneline --graph --all -30; sleep 5; done"

start_zellij_session() {
  echo "[demo] starting bar-less zellij session '${SESSION}'…"
  if zellij --layout muxr attach --create-background "${SESSION}"; then
    ZELLIJ_UP=1
  elif zellij attach --create-background "${SESSION}"; then
    ZELLIJ_UP=1
  else
    echo "############################################################" >&2
    echo "[demo] ERROR: could not start the zellij session '${SESSION}' — continuing without it (herdr may still be usable)" >&2
    echo "############################################################" >&2
  fi
}

start_herdr_backend() {
  local socket="${HERDR_SOCKET_PATH}"
  echo "[demo] starting headless herdr server…"
  herdr server > "${XDG_RUNTIME_DIR}/herdr-server.log" 2>&1 &
  # Wait for the API socket to appear (herdr derives the wire socket alongside).
  for _ in $(seq 1 50); do [ -S "${socket}" ] && break; sleep 0.1; done
  if [ -S "${socket}" ]; then
    HERDR_UP=1
    herdr status server 2>&1 | sed 's/^/[demo][herdr] /' || true
    seed_herdr_workspace
  else
    echo "############################################################" >&2
    echo "[demo] ERROR: herdr socket ${socket} did not appear — see ${XDG_RUNTIME_DIR}/herdr-server.log; continuing without herdr (zellij may still be usable)" >&2
    echo "############################################################" >&2
  fi
}

# Seed one herdr workspace idempotently (skip if a workspace with this label
# is already present — e.g. an entrypoint re-run against a herdr server that
# somehow survived) with a multi-tab, multi-pane layout comparable to
# layout.kdl's zellij session: tab "editor" (nvim beside a cwd/btop stack),
# tab "shell" (cwd + htop), tab "logs" (the same commit-history loop). This
# mirrors layout.kdl's SHAPE — three tabs, one of them split more than once —
# not its exact config syntax, since herdr has no layout-file equivalent.
#
# CLI re-checked against the PINNED herdr version inside this image (not just
# against docs written for an older release): `workspace create`, `tab
# create` and `pane split` all take --cwd but NO --command — a seeded pane
# always starts attached to its cwd's login shell. What actually gets a pane
# RUNNING something is `herdr pane run <PANE_ID> <COMMAND>...`, which — per
# its own --help under `pane send-text` ("next: herdr pane run <PANE_ID>
# <COMMAND> sends text and Enter in one call") — TYPES the given words into
# that shell and presses Enter, exactly as a person would; it does NOT
# re-quote them for a nested shell. A command needing its own quoting/`;`
# (the log loop below) must be passed as ONE already-quoted argument, literal
# quote characters included, or the receiving shell's own parsing splits on
# the unquoted punctuation inside it.
#
# Every step is best-effort (`|| true` / empty-id checks): a herdr hiccup
# here must not take the container down, and zellij is still served either way.
seed_herdr_workspace() {
  local existing ws_json ws_id tab1_id pane1_id pane2_id pane3_id
  local tab2_json pane4_id pane5_id
  local tab3_json pane6_id log_cmd

  existing="$(herdr workspace list 2>/dev/null || true)"
  if printf '%s' "${existing}" | jq -e --arg s "${SESSION}" \
       '.result.workspaces[]? | select(.label == $s)' >/dev/null 2>&1; then
    echo "[demo] herdr workspace '${SESSION}' already present — skipping seed"
    return 0
  fi

  echo "[demo] seeding herdr workspace '${SESSION}' (tabs: editor, shell, logs)…"

  ws_json="$(herdr workspace create --label "${SESSION}" --cwd "${DEMO_CLONE_DIR}" --focus 2>/dev/null)" || {
    echo "[demo] WARNING: herdr workspace create failed — continuing without a seeded herdr workspace" >&2
    return 0
  }
  ws_id="$(printf '%s' "${ws_json}" | jq -r '.result.workspace.workspace_id // empty' 2>/dev/null)"
  tab1_id="$(printf '%s' "${ws_json}" | jq -r '.result.tab.tab_id // empty' 2>/dev/null)"
  pane1_id="$(printf '%s' "${ws_json}" | jq -r '.result.root_pane.pane_id // empty' 2>/dev/null)"
  if [ -z "${ws_id}" ] || [ -z "${pane1_id}" ]; then
    echo "[demo] WARNING: could not parse herdr workspace-create output — leaving herdr with an unlabeled default workspace this boot" >&2
    return 0
  fi

  # tab "editor" (focused, like layout.kdl): nvim (left, 70%) beside a column
  # split into a plain cwd shell (top) and btop (bottom).
  [ -n "${tab1_id}" ] && { herdr tab rename "${tab1_id}" editor >/dev/null 2>&1 || true; }
  herdr pane run "${pane1_id}" nvim -R muxrd/src/grpc/mod.rs >/dev/null 2>&1 || \
    echo "[demo] WARNING: could not start nvim in the herdr editor pane" >&2
  # --ratio is the share LEFT WITH the pane being split (empirically verified
  # against this pinned herdr build, since the CLI's own --help does not say)
  # — 0.7 keeps 70% on the nvim pane and gives the new column 30%.
  pane2_id="$(herdr pane split "${pane1_id}" --direction right --ratio 0.7 --cwd "${DEMO_CLONE_DIR}" --no-focus 2>/dev/null \
    | jq -r '.result.pane.pane_id // empty' 2>/dev/null)"
  if [ -n "${pane2_id}" ]; then
    pane3_id="$(herdr pane split "${pane2_id}" --direction down --ratio 0.5 --cwd "${DEMO_CLONE_DIR}" --no-focus 2>/dev/null \
      | jq -r '.result.pane.pane_id // empty' 2>/dev/null)"
    if [ -n "${pane3_id}" ]; then
      herdr pane run "${pane3_id}" btop >/dev/null 2>&1 || echo "[demo] WARNING: could not start btop in herdr" >&2
    fi
  else
    echo "[demo] WARNING: herdr pane split (editor column) failed — 'editor' tab keeps only the nvim pane" >&2
  fi

  # tab "shell": a plain cwd shell beside htop.
  tab2_json="$(herdr tab create --workspace "${ws_id}" --cwd "${DEMO_CLONE_DIR}" --label shell --no-focus 2>/dev/null)" || true
  pane4_id="$(printf '%s' "${tab2_json}" | jq -r '.result.root_pane.pane_id // empty' 2>/dev/null)"
  if [ -n "${pane4_id}" ]; then
    pane5_id="$(herdr pane split "${pane4_id}" --direction right --ratio 0.5 --cwd "${DEMO_CLONE_DIR}" --no-focus 2>/dev/null \
      | jq -r '.result.pane.pane_id // empty' 2>/dev/null)"
    if [ -n "${pane5_id}" ]; then
      herdr pane run "${pane5_id}" htop >/dev/null 2>&1 || echo "[demo] WARNING: could not start htop in herdr" >&2
    fi
  else
    echo "[demo] WARNING: herdr tab create 'shell' failed — that tab is missing this boot" >&2
  fi

  # tab "logs": the same commit-history loop as layout.kdl's "logs" tab (real
  # `git log` reads better than a fake access log). Passed to `pane run` as a
  # single pre-quoted argument — see the mechanism note above.
  log_cmd="bash -c 'while true; do clear; echo \"[\$(date +%T)] ${DEMO_CLONE_DIR} git log\"; git -C ${DEMO_CLONE_DIR} --no-pager log --oneline --graph --all -30; sleep 5; done'"
  tab3_json="$(herdr tab create --workspace "${ws_id}" --cwd "${DEMO_CLONE_DIR}" --label logs --no-focus 2>/dev/null)" || true
  pane6_id="$(printf '%s' "${tab3_json}" | jq -r '.result.root_pane.pane_id // empty' 2>/dev/null)"
  if [ -n "${pane6_id}" ]; then
    herdr pane run "${pane6_id}" "${log_cmd}" >/dev/null 2>&1 || echo "[demo] WARNING: could not start the log loop in herdr" >&2
  else
    echo "[demo] WARNING: herdr tab create 'logs' failed — that tab is missing this boot" >&2
  fi
}

# ── tmux (third backend) ─────────────────────────────────────────────────────
# One detached session on tmux's DEFAULT socket (/tmp/tmux-<uid>/default — the
# socket muxrd uses when MUXRD_TMUX_SOCKET is unset), run as this user, which
# is the user muxrd runs as (it is exec'd from this script). The name must
# match [A-Za-z0-9_-]+ or muxrd does not list the session. Two windows:
# "monitor" (btop above htop) and "logs" (the commit-history loop).
#
# Idempotent: an existing session is left alone (`has-session` first). Every
# failure is a WARNING, never fatal — the other backends are served either way.
# A multi-word command after the tmux options is run directly (tmux 3.x), so
# the log loop goes in as `bash -c <script>` without extra quoting.
readonly TMUX_SESSION="demo-tmux"

start_tmux_backend() {
  if ! command -v tmux >/dev/null 2>&1; then
    echo "[demo] WARNING: tmux is not installed — continuing without the tmux backend" >&2
    return 0
  fi
  if tmux has-session -t "=${TMUX_SESSION}" 2>/dev/null; then
    echo "[demo] tmux session '${TMUX_SESSION}' already present — skipping seed"
    TMUX_UP=1
    return 0
  fi

  echo "[demo] seeding tmux session '${TMUX_SESSION}' (windows: monitor, logs)…"
  if ! tmux new-session -d -s "${TMUX_SESSION}" -n monitor -c "${DEMO_CLONE_DIR}" btop; then
    echo "[demo] WARNING: could not start the tmux session '${TMUX_SESSION}' — continuing without the tmux backend" >&2
    return 0
  fi
  TMUX_UP=1
  tmux split-window -d -v -t "${TMUX_SESSION}:monitor" -c "${DEMO_CLONE_DIR}" htop \
    || echo "[demo] WARNING: tmux split-window failed — 'monitor' keeps only btop" >&2
  tmux new-window -d -t "${TMUX_SESSION}:" -n logs -c "${DEMO_CLONE_DIR}" bash -c "${LOG_LOOP_SCRIPT}" \
    || echo "[demo] WARNING: tmux new-window 'logs' failed — that window is missing this boot" >&2
}

# ── rex (fourth backend, fetched at START, never part of the image) ──────────
# The rex binary (Rex by Superlogical) is NOT in the image and must never be:
# its publisher states no licence or redistribution terms. It is downloaded
# from the publisher's own server at container start with DEMO_REX=1. The
# publisher's install script is deliberately not used (no curl | sh).
#
# Pinned and verified on EVERY start; nothing on the volume is trusted. The
# publisher serves only a "latest" address per architecture and publishes no
# checksum, so the image pins the SHA-256 of each architecture's TARBALL
# (REX_SHA256_AMD64 / REX_SHA256_ARM64, build arguments exported into the
# image environment; DEMO_REX_SHA256, when set, replaces the pin for the
# running architecture). Every start, in this order:
#   (a) everything in demo-rex/ on the volume except the cached tarball is
#       removed — the extracted binary from the last start included;
#   (b) a cached tarball is hashed; one that does not match the pin is deleted;
#   (c) with no verified tarball left, it is downloaded to a temporary name,
#       hashed, and only a match is moved into the cache — a mismatch (the
#       publisher shipped a new Rex, so the pin must be bumped) prints a
#       WARNING with both hashes and the demo carries on without rex;
#   (d) exactly the member `rex` is extracted from the verified tarball into a
#       fresh demo-rex/bin (mode 0700) and checked to be an ELF executable;
#   (e) the server is run from that absolute path.
# So a session that replaces the extracted binary loses the change at the
# next start, and one that alters the cached tarball fails the hash. The
# binary runs from the volume because the /tmp mount is noexec. No directory
# of the volume is ever put on PATH: muxrd reaches rex only through its
# socket, every rex call below uses the absolute path, and the programs
# seeded into rex panes start with the image's normal PATH.
#
# Rex needs no account or licence key and, with default settings, makes no
# outbound connections; its optional built-in network node stays off (never
# enabled here).
#
# Socket: the rex server listens on $XDG_RUNTIME_DIR/rex/server.sock, the first
# place muxrd looks. muxrd refuses a socket or socket directory not owned by
# its user or open to group/others, so XDG_RUNTIME_DIR must be this user's,
# mode 0700 (step 0 creates it that way; checked again below).
#
# Rex's own data is kept off the persisted volume (XDG_DATA_HOME points at the
# tmpfs HOME for rex commands, as the opencode wrapper in the Dockerfile does),
# so a restart still resets the rex session like every other backend's.
#
# `rex server start` runs a persistent, detached server (a personal server
# started implicitly stops ~10 s after its last session closes). Every seed
# command runs with REX_AUTOSTART=0, so a server that failed to start is not
# masked by an auto-started short-lived one. Every failure — no network, a
# refused download, a hash mismatch, a server that is not up, a seed command
# failing — prints a WARNING and the container carries on without rex.
readonly REX_SESSION="demo-rex"
readonly REX_HOME_DIR="${XDG_DATA_HOME}/demo-rex"
readonly REX_BIN_DIR="${REX_HOME_DIR}/bin"
readonly REX_BIN="${REX_BIN_DIR}/rex"
readonly REX_SOCKET="${XDG_RUNTIME_DIR}/rex/server.sock"
readonly REX_LOG="${XDG_RUNTIME_DIR}/rex.log"
# Why rex was skipped this start (repeated under the banner).
REX_SKIP_REASON=""

# Print the WARNING for a skipped rex and keep its reason for the banner.
rex_skip() {
  REX_SKIP_REASON="$1"
  echo "[demo] WARNING: $1 — continuing without rex" >&2
}

# Run the extracted rex by its absolute path with the demo's rex environment,
# no stdin, and a deadline so a command that unexpectedly waits for a terminal
# cannot hang the boot.
rex_cmd() {
  REX_AUTOSTART=0 XDG_DATA_HOME="${HOME}/.local/share" \
    timeout 30 "${REX_BIN}" "$@" </dev/null
}

# Does `rex ls` list REX_SESSION? Output captured first, so `grep -q` exiting
# early cannot fail the check through SIGPIPE under pipefail.
rex_has_session() {
  local sessions
  sessions="$(rex_cmd ls 2>/dev/null || true)"
  printf '%s\n' "${sessions}" | grep -qw -- "${REX_SESSION}"
}

# The publisher's name for this machine's architecture; fails on any other.
rex_arch() {
  case "$(uname -m)" in
    x86_64|amd64) echo amd64 ;;
    aarch64|arm64) echo arm64 ;;
    *) return 1 ;;
  esac
}

# The pinned tarball SHA-256 for architecture `$1`, lowercased: DEMO_REX_SHA256
# when set, else the image's REX_SHA256_AMD64 / REX_SHA256_ARM64. Fails unless
# it is 64 hex digits.
rex_pin() {
  local pin=""
  if [ -n "${DEMO_REX_SHA256:-}" ]; then
    pin="${DEMO_REX_SHA256}"
  else
    case "$1" in
      amd64) pin="${REX_SHA256_AMD64:-}" ;;
      arm64) pin="${REX_SHA256_ARM64:-}" ;;
    esac
  fi
  pin="$(printf '%s' "${pin}" | tr 'A-F' 'a-f')"
  [[ "${pin}" =~ ^[0-9a-f]{64}$ ]] || return 1
  printf '%s' "${pin}"
}

sha256_of() {
  sha256sum -- "$1" 2>/dev/null | awk '{print $1}'
}

# Step (a): leave REX_HOME_DIR as a real directory holding nothing but the
# cached tarball named `$1` (a plain file; anything else under that name goes
# too). An empty `$1` empties the directory.
reset_rex_dir() {
  local keep="$1"
  if [ -L "${REX_HOME_DIR}" ] || { [ -e "${REX_HOME_DIR}" ] && [ ! -d "${REX_HOME_DIR}" ]; }; then
    rm -f "${REX_HOME_DIR}" || return 1
  fi
  mkdir -p "${REX_HOME_DIR}" || return 1
  chmod 0700 "${REX_HOME_DIR}" || return 1
  find "${REX_HOME_DIR}" -mindepth 1 -maxdepth 1 ! -name "${keep}" -exec rm -rf {} + || return 1
  # A symlink (dangling ones included) or a non-file under the kept name goes.
  if [ -n "${keep}" ] && { [ -L "${REX_HOME_DIR}/${keep}" ] \
       || { [ -e "${REX_HOME_DIR}/${keep}" ] && [ ! -f "${REX_HOME_DIR}/${keep}" ]; }; }; then
    rm -rf "${REX_HOME_DIR:?}/${keep}" || return 1
  fi
}

# Step (c): download the publisher's tarball for architecture `$1` to a
# temporary name, and move it to `$3` only when its SHA-256 is the pin `$2`.
# Returns non-zero (after a WARNING) on any failure.
fetch_rex() {
  local arch="$1" pin="$2" tarball="$3" url part found
  url="https://blob.superlogical.com/download/rex/stable/latest/rex-linux-${arch}.tar.gz"
  part="${tarball}.part"
  rm -f "${part}"

  echo "[demo] fetching rex from its publisher: ${url}"
  if ! curl --fail --silent --show-error --location \
         --proto '=https' --proto-redir '=https' \
         --connect-timeout 10 --max-time 120 \
         -o "${part}" "${url}"; then
    rm -f "${part}"
    rex_skip "rex download failed (no outbound network, or refused)"
    return 1
  fi
  found="$(sha256_of "${part}")"
  if [ "${found}" != "${pin}" ]; then
    rm -f "${part}"
    rex_skip "the downloaded rex tarball does not match the pin (expected SHA-256 ${pin}, found ${found:-<none>}); the publisher has most likely shipped a new Rex, and the pin must be bumped (build argument REX_SHA256_${arch^^}, or DEMO_REX_SHA256) before the demo will run it"
    return 1
  fi
  if ! mv -f "${part}" "${tarball}"; then
    rm -f "${part}"
    rex_skip "could not move the verified rex tarball to ${tarball}"
    return 1
  fi
  echo "[demo] rex tarball verified against the pin and cached at ${tarball}"
}

# Step (d): extract exactly the member `rex` from the verified tarball `$1`
# into a fresh REX_BIN_DIR (mode 0700) and check it is an ELF executable.
extract_rex() {
  local tarball="$1" magic
  rm -rf "${REX_BIN_DIR}"
  if ! mkdir -m 0700 "${REX_BIN_DIR}"; then
    rex_skip "cannot create ${REX_BIN_DIR}"
    return 1
  fi
  if ! tar -xzf "${tarball}" -C "${REX_BIN_DIR}" rex; then
    rm -rf "${REX_BIN_DIR}"
    rex_skip "could not extract the member 'rex' from ${tarball}"
    return 1
  fi
  if [ -L "${REX_BIN}" ] || [ ! -f "${REX_BIN}" ]; then
    rm -rf "${REX_BIN_DIR}"
    rex_skip "the member 'rex' of ${tarball} is not a regular file"
    return 1
  fi
  chmod 0700 "${REX_BIN}"
  magic="$(head -c 4 "${REX_BIN}" | od -An -tx1 | tr -d ' \n')"
  if [ "${magic}" != "7f454c46" ] || [ ! -x "${REX_BIN}" ]; then
    rm -rf "${REX_BIN_DIR}"
    rex_skip "the member 'rex' of ${tarball} is not an ELF executable"
    return 1
  fi
  echo "[demo] rex extracted to ${REX_BIN} from the verified tarball"
}

start_rex_backend() {
  local arch="" tarball_name="" tarball pin found reset_ok=1 rt_owner rt_mode
  arch="$(rex_arch)" || arch=""
  [ -n "${arch}" ] && tarball_name="rex-linux-${arch}.tar.gz"

  # (a) On every start, whatever DEMO_REX says, so anything a session wrote
  # under demo-rex/ is gone after a restart.
  reset_rex_dir "${tarball_name}" || reset_ok=0

  case "${REX_ENABLED}" in
    1) ;;
    0) echo "[demo] rex disabled (DEMO_REX=0)"; return 0 ;;
    *)
      rex_skip "DEMO_REX must be 0 or 1 (got '${REX_ENABLED}')"
      return 0
      ;;
  esac
  if [ -z "${arch}" ]; then
    rex_skip "no rex download for architecture '$(uname -m)'"
    return 0
  fi
  if [ "${reset_ok}" != 1 ]; then
    rex_skip "could not reset ${REX_HOME_DIR} on the volume"
    return 0
  fi
  if ! pin="$(rex_pin "${arch}")"; then
    rex_skip "no valid rex SHA-256 pin for ${arch} (REX_SHA256_${arch^^} in the image, or DEMO_REX_SHA256; 64 hex digits)"
    return 0
  fi
  tarball="${REX_HOME_DIR}/${tarball_name}"

  # (b) Never trust the cache: hash it against the pin on every start.
  if [ -f "${tarball}" ]; then
    found="$(sha256_of "${tarball}")"
    if [ "${found}" = "${pin}" ]; then
      echo "[demo] cached rex tarball matches the pin — not downloading again"
    else
      echo "[demo] cached rex tarball does not match the pin (expected SHA-256 ${pin}, found ${found:-<none>}) — deleting it"
      rm -f "${tarball}"
    fi
  fi
  # (c) Download only when no verified tarball is left.
  if [ ! -f "${tarball}" ]; then
    fetch_rex "${arch}" "${pin}" "${tarball}" || return 0
  fi
  # (d) A fresh binary from the verified tarball, every start.
  extract_rex "${tarball}" || return 0

  # Same socket for rex and muxrd: this user's XDG_RUNTIME_DIR, mode 0700.
  rt_owner="$(stat -c %u "${XDG_RUNTIME_DIR}" 2>/dev/null || true)"
  rt_mode="$(stat -c %a "${XDG_RUNTIME_DIR}" 2>/dev/null || true)"
  if [ "${rt_owner}" != "$(id -u)" ] || [ "${rt_mode}" != "700" ]; then
    rex_skip "XDG_RUNTIME_DIR ${XDG_RUNTIME_DIR} is not owned by uid $(id -u) with mode 0700 (owner '${rt_owner}', mode '${rt_mode}'), so muxrd would refuse the rex socket"
    return 0
  fi
  export XDG_RUNTIME_DIR

  # (e) The server runs from the absolute path of the binary extracted above.
  if rex_cmd server status >/dev/null 2>&1; then
    echo "[demo] rex server already running"
  else
    echo "[demo] starting rex server…"
    if ! rex_cmd server start >>"${REX_LOG}" 2>&1; then
      rex_skip "'rex server start' failed (see ${REX_LOG})"
      return 0
    fi
    for _ in $(seq 1 50); do
      rex_cmd server status >/dev/null 2>&1 && break
      sleep 0.2
    done
    if ! rex_cmd server status >>"${REX_LOG}" 2>&1; then
      rex_skip "the rex server did not answer 'rex server status' within 10 s (see ${REX_LOG})"
      return 0
    fi
  fi
  if [ ! -S "${REX_SOCKET}" ]; then
    rex_skip "the rex server is up but ${REX_SOCKET} is missing, so muxrd would not find it"
    return 0
  fi
  REX_UP=1

  if rex_has_session; then
    echo "[demo] rex session '${REX_SESSION}' already present — skipping seed"
    return 0
  fi
  echo "[demo] seeding rex session '${REX_SESSION}' (windows: main, logs)…"
  rex_cmd new "${REX_SESSION}" --window main -- btop >>"${REX_LOG}" 2>&1 || true
  if ! rex_has_session; then
    echo "[demo] WARNING: could not create the rex session '${REX_SESSION}' — see ${REX_LOG}; rex is served without a seeded session" >&2
    return 0
  fi
  # `-s` names the session, as `window new -s` does below; with no `-b` the
  # anchor is that session's focused block, the btop block `rex new` made.
  rex_cmd split -s "${REX_SESSION}" --split=below -- htop >>"${REX_LOG}" 2>&1 \
    || echo "[demo] WARNING: rex split failed — 'main' keeps only btop" >&2
  rex_cmd window new -s "${REX_SESSION}" logs -- bash -c "${LOG_LOOP_SCRIPT}" >>"${REX_LOG}" 2>&1 \
    || echo "[demo] WARNING: rex window 'logs' failed — that window is missing this boot" >&2
}

# Default matches muxrd's own resolution (HERDR_SOCKET_PATH env, else
# $XDG_CONFIG_HOME/herdr/herdr.sock) so the headless server we start here and
# the muxrd we exec into later agree on the same socket.
export HERDR_SOCKET_PATH="${HERDR_SOCKET_PATH:-${XDG_CONFIG_HOME}/herdr/herdr.sock}"
start_herdr_backend
start_zellij_session
# Called in an `||` list so no unguarded failure inside either function can
# end the container through `set -e`: tmux and rex are best-effort.
start_tmux_backend || echo "[demo] WARNING: tmux seed failed — continuing without the tmux backend" >&2
start_rex_backend || echo "[demo] WARNING: rex start failed — continuing without the rex backend" >&2

# ── 6. Banner + QR to the container log ──────────────────────────────────────
BACKENDS_LINE="zellij:$([ "${ZELLIJ_UP}" = 1 ] && echo up || echo DOWN) herdr:$([ "${HERDR_UP}" = 1 ] && echo up || echo DOWN) tmux:$([ "${TMUX_UP}" = 1 ] && echo up || echo DOWN)"
# rex is optional: up when its server answered, skipped when it was wanted
# (DEMO_REX other than 0) and is not up, and not mentioned with DEMO_REX=0.
if [ "${REX_UP}" = 1 ]; then
  BACKENDS_LINE="${BACKENDS_LINE} rex:up"
elif [ "${REX_ENABLED}" != 0 ]; then
  BACKENDS_LINE="${BACKENDS_LINE} rex:skipped"
fi
POSTURE_LINE="demo-public $([ "${READ_ONLY}" = 1 ] && echo "read-only (view)" || echo "read-write (interactive)")"
[ "${REVIEWER_ENABLED}" = "1" ] && POSTURE_LINE="${POSTURE_LINE}, demo-reviewer read-write"

cat <<BANNER

╔══════════════════════════════════════════════════════════════════╗
║  Muxr DEMO server — scan to pair the app                          ║
╠══════════════════════════════════════════════════════════════════╣
  host        : ${HOST_PARAM}:${URI_PORT}
  tls mode    : $([ "${PROXIED}" = 1 ] && echo "PROXIED (h2c behind a TLS-terminating proxy)" || echo "PIN (self-signed, served by muxrd)")
  trust       : ${TRUST_LINE}
  posture     : ${POSTURE_LINE}
  backends    : ${BACKENDS_LINE}
  monitoring  : MUXRD_MONITORING=${MUXRD_MONITORING:-<unset, muxrd default: off>}
  pairing URI(s) also saved to ${HOME}/pairing.txt
                (docker exec <ctr> cat ${HOME}/pairing.txt)
╚══════════════════════════════════════════════════════════════════╝
BANNER
if [ "${PROXIED}" = "1" ]; then
  cat <<WARN
  !! PROXIED MODE: muxrd is serving PLAINTEXT HTTP/2 on ${BIND}. A TLS-terminating
  !! reverse proxy MUST be the only thing that can reach that port. Do NOT publish
  !! it to the internet. The QR below points at the PROXY's public hostname/port.
WARN
fi
if [ "${REX_UP}" != 1 ] && [ "${REX_ENABLED}" != 0 ]; then
  echo "  !! rex skipped: ${REX_SKIP_REASON:-see the [demo] WARNING lines above}"
fi

if [ -n "${PUBLIC_URI}" ]; then
  qrencode -t ANSIUTF8 "${PUBLIC_URI}" 2>/dev/null || echo "(install qrencode to render the QR; URI saved to pairing.txt)"
else
  echo "(no demo-public pairing URI available this boot — see WARNING above)"
fi
echo

# ── 7. Serve muxrd in the foreground (keeps the container alive) ─────────────
# No --backend restriction: muxrd auto-detects and serves every backend it
# finds usable (zellij, herdr, tmux, rex), matching whatever step 5 brought up.
# It inherits MUXRD_MONITORING (image ENV, compose DEMO_MONITORING) and the
# XDG_RUNTIME_DIR the rex server listens under.
if [ "${PROXIED}" = "1" ]; then
  # h2c on a non-loopback bind is refused by muxrd unless explicitly
  # acknowledged (muxrd/src/config.rs check_h2c_bind_safety). Inside a
  # container the proxy reaches us over the container network, so the bind
  # is necessarily non-loopback; the ack is the whole point of this mode.
  echo "[demo] starting muxrd on ${BIND} (h2c, plaintext — TLS at the proxy)…"
  exec muxrd start --bind "${BIND}" --insecure-h2c --i-know-this-is-behind-a-proxy
else
  echo "[demo] starting muxrd on ${BIND} (TLS, self-signed)…"
  exec muxrd start --bind "${BIND}"
fi
