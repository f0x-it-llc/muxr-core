# Muxr server (muxr-core)

Muxr puts your zellij, herdr, tmux and rex terminal sessions, including the ones your coding agents run in, on your iPhone, iPad or Android device. This repository is the server side: `muxrd`, a daemon you run next to zellij, herdr, tmux or rex, and `muxrctl`, a terminal UI that sets it up and pairs your phone with a QR code.

<a href="https://apps.apple.com/app/muxr-zellij-herdr-client/id6815185967"><img src="website/assets/img/badges/app-store.svg" alt="Download on the App Store" height="44"></a>
<a href="https://play.google.com/store/apps/details?id=com.it.f0x.muxr"><img src="website/assets/img/badges/google-play.png" alt="Get it on Google Play" height="65"></a>

[Website](https://muxr.app/) · [Quick start](https://muxr.app/docs.html) · [FAQ](https://muxr.app/faq.html) · [How-to guides](https://muxr.app/how-to/) · [Comparisons](https://muxr.app/compare/) · [Pricing](https://muxr.app/pricing.html) · [Security](https://muxr.app/security.html)

## What you get

- Works with [zellij](https://zellij.dev/), [herdr](https://herdr.dev/), [tmux](https://github.com/tmux/tmux) and [rex](https://www.superlogical.com/rex/docs/linux/installation); `muxrd` auto-detects whichever is installed. Muxr works with the herdr 0.9.x server (0.9.0 to 0.9.5). herdr-core is not supported.
- Browse, open, create, rename and close sessions, tabs and panes from the app.
- On herdr, tmux and rex, an agents list shows the coding agents running in a session, most urgent first.
- Host monitoring, off by default: CPU, memory, disk, network and process vitals for the machine `muxrd` runs on, streamed to clients that ask for them.
- Pair by scanning a QR code. With a self-signed server the code also pins the server's certificate, so the phone trusts only your server.
- Per-device tokens, including read-only tokens for a view-only phone.
- Works with a self-signed certificate, a certificate from a certificate authority, or behind a proxy that handles TLS.
- A tablet layout with a persistent pane rail beside the terminal.
- No account, and terminal traffic goes from your phone to your own server, not through a server run by F0X IT LLC.

## Start in a minute

```bash
curl -fsSL https://raw.githubusercontent.com/f0x-it-llc/muxr-core/main/install.sh | bash
muxrctl
```

Then scan the QR code in the app. Step by step: [quick start](https://muxr.app/docs.html).

## Price and licence

The server is free to use under PolyForm Shield 1.0.0 (source available: free for any use except providing a competing product). The app is free for one server. Muxr Pro is a one-time $19.99 purchase, 50% off ($9.99) until January 13, 2027.

## Status

Works with zellij, herdr, tmux and rex today. Push notifications, voice input and desktop apps are coming soon; see the [roadmap](https://muxr.app/roadmap.html).

## Not the npm package

Muxr by F0X IT LLC (muxr.app) is a zellij, herdr, tmux and rex client and is unrelated to the npm package @trymuxr/cli at trymuxr.com.

## What is in this repository

Two distributed binaries, plus a third workspace crate distributed separately:

| Crate | Binary | What it does |
|-------|--------|--------------|
| [`muxrd`](muxrd/) | `muxrd` | gRPC server (protobuf package `muxr.v1`) that relays over a terminal multiplexer — zellij (Unix-domain IPC), herdr (JSON-API + binary wire sockets), tmux (the `tmux` CLI plus control mode) or rex (its Unix control socket). TLS (self-signed, an external CA cert, or plaintext h2c behind a proxy) + per-token auth, read-only tokens, daemonize. |
| [`muxrctl`](muxrctl/) | `muxrctl` | Terminal UI to install, configure, and pair the server: one live dashboard (daemon, network, certificate, tokens, devices), every action a dialog, a first-run setup wizard (network → certificate → token → start → pair), QR-code device pairing (fingerprint-pinned or system-CA). Links `muxrd` as a library for its pure ops. |
| [`muxr-notify`](muxr-notify/) | `muxr-notify` | A small, self-hostable push-notification relay (mints device push-handles, forwards `muxrd`'s notify requests to FCM). **Not** part of the release suite above — it ships only as its own Docker image (see [`muxr-notify/README.md`](muxr-notify/README.md)), since a self-hosted relay only delivers push to apps you build yourself (FCM tokens are project-scoped). The dev rig runs an in-container instance (`FCM_MODE=log`) for e2e testing. |

## Install

Install the latest pre-built suite (both binaries) on Linux or macOS:

```bash
curl -fsSL https://raw.githubusercontent.com/f0x-it-llc/muxr-core/main/install.sh | bash
```

This installs `muxrd` and `muxrctl` into `~/.local/bin` (override with
`MUXR_INSTALL_DIR`). Pin a version with `… | bash -s -- --version 0.1.0`.
Pre-built targets: `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and
`aarch64-apple-darwin` (Apple Silicon). **Intel Macs** (`x86_64-apple-darwin`)
have no prebuilt binary — build from source with `cargo build --release`.
Windows is unsupported (the server requires a Unix host). The installer
verifies the downloaded archive against the release's published
`checksums-sha256.txt` (SHA-256) and fails closed on any mismatch.

## Build

```bash
cargo build --workspace          # all three binaries (debug)
cargo build --release --workspace  # all three binaries (release)
cargo build -p muxrd             # just the server
cargo build -p muxrctl           # just the TUI
cargo build -p muxr-notify       # just the push relay (separately distributed — see below)
```

## Run

```bash
# Generate the TLS cert, then serve:
cargo run -p muxrd -- init
MUXRD_SKIP_VERSION_CHECK=1 cargo run -p muxrd -- start

# The configure/pair TUI:
cargo run -p muxrctl
```

`start` opens a control socket for `status`/`stop`; add `--daemonize` to detach.
`MUXRD_SKIP_VERSION_CHECK=1` bypasses the zellij supported-version check.

For the **zellij** backend, requires a supported `zellij` binary on `PATH` (0.45.1
or newer 0.45.x, or 0.46.x; the server refuses other versions). For the
**herdr** backend, requires a running `herdr` instance — a separate, unmodified,
user-installed binary (Apache-2.0). muxrd discovers herdr's wire protocol version at
runtime rather than pinning one, so it works across herdr releases. For the
**tmux** backend, requires tmux 3.5a or newer on `PATH` (floating panes need 3.7;
moving a pane between tiled and floating and the running-command signal from shell
prompt marks (OSC 133) need 3.8; Debian 13 ships 3.5a, while Ubuntu 24.04 ships
3.4 and is too old). No running tmux server is
required. muxrd auto-detects which backends are available and serves all of them;
pass `--backend` / `MUXRD_BACKEND` (for example `--backend tmux`) to restrict to one.

tmux settings, all optional:

- `MUXRD_TMUX_SOCKET`: a `-L` name, or an absolute socket path, for a tmux server
  that is not on the default `/tmp/tmux-<uid>/default` (or under `$TMUX_TMPDIR`). A name
  is passed to tmux as `-L`, so tmux checks its socket directory itself; an absolute path
  is used only if its directory is owned by muxrd's user and closed to group and others
  (mode 0700).
- `MUXRD_TMUX_BIN`: the tmux binary to run, default `tmux`.
- `MUXRD_TMUX_WATCH_MAX`: how many sessions muxrd watches for agent status, default
  16. `0` turns the watcher off, and with it the agents stream and push
  notifications on a server that runs only tmux.

Sessions whose names use characters other than letters, digits, `_` and `-` are
not listed. Three things a tmux user will notice:

- The phone attaches as a normal tmux client, so window size and focus are shared
  with the other clients of the session.
- muxrd keeps one control-mode client per session to follow agent status. It shows
  in `tmux list-clients` and counts toward `session_attached`.
- A read-only token attaches with `-r`, so it cannot change the session's shared
  focus.

For the **rex** backend, requires a running Rex server 1.0.1 or newer (control API
revision 31 or newer), a separate user-installed program; see the
[Rex installation guide](https://www.superlogical.com/rex/docs/linux/installation).
muxrd auto-detects rex when the Rex server socket is present, and `--backend rex`
forces it. It looks at `$XDG_RUNTIME_DIR/rex/server.sock` when that variable is
set, then on macOS at `~/Library/Application Support/rex/server.sock`, then at
`~/.local/state/rex/run/server.sock`. muxrd never starts a Rex server, and it
drives Rex only over its socket, never through the `rex` CLI. Set `MUXRD_REX_SOCKET` to an absolute socket path when
the socket is not at Rex's default location. Attaching on rex shows one pane at a
time, like herdr; on both, a client can also mirror the tab's other panes read-only (`WatchPanes`). Rex has no spaces, and muxrd cannot scroll a rex pane over RPC.

## Keys and copying

`muxrctl` works from the keyboard alone. Tab and Shift+Tab move between controls, Enter or
Space presses the focused one, and Esc closes a dialog. Ctrl-C quits from any screen. The
last line of each screen lists the letters that screen answers to.

`m` on the dashboard switches host monitoring on or off. While `muxrd` is running the
change takes effect at once, and it is saved to the config file (see
[host monitoring](#grpc-contract)).

`c` copies. It copies the new token in the "New token" dialog, the pairing link on the QR
screen and on the wizard's Pair step, and the certificate fingerprint in the Certificate
dialog (`e` on the dashboard).

Copying uses the OSC 52 escape sequence: `muxrctl` asks your terminal to put the text on the
clipboard of the machine you are sitting at, so it works over SSH. Terminals that do not
support OSC 52 ignore the request without saying so, and some need a setting to allow it.
Inside tmux, `set-clipboard` must not be `off`. If nothing arrives, select the text with the
mouse instead: `muxrctl` captures the mouse, so hold Shift (Option in some macOS terminals)
while dragging.

A copied token or pairing link is a secret, and it may stay in your clipboard history.

## TLS modes & deployment

The server resolves its TLS identity by precedence **h2c > external cert > self-signed**:

| Mode | Flags / env | Use for |
|------|-------------|---------|
| **Self-signed** (default) | _(none)_ — generated for `127.0.0.1` + `localhost` + any `--san` extras | Direct / LAN connections. The mobile client pins the cert's SHA-256 fingerprint, distributed out-of-band in the pairing QR. |
| **External cert** | `--tls-cert <pem> --tls-key <pem>` (or `MUXRD_TLS_CERT` / `MUXRD_TLS_KEY`) | Serving a real, publicly-trusted cert directly — Let's Encrypt, an edge-proxy origin certificate, or a corporate CA. The client trusts it via the system CA store; no pinning. Both files are validated at `init`/`start`. |
| **Plaintext h2c** | `--insecure-h2c` (or `MUXRD_H2C=1`) | Sitting behind a TLS-terminating reverse proxy that owns the public cert. Serves **unencrypted** HTTP/2, so it **refuses a non-loopback bind** unless you also pass `--i-know-this-is-behind-a-proxy` (env `MUXRD_H2C_ALLOW_PUBLIC`). |

External and h2c are mutually exclusive with each other. `muxrd init` validates the
chosen mode (e.g. parses the external key) so misconfigurations surface before `start`.

`muxrctl` detects the active mode over the control socket and builds the pairing QR to match:
a **fingerprint-pinned** pairing (`tm=pin`) for self-signed, or a **system-CA** pairing (`tm=ca`,
no fingerprint) for external/h2c. The Certificate dialog (`e` on the dashboard) shows the live mode, the fingerprint and the SANs, explains what each means, and lets you override the advertised trust (Auto / CA / Pin); the override persists.

## Network access: the daily update check

By default `muxrd` makes an outbound request to find out whether a newer
release exists: once 30 seconds after each start, then every 24 hours while it
runs, so a restart adds a request. It sends a single HTTPS `GET` to
`https://github.com/f0x-it-llc/muxr-core/releases/latest`, does not follow the
redirect, and reads the release tag from it. The request carries a
`muxrd/<version>` user agent and nothing else: no body, no token, no identifier. `HTTP_PROXY`,
`HTTPS_PROXY` and `NO_PROXY` are honoured. Nothing is downloaded or installed; a newer version is
only reported, to clients through `GetVersion` and on the `muxrctl` dashboard's
Version row.

Turn it off with either of:

- `update_check = false` in the config file, `config.toml` in the muxrd data
  directory (`$DATA_DIR/muxrd/config.toml`; default `true`);
- `MUXRD_UPDATE_CHECK=0`, which overrides the file. Accepted values, in any
  letter case: `0`, `false`, `off`, `no` to disable; `1`, `true`, `on`, `yes` to
  enable. Any other value is an error.

When it is off, no request is made.

## Test

```bash
cargo test               # workspace unit + integration tests
cargo fmt                # format before committing
```

## Docker dev rig

`docker/` builds a self-contained container running the server against a
pre-populated Zellij session — or, via the opt-in `herdr` and `tmux` profiles,
against a herdr workspace or a tmux session (the `all` profile runs every
backend) — useful for on-device testing from a phone on the same network. It
also starts an in-container `muxr-notify` instance (`FCM_MODE=log`, loopback
only) so push-notification flows are exercisable end-to-end without any
Firebase setup. See [`docker/README.md`](docker/README.md) and
[`muxr-notify/README.md`](muxr-notify/README.md) (muxr-notify's own deploy
image + self-host caveats).

```bash
docker compose -f docker/compose.yaml up --build
```

**Tailnet / LAN exposure:** set `BIND_ADDR` to the host IP you want to publish
on — the cert's SAN is automatically set to that IP so clients connecting on it
get a valid TLS cert. Override `MUXRD_SAN` explicitly to cover a
different or additional address (comma-separated).

```bash
# Publish + cert-valid on a tailnet IP:
BIND_ADDR=100.x.y.z docker compose -f docker/compose.yaml up --build
```

## gRPC contract

The wire contract is package `muxr.v1` under `muxrd/proto/muxr/v1/`
(include root `muxrd/proto/`; see [`muxrd/proto/README.md`](muxrd/proto/README.md)).
The server compiles it via `build.rs`; clients generate their own stubs from
the same files. A reference Dart client lives in
[`muxrd/clients/dart_test_client/`](muxrd/clients/dart_test_client/).

A read-only token can navigate tabs, panes and spaces, scroll, and resize
their own terminal, but cannot type or otherwise change the session.

**Read-only tokens and spaces (deliberate trade-off):** reads are not gated by
the read-only-token check, so a read-only token can list every herdr space
(`GetSpaces`) and read any one space's tab/pane *structure* via
`SessionRef.space_id` on `GetLayout` — not just the space its connection is
viewing. Pane content still requires an attach, and neither call mutates
anything or moves focus. See "Space-scoped layout reads" in `muxrd/proto/README.md`.

**Agent inventory:** `ListAgents` lists the coding agents running in a session,
across all of its spaces, most urgent first (blocked, then done, working, idle),
with summary counts. It is a read like `GetSpaces` — permitted for read-only
tokens, never moving focus — and answers an empty list on a backend that reports
no agents. On tmux, agents that print OSC 7501 status reports unprompted (Codex,
OpenCode 2, Amp) are reported exactly. Agents that wait for the terminal to answer
a probe first (Claude Code today) are inferred from the running command, recent
output and the pane title, and are labelled "(inferred)"; tmux releases after 3.8
answer the probe. Servers that can report agents advertise the `"agents"`
capability on `GetVersion`; the same data appears as `PaneMsg.agent` on `GetLayout` and as
`SessionInfo.agents` on `ListSessions`.

**Split direction:** `NewPane` takes an optional direction, split right or split
down, and servers whose every enabled backend honours it advertise the
`"split-direction"` capability on `GetVersion`.

**Host monitoring:** off by default. Turn it on with `monitoring = true` in
`config.toml` (in the `muxrd` data directory), with `MUXRD_MONITORING` (read when
`muxrd` starts and overriding the file; `1`, `true`, `on` or `yes` to enable,
`0`, `false`, `off` or `no` to disable, case-insensitive), or with `m` on
`muxrctl`'s dashboard, which takes effect while the server runs. While it is on,
`GetVersion` lists the `host-vitals` capability, and a client must not call the
four RPCs below unless it does; while it is off they answer `FAILED_PRECONDITION`.
`WatchVitals` streams live samples (a summary, or every field at a chosen
interval), `GetVitalsHistory` returns a fixed-step window from one minute to one
hour, `WatchProcesses` streams the host's process table, filtered and sorted on
the server, and `SignalProcess` sends one signal to one process. Read-only tokens
may call the first three but not `SignalProcess`, and they get process rows with
no command lines. A full token sees a command line only for a process owned by
the user `muxrd` runs as. `SignalProcess` is refused for a read-only token with
`PERMISSION_DENIED`, answers `FAILED_PRECONDITION` while monitoring is off and
`INVALID_ARGUMENT` for pid 0 or an unspecified signal. It names a process by pid
and start time, so a recycled pid is not signalled; a target that is not found,
has changed, is pid 1, `muxrd` itself or a thread id, or is refused by the
operating system comes back as `ok: false` (treat it as not signalled; the text is
for display only), and `ok: true` means the signal was sent, not that the process
exited. A full token may signal any process the user `muxrd` runs as may signal.
Each stream gets at most one sample per its own interval, and at most 16
`WatchVitals` and 16 `WatchProcesses` streams may be open at once
(`RESOURCE_EXHAUSTED` beyond that). Inside a container, the cpu and memory figures
are the host's and the process list shows only the container's own processes;
temperatures appear only where the container can read the host's sensors.

## Releasing

Releases are cut by the **Release** GitHub Actions workflow
(`.github/workflows/release.yml`), triggered manually from the Actions tab
(`workflow_dispatch`):

1. **Version** — auto-computed from conventional commits via
   [git-cliff](https://git-cliff.org/) (`cliff.toml`), or supply an explicit
   `version` input. The single source of truth is `[workspace.package].version`
   in the root `Cargo.toml`; all three crates inherit it (`muxr-notify`
   included, since it reports `CARGO_PKG_VERSION` too — but it is not part of
   what gets published, see below).
2. **Bump + tag** — the workflow updates the workspace version, commits
   `chore(release): … [skip ci]`, and pushes a `vX.Y.Z` tag to `main`.
3. **Build** — `muxrd` and `muxrctl` are compiled for three targets on native
   runners (Linux `x86_64`/`aarch64`, macOS `aarch64`) and packaged **by name**
   as one `muxr-core-v<ver>-<target>.tar.gz` suite archive per target. Intel
   macOS (`x86_64-apple-darwin`) is not built — see the Install section.
   `cargo build --release --target <triple>` compiles the whole workspace
   (so `muxr-notify` is built too, as a compile-time sanity check), but only
   `muxrd`/`muxrctl` are copied into the archive — `muxr-notify` is **never**
   part of the release suite; it ships only as its own Docker image (see
   [`muxr-notify/README.md`](muxr-notify/README.md)).
4. **Publish** — a GitHub Release is created with the suite archives,
   `checksums-sha256.txt`, `install.sh`, and a git-cliff changelog. `install.sh`
   only ever installs `muxrd`/`muxrctl`.

The version job pushes the bump commit + tag using the built-in `GITHUB_TOKEN`.
This requires `main` to accept pushes from `github-actions[bot]`; if `main` is
protected by a ruleset that blocks the bot, switch the `version` job's checkout
to a GitHub App token (set `vars.RELEASE_APP_ID` + `secrets.RELEASE_APP_PRIVATE_KEY`
and pass `token:` to `actions/checkout`).

The non-semver `fonts-v1` tag (font-catalog asset release) is excluded from
version computation via the anchored `tag_pattern` in `cliff.toml`.

## License

[PolyForm Shield License 1.0.0](LICENSE)

Required Notice: Copyright (c) 2026 F0X IT LLC

The software is free to use, modify and share for any purpose, including at work, except to provide a product that competes with Muxr. A competing use needs a license from F0X IT LLC. Releases up to and including v0.5.2 were published under the MIT License and remain available under it.

Contributions are welcome; see [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`CLA.md`](CLA.md). See [`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md) for the
Apache-2.0 attribution covering the portions derived from herdr's source.

Apple and the Apple logo are trademarks of Apple Inc. Google Play and the Google Play logo are trademarks of Google LLC.
