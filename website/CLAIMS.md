# Claims register

Every fact a page on muxr.app may state, with where it was verified. Page writers
use this file and nothing else: if a fact is not here, it is not published.

- Fetched and verified: **15 November 2026**. Show that date on any page that
  cites another product ("as published on 15 November 2026").
- Exception: the Rex and rexpocket sections were fetched and verified on
  **6 December 2026**. A page that cites them shows "as published on
  6 December 2026", and their "not stated" lines refer to that date.
- This file is never served. The Dockerfile does not copy it into the image.
- To update a claim: re-open its source URL, change the line and its date here,
  then search the site for the old wording and fix every page that used it.
- "Not stated" means the product's own pages say nothing we could find. Write
  "Not stated" on the page; never guess.
- Status words: **verified** (seen on the product's own site, repository or store
  listing, or in this repository's code), **not stated**, **owner to confirm**.
- Three kinds of line appear under each other product:
  1. A sourced claim: `claim — source URL — fetched date — verified`. Publish it
     with a link to that URL.
  2. A "not stated" line. It means: none of the source URLs listed in that
     product's section said anything about this on 15 November 2026. On a page
     write "Not stated" and nothing more.
  3. An "Our judgement" line (where the other product is the better pick, or a
     plain consequence of the facts). It is our conclusion from the sourced
     claims above it, not a quote. Publish it in our own voice, never as
     something the other product says about itself.
- A block marked **DO NOT PUBLISH** is an open question for the owner. Nothing
  inside it may appear on a page until the marker is removed here.
- Pages that still carry the old price wording and must change with it:
  index.html, llms.txt and both repository readmes.

## Muxr

Verified against this repository, the muxr-app repository and the store listings.
Updated 6 December 2026 for app 1.0.4 and muxrd 0.5.8.

### What it is

- Muxr is a mobile app for iPhone, iPad and Android phones and tablets that
  attaches to remote zellij, herdr, tmux and rex terminal-multiplexer
  sessions. (README.md; muxrd/src/multiplexer/detect.rs)
- It talks to `muxrd`, a daemon you run on your own machine next to zellij,
  herdr, tmux or rex. `muxrctl` is the terminal UI that sets the daemon up and
  pairs a phone. (README.md)
- Publisher: F0X IT LLC. (App Store listing seller line)
- Store listings:
  - App Store: https://apps.apple.com/app/muxr-zellij-herdr-client/id6815185967
  - Google Play: https://play.google.com/store/apps/details?id=com.it.f0x.muxr
- Source: https://github.com/f0x-it-llc/muxr-core (server, this site) and
  https://github.com/f0x-it-llc/muxr-app (the app).

### Platforms

- iPhone and iPad: iOS 15.0 or iPadOS 15.0 and later.
  (App Store listing "Requires iOS 15.0 or later"; muxr-app
  ios/Runner.xcodeproj `IPHONEOS_DEPLOYMENT_TARGET = 15.0`)
- Android phones and tablets: Android 10 and later.
  (muxr-app android/app/build.gradle.kts `minSdk = 29`)
- Desktop apps (macOS, Linux, Windows): coming soon. Do not mention that the
  App Store listing shows Mac or Vision compatibility; the app is not offered
  as a desktop app.
- Server (`muxrd`, `muxrctl`): pre-built for x86_64 Linux, aarch64 Linux and
  Apple Silicon macOS. Intel Macs build from source. Windows is not supported;
  the server needs a Unix host. (README.md § Install)

### What it works with

- zellij: yes. muxrd works with zellij 0.45.1 and 0.46.0: any 0.45.x from
  0.45.1 and any 0.46.x. It refuses to drive other versions. When zellij is
  the requested backend the refusal names the supported versions; when muxrd
  picks its backends itself it leaves an unsupported zellij out.
  (muxrd/src/multiplexer/detect.rs `SUPPORTED_ZELLIJ`; muxrd/Cargo.toml
  `zellij-utils = "=0.46.0"`)
- herdr: yes. muxrd drives a user-installed `herdr` binary over herdr's public
  Unix sockets (the JSON control socket `herdr.sock` and the wire socket
  `herdr-client.sock`). Supported floor 0.9.0; newest tested release 0.9.5.
  (muxrd/src/multiplexer/herdr/mod.rs, paths.rs; docker/README.md)
- herdr-core: not supported. muxrd contains no herdr-core support.
  (muxrd/src/multiplexer/herdr/ has no reference to it)
- Publish this wording: "Muxr works with the herdr 0.9.x server (0.9.0 to
  0.9.5). herdr-core is not supported."
- **DO NOT PUBLISH — owner to confirm:** whether the herdr 0.9.x server muxrd
  drives is the one herdr's site calls "Herdr TUI". Do not use the phrase
  "Herdr TUI" about Muxr, and do not say Muxr works where the Herdr mobile app
  does not.
- tmux: yes, since muxrd 0.5.6. muxrd needs tmux 3.5a or newer on `PATH`; it
  compares only the major and minor version, so any 3.5 release passes.
  (muxrd/src/multiplexer/tmux/paths.rs `TmuxVersion::FLOOR`; README.md)
- tmux limits: floating panes need tmux 3.7; moving a pane between tiled and
  floating needs 3.8, and so does detecting that a command has finished (from
  shell prompt marks, OSC 133). (muxrd/src/multiplexer/tmux/commands.rs
  `FLOATING_NEEDS`, `MOVE_NEEDS`; muxrd/src/multiplexer/tmux/watch.rs
  `pane_command_running`, tmux 3.8+; README.md)
- tmux: the phone attaches as a normal tmux client, so window size and focus
  are shared with the other clients of the session. No running tmux server is
  needed for muxrd to start. (muxrd/src/multiplexer/tmux/attach.rs "Focus is
  session-wide"; README.md)
- rex: yes, since muxrd 0.5.7. muxrd needs a running Rex server 1.0.1 or newer
  whose control API revision is 31 or newer; muxrd itself speaks revision 31.
  (muxrd/src/multiplexer/rex/mod.rs; muxrd/src/multiplexer/rex/api.rs
  `API_REVISION`; muxrd/src/multiplexer/detect.rs `check_rex`)
- rex: muxrd detects Rex by its server socket and never starts a Rex server.
  It drives Rex only over that socket, never through the `rex` command.
  (muxrd/src/multiplexer/detect.rs `probe_rex`; README.md)
- rex limits: attaching on rex shows one pane at a time, like herdr. Rex has no
  spaces, and muxrd cannot scroll a rex pane over RPC.
  (muxrd/src/multiplexer/rex/backend.rs `scroll_pane`; README.md)
- rex on macOS: muxrd finds the Rex socket on macOS from muxrd 0.5.8. Socket
  locations, in order: `MUXRD_REX_SOCKET` (an absolute path, which wins), then
  `$XDG_RUNTIME_DIR/rex/server.sock`, then on macOS
  `~/Library/Application Support/rex/server.sock`, then
  `~/.local/state/rex/run/server.sock`; of the defaults the first whose socket
  exists is used. (muxrd/src/multiplexer/rex/paths.rs)
- rex socket ownership: muxrd must run as the user that owns the Rex server
  socket, and the socket and its directory must not be accessible to group or
  others (the directory must also be owned by that user). Otherwise muxrd
  refuses the socket and names the reason: owned by another uid, or unsafe
  permissions (use an owner-only directory, `chmod 700`). Rex itself creates
  the socket owner-only. (muxrd/src/multiplexer/rex/paths.rs `check_socket`,
  `check_dir`, `check_file`)
- Search phrasing rule: a page that mentions Rex says "Rex by Superlogical" or
  "Rex terminal" at least once, because other products are also called Rex.
  Facts about Rex itself come from the "Rex (Superlogical)" section below.
- muxrd auto-detects whichever of zellij, herdr, tmux and rex is available and
  serves all of them; `--backend` restricts it to one.
  (muxrd/src/multiplexer/detect.rs; README.md)
- Agents list backends: herdr, tmux and rex report agents; zellij does not.
  (muxrd/src/multiplexer/herdr/backend.rs, tmux/backend.rs and rex/backend.rs
  `supports_agents`; muxrd/src/multiplexer/mod.rs, default `false`)
- Without zellij, herdr, tmux or rex: Muxr does nothing. It is not a general
  SSH client.

### How it connects

- The app talks to muxrd over gRPC protected by TLS, signed in with a
  per-device bearer token. (README.md)
- No SSH is used between the app and muxrd.
- Pairing: scan a QR code shown by `muxrctl`. The code carries host, port and
  token; for a self-signed server it also pins the certificate fingerprint, and
  for a CA-signed server the app uses system trust. (index.html "how it works")
- Three certificate modes: self-signed, an external CA certificate, or
  plaintext h2c behind a TLS-terminating proxy. (README.md)
- Default bind: 127.0.0.1:50051. The recommended way to reach the server from
  a phone is a tailnet (Tailscale); a LAN address or a public domain are the
  alternatives. (index.html; docs.html; advanced.html)
- Terminal traffic goes from the phone to your own server. It does not pass
  through any server run by F0X IT LLC. (privacy.html)
- Multiple servers: saved servers and switching between them; more than one
  server needs Muxr Pro. (muxr-app README.md; llms.txt)

### Features shipped

- Sessions screen: backend version chips under the app bar; sessions grouped
  by multiplexer in collapsible cards; one row per session, with an agents
  count chip where the backend reports agents. An info button opens the
  session's layout, clients, agents and a pane map, with attach (view only with a
  read-only token), and rename and kill where the session allows them (not on
  herdr, not with a read-only token). Each multiplexer has a create button, except herdr,
  which is one session. Tablets show the list and the detail side by side.
  (muxr-app CHANGELOG.md, 1.0.4)
- tmux and rex sessions appear in the app when the server lists that backend.
  (muxr-app CHANGELOG.md, 1.0.4)
- Terminal key rail on phones: esc, ctrl, alt and tab keys with swipe-up
  alternates; an arrow nub (drag for arrows, hold for Home, Page Up, Page Down,
  End, Delete); a context key; and a panel with tabs and pane actions (split
  right, split down, zoom, float, next pane, rename, detach, close).
  (muxr-app CHANGELOG.md, 1.0.4)
- Split right and split down need muxrd 0.5.7 or later. Zoom and float are not
  offered on herdr and rex. (muxr-app CHANGELOG.md, 1.0.4)
- Split direction on the server: since muxrd 0.5.7, `NewPane` takes an
  optional direction (right or down), and muxrd advertises the
  `split-direction` capability only when every enabled backend honours it.
  (muxrd/src/grpc/token_ops.rs; muxrd/proto/README.md "Capabilities")
- Hardware and Bluetooth keyboards: arrows, Home, End, Page Up, Page Down,
  Insert, Delete, F1 to F12 and their Ctrl, Alt and Shift forms reach the
  terminal. (muxr-app CHANGELOG.md, 1.0.4)
- Touch gestures in the terminal: tap to focus, tap again for the keyboard,
  double-tap a pane to toggle its fullscreen, long-press text to select it,
  swipe back. (guide.html, which is the authority for gestures)
- Tablet layout: a persistent pane rail beside the terminal. (index.html)
- Agents list: on herdr, tmux and rex, Muxr lists the coding agents running in
  a session, most urgent first (blocked, then done, working, idle), with
  counts. On tmux, agents that wait for the terminal to answer a probe (Claude
  Code today) are inferred and labelled "(inferred)".
  (README.md § gRPC contract "Agent inventory")
- Server monitor (Muxr Pro): a vitals row on Sessions (cpu, memory, fullest
  disk); a monitor screen with cpu, load, memory, disks, disk IO and network; a
  cpu page with per-core use and history; a process list with filter and sort;
  Terminate, Kill and other signals, which a read-only token cannot send. The
  app reads these over the existing connection to the user's own muxrd;
  nothing goes to muxr.app. (muxr-app CHANGELOG.md, 1.0.4)
- Host monitoring on the server, since muxrd 0.5.6: off by default. Turn it on
  with `monitoring = true` in the config file, with the environment variable
  `MUXRD_MONITORING` (read at start, overrides the file), or with `m` on the
  muxrctl dashboard, which takes effect while muxrd runs and is saved to the
  config file. (muxrd/src/config.rs `DEFAULT_MONITORING`, `MONITORING_ENV`,
  `set_monitoring`; muxrctl/src/app/update/mod.rs)
- A read-only token may watch vitals, read vitals history and watch the
  process list, but sees no command lines and may not signal a process
  (`SignalProcess` answers `PERMISSION_DENIED`). (muxrd/src/grpc/monitor_ops.rs;
  README.md § gRPC contract "Host monitoring")
- Themes: 97 colour schemes, dark and light, applied to the app and the
  terminal. Muxr Dark, Muxr Light and Gruvbox Dark are free; the rest need Muxr
  Pro. A theme credits page names the authors. (muxr-app CHANGELOG.md, 1.0.4)
- The theme picker is in app settings, under theme. (muxr-app CHANGELOG.md,
  1.0.4)
- On zellij there is no agents list: zellij reports no agents. A coding agent
  running in a zellij pane appears as a terminal like any other pane.
  (README.md: `ListAgents` "answers an empty list on a backend that reports no
  agents")
- Muxr does not integrate with any specific agent. It shows the terminal the
  agent runs in. Which agents herdr reports is up to herdr.
- Read-only tokens, on every multiplexer: cannot type, and cannot create,
  rename, close or kill anything, toggle pane fullscreen, or signal a process;
  those calls are refused. Reads (sessions, layout, agents) are allowed, and
  attach is view only. What a read-only attach can move around in depends on
  the multiplexer (lines below). (muxrd/src/grpc/mod.rs, `reject_if_read_only`
  on every mutating RPC; muxrd/src/relay/inbound.rs `read_only_denies`,
  `handle_input_frame`; README.md § gRPC contract)
- Publish this short form on general pages: "A read-only token can never type,
  or change or close anything. What it can move around in depends on the
  multiplexer: on tmux it can only watch."
- Read-only on zellij: switches tabs and panes for its own view, scrolls with
  the wheel, and resizes its own terminal. The scroll moves the pane's shared
  viewport, so other clients watching that pane see it too.
  (muxrd/src/multiplexer/zellij.rs `ZellijMuxSender`, `send_mouse`;
  muxrd/src/relay/inbound.rs `read_only_denies` lets `SwitchTab` and
  `FocusPane` through, `handle_mouse_frame` forwards wheel events)
- Read-only on herdr: switches tabs, panes and spaces. It cannot scroll: herdr
  drops wheel scrolling from a read-only (observe) attach, because the scroll
  position is shared by every client. Its resize redraws only its own view;
  the pane keeps its owner's size. (muxrd/src/multiplexer/herdr/relay.rs
  `AttachMode::Observe`)
- Read-only on herdr, reads: a read-only token can also list every herdr space
  and read any space's tab and pane structure, not only the space it is
  viewing; pane content still requires an attach. (README.md § gRPC contract)
- Read-only on tmux: the phone attaches with `tmux attach-session -r`. It
  cannot switch tabs (windows) or panes or zoom, because tmux focus is shared
  by every client of the session: muxrd refuses those changes ("read-only
  attach cannot change shared tmux focus"). Its scroll-wheel input is dropped,
  so it cannot scroll. It can watch: it shows whichever window and pane the
  session is on and follows them as other clients move, and a resize redraws
  its own view at its size without resizing the window. Reads such as the
  session's layout and pane map still work. (muxrd/src/multiplexer/tmux/attach.rs
  module comment "Read-only", `refuse_focus`, `refuse_input`, `attach_args`)
- **DO NOT PUBLISH — owner to confirm:** muxrd's `ScrollPane` RPC is allowed for
  read-only tokens on every backend, and on tmux it puts the pane into copy
  mode, which every client of the session sees. The app does not use it on a
  server that advertises `mouse-input` (every muxrd that serves tmux does); it
  sends wheel input, which a tmux read-only attach drops.
  (muxrd/src/grpc/pane_ops.rs `scroll_pane_impl`;
  muxrd/src/multiplexer/tmux/commands.rs `scroll`; muxrd/src/grpc/token_ops.rs
  capabilities; muxr-app src/features/terminal/presentation/pages.rs
  `resolve_wheel_route`)
- Read-only on rex: moves between tabs and panes without changing the
  session's focus, so desktop clients do not follow it (read-write attaches
  do). It cannot scroll: its wheel input is dropped, and muxrd cannot scroll a
  rex pane over RPC. Its resize changes nothing on Rex; it is shown at the
  size the terminal already has. (muxrd/src/multiplexer/rex/relay.rs module
  comment "Focus and re-point" and "Read-only"; muxrd/src/multiplexer/rex/backend.rs
  `scroll_pane`)
- Saved credentials are kept in the iOS Keychain or Android Keystore, gated
  behind device biometrics. (privacy.html; guide.html)
- No account. No analytics, no ads, no crash reporting. (privacy.html)
- Settings is three screens. App settings: terminal appearance, layout
  refresh, bell, Muxr Pro, saved servers, about; it opens without a server from
  a gear on the Connect screen. Server settings: the connected server only
  (endpoint, TLS, latency, backend versions, the muxrd version, an auth tokens
  row, the saved credential, forget server, lock and disconnect). Auth tokens:
  its own page with a filter, all / read-write / read-only segments, copy name,
  revoke and create; the token this device signed in with is pinned and marked.
  (muxr-app CHANGELOG.md, 1.0.3)
- Paste in the terminal: a long press on a blank cell offers Paste; a selection
  offers Copy and Paste. Pasted text has control characters removed (tab and
  newline kept) and is wrapped for bracketed paste. (muxr-app CHANGELOG.md,
  1.0.3)
- On herdr, panes, tabs and spaces created from the phone are created in the
  space the phone is viewing (muxrd 0.5.4 or later). (muxr-app CHANGELOG.md,
  1.0.3)
- When the attached pane exits, the terminal shows "No pane open" and offers
  the pane list. (muxr-app CHANGELOG.md, 1.0.3)
- Server settings shows the muxrd version. When the server reports a newer
  release, a chip reads `<version> available`, and after a connect or a server
  switch the app bar shows `muxrd <version> is available` for six seconds, once
  per connect. The app does not update the server; it only shows what the
  server reports. (muxr-app CHANGELOG.md, 1.0.3)
- Daily update check (muxrd 0.5.5 and later): muxrd asks whether a newer
  muxr-core release exists once 30 seconds after each start, then every 24
  hours while it runs, so a restart adds a request. It sends one HTTPS GET to
  `https://github.com/f0x-it-llc/muxr-core/releases/latest` without following
  the redirect, and reads the release tag from the redirect's `Location`
  header. The request carries a `muxrd/<version>` user agent and nothing
  else: no body, no token, no identifier. It honours the `HTTP_PROXY`,
  `HTTPS_PROXY` and `NO_PROXY` environment variables. Nothing is downloaded or
  installed, and the result is kept in memory only. (muxrd/src/update.rs, module
  documentation and `GithubReleases`; `FIRST_CHECK_DELAY`; `CHECK_INTERVAL`)
- The update check is on by default and has two switches: `update_check = false`
  in the config file, or the environment variable `MUXRD_UPDATE_CHECK`, which
  overrides the file. The variable accepts `0`, `false`, `off`, `no` (disable)
  and `1`, `true`, `on`, `yes` (enable), in any letter case; an empty value
  counts as unset and any other value is an error. When disabled no request is
  made. There is no command-line flag. (muxrd/src/config.rs
  `resolve_update_check`; muxrd/src/bin/muxrd.rs)
- The result reaches clients two ways: the `latest_version` field of
  `GetVersion`'s `VersionInfo` (plain `MAJOR.MINOR.PATCH`, set only when the
  release is newer than the running muxrd; empty when current, when no check
  has succeeded yet, or when the check is off), and the Version row of
  muxrctl's dashboard, which reads `<running>  (<latest> available)`; muxrctl
  gets the value over the control socket, where the status reply carries
  `latest_version`. (muxrd/proto/README.md "Capabilities";
  muxrd/src/grpc/token_ops.rs; muxrd/src/control.rs;
  muxrctl/src/tui/views/dashboard.rs)

### Coming soon (not available today; never give a date)

- push notifications. The app does not deliver notifications today. The server
  side already has the plumbing (muxrd can register devices and a relay
  exists, and privacy.html describes an optional "Muxr Push" relay), but
  support.html says device registration arrives "with app-side push support".
  Pages say "coming soon" and do not describe the relay, its platforms or how
  to enable it.
  The Terms and Privacy pages describe the hosted Muxr Push relay as planned:
  when push ships, access to the hosted relay will be part of Pro
  (terms.html § 6). Pages still say only "coming soon" and do not describe the
  relay.
- voice input
- desktop apps for macOS, Linux and Windows

### Price

- Free to download. The free app has every terminal and session feature, with
  one server and three themes. (muxr-app CHANGELOG.md, 1.0.4)
- Use this sentence verbatim wherever a price appears:

  > Muxr Pro is a one-time $19.99 purchase, 50% off ($9.99) until January 13, 2027.

- Muxr Pro unlocks more than one server, the server monitor, and every theme.
  No subscription, no account. (muxr-app CHANGELOG.md, 1.0.4)
- A purchase is made through the App Store or Google Play and belongs to that
  store account. (The App Store listing shows "Muxr Pro $9.99" today.)
- muxrd is free to use under its licence; you host it yourself.

### Licence

- Say **source available**. Never say "open source" about Muxr.
- muxr-core (server, this site): PolyForm Shield License 1.0.0 — free to use,
  modify and share for any purpose, including at work, except to provide a
  product that competes with Muxr. (README.md § License)
- muxr-app (the app): PolyForm Shield License 1.0.0, the same licence as the
  server — free to use, modify and share for any purpose, including at work,
  except to provide a product that competes with Muxr. (Owner decision,
  15 November 2026; muxr-app LICENSE.)
- Shield's one limit is on providing a competing product, which covers
  reselling the app. It is not a limit on commercial or work use.
- The Terms page (terms.html) governs the app as distributed through the
  stores; its section 4 says the app's published source code is governed by
  the PolyForm Shield License 1.0.0 and that section 3 does not restrict rights
  that licence grants in the source.
- Release note, not for pages: the muxr-app LICENSE changes in the same
  release as this site. Do not deploy the site before the muxr-app pull
  request that changes the licence has merged.

### Demo server

- A public read-only demo runs at demo.muxr.app. (advanced.html)
- Publish at most: "A public read-only demo server runs at demo.muxr.app."
- **DO NOT PUBLISH — owner to confirm:** how a visitor gets a token for it.
  The site publishes none. Do not tell readers they can try Muxr without
  installing a server.

### Support

- Email: support@muxr.app (support.html). Use this for vulnerability reports
  too; no separate security address is published.

## Disambiguation

Use this sentence verbatim:

> Muxr by F0X IT LLC (muxr.app) is a zellij, herdr, tmux and rex client and is unrelated to the npm package @trymuxr/cli at trymuxr.com.

About that other product, for reference only (do not describe it on our pages
beyond the sentence above):

- A self-hosted remote control for coding agents, installed with npm
  (`@trymuxr/cli`), also named "muxr". — https://trymuxr.com — 15 Nov 2026 — verified
- npm package created 16 August 2026, Apache-2.0. —
  https://registry.npmjs.org/@trymuxr/cli — 15 Nov 2026 — verified
- Make no claim about which product came first.

## Other products

Format: claim — source — fetched — status.

### Moshi

- "A terminal built for phones"; a mobile terminal that connects by SSH, Mosh
  or Eternal Terminal to your own machine to supervise coding agents. —
  https://getmoshi.app/ and https://getmoshi.app/llms.txt — 15 Nov 2026 — verified
- Platforms: iPhone, iPad, Apple Watch, Apple Vision (iOS 18.0 or later);
  Android; a desktop app. — https://apps.apple.com/us/app/id6757859949 and
  https://getmoshi.app/ — 15 Nov 2026 — verified
- Free tier: "a complete terminal — SSH, agent monitoring, and push
  notifications, free forever. No account, no credit card". —
  https://getmoshi.app/pricing — 15 Nov 2026 — verified
- Prices on its website: Pro $9.99 / month, $89.99 / year, Lifetime $199 once;
  every plan covers up to 3 devices. — https://getmoshi.app/pricing —
  15 Nov 2026 — verified
- Prices on its App Store listing differ: Pro Monthly listed at $6.99, $7.99
  and $9.99; Pro Yearly at $69.99 and $89.99; Pro Lifetime $249.00. —
  https://apps.apple.com/us/app/id6757859949 — 15 Nov 2026 — verified
- **Rule:** a page that gives a Moshi price shows both sources ("$199 on its
  website, $249.00 on the App Store"), never a single figure.
- Paying unlocks Mosh and Eternal Terminal sessions and auto-attach for tmux
  and herdr. — https://getmoshi.app/pricing — 15 Nov 2026 — verified
- zellij: supported, with a session picker and shortcut panel. —
  https://getmoshi.app/docs/zellij — 15 Nov 2026 — verified
- herdr: supported, with a workspace picker and shortcut panel. —
  https://getmoshi.app/guides/herdr — 15 Nov 2026 — verified
- tmux: supported. — https://getmoshi.app/guides/tmux — 15 Nov 2026 — verified
- Connection: SSH, Mosh or ET straight to your host; no relay; no server
  install required; an optional hook adds agent context. —
  https://getmoshi.app/ — 15 Nov 2026 — verified
- Agent features: push notifications when agents need you, approvals from the
  Lock Screen and Apple Watch, an agents board, on-device voice dictation, a
  diff viewer. — https://getmoshi.app/ — 15 Nov 2026 — verified
- Account required: no. — https://getmoshi.app/pricing — 15 Nov 2026 — verified
- Source code and licence: not stated.
- Our judgement — better pick than Muxr when: you need push notifications, voice
  input, Apple Watch, or you do not want to install anything on the server.

### Zelmux

- "A mobile client for Zellij, Tmux and SSH", "optimized for Claude and Codex
  cli". — https://apps.apple.com/us/app/zelmux/id6768126927 — 15 Nov 2026 — verified
- Free. iPhone and iPad, iOS 16.0 or later. Version 1.3. — same — verified
- Attaches to zellij sessions over HTTPS and WebSocket; supports self-signed
  TLS with certificate pinning. — same — verified
- Android: not stated (the listing is App Store only). herdr: not stated.
  Push notifications: not stated. Source code: not stated.
- Our judgement — better pick than Muxr when: you want a free zellij client on iPhone or iPad,
  or one app for zellij, tmux and plain SSH.

### Termius

- "Modern SSH client"; platforms macOS, Windows, Linux, iOS, Android. —
  https://termius.com/ — 15 Nov 2026 — verified
- Prices: Starter free; Pro US$10 per month; Team US$20 per seat per month;
  Business US$30 per seat per month; Enterprise custom. —
  https://termius.com/pricing — 15 Nov 2026 — verified
- Protocols: SSH, SFTP, Telnet, Mosh. — https://termius.com/pricing —
  15 Nov 2026 — verified
- zellij, herdr or tmux-specific features: not stated.
- Our judgement — it is a general SSH client, so any multiplexer runs inside
  the shell session.
- One-time purchase: not stated (plans are per month). Source code: not stated.
- Our judgement — better pick than Muxr when: you manage many servers over SSH, need desktop
  apps and sync, SFTP or port forwarding.

### Blink Shell

- "A professional, desktop grade terminal for iOS." iPhone and iPad only. —
  https://blink.sh/ — 15 Nov 2026 — verified
- Price: "Get 2 weeks free. Then just $19.99/year." — https://blink.sh/ —
  15 Nov 2026 — verified
- Open source, GPL-3.0; SSH and Mosh. — https://github.com/blinksh/blink —
  15 Nov 2026 — verified
- Our judgement — no Android app: its own site describes it as a terminal for iOS.
- zellij or herdr-specific features: not stated.
- Our judgement — better pick than Muxr when: you want a full SSH and Mosh terminal on iPad
  with a hardware keyboard, or open-source code.

### Prompt 3

- By Panic. iPhone, iPad, Mac, Apple Vision. Free with in-app purchases:
  $9.99 per year, or $49.99 one time. SSH, Mosh, Eternal Terminal. —
  https://apps.apple.com/app/id1594420480 — 15 Nov 2026 — verified
- Our judgement — no Android app: its store listing covers Apple platforms only.
- zellij or herdr-specific features: not stated.

### Secure ShellFish

- "Lightning fast SSH terminal with remote file access." iPhone, iPad, Mac,
  Apple Vision, Apple Watch. Free with in-app purchases: $2.99 per month,
  $14.99 per year, or a $29.99 lifetime unlock. Built-in tmux support. —
  https://apps.apple.com/us/app/ssh-client-secure-shellfish/id1336634154 —
  15 Nov 2026 — verified
- Detects Claude Code, Codex CLI and OpenCode and sets up agent hooks for
  notifications. — same — verified
- Our judgement — no Android app: its store listing covers Apple platforms only.
- zellij or herdr-specific features: not stated.

### Termux

- "An Android terminal emulator and Linux environment app"; free; distributed
  through F-Droid and GitHub. — https://termux.dev/en/ — 15 Nov 2026 — verified
- Our judgement — use with zellij: run `ssh` inside Termux and then `zellij attach`.

### ConnectBot

- An SSH client for Android, Apache-2.0. —
  https://github.com/connectbot/connectbot — 15 Nov 2026 — verified

### zellij web client

- Part of zellij. Lets you attach to existing sessions, or start new ones, from
  a browser. Off by default; started with `zellij web`. —
  https://zellij.dev/documentation/web-client — 15 Nov 2026 — verified
- HTTPS is required when it listens on anything other than 127.0.0.1. Login
  tokens are required; read-only tokens exist. — same — verified
- On phones it detects mobile browsers and offers touch scrolling, on-screen
  keys, pane and tab pickers and single-pane fullscreen; it can be installed as
  a web app. — same — verified
- No built-in rate limiting; a reverse proxy is recommended. — same — verified
- Our judgement — free, because it ships with zellij; it is a zellij feature, so it does not attach to herdr.
- Push notifications: not stated.
- Our judgement — better pick than Muxr when: you want zellij on a phone with no app and no
  extra daemon, or only need occasional access.

### An SSH app running `zellij attach`

Our judgement throughout: this section describes a method, not a product, and
quotes nobody. Name the SSH apps only as examples, with the facts from their
own sections.

- Works with any SSH client (Termius, Blink Shell, Prompt 3, Termux,
  ConnectBot). Needs only an SSH server on the machine.
- The session is the ordinary zellij terminal UI, drawn at the phone's screen
  size and driven by zellij's keyboard shortcuts.
- Our judgement — better pick than Muxr when: you already live in an SSH app, or cannot install
  a daemon on the server.

### Herdr mobile app (made by the herdr project)

- "Herdr for iPhone, iPad and Android": see which agents need you, read what
  they did and answer them. — https://herdr.dev/mobile — 15 Nov 2026 — verified
- Free. — https://herdr.dev/mobile ("Is it free? Yes.") — 15 Nov 2026 — verified
- Connects over SSH to herdr-core on each machine; "There's no Herdr account
  and no server of ours in between." — same — verified
- "Works with herdr-core, which comes with the Herdr app. Herdr TUI isn't
  supported." — same — verified
- Inbox sorted by needs you, done, working, idle. — same — verified
- Away from home: Tailscale or any VPN. — same — verified
- herdr itself is open source under Apache 2.0. — https://herdr.dev/ —
  15 Nov 2026 — verified
- Push notifications: not stated.
- Our judgement — it is a herdr client; its page mentions no other multiplexer.
- Our judgement — better pick than Muxr when: you run herdr-core. It is free and made by the
  herdr project.

### Heeler for herdr

- A native iPhone and iPad app for herdr; free; connects over SSH. —
  https://apps.apple.com/us/app/heeler-for-herdr/id6797263135 — 15 Nov 2026 — verified
- Push notifications: not stated. Licence: not stated.

### Collie

- "A self-hosted PWA to drive Claude Code, Pi, Codex and OpenCode in Herdr,
  tmux or zellij from your phone." MIT. Runs a process on the computer and is
  opened in the phone's browser; push when an agent pauses or finishes. —
  https://github.com/AltanS/collie — 15 Nov 2026 — verified

### Sherpr

- An Android app for herdr over SSH, with no service in between; GPL-3.0;
  on F-Droid; Android 7.0 or later; on-device notifications. —
  https://f-droid.org/packages/org.sherpr.app/ — 15 Nov 2026 — verified

### herdrup

- An iPhone and iPad app to answer coding agents; Apache-2.0; free; needs
  herdrup's own fork of herdr; push through its relay. —
  https://github.com/themartianapp/herdrup — 15 Nov 2026 — verified

### Whip

- "An agent-native SSH mobile client, designed specifically for the Herdr
  multiplexer." Android and iOS; AGPL-3.0; opt-in push through a relay. —
  https://github.com/kosumic/whip — 15 Nov 2026 — verified
- Price: not stated.

### herdr-mobile-relay

- "Approve and monitor Herdr agents remotely from your phone." An installable
  mobile web app with a relay on each computer; AGPL-3.0. —
  https://github.com/0cv/herdr-mobile-relay — 15 Nov 2026 — verified

### Claude Code Remote Control (Anthropic)

- Continues a local Claude Code session from claude.ai/code or the Claude iOS
  and Android apps. The session runs on your computer. —
  https://code.claude.com/docs/en/remote-control — 15 Nov 2026 — verified
- The local session makes outbound HTTPS requests only; traffic goes through
  the Anthropic API, and the transcript is stored on Anthropic's servers while
  connected. — same — verified
- Needs a paid Claude plan; API keys are not supported. — same — verified
- The computer must stay on with `claude` running. — same — verified
- The phone shows the conversation; a terminal emulator is not described. —
  same — verified
- Works with Claude Code only. — same — verified
- Notifications: not stated.
- Our judgement — better pick than Muxr when: you use Claude Code only, do not
  need the terminal, and want nothing to self-host. It is made by Anthropic.

### Codex remote connections (OpenAI)

- The ChatGPT app on iOS or Android connects to a Codex host (the ChatGPT
  desktop app on macOS or Windows) through "a secure relay layer"; from the
  phone you can start and continue threads, approve actions and review diffs
  and terminal output. — https://learn.chatgpt.com/docs/remote-connections —
  15 Nov 2026 — verified
- An interactive terminal: not stated. Plans required: not stated.

### Happy

- "Free and open source" (MIT) mobile and desktop client for Claude Code,
  Codex, Grok and Gemini; iOS and Android; QR pairing; end-to-end encrypted. —
  https://github.com/slopus/happy — 15 Nov 2026 — verified
- Terminal or conversation view: not stated.

### Tactic Remote

- "Remote control AI coding agents from anywhere." iPhone and iPad, with a
  companion for macOS, Windows and Linux; direct or relay connection; Claude
  Code, Codex, Amp, Droid; a chat view and a native terminal. —
  https://tacticremote.com/ — 15 Nov 2026 — verified
- Price: not stated. Licence: not stated. Android: not stated.

### Cosyra

- "A mobile cloud terminal for AI coding agents": a hosted cloud machine, not
  your own computer; iPhone and Android; $30 per month for its 8 GB plan. —
  https://cosyra.com/ — 15 Nov 2026 — verified

### KittyLitter

- "A native ios + android client for codex, claude, opencode, pi, and droid";
  "open source and always free"; connects over the local network, SSH or QR
  pairing. — https://kittylitter.app/ — 15 Nov 2026 — verified
- Terminal or conversation view: not stated.

### Rex (Superlogical)

Fetched and verified 6 December 2026. Pages show "as published on
6 December 2026" for every line here.
Re-check before each deploy and at each muxrd or Rex release.

- A terminal app and multiplexer by Superlogical, Inc. —
  https://www.superlogical.com/rex — 6 Dec 2026 — verified
- Available to everyone since 3 December 2026. —
  https://www.superlogical.com/updates/rex-available-to-everyone —
  6 Dec 2026 — verified
- Apps for Mac and for iPhone and iPad, and a Windows alpha; Rex Server runs
  on Linux, FreeBSD and Windows. — https://www.superlogical.com/rex/download —
  6 Dec 2026 — verified
- The iPhone and iPad app is "Rex by Superlogical" on the App Store and needs
  iOS or iPadOS 26 or later. — https://apps.apple.com/app/id6813649254 —
  6 Dec 2026 — verified
- Android app: listed as coming soon on its download page. —
  https://www.superlogical.com/rex/download — 6 Dec 2026 — verified
- Google Play: a web search of Google Play on 6 December 2026 found no Android
  app from Superlogical. Write "Not found on Google Play when we looked on
  6 December 2026"; never write that it does not exist. — web search of Google
  Play — 6 Dec 2026 — verified
- Connects over SSH, Unix sockets or Tailscale. —
  https://www.superlogical.com/rex — 6 Dec 2026 — verified
- Rex installation guide, the link the Rex how-to uses for Rex:
  https://www.superlogical.com/rex/docs/linux/installation — 6 Dec 2026 —
  verified as the link this repository's README.md uses (not re-fetched)
- The Rex server the publisher serves today is 1.0.1 and reports control API
  revision 31 (measured against a running server). muxrd requires revision 31
  or newer (see Muxr, "What it works with"). — measured — 6 Dec 2026 — verified
- Price of the iPhone and iPad app: not stated. Licence: not stated. Push
  notifications: not stated.
- Our judgement — better pick than Muxr when: you use only Rex and are on
  iPhone or iPad. It is Rex's own app, made by Superlogical.

### rexpocket

Fetched and verified 6 December 2026.
Re-check before each deploy and at each muxrd or Rex release.

- An open-source Android client for Rex that connects over the local network, a
  built-in Tailscale node or the host's SSH daemon. —
  https://github.com/leizhiyuan/rexpocket — 6 Dec 2026 — verified
- Google Play: a web search of Google Play on 6 December 2026 found no listing.
  Write "Not found on Google Play when we looked on 6 December 2026"; never
  write that it is absent. — web search of Google Play — 6 Dec 2026 — verified
- Licence name, price and an iPhone app: not stated.
- Our judgement — better pick than Muxr when: you want an open-source Android
  client for Rex, or one that reaches the host over the local network, a
  Tailscale node built into the app or the host's SSH daemon.

## Products we do not cite

- JuiceSSH: only third-party pages describe its status. Leave it out.
- Any price or feature seen only on another vendor's comparison page.
