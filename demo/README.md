# Muxr demo server

A locked-down, internet-exposable `muxrd` instance whose only purpose is to let
someone — a store reviewer, or anyone you hand the QR to — pair the Muxr mobile
app and drive a **real but heavily sandboxed** terminal.

This is **not** the [dev rig](../docker/README.md), which has passwordless root
SSH and is for local development only. Use *this* for anything reachable from
the internet.

The image installs the official prebuilt `muxrd` release via
[`install.sh`](../install.sh) — it does **not** build from source, so the build
context is just this directory and no Rust toolchain is needed.

## What someone can do

- Pair the app by scanning the QR (or entering the pairing URI).
- Attach to a seeded session on every backend the demo serves, each with
  something to explore:
  - **zellij** — a live, bar-less session with an editor / monitors / logs;
  - **herdr** — a comparable space (editor / shell / logs tabs, one of them
    split);
  - **tmux** — session `demo-tmux` (a `monitor` window with btop above htop,
    and a `logs` window);
  - **rex** — session `demo-rex` (the same shape), **only when** the rex
    download at container start succeeded (see [Rex](#rex)).
- Watch the host's vitals and process list (host monitoring is on — see
  [Host monitoring](#host-monitoring)).
- Read a real, read-only clone of this repository at `/opt/demo/muxr-core`:
  `git log`, `git show`, `rg`, `bat` and `nvim` all work against actual source.

## What they cannot do

| Control | Mechanism |
|---|---|
| Become root | Runs as uid `10001`; no `sudo`, no `su` (removed); every setuid/setgid bit stripped at build |
| Gain privileges via a child | `no-new-privileges:true` |
| Use Linux capabilities | `cap_drop: ALL` |
| Write system files | `read_only` rootfs |
| Edit the repo clone | Root-owned and `chmod a-w`; `nvim` opens it, `:w` fails |
| Run a dropped binary | `/tmp` is `tmpfs` mounted `noexec,nosuid,nodev` |
| Fork-bomb / exhaust the host | `pids_limit: 256`, `mem_limit`/`memswap_limit: 512m`, `cpus: 1.0`, `nproc: 256`, `nofile: 1024/2048` |
| See host processes | Container PID namespace |
| Reach an admin surface | No `sshd`, no `muxrctl` in the image; provisioning is headless |
| Signal or inspect others' processes | Read-only tokens get process rows without command lines, and `SignalProcess` is refused for them |
| Pivot / exfiltrate over the network | Read-only visitors cannot run a command at all; an optional VM firewall rule (below) blocks egress for read-write tokens too |

## One token, many people

`muxrd` mints an independent session token on every `Login`, with no cap, so a
**single auth token serves many concurrent people by design**. Two tokens exist:

| Token | Posture | Default |
|---|---|---|
| `demo-public` | read-only — the token in the published QR | always minted |
| `demo-reviewer` | read-write — for store reviewers | only when `DEMO_REVIEWER_TOKEN=1` |

**The public token is read-only for a reason.** `muxrd` has no per-login session
isolation: everyone presenting the same token attaches to the *same* session and
sees the same activity. This is a shared window onto a live terminal, **not a
private sandbox** — do not describe it as one. Read-only viewers can navigate
tabs, panes and spaces, scroll, and resize their own view; they cannot type and
cannot send anything but wheel-scroll (no clicks or drags). On zellij, a tab is
sized to the *smallest* client focused on it, read-only viewers included — so
one visitor's small window does affect what everyone else on that tab sees,
though it's floored at a minimum size so it can't be shrunk to nothing. On
herdr, a read-only attach is an observer: its resize is accepted without
resizing the pane, and its scroll never reaches the terminal.

### Abuse kill switch

```bash
docker exec muxr-demo muxrd revoke-token demo-public
```

This invalidates the token **and every live session minted from it** in one
transaction. Restart afterwards to mint a fresh token, then republish the QR.

## What persists, what resets

Exactly one named volume (`demo-data` at `/var/lib/demo`) survives a restart:

- **Persists** — the TLS cert, key and SAN sidecar
  (`/var/lib/demo/zellij/muxrd/`), the auth token DB
  (`/var/lib/demo/zellij/tokens.db`), and the rex tarball that matched the
  pinned SHA-256 (`/var/lib/demo/demo-rex/rex-linux-<arch>.tar.gz`), so a
  restart does not fetch it again. The rex binary itself
  (`/var/lib/demo/demo-rex/bin/rex`) is extracted from that tarball afresh at
  every start (see [Rex](#rex)).
- **Resets** — all session state, `$HOME` (`/run/demo`), `/tmp`, and every edit
  anyone made. That includes anything a session wrote to the rex directory: a
  restart deletes everything in `/var/lib/demo/demo-rex/` except the cached
  tarball, and that tarball is hashed again before it is used.

Persisting the cert is what makes a PIN-mode QR *reusable*: the pairing URI
pins the certificate (`tm=pin&fp=<sha256>`), so a regenerated cert would
invalidate every QR already in circulation regardless of the token. In PROXIED
mode nothing is pinned and only the token DB matters — the volume layout is the
same, so switching modes keeps the token.

> **Changing `DEMO_HOST` regenerates the cert** (it changes the SANs) and
> therefore invalidates every published QR. Republish after any `DEMO_HOST`
> change.

`docker compose down -v` wipes the volume too — that is a full reset, and it
also invalidates published QRs.

## Operator notes

**The read-only flag is fixed when a token is minted.** There is no
`update-token` command, so flipping `DEMO_READ_ONLY` after first boot has *no
effect* on an existing token. To change posture, revoke the token and let the
next boot mint a fresh one — then republish the QR.

**Persisted token secrets are readable by anyone with an interactive shell.**
`muxrd create-token` prints a secret once and it cannot be recovered afterwards,
so the entrypoint stores it under `/var/lib/demo` at mode `0600`, owned by uid
`10001` — which is the same uid the visitor's shell runs as. With the shipped
defaults there is no exposure: `DEMO_READ_ONLY=1` means a public visitor cannot
send input at all, and `DEMO_REVIEWER_TOKEN=0` means the read-write secret is
never written. **But if you set both `DEMO_READ_ONLY=0` and
`DEMO_REVIEWER_TOKEN=1` on a publicly reachable host, a visitor can read
`demo-reviewer.token` — and revoking `demo-public` does not invalidate it.**
Avoid that combination in public.

**If you copy this persistence pattern for your own deployment, clear muxrd's
pidfile on boot.** `muxrd`'s pidfile and control socket live in the *same*
directory as its TLS cert, so persisting the cert also persists them. Since the
entrypoint `exec`s muxrd as PID 1 and container PID namespaces restart at 1, a
stale pidfile makes muxrd refuse to start — a permanent crash loop.
`entrypoint.sh` removes `muxrd.pid` and `control.sock` on every boot for exactly
this reason.

**`opencode` is installed but cannot reach a model.** The demo ships no API key
and makes no egress exception, so its onboarding screen is deliberate
sandboxing, not a broken product.

## Host monitoring

The image sets `MUXRD_MONITORING=1`, and both compose files pass
`DEMO_MONITORING` (default `1`) through to it; `DEMO_MONITORING=0` turns
monitoring off. Any value other than `0`/`false`/`off`/`no` or
`1`/`true`/`on`/`yes` makes `muxrd` refuse to start.

It is on for a public demo because a read-only visitor gets little from it: the
CPU, memory, disk and network vitals and the process list, **without command
lines**, and no way to signal a process (`SignalProcess` is refused with
`PERMISSION_DENIED`). A read-only token also sees what describes the machine:
the host name, the operating system, the kernel version, the CPU model, the
mount points with their filesystem types, and the network interface's name and
address. Inside a container the CPU and memory figures are the host's, while
the process list shows only the container's own processes. A
read-write token (`demo-reviewer`) sees command lines of the demo user's
processes and may signal them, like any shell it could open.

## Rex

The demo serves [rex](https://www.superlogical.com/rex/docs/linux/installation)
(Rex by Superlogical) as a fourth backend, but **the rex binary is not part of
the image**: its publisher states no licence or redistribution terms, so the
image does not contain it, and nothing is downloaded at build time.

**The download is pinned.** The publisher serves only a "latest" tarball per
architecture (`rex-linux-amd64.tar.gz`, `rex-linux-arm64.tar.gz`) and publishes
no checksum, so the image pins the SHA-256 of each tarball: the build
arguments `REX_SHA256_AMD64` and `REX_SHA256_ARM64` (today Rex 1.0.1), exported
into the image environment. The entrypoint uses the one for the architecture it
runs on. `DEMO_REX_SHA256`, empty by default in both compose files, replaces
that pin for the running architecture when set.

**Nothing on the volume is trusted.** With `DEMO_REX=1` (the default in the
image and both compose files), every start:

1. deletes everything in `/var/lib/demo/demo-rex/` except the cached tarball,
   including the binary extracted at the previous start;
2. hashes the cached tarball, if there is one, and deletes it unless it
   matches the pin;
3. when no verified tarball is left, downloads it with `curl` over HTTPS to a
   temporary name, hashes it, and only on a match moves it into the cache (the
   publisher's install script is not used);
4. extracts exactly the member `rex` from the verified tarball into a fresh
   `/var/lib/demo/demo-rex/bin/` (mode `0700`) and checks it is an ELF
   executable;
5. starts a persistent `rex server` from that absolute path under the demo
   user's `XDG_RUNTIME_DIR` (`/run/demo/xdg`, mode `0700`), whose
   `rex/server.sock` is where `muxrd` looks first;
6. seeds session `demo-rex` unless `rex ls` already lists it.

No directory of the volume is ever put on `PATH`: `muxrd` reaches rex only
through its socket, the entrypoint calls rex by its absolute path, and the
programs in the rex panes start with the image's normal `PATH`. A read-write
session can write to `/var/lib/demo/demo-rex/` (it belongs to the demo user),
but a binary it replaces is gone at the next start, and a tarball it alters
fails the hash.

**When the publisher ships a new Rex**, a fresh download no longer matches the
pin: the entrypoint deletes it, prints a `[demo] WARNING` naming the expected
and the found hash and saying the pin must be bumped, and the demo starts
without rex until the pin is bumped (rebuild with new `REX_SHA256_*` values,
or set `DEMO_REX_SHA256`). A tarball already cached and verified on the volume
keeps working meanwhile, since it still matches the old pin.

Any other failure — no outbound network, a refused download, a server that
does not answer — also prints a `[demo] WARNING` line and the demo starts
without rex. The banner's backends line shows `rex:up` when the server
answered, `rex:skipped` (with the reason on a `!! rex skipped` line under the
banner) when rex was wanted and is not up, and nothing about rex with
`DEMO_REX=0`. Rex needs no account or licence key and, with default settings,
makes no outbound connections; the demo does not enable its optional built-in
network node.

The one download needs outbound HTTPS to the publisher, and happens only on
the first start with a fresh volume, or on a start where the cached tarball was
rejected (for example after the pin was bumped). Under the egress block below,
either allow that start, or accept a demo without rex (`DEMO_REX=0` skips the
attempt and its connect timeout).

## Two TLS modes

| | PIN (default) | PROXIED |
|---|---|---|
| Who owns TLS | `muxrd`, self-signed | a reverse proxy with a publicly-trusted certificate |
| QR trust | `tm=pin&fp=<sha256>` — the app pins **this** cert | `tm=ca` — the app trusts the proxy's public cert |
| Network path | app → container directly; port published; DNS unproxied | app → proxy → container over plaintext h2c; port **not** published |
| Select with | nothing (`DEMO_PROXIED=0`) | `DEMO_PROXIED=1` + `DEMO_HOST` |
| Compose file | `compose.yaml` | `compose.proxied.yaml` |

They don't mix. A pinned QR fails behind any TLS-terminating proxy (the app sees
the proxy's cert, not the pinned one), and a `tm=ca` QR fails against a direct
self-signed server. This section and the firewall section below describe PIN
mode; see [Behind a reverse proxy](#behind-a-reverse-proxy)
for the other.

## Run it

Local smoke test (loopback only):

```bash
docker compose -f demo/compose.yaml up --build
```

Public VM (people dial `DEMO_HOST` — it goes into the TLS cert SAN):

```bash
DEMO_HOST=demo.muxr.app BIND_ADDR=0.0.0.0 \
  docker compose -f demo/compose.yaml up --build -d
```

Get the pairing details:

```bash
docker logs muxr-demo                          # banner + ANSI QR
docker exec muxr-demo cat /run/demo/pairing.txt
```

`pairing.txt` holds the host, fingerprint, token and the full
`muxr://pair?v=2…` URI for each minted token. Paste the `demo-public` URI (or a
QR of it) wherever people will scan it.

> If your Docker host has no container internet, build with
> `docker build --network=host` — some networks drop forwarded packets with a
> TTL below 64, which fails every download in the image build.

### Environment

| Var | Default | Meaning |
|---|---|---|
| `DEMO_HOST` | *(empty)* | Public IP/DNS people connect to — the QR's `h=`. PIN mode adds it to the cert SAN (comma-separate for several; **changing it invalidates published QRs**). **Required** in PROXIED mode. |
| `DEMO_PROXIED` | `0` | `1` = PROXIED mode: plaintext h2c to a TLS-terminating proxy, `tm=ca` QR. |
| `DEMO_PUBLIC_PORT` | `443` | PROXIED only: the proxy's public port — what the app dials and what goes in the QR. |
| `PROXY_NETWORK` | *(none)* | PROXIED only, **required**: the Docker network the reverse proxy is on; the demo joins it. |
| `BIND_ADDR` | `127.0.0.1` | PIN only: host interface the gRPC port publishes on. Set `0.0.0.0` on a public VM. |
| `GRPC_PORT` | `50051` | PIN only: published host port. |
| `DEMO_READ_ONLY` | `1` | `1` = read-only public posture. `0` = interactive (store reviewers). |
| `DEMO_REVIEWER_TOKEN` | `0` | `1` also mints the read-write `demo-reviewer` token. |
| `DEMO_SESSION` | `demo` | zellij session name. |
| `DEMO_MONITORING` | `1` | Host monitoring (passed to `muxrd` as `MUXRD_MONITORING`). `0` turns it off. See [Host monitoring](#host-monitoring). |
| `DEMO_REX` | `1` | `1` fetches rex from its publisher at start and seeds a rex session; `0` skips rex. See [Rex](#rex). |
| `DEMO_REX_SHA256` | *(empty)* | SHA-256 of the rex tarball to accept instead of the image's pin, for the running architecture. Empty = the pin. See [Rex](#rex). |
| `MUXR_VERSION` | `0.5.8` | muxr-core release installed — see below. |
| `HERDR_VERSION` | `0.9.5` | herdr release; the newest muxrd is tested against. |

> **`MUXR_VERSION` is 0.5.8, the release this image is built for.** The demo
> shows what arrived up to it: the tmux backend and host monitoring (0.5.6),
> split direction and the rex backend (0.5.7). An older muxrd silently leaves
> out what it does not know — no tmux or rex session, no vitals — and up to
> 0.5.3 it cannot drive the image's zellij either: `muxrd` refuses a zellij it
> does not support and **silently drops the backend rather than failing** (the
> symptom is `backend: zellij not in served set`).

> **`ZELLIJ_VERSION` follows `MUXR_VERSION`.** muxrd releases up to and
> including 0.5.3 require zellij exactly 0.45.1; later releases, 0.5.8
> included, accept zellij 0.45.1 (and newer 0.45.x) and 0.46.x. The image
> installs a *released* muxrd, so change the zellij version only to one the
> pinned muxrd accepts. `ZELLIJ_VERSION` is an image build argument (default
> `0.46.1`) that the compose files do not pass; to build with another version:
> `docker build --build-arg ZELLIJ_VERSION=0.45.1 …`

> **Why these three pins.** muxrd **0.5.8** is the current release and the
> release that brings every backend and monitoring; zellij **0.46.1**
> (released 2026-11-24) is a 0.46.x release 0.5.8 accepts; herdr **0.9.5** is the newest herdr
> release muxrd is tested against (wire protocol 22, unchanged across 0.9.x).

### What's inside

zellij **0.46.1** (the default `ZELLIJ_VERSION`), herdr **0.9.5** and tmux
(Debian trixie's **3.5a**, the oldest muxrd accepts; the build fails on an
older one) — all served — plus Neovim **0.12.5** with NvChad and pre-built
treesitter parsers, `opencode` **1.18.29**, `curl` (the entrypoint fetches rex
with it), btop, htop, ripgrep, fd, fzf, bat, tree, jq, ncdu, git, and a few
toys. **rex is not inside** — it is fetched at start; see [Rex](#rex).

> Neovim is installed from the official release tarball, **not apt**: NvChad
> needs ≥ 0.12 (its pinned branch pulls nvim-treesitter's rewritten `main`),
> while Debian trixie ships 0.10.4. Treesitter parsers are built into the image
> because the container has no runtime egress — a missing parser would surface
> as an error in front of a visitor.

## VM firewall (required) — PIN mode

The container hardens the workload; it does **not** firewall the VM. On the
host, allow only the gRPC port inbound and — if anyone untrusted holds a
read-write token — block the container's outbound egress so nobody can use the
box as a pivot or spam relay. (PROXIED mode has its own
firewall shape — see the next section.)

```bash
# Inbound: only the gRPC port.
sudo ufw default deny incoming
sudo ufw allow 50051/tcp
sudo ufw allow OpenSSH            # your admin access only

# Outbound egress from the demo bridge: drop everything (the container needs no
# outbound traffic once the image is built, except the rex download on the first
# start with a fresh volume, or after the cached tarball is rejected — add this
# rule after that start, or run without rex; see "Rex"). Adjust to your network.
DEMO_NET=$(docker network inspect demo_demo -f '{{(index .IPAM.Config 0).Subnet}}')
sudo iptables -I DOCKER-USER -s "$DEMO_NET" -m conntrack --ctstate NEW -j DROP
```

## Behind a reverse proxy

Use this when the VM already fronts everything with a TLS-terminating proxy,
you don't want a bare port on the internet, or an edge/CDN proxy hides the
origin IP. PIN mode cannot do any of that — the app would see the proxy's
certificate and reject it — so the demo switches to **PROXIED** mode:

```
app ──TLS (edge proxy's public cert)──▶ edge proxy (gRPC enabled)
    ──TLS (your origin cert, HTTP/2)──▶ Traefik :443
    ──plaintext h2c, container net────▶ muxrd :50051  (NOT published)
```

`muxrd` runs with `--insecure-h2c --i-know-this-is-behind-a-proxy` and the QR
carries `tm=ca` for `DEMO_HOST:443` with no fingerprint. Nothing is pinned, so
cert durability stops mattering; the token still persists exactly as before.

**Edge proxy requirements** — if one sits in front of Traefik it must: proxy
gRPC over HTTPS (usually an explicit toggle); use end-to-end TLS to the origin,
not an HTTP-to-origin "flexible" mode (gRPC needs HTTP/2 over TLS to origin);
and speak HTTP/2 to the origin. 443 is the right public port.

**Deploy** — [`compose.proxied.yaml`](compose.proxied.yaml) is the deployment
file: no `build:`, no `ports:`, identical hardening, plus the Traefik route. Run
it with plain `docker compose` rather than swarm (`docker stack deploy` ignores
`read_only`, `cap_drop`, `pids_limit` and the rest of the hardening block), and
set `DEMO_HOST` and `PROXY_NETWORK` in its environment.

```bash
DEMO_HOST=demo.example.com PROXY_NETWORK=proxy docker compose -f demo/compose.proxied.yaml up -d
```

**Why the route is in the file, not a domain form.** A platform that generates
Traefik routes from a domain form — host, entrypoint, TLS, cert resolver, port —
has no gRPC/h2c option, and names the generated router and service with an
unpredictable slug, so `loadbalancer.server.scheme=h2c` cannot be attached to
it. Without h2c Traefik speaks HTTP/1.1 to muxrd and every gRPC call fails.
That single label is why this service declares its own route. Do **not** also
create a domain for it through such a form: that adds a second, non-h2c route
for the same host.

**Network.** The demo joins the proxy's network — `PROXY_NETWORK` names it and
the compose file declares it as external — exactly like any other service
behind the proxy. Traefik reaches muxrd with nothing to attach and nothing to
redo when the proxy container is recreated; `traefik.docker.network` pins that
network so Traefik does not pick one of its others.

**Firewall** — 22, 80 and 443 only; **no 50051**. If an edge proxy is meant to
hide the VM, restrict 80/443 to that proxy's published IP ranges, or anyone who
learns the IP walks around it.

**Egress block — optional, and only worth it when someone untrusted can type.**
With the shipped defaults nobody can: the public token is read-only, so no
visitor can run a command, and the only outbound connection the demo initiates
on its own is the rex download with `DEMO_REX=1`, on the first start with a
fresh volume or after the cached tarball is rejected
(see [Rex](#rex); the image sets `MUXRD_UPDATE_CHECK=0`, which turns
off muxrd's daily update check for that reason). The rule only buys something once a read-write token is
held by someone you would not want probing the proxy's network. When that
applies, drop every connection the demo *initiates* — internet, its neighbours
on that network, the proxy itself — while inbound from the proxy still works,
then prove it:

```bash
DEMO_IP=$(docker inspect muxr-demo -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
sudo iptables -I DOCKER-USER -s "$DEMO_IP" -m conntrack --ctstate NEW -j DROP
# from inside the demo, the proxy must now be unreachable
docker exec muxr-demo bash -c 'timeout 3 bash -c "</dev/tcp/<proxy-ip>/80" && echo LATERAL OPEN || echo blocked'
```

The IP can change when the container is recreated, so re-apply after a redeploy.

**Verify from outside** — this exercises the whole chain, edge proxy included:

```bash
grpcurl -import-path muxrd/proto -proto muxr/v1/muxr.proto demo.example.com:443 muxr.v1.Muxr/GetVersion
docker exec muxr-demo cat /run/demo/pairing.txt      # tls mode: proxied, tm=ca, no fp=
```

**Trade-offs, decide them on purpose:**

- Whatever terminates TLS in front sees the terminal traffic and the bearer
  tokens in plaintext. Fine for a public read-only demo of a public repo; it is
  a different trust model from end-to-end pinning.
- Edge proxies commonly drop idle connections after a minute or two.
  `AttachTerminal` is a long-lived stream, so a viewer parked on a *silent* pane
  may be cut off; panes with continuous output (btop, htop, the git-log loop)
  should hold. **Test this on a device before publishing the QR.**
- The proxy → `muxrd` hop is plaintext h2c inside the container network. That
  is why the port must never be published and why the network is private.

## Publishing

[`demo-release.yml`](../.github/workflows/demo-release.yml) publishes
`ghcr.io/f0x-it-llc/muxr-demo` to GHCR. It is a **manual `workflow_dispatch`**,
not an on-push build — this image can be internet-reachable, so publishing is a
deliberate act. `latest` moves only from `main`; other refs publish
`sha-<commit>` only. A VM can then `docker compose pull && docker compose up -d`
instead of building.

Upgrading this way keeps the existing volume, so the published QR stays valid
across the upgrade — that is deliberate.

## Connecting a test client

Session ids on a multi-backend server are **backend-qualified** — `zellij:demo`,
`herdr:herdr` — as returned by `ListSessions`. The example clients discover this
themselves when `--session` is omitted:

```bash
docker exec muxr-demo cat /var/lib/demo/zellij/muxrd/server.crt > /tmp/demo.crt
cargo run --example read_client -- \
  --addr https://127.0.0.1:50051 --cert /tmp/demo.crt --auth-token <token>
```
