//! cli — clap CLI definitions for `muxrd`.
//!
//! All subcommands are defined here; the `src/bin/muxrd.rs` entrypoint
//! parses these and dispatches to the appropriate handler.

use std::ffi::OsString;

use clap::{Args, Parser, Subcommand, ValueEnum};

// ── BackendKind ───────────────────────────────────────────────────────────────

/// Which terminal-multiplexer backend muxrd drives.
///
/// Resolved at `start` time: CLI `--backend` wins over the `MUXRD_BACKEND`
/// environment variable; absent both, muxrd serves every detected backend.
///
/// `zellij` requires an installed, supported zellij on the same machine;
/// `herdr` requires a running herdr instance reachable via its public
/// Unix-domain sockets (set `HERDR_SOCKET_PATH` to override the XDG-default
/// socket location); `tmux` requires tmux 3.5a or newer on the same machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BackendKind {
    /// Drive the local zellij instance via Unix-domain IPC.
    Zellij,
    /// Drive a running herdr instance via its public JSON-API + wire sockets.
    Herdr,
    /// Drive a local tmux server through its command line and control mode.
    Tmux,
    /// Drive a running Rex server through its control socket.
    Rex,
}

impl std::fmt::Display for BackendKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackendKind::Zellij => write!(f, "zellij"),
            BackendKind::Herdr => write!(f, "herdr"),
            BackendKind::Tmux => write!(f, "tmux"),
            BackendKind::Rex => write!(f, "rex"),
        }
    }
}

/// muxrd — gRPC server for Zellij remote control.
///
/// Run `muxrd init` first to generate the TLS certificate, then
/// `muxrd start` to serve.  Use `muxrd help <subcommand>` for
/// details on any subcommand.
#[derive(Debug, Parser)]
#[command(name = "muxrd", version, about, long_about = None)]
pub struct Cli {
    /// Override the bind address (e.g. `0.0.0.0:50051`).
    /// Takes precedence over the config file and MUXRD_BIND env var.
    #[arg(long, global = true, value_name = "ADDR:PORT")]
    pub bind: Option<String>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Ensure the data dir exists and generate the self-signed TLS cert+key.
    ///
    /// Safe to re-run (idempotent): if the cert already exists AND covers the
    /// requested SANs, it is left unchanged.  Pass `--san` to add extra Subject
    /// Alternative Names (e.g. a LAN IP) so the cert is valid for
    /// connections from a phone over the network.  Also reads MUXRD_SAN
    /// (comma-separated list of IPs or DNS names).
    Init(InitArgs),

    /// Create a new API token and print it once (store it — it won't be shown again).
    #[command(name = "create-token")]
    CreateToken(CreateTokenArgs),

    /// List all tokens (name, created_at, read_only).
    #[command(name = "list-tokens")]
    ListTokens,

    /// Revoke a token by name.
    #[command(name = "revoke-token")]
    RevokeToken(RevokeTokenArgs),

    /// Manage the server configuration file.
    ///
    /// Without flags: ensure the config file exists at its default location.
    /// With `--show`: print the EFFECTIVE config (after applying env + flags).
    Config(ConfigArgs),

    /// Start the TLS gRPC server.
    ///
    /// The server reads the effective config (flags > env > file > defaults).
    /// Without `--daemonize` it runs in the foreground; with it, a detached
    /// muxrd process serves (pidfile + logfile under the data dir) and the
    /// command returns immediately.  Either way a control socket is opened for
    /// `status`/`stop`.
    Start(StartArgs),

    /// Report whether a server is running (via the control socket).
    ///
    /// Prints "running" + {version, bind, pid, uptime} if a daemon answers,
    /// otherwise "stopped" (cleaning up a stale pidfile/socket if found).
    Status,

    /// Stop a running server.
    ///
    /// Sends `Shutdown` over the control socket; falls back to the pidfile +
    /// SIGTERM if the socket is unresponsive.  Cleans up the socket + pidfile.
    Stop,
}

// ── init ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Args)]
pub struct InitArgs {
    /// Extra Subject Alternative Name(s) to include in the TLS cert.
    ///
    /// Repeatable: `--san 100.64.0.5 --san myhost.example.com`.  Each value is
    /// treated as an IP address if it parses as one, otherwise as a DNS name.
    /// The cert always includes `127.0.0.1` and `localhost`; extras are added
    /// on top.  Also reads MUXRD_SAN (comma-separated env var).
    ///
    /// If the on-disk cert does not cover all requested SANs it is regenerated.
    #[arg(long, value_name = "HOST_OR_IP", action = clap::ArgAction::Append)]
    pub san: Vec<String>,

    /// Path to an external TLS certificate PEM file to use instead of the
    /// auto-generated self-signed cert.
    ///
    /// Must be paired with `--tls-key`.  The file is validated to exist and be
    /// readable.  Also reads MUXRD_TLS_CERT env var when absent.
    ///
    /// When provided, the self-signed cert is neither generated nor overwritten.
    #[arg(long, value_name = "PATH")]
    pub tls_cert: Option<std::path::PathBuf>,

    /// Path to the private key PEM file that corresponds to `--tls-cert`.
    ///
    /// Must be paired with `--tls-cert`.  Also reads MUXRD_TLS_KEY env
    /// var when absent.
    #[arg(long, value_name = "PATH")]
    pub tls_key: Option<std::path::PathBuf>,

    /// Validate the setup for h2c (plaintext HTTP/2) mode — no cert is needed.
    ///
    /// **WARNING:** This mode sends all data — including API tokens and terminal
    /// output — over a PLAINTEXT connection.  It MUST only be used when the
    /// server is sitting behind a trusted TLS-terminating reverse proxy (e.g.
    /// Traefik with a Let's Encrypt cert, Cloudflare origin proxy).  NEVER
    /// expose a server in h2c mode directly to the internet or an untrusted
    /// network.
    ///
    /// Also enabled when MUXRD_H2C env var is set to a truthy value
    /// (non-empty and not "0").  Mutually exclusive with `--tls-cert` /
    /// `--tls-key`.
    #[arg(long)]
    pub insecure_h2c: bool,
}

// ── start ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct StartArgs {
    /// Detach into the background (launch a detached muxrd process that writes
    /// a pidfile and logs to the configured log file) and return immediately.
    #[arg(long)]
    pub daemonize: bool,

    // Internal, not part of the public interface (hidden from `--help`): marks
    // the process `start --daemonize` launched as the daemon itself, so it
    // serves instead of launching again. Only [`daemon_child_args`] produces
    // it, always beside `--daemonize`; launched by hand it still goes through
    // the live-daemon refusal, so it cannot clobber a running daemon.
    #[arg(long = "daemon-child", hide = true, requires = "daemonize")]
    pub daemon_child: bool,

    /// Extra Subject Alternative Name(s) to include in the TLS cert.
    ///
    /// Same semantics as `init --san`.  If the on-disk cert does not cover the
    /// requested SANs it is regenerated before the server begins serving.
    /// Also reads MUXRD_SAN (comma-separated env var).
    #[arg(long, value_name = "HOST_OR_IP", action = clap::ArgAction::Append)]
    pub san: Vec<String>,

    /// Path to an external TLS certificate PEM file to serve instead of the
    /// auto-generated self-signed cert.
    ///
    /// Must be paired with `--tls-key`.  Mutually exclusive with
    /// `--insecure-h2c`.  Also reads MUXRD_TLS_CERT env var when absent.
    ///
    /// Use this when terminating TLS at the server itself with a cert from
    /// Let's Encrypt, a corporate CA, or a Cloudflare Origin CA.
    #[arg(long, value_name = "PATH")]
    pub tls_cert: Option<std::path::PathBuf>,

    /// Path to the private key PEM file that corresponds to `--tls-cert`.
    ///
    /// Must be paired with `--tls-cert`.  Mutually exclusive with
    /// `--insecure-h2c`.  Also reads MUXRD_TLS_KEY env var when absent.
    #[arg(long, value_name = "PATH")]
    pub tls_key: Option<std::path::PathBuf>,

    /// Serve UNENCRYPTED HTTP/2 (h2c) instead of TLS.
    ///
    /// **WARNING:** This mode sends all data — including API tokens and terminal
    /// output — over a PLAINTEXT connection.  It MUST only be used when the
    /// server is sitting behind a trusted TLS-terminating reverse proxy (e.g.
    /// Traefik with a Let's Encrypt cert, Cloudflare origin proxy).  NEVER
    /// expose a server in h2c mode directly to the internet or an untrusted
    /// network.
    ///
    /// Also enabled when MUXRD_H2C env var is set to a truthy value
    /// (non-empty and not "0").  Mutually exclusive with `--tls-cert` /
    /// `--tls-key`.
    #[arg(long)]
    pub insecure_h2c: bool,

    /// Explicitly acknowledge that `--insecure-h2c` is being used on a
    /// non-loopback address behind a trusted TLS-terminating reverse proxy.
    ///
    /// By default, binding h2c on a non-loopback address (anything other than
    /// `127.0.0.1` / `[::1]`) is refused as a safety measure — plaintext gRPC
    /// must NOT be exposed directly to the network.  Set this flag to confirm
    /// that a TLS-terminating proxy (e.g. Traefik + Let's Encrypt, Cloudflare)
    /// is in front of this server.
    ///
    /// Has no effect unless `--insecure-h2c` is also set.  Also enabled when
    /// `MUXRD_H2C_ALLOW_PUBLIC` env var is set to a truthy value
    /// (non-empty and not "0").
    #[arg(long = "i-know-this-is-behind-a-proxy")]
    pub h2c_allow_public: bool,

    /// Terminal-multiplexer backend to drive.
    ///
    /// - `zellij`: drives the local zellij instance via Unix-domain IPC.
    ///   Requires an installed zellij binary of a supported version; a refused start
    ///   names the supported versions.
    /// - `herdr`: drives a running herdr instance via its public JSON-API + wire
    ///   sockets.  Set `HERDR_SOCKET_PATH` to point at the herdr API socket when the
    ///   instance is not at its XDG-default location (`$HOME/.config/herdr/herdr.sock`).
    /// - `tmux`: a local tmux server, 3.5a or newer.
    /// - `rex`: a running Rex server (1.0.1 or newer, control API revision 31 or
    ///   newer); set `MUXRD_REX_SOCKET` when its socket is not at the default path.
    ///
    /// CLI wins over the `MUXRD_BACKEND` environment variable.
    #[arg(long, value_enum, value_name = "BACKEND")]
    pub backend: Option<BackendKind>,
}

/// The command line (after the program name) for the daemon process that
/// `start --daemonize` launches: the global `--bind` override when one was
/// given, then `start --daemonize --daemon-child` and every other start option
/// exactly as the launcher received it. Environment-derived settings are not
/// repeated here: the daemon inherits the launcher's environment and resolves
/// them the same way.
///
/// Values are passed in `--flag=value` form so a value that begins with `-`
/// cannot be read as a flag.
pub fn daemon_child_args(bind_override: Option<&str>, args: &StartArgs) -> Vec<OsString> {
    // Exhaustive on purpose: a new `StartArgs` field fails to compile here
    // until it is forwarded to the daemon too.
    let StartArgs {
        daemonize: _,
        daemon_child: _,
        san,
        tls_cert,
        tls_key,
        insecure_h2c,
        h2c_allow_public,
        backend,
    } = args;

    let with_value = |flag: &str, value: &std::ffi::OsStr| {
        let mut arg = OsString::from(flag);
        arg.push("=");
        arg.push(value);
        arg
    };

    let mut out: Vec<OsString> = Vec::new();
    if let Some(bind) = bind_override {
        out.push(with_value("--bind", bind.as_ref()));
    }
    out.extend(["start", "--daemonize", "--daemon-child"].map(OsString::from));
    for value in san {
        out.push(with_value("--san", value.as_ref()));
    }
    if let Some(path) = tls_cert {
        out.push(with_value("--tls-cert", path.as_os_str()));
    }
    if let Some(path) = tls_key {
        out.push(with_value("--tls-key", path.as_os_str()));
    }
    if *insecure_h2c {
        out.push("--insecure-h2c".into());
    }
    if *h2c_allow_public {
        out.push("--i-know-this-is-behind-a-proxy".into());
    }
    if let Some(kind) = backend {
        out.push(with_value("--backend", kind.to_string().as_ref()));
    }
    out
}

// ── create-token ────────────────────────────────────────────────────────────

#[derive(Debug, Args)]
pub struct CreateTokenArgs {
    /// Human-readable name for the token (default: auto-generated).
    #[arg(long, short = 'n', value_name = "NAME")]
    pub name: Option<String>,

    /// If set, the token may only be used for read-only operations.
    #[arg(long)]
    pub read_only: bool,

    /// Expire this token after the given duration, refusing new logins past it.
    ///
    /// Accepts `<n>s`/`<n>m`/`<n>h`/`<n>d` (e.g. `30m`, `24h`, `7d`), a bare
    /// number of seconds, or `never` (the default — a long-lived token). Expiry
    /// bounds when the token can be used to pair (call `Login`); an already-paired
    /// session lives until its own session-token TTL lapses.
    #[arg(long, value_name = "DURATION")]
    pub expires_in: Option<String>,
}

// ── revoke-token ─────────────────────────────────────────────────────────────

#[derive(Debug, Args)]
pub struct RevokeTokenArgs {
    /// Name of the token to revoke.
    pub name: String,
}

// ── config ───────────────────────────────────────────────────────────────────

#[derive(Debug, Args)]
pub struct ConfigArgs {
    /// Print the effective configuration (after env + CLI flag overrides).
    #[arg(long)]
    pub show: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn argv(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    /// Parse a full `muxrd` command line (program name excluded) that must be
    /// a `start`, returning the global bind override and the start options.
    fn parse_start(args: &[OsString]) -> (Option<String>, StartArgs) {
        let full = std::iter::once(OsString::from("muxrd")).chain(args.iter().cloned());
        let cli = Cli::try_parse_from(full).expect("parses");
        match cli.command {
            Command::Start(start) => (cli.bind, start),
            other => panic!("expected start, got {other:?}"),
        }
    }

    /// The daemon's arguments parse back to the launcher's start options, with
    /// daemon mode and the internal marker both set.
    fn assert_round_trips(words: &[&str]) {
        let (bind, original) = parse_start(&argv(words));
        let (child_bind, child) = parse_start(&daemon_child_args(bind.as_deref(), &original));
        assert_eq!(child_bind, bind, "bind override for {words:?}");
        let expected = StartArgs {
            daemonize: true,
            daemon_child: true,
            ..original
        };
        assert_eq!(child, expected, "start options for {words:?}");
    }

    #[test]
    fn daemon_child_args_with_no_options_only_mark_daemon_mode() {
        assert_round_trips(&["start", "--daemonize"]);
        let (_, start) = parse_start(&argv(&["start", "--daemonize"]));
        assert_eq!(
            daemon_child_args(None, &start),
            argv(&["start", "--daemonize", "--daemon-child"])
        );
    }

    #[test]
    fn daemon_child_args_forward_the_bind_override() {
        assert_round_trips(&["--bind", "127.0.0.1:50999", "start", "--daemonize"]);
        assert_round_trips(&["start", "--daemonize", "--bind", "[::1]:50999"]);
    }

    #[test]
    fn daemon_child_args_forward_every_san_in_order() {
        assert_round_trips(&[
            "start",
            "--daemonize",
            "--san",
            "100.64.0.5",
            "--san",
            "host.example.com",
        ]);
    }

    #[test]
    fn daemon_child_args_forward_each_backend() {
        for backend in ["zellij", "herdr", "tmux", "rex"] {
            assert_round_trips(&["start", "--daemonize", "--backend", backend]);
        }
    }

    #[test]
    fn daemon_child_args_forward_tls_and_h2c_options() {
        assert_round_trips(&[
            "start",
            "--daemonize",
            "--tls-cert",
            "/etc/muxr/cert.pem",
            "--tls-key=-dash-leading-key.pem",
        ]);
        assert_round_trips(&[
            "--bind",
            "0.0.0.0:50051",
            "start",
            "--daemonize",
            "--insecure-h2c",
            "--i-know-this-is-behind-a-proxy",
            "--san",
            "a",
            "--backend",
            "tmux",
        ]);
    }

    #[test]
    fn the_daemon_child_marker_is_hidden_and_needs_daemonize() {
        let mut cmd = Cli::command();
        let start = cmd.find_subcommand_mut("start").expect("start subcommand");
        let help = start.render_long_help().to_string();
        assert!(
            !help.contains("daemon-child"),
            "marker leaked into --help:\n{help}"
        );
        assert!(Cli::try_parse_from(["muxrd", "start", "--daemon-child"]).is_err());
        assert!(Cli::try_parse_from(["muxrd", "start", "--daemonize", "--daemon-child"]).is_ok());
    }
}
