//! muxrd binary — Phase-E CLI entrypoint.
//!
//! Subcommands:
//!   init           — ensure data dir + TLS cert exist (idempotent); accepts --san
//!   create-token   — create an API token and print it once
//!   list-tokens    — list all tokens (name / created_at / read_only)
//!   revoke-token   — revoke a token by name
//!   config --show  — print the effective config
//!   start          — start the TLS gRPC server (foreground or --daemonize); accepts --san
//!   status         — report whether a server is running (control socket)
//!   stop           — stop a running server (control socket / SIGTERM fallback)
//!
//! Precedence: CLI --bind > MUXRD_BIND env > config file > defaults.
//! SAN precedence: CLI --san values merged with MUXRD_SAN env (comma-separated).
//!
//! ## Daemonization (launch a fresh process, then build the runtime)
//!
//! `start --daemonize` never serves from the process it was invoked as.  That
//! process, the launcher, runs every pre-flight check a foreground start runs
//! (backend detection, config, the live-daemon refusal, the bind probe), clears
//! a crashed run's stale pidfile and control socket, and then spawns
//! [`std::env::current_exe`] again with the same start options plus the hidden
//! `--daemon-child` marker ([`muxrd::cli::daemon_child_args`]).  The child runs
//! in its own session (`setsid`) with umask `0o027`, stdin on `/dev/null`,
//! stdout and stderr appended to the log file, the data dir as its working
//! directory and the launcher's environment.  The launcher records the child's
//! pid in the pidfile and exits 0 without waiting for the bind.
//!
//! The child is a new process image: it repeats the checks (so a mistaken
//! launch refuses rather than clobbering a live daemon's files), writes the
//! pidfile with its own pid, and only then builds the tokio runtime and serves
//! via [`serve`].  Why exec rather than fork: on macOS a forked process that
//! has not exec'd cannot use the system frameworks (CoreFoundation and
//! everything above it: the disk sampler's volume queries, TLS roots, sensors,
//! the user list); the first use crashes it.  One path serves every Unix.
//!
//! Every start (foreground, launcher, launched daemon) holds an exclusive lock
//! on `start.lock` in the data dir from the live-daemon check until the pidfile
//! names the process that will serve, so overlapping starts cannot both pass
//! the check and strip each other's pidfile and control socket.
//!
//! `main` still runs without `#[tokio::main]`: `start` owns runtime
//! construction so no runtime or worker thread exists before the launch.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use muxrd::auth::BearerAuthLayer;
use muxrd::cli::{BackendKind, Cli, Command, InitArgs, StartArgs};
use muxrd::config::{self, CertSource, check_h2c_bind_safety};
use muxrd::control::{self, ControlRequest, ControlResponse};
use muxrd::grpc::MuxrService;
use muxrd::multiplexer::detect;
use muxrd::multiplexer::{
    BackendSet, HerdrBackend, MuxBackend, RexBackend, TmuxBackend, ZellijBackend,
};
use muxrd::proto::muxr_server::MuxrServer;
use muxrd::ratelimit::RateLimitLayer;
use muxrd::tls::SanEntry;
use tonic::transport::{Identity, Server, ServerTlsConfig};

/// Pidfile name inside the data dir.
const PIDFILE_NAME: &str = "muxrd.pid";

/// Start-lock file name inside the data dir (see [`lock_start`]).
const START_LOCK_NAME: &str = "start.lock";

/// HTTP/2 PING interval. Parity with the app's keep-alive interval (10 s), so a
/// vanished client is detected on the same cadence from both ends. Behind an
/// h2c edge proxy this only reaps the proxy's connection, not the phone's.
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// HTTP/2 PING acknowledgement deadline. Parity with the app's keep-alive
/// timeout (20 s). Behind an h2c edge proxy this only reaps the proxy's
/// connection, not the phone's.
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// OS-level TCP keepalive idle time, so a silently vanished peer is reaped even
/// when no HTTP/2 PING is in flight. Behind an h2c edge proxy this only reaps
/// the proxy's connection, not the phone's.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// `main` is intentionally NOT `#[tokio::main]`: `start --daemonize` launches
/// the serving process before any runtime exists, so the runtime is built only
/// in the process that serves (the launched daemon, or a foreground start).
fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let cli = Cli::parse();
    let bind_override = cli.bind.clone();

    match cli.command {
        // start may launch a daemon → it owns runtime construction.
        Command::Start(args) => cmd_start(bind_override.as_deref(), args),
        // status/stop are pure-sync IPC; no tokio needed.
        Command::Status => cmd_status(bind_override.as_deref()),
        Command::Stop => cmd_stop(),
        // The remaining subcommands are short-lived; run them on a small runtime.
        other => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("build tokio runtime")?;
            rt.block_on(async move {
                install_crypto_provider();
                match other {
                    Command::Init(args) => cmd_init(bind_override.as_deref(), args).await,
                    Command::CreateToken(args) => cmd_create_token(args),
                    Command::ListTokens => cmd_list_tokens(),
                    Command::RevokeToken(args) => cmd_revoke_token(args),
                    Command::Config(args) => cmd_config(bind_override.as_deref(), args),
                    // start/status/stop handled above.
                    Command::Start(_) | Command::Status | Command::Stop => unreachable!(),
                }
            })
        }
    }
}

/// Install the ring crypto provider before any TLS operation.
///
/// Both ring and aws-lc-rs are pulled in transitively (zellij-utils brings
/// aws-lc-rs, tonic's tls-ring brings ring).  Without an explicit default
/// provider, rustls 0.23 panics when building the TLS config.
///
/// rustls 0.23.48 deprecates the ring provider (it has no post-quantum key
/// exchange). Moving to another provider changes the server's TLS stack and
/// is a decision of its own, so the deprecation is acknowledged here.
#[allow(deprecated)]
fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Path to the pidfile inside the data dir.
fn pidfile_path() -> Result<PathBuf> {
    Ok(config::data_dir()?.join(PIDFILE_NAME))
}

/// Take the start lock: an exclusive advisory lock on `<data_dir>/start.lock`
/// (created `0600` when absent, never deleted), blocking until it is free.
/// The lock is released when the returned file is dropped.
///
/// `start` holds it from the live-daemon check until the pidfile names the
/// process that will serve, so two overlapping starts cannot both conclude
/// that no daemon is alive.  `status` and `stop` never take it.
///
/// The file is opened through [`std::fs::OpenOptions`], which opens with
/// `O_CLOEXEC`: the daemon a launcher spawns must not inherit the launcher's
/// lock descriptor, or the lock would stay held for as long as the daemon
/// lives and the daemon's own acquisition would wait forever.
fn lock_start() -> Result<std::fs::File> {
    use fs4::fs_std::FileExt;
    use std::os::unix::fs::OpenOptionsExt;

    let path = config::data_dir()?.join(START_LOCK_NAME);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("open start lock {}", path.display()))?;
    FileExt::lock_exclusive(&file).with_context(|| format!("lock {}", path.display()))?;
    Ok(file)
}

/// Env var that bypasses the supported-zellij-version check (review Major F).
/// Referenced in the startup warning; the actual skip logic lives in
/// `muxrd::multiplexer::detect::probe_zellij`.
const SKIP_VERSION_CHECK_ENV: &str = "MUXRD_SKIP_VERSION_CHECK";

/// Refuse to start when the **installed** `zellij` binary is missing or is not
/// one of the versions this server supports
/// ([`detect::SUPPORTED_ZELLIJ`]).
///
/// Delegates the actual probe (binary discovery, `zellij --version` run,
/// supported-version decision, and `MUXRD_SKIP_VERSION_CHECK` handling) to
/// [`detect::probe_zellij`] so the startup check and backend auto-detection
/// share a single implementation.
///
/// Returns the resolved zellij binary path so the caller can reuse it for
/// `create_session` (TOCTOU fix: resolve once, pass everywhere).
fn check_zellij_version() -> Result<PathBuf> {
    if std::env::var(SKIP_VERSION_CHECK_ENV).is_ok_and(|v| !v.is_empty() && v != "0") {
        log::warn!("{SKIP_VERSION_CHECK_ENV} set — skipping the supported-zellij-version check");
    }
    if !detect::probe_zellij() {
        anyhow::bail!(
            "zellij version check failed: {}",
            detect::zellij_unavailable_reason()
        );
    }
    // probe_zellij passed → the binary is present and its version is supported.
    // Resolve its path for the caller (cheap second lookup on the same PATH).
    muxrd::actions::which_zellij().context("locate zellij binary (post version-check)")
}

/// Collect extra SANs from CLI `--san` values and the `MUXRD_SAN` env var.
///
/// The env var supplements (does not replace) CLI flags.  Deduplication is not
/// performed; duplicates in `rcgen`'s SAN list are harmless.
///
/// Also auto-includes the bind IP when it is non-loopback (e.g. a LAN IP
/// or a LAN address) so the cert is valid for the address the server is actually
/// serving on.
fn collect_sans(cli_sans: &[String], bind_addr: &str) -> Vec<SanEntry> {
    let mut sans: Vec<SanEntry> = cli_sans.iter().map(|s| SanEntry::parse(s)).collect();

    // Merge from env var.
    sans.extend(SanEntry::from_env());

    // Auto-include the bind IP when it is non-loopback.
    if let Some(host) = bind_addr.rsplit_once(':').map(|(h, _)| h) {
        let host = host.trim_matches(|c| c == '[' || c == ']'); // strip IPv6 brackets
        if let Ok(ip) = host.parse::<std::net::IpAddr>()
            && !ip.is_loopback()
            && !ip.is_unspecified()
        {
            let entry = SanEntry::Ip(ip);
            if !sans.contains(&entry) {
                log::debug!("tls: auto-including non-loopback bind IP {ip} in cert SANs");
                sans.push(entry);
            }
        }
    }

    sans
}

// ── init ─────────────────────────────────────────────────────────────────────

async fn cmd_init(bind_override: Option<&str>, args: InitArgs) -> Result<()> {
    // Ensure the data dir exists (config::data_dir() creates it).
    let data_dir = config::data_dir().context("ensure data dir")?;
    println!("Data dir : {}", data_dir.display());

    // Ensure config file exists (writes a template if absent).
    let cfg_path = config::ensure_config_file().context("ensure config file")?;
    println!("Config   : {}", cfg_path.display());

    // Resolve the effective bind address to determine whether to auto-include
    // the bind IP in the cert SANs.
    let cfg = config::resolve(bind_override)?;

    // Collect SANs from CLI + env + bind IP.
    let extra_sans = collect_sans(&args.san, &cfg.bind_addr);

    // Use the same cert-source resolution as `cmd_start` (env fallbacks +
    // precedence + mutual-exclusion validation — no hand-rolled match here).
    let cert_source = config::resolve_cert_source(
        args.tls_cert.clone(),
        args.tls_key.clone(),
        args.insecure_h2c,
    )
    .context("invalid TLS cert configuration")?;

    match &cert_source {
        CertSource::External { cert, key } => {
            // Validate that the cert+key can actually be loaded now (gives the
            // operator early feedback at `init` time rather than at `start`).
            muxrd::tls::load_external_identity(cert, key).with_context(|| {
                format!(
                    "failed to validate external TLS cert '{}' and key '{}'",
                    cert.display(),
                    key.display()
                )
            })?;
            println!("Cert     : {} (external — valid)", cert.display());
            println!("Key      : {} (external — valid)", key.display());

            // Print the SANs covered by the cert (informational; ext cert SANs are
            // whatever the CA issued — we just validate the files are loadable).
            let builtin = ["127.0.0.1", "localhost"];
            let extra_desc: Vec<String> = extra_sans
                .iter()
                .map(|s| match s {
                    SanEntry::Ip(ip) => ip.to_string(),
                    SanEntry::Dns(d) => d.clone(),
                })
                .collect();
            let all_sans: Vec<&str> = builtin
                .iter()
                .copied()
                .chain(extra_desc.iter().map(String::as_str))
                .collect();
            println!(
                "Cert SANs: {} (note: external cert SANs are fixed by the issuer)",
                all_sans.join(", ")
            );
        }
        CertSource::H2c => {
            // No cert needed — plaintext h2c delegates TLS to the proxy.
            println!("Cert     : none (h2c — TLS is handled by the reverse proxy)");

            // Advisory: cmd_start hard-blocks non-loopback h2c without the ack
            // flag.  cmd_init doesn't bind, so there is no security gap here,
            // but surfacing the same note helps the operator anticipate what
            // `start` will require.
            if let Ok(addr) = cfg.bind_addr.parse::<std::net::SocketAddr>()
                && !addr.ip().is_loopback()
            {
                println!(
                    "Note     : h2c + non-loopback bind ({}) — \
                         `start` will require --i-know-this-is-behind-a-proxy",
                    cfg.bind_addr
                );
            }
        }
        CertSource::SelfSigned => {
            // Load or generate the self-signed cert+key (idempotent w.r.t. SANs).
            let (_identity, _cert_pem) = muxrd::tls::load_or_generate_identity(&extra_sans)
                .context("failed to load/generate TLS certificate")?;

            // Print the cert file path.
            let cert_path = data_dir.join("server.crt");
            println!("Cert     : {}", cert_path.display());
            println!("Key      : {}", data_dir.join("server.key").display());

            // Print the SANs covered by the cert.
            let builtin = ["127.0.0.1", "localhost"];
            let extra_desc: Vec<String> = extra_sans
                .iter()
                .map(|s| match s {
                    SanEntry::Ip(ip) => ip.to_string(),
                    SanEntry::Dns(d) => d.clone(),
                })
                .collect();
            let all_sans: Vec<&str> = builtin
                .iter()
                .copied()
                .chain(extra_desc.iter().map(String::as_str))
                .collect();
            println!("Cert SANs: {}", all_sans.join(", "));
        }
    }

    // Print the effective bind address.
    let is_default = bind_override.is_none()
        && std::env::var("MUXRD_BIND").is_err()
        && cfg.bind_addr == config::DEFAULT_BIND;
    if is_default {
        println!("Bind     : {} (default)", cfg.bind_addr);
    } else {
        println!("Bind     : {}", cfg.bind_addr);
    }

    println!("\nInit complete. Run `muxrd start` to serve.");
    Ok(())
}

// ── create-token ─────────────────────────────────────────────────────────────

fn cmd_create_token(args: muxrd::cli::CreateTokenArgs) -> Result<()> {
    use zellij_utils::web_authentication_tokens::create_token;

    // Resolve any expiry BEFORE minting so a bad --expires-in fails cleanly.
    let expires_at = match args.expires_in.as_deref() {
        Some(spec) => muxrd::token_expiry::parse_expires_in(spec)?,
        None => None,
    };

    // create_token returns (plaintext_token, name).
    let (token, actual_name) =
        create_token(args.name.clone(), args.read_only).context("failed to create token")?;

    // Record the opt-in muxr-side expiry keyed by the token's hash.
    if let Some(exp) = expires_at {
        muxrd::token_expiry::set_expiry(&token, exp).context("failed to record token expiry")?;
    }

    println!("Token created successfully.");
    println!();
    println!("  Name      : {actual_name}");
    println!("  Read-only : {}", args.read_only);
    println!(
        "  Expires   : {}",
        match expires_at {
            Some(exp) => format!(
                "in {} (epoch {exp})",
                args.expires_in.as_deref().unwrap_or("")
            ),
            None => "never".to_string(),
        }
    );
    println!();
    println!("  TOKEN: {token}");
    println!();
    println!("Store this token now — it will NOT be shown again.");
    Ok(())
}

// ── list-tokens ───────────────────────────────────────────────────────────────

fn cmd_list_tokens() -> Result<()> {
    use zellij_utils::web_authentication_tokens::list_tokens;

    let tokens = list_tokens().context("failed to list tokens")?;

    if tokens.is_empty() {
        println!("No tokens found.");
        return Ok(());
    }

    // Column widths: at least the header width, but expand for content.
    let name_w = tokens
        .iter()
        .map(|t| t.name.len())
        .max()
        .unwrap_or(0)
        .max(4);
    let date_w = tokens
        .iter()
        .map(|t| t.created_at.len())
        .max()
        .unwrap_or(0)
        .max(13); // len("Created (UTC)")

    println!(
        "{:<name_w$}  {:<date_w$}  Read-only",
        "Name",
        "Created (UTC)",
        name_w = name_w,
        date_w = date_w,
    );
    println!("{}", "-".repeat(name_w + 2 + date_w + 2 + 9));

    for t in &tokens {
        println!(
            "{:<name_w$}  {:<date_w$}  {}",
            t.name,
            t.created_at,
            t.read_only,
            name_w = name_w,
            date_w = date_w,
        );
    }

    Ok(())
}

// ── revoke-token ─────────────────────────────────────────────────────────────

fn cmd_revoke_token(args: muxrd::cli::RevokeTokenArgs) -> Result<()> {
    use zellij_utils::web_authentication_tokens::revoke_token;

    let removed = revoke_token(&args.name).context("failed to revoke token")?;
    if removed {
        println!("Token '{}' revoked successfully.", args.name);
    } else {
        println!(
            "Token '{}' not found (already revoked or never existed).",
            args.name
        );
    }
    Ok(())
}

// ── config ────────────────────────────────────────────────────────────────────

fn cmd_config(bind_override: Option<&str>, args: muxrd::cli::ConfigArgs) -> Result<()> {
    // Always ensure the config file exists.
    let cfg_path = config::ensure_config_file().context("ensure config file")?;

    if args.show {
        let cfg = config::resolve(bind_override)?;
        println!("Effective configuration:");
        println!("{}", cfg.display());
    } else {
        println!("Config file: {}", cfg_path.display());
        println!("Run `muxrd config --show` to print the effective values.");
    }
    Ok(())
}

// ── start ─────────────────────────────────────────────────────────────────────

/// `start [--daemonize] [--san <san>...] [--backend <zellij|herdr|tmux|rex>]`.
///
/// In foreground mode this constructs a tokio runtime and serves directly.  In
/// daemon mode the invoked process only checks and launches: it spawns a fresh
/// muxrd process (`--daemon-child`, see [`launch_daemon`]) and returns, and
/// that process runs this function again, builds the runtime and serves.  The
/// module docs explain why the daemon is exec'd rather than forked.
fn cmd_start(bind_override: Option<&str>, args: StartArgs) -> Result<()> {
    // ── Backend restriction: CLI wins over MUXRD_BACKEND env ────────────────
    // `--backend`/`MUXRD_BACKEND` is now an OPTIONAL restriction (Phase 3):
    //   - unset      → serve ALL detected backends (new default).
    //   - set        → serve ONLY that backend (Phase 2 selector behaviour).
    // The CLI flag wins over the env var (per DEVELOPMENT.md).
    let backend_override: Option<BackendKind> = args.backend.or_else(|| {
        std::env::var("MUXRD_BACKEND")
            .ok()
            .and_then(|v| match v.to_lowercase().as_str() {
                "zellij" => Some(BackendKind::Zellij),
                "herdr" => Some(BackendKind::Herdr),
                "tmux" => Some(BackendKind::Tmux),
                "rex" => Some(BackendKind::Rex),
                "" => None,
                other => {
                    log::warn!(
                        "MUXRD_BACKEND={other:?} is not a recognized backend; \
                         ignoring (serving all detected backends). \
                         Valid values: zellij, herdr, tmux, rex."
                    );
                    None
                }
            })
    });

    // ── Auto-detect which backends are usable (fail fast if none) ────────────
    // `detect_backends(None)` probes every backend and returns the subset that
    // passes; `detect_backends(Some(kind))` probes only the requested one and
    // errors if it is unavailable. Either way an empty result is impossible —
    // the helper bails with a descriptive error, which we surface as a non-zero
    // exit.
    let resolved_kinds = detect::detect_backends(backend_override)
        .context("no usable multiplexer backend available")?;

    // ── Zellij version assert (only when zellij is among the served set) ─────
    // Major F: refuse to start when the installed `zellij` binary is not a
    // version this server supports — an unsupported server causes silent IPC
    // decode failures at runtime. `detect_backends` already probed the version
    // (and, when zellij was requested explicitly, failed with this same
    // reason); the explicit assert stays as a second line of defence and
    // resolves the binary's path. A server without zellij (herdr, tmux
    // and/or rex) skips it: none of them depends on zellij.
    if resolved_kinds.contains(&BackendKind::Zellij) {
        let _zellij_bin = check_zellij_version()?;
        // Note: _zellij_bin is currently unused here because create_session
        // resolves it internally. Future refactor can thread it through
        // actions::create_session for full TOCTOU elimination; the path is
        // resolved once and the version verified.
    } else {
        log::info!(
            "backend: zellij not in served set — skipping zellij version check \
             (no other backend depends on zellij)"
        );
    }

    // ── Construct each detected backend into the ordered BackendSet ──────────
    // The concrete `Arc<HerdrBackend>`, `Arc<TmuxBackend>` and `Arc<RexBackend>`
    // are retained (when present) so `serve()` can start their event kernels:
    // herdr's shares the backend's id registries, tmux's writes the backend's
    // own agent state, rex's both. The same `Arc`s are also stored in the set as
    // `Arc<dyn MuxBackend>`.
    let mut backend_entries: Vec<(BackendKind, Arc<dyn MuxBackend>)> =
        Vec::with_capacity(resolved_kinds.len());
    let mut herdr_backend: Option<Arc<HerdrBackend>> = None;
    let mut tmux_backend: Option<Arc<TmuxBackend>> = None;
    let mut rex_backend: Option<Arc<RexBackend>> = None;
    for kind in &resolved_kinds {
        match kind {
            BackendKind::Zellij => {
                log::info!("backend: zellij (Unix-domain IPC)");
                backend_entries.push((BackendKind::Zellij, Arc::new(ZellijBackend)));
            }
            BackendKind::Herdr => {
                let b = Arc::new(HerdrBackend::from_env());
                log::info!("backend: herdr ({})", b.backend_version());
                herdr_backend = Some(Arc::clone(&b));
                backend_entries.push((BackendKind::Herdr, b as Arc<dyn MuxBackend>));
            }
            BackendKind::Tmux => {
                let b = Arc::new(TmuxBackend::from_env()?);
                log::info!("backend: tmux ({})", b.backend_version());
                tmux_backend = Some(Arc::clone(&b));
                backend_entries.push((BackendKind::Tmux, b as Arc<dyn MuxBackend>));
            }
            BackendKind::Rex => {
                let built = rex_after_construct(
                    RexBackend::from_env(),
                    backend_override == Some(BackendKind::Rex),
                    resolved_kinds.iter().any(|k| *k != BackendKind::Rex),
                )?;
                if let Some(b) = built {
                    let b = Arc::new(b);
                    // No call on the backend here: it would open the control
                    // connection, and its threads, in a `--daemonize` launcher
                    // that only checks and exits. The first call connects in
                    // the process that serves.
                    log::info!("backend: rex (control socket {})", b.socket().display());
                    rex_backend = Some(Arc::clone(&b));
                    backend_entries.push((BackendKind::Rex, b as Arc<dyn MuxBackend>));
                }
            }
        }
    }
    let backends = BackendSet::new(backend_entries);
    log::debug!(
        "serving backends: {:?}",
        backends.kinds().collect::<Vec<_>>()
    );

    let cfg = config::resolve(bind_override).context("resolve config")?;
    let addr: std::net::SocketAddr = cfg
        .bind_addr
        .parse()
        .with_context(|| format!("invalid bind address '{}'", cfg.bind_addr))?;

    // Resolve cert source from CLI args (applies precedence: h2c > external > self-signed).
    let cert_source = config::resolve_cert_source(
        args.tls_cert.clone(),
        args.tls_key.clone(),
        args.insecure_h2c,
    )
    .context("invalid TLS cert configuration")?;

    // Resolve the h2c non-loopback acknowledgement (CLI flag OR env var).
    let h2c_allow_public = args.h2c_allow_public || {
        std::env::var("MUXRD_H2C_ALLOW_PUBLIC")
            .ok()
            .is_some_and(|v| !v.is_empty() && v != "0")
    };

    // Security guard: refuse non-loopback h2c without explicit operator ack.
    check_h2c_bind_safety(&cert_source, addr, h2c_allow_public)
        .context("h2c bind-safety check failed")?;

    // Collect extra SANs for the TLS cert (only relevant for self-signed, but harmless to collect).
    let extra_sans = collect_sans(&args.san, &cfg.bind_addr);

    let pidfile = pidfile_path()?;

    // ── Guard against clobbering a LIVE daemon ──────────────────────────────
    //
    // Both foreground and daemon start run these checks BEFORE any destructive
    // file cleanup (incident 2026-07-12): a transient control-socket query
    // failure must NEVER be taken as proof of staleness and lead us to delete a
    // live daemon's pidfile/socket.
    //
    // Upgrade scenario (binary replaced in place + the old daemon still
    // running): the new `start` refuses here naming the old pid; `stop` still
    // works (control socket, or SIGTERM via the pidfile we did NOT delete); a
    // subsequent `start` then succeeds once the old daemon has exited.
    //
    // The daemon process `--daemonize` launched runs these checks too, so a
    // mistaken launch refuses here like any other start.  A pidfile naming this
    // very process is the launcher's hand-off, never another daemon.
    //
    // The start lock is held from here until the pidfile names the process
    // that will serve (see `lock_start`): a start that overlaps this one waits
    // here and then sees that pidfile, so it refuses instead of deleting this
    // start's files.  Every early return below releases it by dropping it.
    let start_lock = lock_start()?;
    let control_responsive = control::query(&ControlRequest::Status).is_ok();
    let own_pid = std::process::id() as libc::pid_t;
    let pidfile_pid = foreign_pidfile_pid(read_pidfile(), own_pid);
    let pid_alive = pidfile_pid.is_some_and(pid_is_alive);
    match start_staleness_decision(control_responsive, pidfile_pid, pid_alive) {
        StartDecision::RefuseSocketResponsive => anyhow::bail!(
            "a muxrd appears to already be running (control socket responsive). \
             Run `muxrd stop` first."
        ),
        StartDecision::RefuseLiveDaemon(pid) => anyhow::bail!(
            "a muxrd appears to already be running (pid {pid}; control socket \
             unresponsive). Run `muxrd stop` or `kill {pid}` first; if pid {pid} \
             is not actually muxrd (verify with `ps -p {pid}`), remove {} and retry.",
            pidfile.display()
        ),
        StartDecision::Stale => {}
    }

    // Pre-flight bind probe: if the port is already held (e.g. an old daemon
    // whose pidfile/socket were previously lost) bail BEFORE the destructive
    // cleanup + launch below — otherwise we would delete state we cannot
    // replace and the launched daemon would just die on `Address already in
    // use`.  See `probe_bind_available` for the (accepted) TOCTOU window.
    probe_bind_available(addr)?;

    if args.daemonize && !args.daemon_child {
        // Launcher.  Genuinely stale pidfile/socket from a crashed run → clean
        // up before launching.  Safe now: we proved above no live daemon owns
        // this host and the bind address is free.  The launched daemon itself
        // never runs this cleanup.
        let _ = std::fs::remove_file(&pidfile);
        control::cleanup();

        let mut child = launch_daemon(bind_override, &args, &cfg.log_path)?;
        let pid = child.id();
        // Record the daemon's pid now, so a `status` or `stop` run right after
        // this command returns already finds it (`status` reports "starting"
        // until the control socket answers).  The daemon writes the same pid
        // again once it has passed its own checks.
        //
        // The start lock must not be released before the pidfile names the
        // daemon: in between, another start would see neither pidfile nor
        // control socket while the daemon is alive.  So a failed write is
        // fatal.  The daemon cannot have touched the pidfile or the control
        // socket yet (it blocks on the start lock this process still holds),
        // so it is stopped and reaped, a partially written pidfile is removed,
        // and the error is reported; nothing is left running.
        if let Err(e) = std::fs::write(&pidfile, pid.to_string()) {
            let _ = child.kill();
            let _ = child.wait();
            let _ = std::fs::remove_file(&pidfile);
            return Err(e).with_context(|| {
                format!(
                    "record daemon pid {pid} in {} (the launched daemon was stopped)",
                    pidfile.display()
                )
            });
        }
        drop(start_lock);
        return Ok(());
    }

    // Foreground, or the daemon `--daemonize` launched: write our own pidfile
    // (removed on clean exit below in foreground mode only), then release the
    // start lock before the runtime is built; it is never held while serving.
    std::fs::write(&pidfile, std::process::id().to_string())
        .with_context(|| format!("write pidfile {}", pidfile.display()))?;
    drop(start_lock);
    if args.daemon_child {
        // stdout/stderr are the log file (set up by the launcher), so this and
        // every later log line land there.
        log::info!("muxrd daemonized (pid {})", std::process::id());
    }

    // ── Build the tokio runtime in THIS process (the one that serves) ────────
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build tokio runtime")?;

    let result = rt.block_on(serve(
        addr,
        cfg.bind_addr.clone(),
        args.daemonize,
        extra_sans,
        cert_source,
        backends,
        herdr_backend,
        tmux_backend,
        rex_backend,
        cfg.notify_relay_url.clone(),
        cfg.notify_verbosity.clone(),
        cfg.update_check,
        cfg.monitoring,
    ));

    // Foreground cleanup.  In daemon mode the pidfile is left behind, as it
    // always was: `stop` removes it, and `status` and the next `start` treat a
    // pidfile naming a dead pid as stale.
    if !args.daemonize {
        let _ = std::fs::remove_file(&pidfile);
    }
    control::cleanup();

    result
}

/// Launch the daemon for `start --daemonize`: spawn this binary again
/// ([`std::env::current_exe`]) with [`muxrd::cli::daemon_child_args`], detached
/// in its own session with umask `0o027`, stdin on `/dev/null`, stdout and
/// stderr appended to `log_path`, the data dir as working directory and this
/// process's environment.  Returns the daemon's process handle without waiting
/// for it; the caller only waits on it to reap a daemon it had to stop.
///
/// The spawn forks only to exec at once, so nothing but `setsid` and `umask`
/// runs in the forked image; the daemon then starts as a new process image,
/// free to use any system framework (see the module docs).  The launcher exits
/// right after, so the daemon is re-parented and never left a zombie.
fn launch_daemon(
    bind_override: Option<&str>,
    args: &StartArgs,
    log_path: &std::path::Path,
) -> Result<std::process::Child> {
    use std::os::unix::process::CommandExt;

    let exe = std::env::current_exe().context("locate the muxrd binary to launch")?;
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .with_context(|| format!("open log file {}", log_path.display()))?;
    let log_err = log_file
        .try_clone()
        .context("clone log file handle for stderr")?;

    let mut cmd = std::process::Command::new(&exe);
    cmd.args(muxrd::cli::daemon_child_args(bind_override, args))
        .current_dir(config::data_dir()?)
        .stdin(std::process::Stdio::null())
        .stdout(log_file)
        .stderr(log_err);
    // SAFETY: the hook runs in the forked child before exec and calls only
    // setsid(2) and umask(2), both async-signal-safe; it allocates nothing and
    // takes no lock.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            libc::umask(0o027);
            Ok(())
        });
    }
    // The child is deliberately not waited for: the launcher returns at once
    // and the daemon outlives it.
    #[allow(clippy::zombie_processes)]
    let child = cmd
        .spawn()
        .with_context(|| format!("launch daemon {}", exe.display()))?;
    log::debug!("launched daemon {} (pid {})", exe.display(), child.id());
    Ok(child)
}

/// Resolve a TLS identity from the given [`CertSource`].
///
/// Returns `Some((Identity, cert_pem_string))` for TLS modes, or `None` for
/// h2c (plaintext HTTP/2 — no identity needed).
///
/// This is a pure(-ish) helper extracted for unit testability.
fn cert_identity(
    cert_source: &CertSource,
    extra_sans: &[SanEntry],
) -> Result<Option<(Identity, String)>> {
    match cert_source {
        CertSource::SelfSigned => {
            let pair = muxrd::tls::load_or_generate_identity(extra_sans)
                .context("failed to load/generate self-signed TLS certificate")?;
            Ok(Some(pair))
        }
        CertSource::External { cert, key } => {
            let pair = muxrd::tls::load_external_identity(cert, key).with_context(|| {
                format!(
                    "failed to load external TLS cert '{}' and key '{}'",
                    cert.display(),
                    key.display()
                )
            })?;
            log::info!(
                "tls: using external certificate '{}' with key '{}'",
                cert.display(),
                key.display()
            );
            Ok(Some(pair))
        }
        CertSource::H2c => Ok(None),
    }
}

/// What becomes of rex once constructing its backend was tried (`built`).
///
/// Detection's probe and the construction are separate dials, so rex can
/// pass the one and fail the other. A rex that auto-detection chose (no
/// `--backend` / `MUXRD_BACKEND`) and that failed is left out with a warning
/// naming the cause while `others_detected` holds, and the other backends are
/// served; when it was the only backend detected, or when it was requested
/// explicitly (`explicit`), the failure stays fatal.
fn rex_after_construct<T>(
    built: Result<T>,
    explicit: bool,
    others_detected: bool,
) -> Result<Option<T>> {
    match built {
        Ok(backend) => Ok(Some(backend)),
        Err(e) if explicit => Err(e.context("the requested rex backend could not be started")),
        Err(e) if others_detected => {
            log::warn!(
                "backend: rex was detected but could not be started ({e:#}); \
                 serving the other backends without it"
            );
            Ok(None)
        }
        Err(e) => {
            Err(e.context("rex was the only usable backend detected and it could not be started"))
        }
    }
}

/// Build the gRPC server, wire up the control socket + graceful shutdown,
/// and serve until shutdown is requested.
///
/// TLS behaviour is driven by `cert_source`:
/// - `SelfSigned` → load or generate the self-signed cert; serve over TLS.
/// - `External`   → load the caller-supplied cert+key; serve over TLS.
/// - `H2c`        → serve plaintext HTTP/2; **MUST** sit behind a trusted TLS proxy.
///
/// `backends` is the resolved [`BackendSet`] (every detected backend that
/// could be started: zellij, herdr, tmux and/or rex), constructed and logged
/// by [`cmd_start`] before the runtime is entered. `herdr_backend`,
/// `tmux_backend` and `rex_backend` are the concrete backends when they are
/// in the set (else `None`); they are used only to start their event kernels,
/// herdr's sharing the backend's id registries, tmux's writing the backend's
/// agent state, and rex's doing both.
///
/// `notify_relay_url` is the resolved push-notification relay URL (or `None`
/// when disabled); it is advertised via `GetVersion`
/// (`MuxrService::with_notify_relay_url`) and reported over the control
/// socket (`StatusInfo::notify_relay_url`). `notify_verbosity` (`"normal"` /
/// `"generic"`) drives the outbound notifier's payload text.
/// `update_check` decides whether the daily check for a newer release is
/// spawned (`config::EffectiveConfig::update_check`). `monitoring` turns the
/// host monitor on at start (`config::EffectiveConfig::monitoring`); it can be
/// flipped later over the control socket.
#[allow(clippy::too_many_arguments)] // config/backend seam plumbed through explicitly; see doc above
async fn serve(
    addr: std::net::SocketAddr,
    bind_addr: String,
    quiet: bool,
    extra_sans: Vec<SanEntry>,
    cert_source: CertSource,
    backends: BackendSet,
    herdr_backend: Option<Arc<HerdrBackend>>,
    tmux_backend: Option<Arc<TmuxBackend>>,
    rex_backend: Option<Arc<RexBackend>>,
    notify_relay_url: Option<String>,
    notify_verbosity: String,
    update_check: bool,
    monitoring: bool,
) -> Result<()> {
    install_crypto_provider();

    let cert_mode = cert_source.mode();

    // ── TLS / h2c transport setup ────────────────────────────────────────────
    let maybe_tls: Option<ServerTlsConfig> = match cert_identity(&cert_source, &extra_sans)? {
        Some((identity, cert_pem)) => {
            // Print the cert PEM so test clients can capture it (foreground
            // only — in daemon mode this lands in the logfile, which is fine).
            // Skip for h2c (no cert to print — handled by the None arm below).
            if !quiet {
                println!("=== SERVER CERT PEM ===");
                print!("{cert_pem}");
                println!("=== END SERVER CERT PEM ===");
            }
            Some(ServerTlsConfig::new().identity(identity))
        }
        None => {
            // H2c — no TLS.
            let h2c_warning = "\
╔══════════════════════════════════════════════════════════════════╗\n\
║  WARNING: muxrd is serving UNENCRYPTED h2c (plaintext)   ║\n\
║  All data — including API tokens and terminal output — travels   ║\n\
║  in the clear.  This mode MUST sit behind a TLS-terminating      ║\n\
║  reverse proxy (e.g. Traefik + Let's Encrypt, Cloudflare).       ║\n\
║  NEVER expose this port directly to the internet or an           ║\n\
║  untrusted network.                                               ║\n\
╚══════════════════════════════════════════════════════════════════╝";
            // Emit to stderr so the warning is visible in the foreground path
            // (log output may be redirected / suppressed in daemon mode).
            eprintln!("{h2c_warning}");
            log::warn!("{h2c_warning}");
            None
        }
    };

    // Push-device registry: standard data-dir location (construction is
    // infallible/side-effect-free — see `PushDeviceStore::new`). Cloned into
    // both the gRPC service (RegisterPushTarget/ListPushTargets/RemovePushTarget)
    // and the control-socket listener (StatusInfo.push_device_count).
    let push_devices = muxrd::notify::devices::PushDeviceStore::new();

    // The internal agent-event bus exists only when an event kernel will feed
    // it: herdr or rex is present, or tmux is present with its watcher enabled
    // (`MUXRD_TMUX_WATCH_MAX` above 0). A tmux backend whose watcher is off
    // has no kernel, so its handle is dropped here (it stays served through
    // `backends`) and it creates no bus. The bus is built
    // once and shared by every kernel; created BEFORE the service so
    // `WatchAgents` subscribes to the very bus the kernels and the notifier use
    // below. A zellij-only server creates none, and WatchAgents then answers
    // its empty snapshot and ends. The initial receiver is dropped at once —
    // publishing with no receiver is a recoverable no-op.
    let tmux_backend = tmux_backend.filter(|_| {
        let enabled = muxrd::multiplexer::tmux::watch::watch_max() > 0;
        if !enabled {
            log::info!("tmux watcher: disabled (MUXRD_TMUX_WATCH_MAX=0); no live agent status");
        }
        enabled
    });
    let event_bus: Option<muxrd::multiplexer::events::EventBus> = (herdr_backend.is_some()
        || tmux_backend.is_some()
        || rex_backend.is_some())
    .then(|| tokio::sync::broadcast::channel(muxrd::multiplexer::events::EVENT_BUS_CAPACITY).0);

    // One update state, shared by GetVersion, the control socket and the
    // check task that writes it (spawned below, when enabled).
    let update_state = muxrd::update::UpdateState::default();

    // A clone-able shutdown signal: the control-socket oneshot drives
    // `serve_with_shutdown` exactly as before; when it fires we also flip this
    // `watch` so long-lived background tasks (the event kernels, the notifier,
    // the update check, the host monitor) observe the same shutdown and exit
    // cleanly. Each task takes its own receiver.
    let (kernel_shutdown_tx, _kernel_shutdown_rx) = tokio::sync::watch::channel(false);

    // One host monitor, disabled until switched on: by config/env here, or at
    // runtime over the control socket. Enabling spawns the sampler task, so
    // it happens here, inside the runtime. Off means no task exists at all.
    let monitor = muxrd::monitor::MonitorHandle::new(kernel_shutdown_tx.subscribe());
    if monitoring {
        // Logs `monitor: enabled` itself.
        monitor.set_enabled(true);
    } else {
        log::info!("monitoring: disabled");
    }

    let service = MuxrService::with_backends(backends)
        .with_monitor(monitor.clone())
        .with_notify_relay_url(notify_relay_url.clone())
        .with_push_device_store(push_devices.clone())
        .with_event_bus(event_bus.clone())
        .with_update_state(update_state.clone());

    // Retained inputs for the outbound notifier, spawned below AFTER
    // `spawn_listener` consumes the originals. Built only when the event bus
    // exists (the notifier consumes it), so a server without one allocates
    // nothing here. Capturing `notify_verbosity` in the closure also keeps the
    // param "used" on that path (no dead-code warning).
    let notifier_seed = event_bus.as_ref().map(|_| {
        (
            notify_relay_url.clone(),
            push_devices.clone(),
            notify_verbosity.clone(),
        )
    });

    // ── Control socket + graceful shutdown signal ────────────────────────────
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    // Pass the cert_mode + notify_relay_url so `status` can report the active
    // transport mode and push-notification configuration; push_devices lets the
    // listener report a live (not snapshotted) device count.
    control::spawn_listener(control::ControlContext {
        bind_addr: bind_addr.clone(),
        started_at: Instant::now(),
        shutdown: std::sync::Mutex::new(Some(shutdown_tx)),
        clients: service.clients(),
        cert_mode,
        notify_relay_url,
        push_devices,
        update: update_state.clone(),
        monitor,
        // The accept loop runs on a plain OS thread; it enters this runtime
        // before enabling the monitor.
        runtime: tokio::runtime::Handle::current(),
        persist_monitoring: Box::new(muxrd::config::set_monitoring),
    })
    .context("failed to start control socket")?;

    // ── Daily update check ───────────────────────────────────────────────────
    // Independent of the backend: a zellij-only server checks too. The task
    // makes its first request 30 s after start, so it never delays serving,
    // and it stops on the same watch signal as the event tasks below. A client
    // build failure is logged and non-fatal.
    if update_check {
        match muxrd::update::spawn_update_check(update_state, kernel_shutdown_tx.subscribe()) {
            Ok(()) => log::info!("update check: enabled (daily, github.com)"),
            Err(e) => log::warn!("update check: failed to start: {e:#}"),
        }
    } else {
        log::info!("update check: disabled");
    }

    // ── Event kernels ────────────────────────────────────────────────────────
    // Each kernel publishes agent-status transitions onto the one bus created
    // above: herdr's consumes its `events.subscribe` stream, tmux's runs one
    // control-mode watcher per session, rex's follows every session on one
    // control connection (a thread of its own). Their consumers are the outbound
    // notifier (below) and every live `WatchAgents` stream (through the
    // service). A server without a bus spawns none.
    if let Some(bus) = &event_bus {
        if let Some(backend) = &herdr_backend {
            muxrd::multiplexer::spawn_event_kernel(
                backend.as_ref(),
                bus.clone(),
                kernel_shutdown_tx.subscribe(),
            );
        }
        if let Some(backend) = &tmux_backend {
            muxrd::multiplexer::spawn_tmux_event_kernel(
                backend.as_ref(),
                backend.agent_state(),
                bus.clone(),
                kernel_shutdown_tx.subscribe(),
            );
        }
        if let Some(backend) = &rex_backend
            && let Err(e) = backend.spawn_event_kernel(bus.clone(), kernel_shutdown_tx.subscribe())
        {
            log::warn!("rex event kernel: failed to start: {e}; no live agent status");
        }

        // ── Outbound push notifier ──────────────────────────────────────
        // Consume the same bus, once, but only when a relay URL is
        // configured. A fresh shutdown receiver off the same watch channel
        // winds the notifier down alongside the kernels. A build failure
        // (reqwest client) is logged and non-fatal — the daemon still serves.
        if let Some((relay_url, store, verbosity)) = notifier_seed {
            match relay_url.as_deref() {
                Some(url) => {
                    if let Err(e) = muxrd::notify::sender::spawn_notifier(
                        bus,
                        kernel_shutdown_tx.subscribe(),
                        store,
                        url,
                        verbosity,
                    ) {
                        log::warn!("notify: failed to start outbound notifier: {e:#}");
                    }
                }
                None => {
                    log::info!(
                        "notify: relay disabled — outbound notifier not started \
                         (agent events still published to the bus)"
                    );
                }
            }
        }
    }

    let transport_desc = match cert_mode {
        muxrd::config::CertMode::SelfSigned => "TLS (self-signed)",
        muxrd::config::CertMode::External => "TLS (external cert)",
        muxrd::config::CertMode::H2c => "h2c (plaintext — proxy-terminated TLS expected)",
    };
    log::info!("muxrd starting on {addr} ({transport_desc} + bearer auth)");

    // ── Build the server builder, applying TLS only when not h2c ────────────
    // BearerAuthLayer wraps the router at the HTTP level so it sees the full
    // URI path — it can distinguish Login/GetVersion from AttachTerminal.
    // Keepalive is set on every transport (TLS and h2c) so a vanished client's
    // AttachTerminal stream, relay thread and zellij client are reaped instead of
    // held until a write fails. No request timeout or max_connection_age is set:
    // AttachTerminal streams are long-lived by design.
    let mut builder = Server::builder()
        .http2_keepalive_interval(Some(HTTP2_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(HTTP2_KEEPALIVE_TIMEOUT))
        .tcp_keepalive(Some(TCP_KEEPALIVE));
    if let Some(tls) = maybe_tls {
        builder = builder.tls_config(tls).context("failed to configure TLS")?;
    }

    // Per-IP rate limiting is added FIRST so it is the OUTERMOST middleware
    // (tonic applies the first-added layer outermost). It sheds request floods
    // before the BearerAuthLayer's token-DB work runs. The layer is a no-op when
    // disabled via MUXRD_RATE_LIMIT_DISABLE.
    builder
        .layer(RateLimitLayer::from_env())
        .layer(BearerAuthLayer)
        .add_service(MuxrServer::new(service))
        .serve_with_shutdown(addr, async move {
            let _ = shutdown_rx.await;
            log::info!("muxrd: graceful shutdown initiated");
            // Fan the shutdown out to background tasks (the event kernels). This
            // keeps `serve_with_shutdown`'s own behaviour identical — it still
            // resolves the instant the control-socket oneshot fires.
            let _ = kernel_shutdown_tx.send(true);
        })
        .await
        .context("gRPC server error")?;

    log::info!("muxrd stopped");
    Ok(())
}

// ── status ──────────────────────────────────────────────────────────────────

/// `status` — query the control socket and print running/stopped.
fn cmd_status(_bind_override: Option<&str>) -> Result<()> {
    match control::query(&ControlRequest::Status) {
        Ok(ControlResponse::Status(info)) => {
            println!("muxrd: running");
            println!("  version   : {}", info.version);
            println!("  bind      : {}", info.bind_addr);
            println!("  pid       : {}", info.pid);
            println!("  uptime    : {}s", info.uptime_secs);
            println!("  clients   : {}", info.client_count);
            match &info.notify_relay_url {
                Some(url) => println!("  notify    : {url} ({} device(s))", info.push_device_count),
                None => println!("  notify    : disabled"),
            }
            println!(
                "  monitoring: {}",
                if info.monitoring_enabled { "on" } else { "off" }
            );
            Ok(())
        }
        Ok(other) => {
            // Unexpected reply shape — still report running.
            println!("muxrd: running (unexpected reply: {other:?})");
            Ok(())
        }
        Err(_) => {
            // The control socket is unresponsive.  This does NOT automatically
            // mean the daemon is gone: there is a window during `start
            // --daemonize` where the pidfile already exists (the launcher
            // recorded the daemon's pid) but the control socket isn't bound
            // yet.  Cross-check the pid before declaring the daemon dead —
            // `status` must never delete a live daemon's pidfile (review
            // Major C).
            match read_pidfile() {
                Some(pid) if pid_is_alive(pid) => {
                    // Pidfile present + pid alive but socket not answering →
                    // the daemon is starting up (or its control thread is
                    // wedged).  Report "starting" and DO NOT clean up.
                    println!("muxrd: starting (running, control socket not ready)");
                    println!("  pid       : {pid}");
                    Ok(())
                }
                Some(pid) => {
                    // Pidfile present but pid confirmed dead → genuinely stale.
                    log::debug!("status: pid {pid} from pidfile is dead — cleaning up stale state");
                    println!("muxrd: stopped");
                    cleanup_stale();
                    Ok(())
                }
                None => {
                    // No pidfile and no socket → not running.  Best-effort
                    // socket cleanup (no live pid to protect).
                    println!("muxrd: stopped");
                    cleanup_stale();
                    Ok(())
                }
            }
        }
    }
}

// ── stop ──────────────────────────────────────────────────────────────────────

/// `stop` — request a graceful shutdown over the control socket; fall back to
/// the pidfile + SIGTERM if the socket is unresponsive.  Cleans up afterwards.
fn cmd_stop() -> Result<()> {
    match control::query(&ControlRequest::Shutdown) {
        Ok(_) => {
            println!("muxrd: shutdown requested via control socket.");
        }
        Err(e) => {
            log::debug!("control socket unresponsive ({e:#}); trying pidfile + SIGTERM");
            if let Some(pid) = read_pidfile() {
                // SAFETY: kill(2) with SIGTERM is async-signal-safe and the pid
                // is read from our own pidfile.
                let rc = unsafe { libc::kill(pid, libc::SIGTERM) };
                if rc == 0 {
                    println!("muxrd: sent SIGTERM to pid {pid} (control socket was unresponsive).");
                } else {
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::ESRCH) {
                        println!("muxrd: no running server found (stale pidfile).");
                    } else {
                        anyhow::bail!("failed to SIGTERM pid {pid}: {err}");
                    }
                }
            } else {
                println!(
                    "muxrd: not running (no control socket, no pidfile). If a bind \
                     address still appears held, an orphaned daemon may still hold \
                     the port — check with `ss -ltnp | grep <port>` (or fuser)."
                );
            }
        }
    }

    // Give the server a moment to release the socket/pidfile, then clean up any
    // remnants (a daemon leaves its pidfile behind when it exits).
    std::thread::sleep(std::time::Duration::from_millis(300));
    cleanup_stale();
    Ok(())
}

// ── stale-state cleanup helpers ────────────────────────────────────────────────

/// Read the pid from the pidfile, if present and parseable.
fn read_pidfile() -> Option<libc::pid_t> {
    let path = pidfile_path().ok()?;
    let raw = std::fs::read_to_string(&path).ok()?;
    raw.trim().parse::<libc::pid_t>().ok()
}

/// The pidfile's pid as `start` must weigh it: a pid naming this very process
/// is ignored, because the daemon `--daemonize` launched finds its own pid
/// there (the launcher's hand-off), which is never another daemon.
fn foreign_pidfile_pid(
    pidfile_pid: Option<libc::pid_t>,
    own_pid: libc::pid_t,
) -> Option<libc::pid_t> {
    pidfile_pid.filter(|&pid| pid != own_pid)
}

/// Is the given pid alive?  Uses `kill(pid, 0)`, which performs the permission
/// check and existence test without delivering a signal.
///
/// Returns `true` if the process exists (signal would be deliverable, or exists
/// but we lack permission → `EPERM`); `false` only when the kernel reports the
/// pid does not exist (`ESRCH`).  This conservative reading is what protects a
/// live daemon's pidfile in `status` (review Major C).
fn pid_is_alive(pid: libc::pid_t) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: kill(2) with signal 0 is async-signal-safe and only tests for the
    // process's existence/permission — it delivers no signal.
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    // EPERM → the process exists but we can't signal it (still alive).
    // ESRCH → no such process (dead).
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Remove the control socket and pidfile (best-effort).
///
/// Only safe to call from `stop`, `start`'s explicit pre-launch cleanup, or after
/// a pid has been **confirmed dead** — never speculatively from `status` while a
/// daemon may be mid-startup (review Major C).
fn cleanup_stale() {
    control::cleanup();
    if let Ok(path) = pidfile_path() {
        let _ = std::fs::remove_file(&path);
    }
}

// ── start-path liveness decision ────────────────────────────────────────────────

/// Decision for whether `start` may treat existing pidfile/socket state as
/// stale (and therefore clean it up), or must refuse.
///
/// Kept as a pure function of three observations so the start-path branch logic
/// is unit-testable without launching a daemon (in-process daemon tests are
/// infeasible — the start path compensates with precise doc comments instead).
#[derive(Debug, PartialEq, Eq)]
enum StartDecision {
    /// Control socket answered → a healthy daemon is already running.  Refuse.
    RefuseSocketResponsive,
    /// Control socket silent, but the pidfile names a live process → refuse and
    /// name the pid.  Crucially, do NOT delete the pidfile/socket in this case
    /// (the 2026-07-12 incident: a transient query failure here led to deleting
    /// a live daemon's control state, leaving it unstoppable).
    RefuseLiveDaemon(libc::pid_t),
    /// No evidence of a live daemon → any leftover files are genuinely stale.
    Stale,
}

/// Decide whether `start` may treat existing pidfile/socket state as stale.
///
/// A control-query failure ALONE is never treated as proof of staleness: only
/// when the control socket is silent AND the pidfile names no live pid do we
/// call the state stale.  This is what prevents a transient control-query
/// failure from destroying a live daemon's pidfile/socket.
fn start_staleness_decision(
    control_responsive: bool,
    pidfile_pid: Option<libc::pid_t>,
    pid_alive: bool,
) -> StartDecision {
    if control_responsive {
        return StartDecision::RefuseSocketResponsive;
    }
    match pidfile_pid {
        Some(pid) if pid_alive => StartDecision::RefuseLiveDaemon(pid),
        _ => StartDecision::Stale,
    }
}

/// Pre-flight probe: is `addr` bindable right now?
///
/// Returns `Ok(())` if a `TcpListener` can bind `addr` (the listener is dropped
/// immediately on success).  Returns an "already in use" error if the port is
/// held; other bind errors are surfaced too (they would also stop the real
/// bind).
///
/// TOCTOU: there is a small window between dropping this probe listener and the
/// daemon child's real bind in which another process could grab the port.  That
/// is acceptable — the child's own bind error remains the backstop; this probe
/// exists only to bail BEFORE the destructive cleanup when the port is clearly
/// taken.  All binds today are TCP `host:port` (see `config::resolve`), so a
/// `TcpListener` probe is always applicable.
fn probe_bind_available(addr: std::net::SocketAddr) -> Result<()> {
    match std::net::TcpListener::bind(addr) {
        Ok(listener) => {
            drop(listener);
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            anyhow::bail!(
                "bind address {addr} is already in use — is another muxrd running? \
                 If no pidfile/control socket exists, find the holder with \
                 `ss -ltnp | grep {}` (or fuser) and kill it.",
                addr.port()
            )
        }
        Err(e) => Err(e).with_context(|| format!("probe bind {addr}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── rex construct failure ───────────────────────────────────────────────

    #[test]
    fn a_built_rex_is_served() {
        assert_eq!(rex_after_construct(Ok(7), false, false).unwrap(), Some(7));
        assert_eq!(rex_after_construct(Ok(7), true, false).unwrap(), Some(7));
    }

    /// Auto-detected beside another backend: dropped, the rest still served.
    #[test]
    fn an_auto_detected_rex_that_fails_is_dropped_beside_another_backend() {
        let built: Result<()> = Err(anyhow::anyhow!("rex socket /x/server.sock: gone"));
        assert_eq!(rex_after_construct(built, false, true).unwrap(), None);
    }

    /// Auto-detected and alone: fatal, the cause kept.
    #[test]
    fn an_auto_detected_rex_that_fails_alone_is_fatal() {
        let built: Result<()> = Err(anyhow::anyhow!("rex socket /x/server.sock: gone"));
        let err = rex_after_construct(built, false, false).unwrap_err();
        let text = format!("{err:#}");
        assert!(text.contains("only usable backend"), "{text}");
        assert!(text.contains("/x/server.sock: gone"), "{text}");
    }

    /// Requested explicitly: fatal even if others were detected.
    #[test]
    fn an_explicitly_requested_rex_that_fails_is_fatal() {
        for others in [false, true] {
            let built: Result<()> = Err(anyhow::anyhow!("rex socket /x/server.sock: gone"));
            let err = rex_after_construct(built, true, others).unwrap_err();
            let text = format!("{err:#}");
            assert!(text.contains("requested rex backend"), "{text}");
            assert!(text.contains("/x/server.sock: gone"), "{text}");
        }
    }

    // ── transport keepalive parity ──────────────────────────────────────────

    /// Pins the server keepalive values to the app's parity values. A drift on
    /// either side must fail here rather than silently desynchronise detection.
    #[test]
    fn transport_keepalive_matches_app_parity_values() {
        assert_eq!(HTTP2_KEEPALIVE_INTERVAL, Duration::from_secs(10));
        assert_eq!(HTTP2_KEEPALIVE_TIMEOUT, Duration::from_secs(20));
        assert_eq!(TCP_KEEPALIVE, Duration::from_secs(60));
    }

    // ── start-path staleness decision ───────────────────────────────────────

    /// A responsive control socket is the fast-path refusal — pid state is
    /// irrelevant.
    #[test]
    fn staleness_socket_responsive_refuses_regardless_of_pid() {
        assert_eq!(
            start_staleness_decision(true, Some(1234), true),
            StartDecision::RefuseSocketResponsive
        );
        assert_eq!(
            start_staleness_decision(true, None, false),
            StartDecision::RefuseSocketResponsive
        );
    }

    /// The incident: control query failed (transient) but the pidfile names a
    /// live process → REFUSE (naming the pid), never clean up.
    #[test]
    fn staleness_live_pid_dead_socket_refuses_without_cleanup() {
        assert_eq!(
            start_staleness_decision(false, Some(4321), true),
            StartDecision::RefuseLiveDaemon(4321)
        );
    }

    /// Control silent + pidfile pid confirmed dead → genuinely stale.
    #[test]
    fn staleness_dead_pid_dead_socket_is_stale() {
        assert_eq!(
            start_staleness_decision(false, Some(4321), false),
            StartDecision::Stale
        );
    }

    /// Control silent + no pidfile → genuinely stale (crashed-run remnant).
    #[test]
    fn staleness_no_pidfile_dead_socket_is_stale() {
        assert_eq!(
            start_staleness_decision(false, None, false),
            StartDecision::Stale
        );
    }

    // ── launcher hand-off pid filter ────────────────────────────────────────

    /// The launched daemon finds its own pid in the pidfile: not another daemon.
    #[test]
    fn foreign_pidfile_pid_ignores_own_pid() {
        assert_eq!(foreign_pidfile_pid(Some(4321), 4321), None);
    }

    /// Any other pid in the pidfile is kept for the liveness check.
    #[test]
    fn foreign_pidfile_pid_keeps_another_pid() {
        assert_eq!(foreign_pidfile_pid(Some(1234), 4321), Some(1234));
    }

    /// No pidfile stays no pid.
    #[test]
    fn foreign_pidfile_pid_without_pidfile_is_none() {
        assert_eq!(foreign_pidfile_pid(None, 4321), None);
    }

    // ── pre-flight bind probe ────────────────────────────────────────────────

    /// Holding an ephemeral port must make the probe report it as in use.
    #[test]
    fn probe_bind_available_refuses_a_held_port() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let addr = held.local_addr().expect("local_addr");
        let err = probe_bind_available(addr).expect_err("held port must refuse");
        assert!(
            err.to_string().contains("already in use"),
            "unexpected error: {err}"
        );
    }

    /// A freshly released ephemeral port should be bindable again.
    #[test]
    fn probe_bind_available_accepts_a_free_port() {
        let addr = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
            l.local_addr().expect("local_addr")
        };
        assert!(
            probe_bind_available(addr).is_ok(),
            "freshly released port should be bindable"
        );
    }

    /// `cert_identity` must return `None` for h2c — no TLS identity to load.
    #[test]
    fn cert_identity_h2c_returns_none() {
        // No crypto provider needed — h2c returns before touching TLS.
        let result = cert_identity(&CertSource::H2c, &[]);
        assert!(
            result.is_ok(),
            "cert_identity(H2c) should not error: {:?}",
            result.err()
        );
        assert!(
            result.unwrap().is_none(),
            "cert_identity(H2c) must return None"
        );
    }

    /// `cert_identity` for SelfSigned must return `Some` with a non-empty cert PEM.
    #[test]
    fn cert_identity_self_signed_returns_some() {
        // Install the ring crypto provider so TLS ops work in the test runtime.
        install_crypto_provider();

        let result = cert_identity(&CertSource::SelfSigned, &[]);
        assert!(
            result.is_ok(),
            "cert_identity(SelfSigned) should succeed: {:?}",
            result.err()
        );
        let pair = result.unwrap();
        assert!(pair.is_some(), "cert_identity(SelfSigned) must return Some");
        let (_identity, cert_pem) = pair.unwrap();
        assert!(
            cert_pem.contains("CERTIFICATE"),
            "cert PEM must contain CERTIFICATE block"
        );
    }
}
