//! Resolution and safety check of the Rex server socket.
//!
//! A personal Rex server listens on `$XDG_RUNTIME_DIR/rex/server.sock`, on
//! macOS on `~/Library/Application Support/rex/server.sock`, or on
//! `~/.local/state/rex/run/server.sock` where there is no runtime directory
//! (FreeBSD, many containers). `MUXRD_REX_SOCKET` names any other socket by
//! absolute path and wins over all of them. The order is the environment
//! variable, the runtime directory, the Application Support path (macOS
//! only), then the state directory. Of the defaults the first whose socket
//! exists is used; when none exists the first one is reported, so the error
//! names where muxrd looked.
//!
//! [`check_socket`] refuses a socket another user could have planted or could
//! reach: the socket and its parent directory must belong to the effective
//! uid and grant no group or other access (Rex itself creates `0600` in
//! `0700`). It runs on every dial, in [`super::ws::connect`], which every
//! control and data connection goes through, reconnects included; detection
//! and [`RexSocket::resolve_checked`] also run it up front for a clearer
//! startup error. A failing check is an error naming the path, never a silent
//! skip. The resolution is a pure function of its inputs so the order is
//! unit-testable.

use std::ffi::OsString;
use std::fs::Metadata;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};

/// Environment variable naming the Rex server socket by absolute path.
pub const REX_SOCKET_ENV: &str = "MUXRD_REX_SOCKET";

/// Where a resolved socket path came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketSource {
    /// `MUXRD_REX_SOCKET`.
    Env,
    /// `$XDG_RUNTIME_DIR/rex/server.sock`.
    RuntimeDir,
    /// `$HOME/Library/Application Support/rex/server.sock`, tried on macOS only.
    AppSupportDir,
    /// `$HOME/.local/state/rex/run/server.sock`.
    StateDir,
}

/// The Rex server socket muxrd talks to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RexSocket {
    pub path: PathBuf,
    pub source: SocketSource,
}

impl RexSocket {
    /// Resolve the socket from the process environment, without checking it.
    pub fn resolve() -> Result<Self> {
        resolve_from(
            non_empty_env(REX_SOCKET_ENV),
            non_empty_env("XDG_RUNTIME_DIR"),
            non_empty_env("HOME"),
            cfg!(target_os = "macos"),
            |p| std::fs::symlink_metadata(p).is_ok(),
        )
    }

    /// [`Self::resolve`], then [`check_socket`].
    pub fn resolve_checked() -> Result<Self> {
        let socket = Self::resolve()?;
        check_socket(&socket.path)?;
        Ok(socket)
    }
}

fn non_empty_env(name: &str) -> Option<OsString> {
    std::env::var_os(name).filter(|v| !v.is_empty())
}

/// Resolve the socket from the given environment values.
///
/// `socket_env` is `MUXRD_REX_SOCKET`, `runtime_dir` `XDG_RUNTIME_DIR` and
/// `home` `HOME`, each already filtered to non-empty; `macos` says whether the
/// macOS default location is a candidate; `exists` says whether a path names
/// something on disk. A relative `MUXRD_REX_SOCKET` is an error;
/// a relative `XDG_RUNTIME_DIR` or `HOME` is ignored, as the XDG spec asks.
pub fn resolve_from(
    socket_env: Option<OsString>,
    runtime_dir: Option<OsString>,
    home: Option<OsString>,
    macos: bool,
    exists: impl Fn(&Path) -> bool,
) -> Result<RexSocket> {
    if let Some(value) = socket_env {
        let path = PathBuf::from(value);
        if !path.is_absolute() {
            bail!(
                "{REX_SOCKET_ENV}={}: the rex socket must be an absolute path",
                path.display()
            );
        }
        return Ok(RexSocket {
            path,
            source: SocketSource::Env,
        });
    }
    let mut candidates = Vec::with_capacity(3);
    if let Some(dir) = runtime_dir.map(PathBuf::from).filter(|p| p.is_absolute()) {
        candidates.push(RexSocket {
            path: dir.join("rex").join("server.sock"),
            source: SocketSource::RuntimeDir,
        });
    }
    if let Some(dir) = home.map(PathBuf::from).filter(|p| p.is_absolute()) {
        if macos {
            candidates.push(RexSocket {
                path: dir.join("Library/Application Support/rex/server.sock"),
                source: SocketSource::AppSupportDir,
            });
        }
        candidates.push(RexSocket {
            path: dir.join(".local/state/rex/run/server.sock"),
            source: SocketSource::StateDir,
        });
    }
    if let Some(index) = candidates.iter().position(|c| exists(&c.path)) {
        return Ok(candidates.swap_remove(index));
    }
    candidates.into_iter().next().ok_or_else(|| {
        anyhow!(
            "no rex socket to try: set {REX_SOCKET_ENV} to an absolute path, \
             or run with XDG_RUNTIME_DIR or HOME set"
        )
    })
}

/// Refuse a socket another user owns or can reach.
///
/// The parent directory must be a real directory (not a symlink) owned by the
/// effective uid with no group or other permission bits; the socket must
/// exist, be a socket (not a symlink to one), be owned by the effective uid
/// and grant no group or other permission bits.
pub fn check_socket(path: &Path) -> Result<()> {
    // SAFETY: geteuid has no preconditions and cannot fail.
    check_socket_for(path, unsafe { libc::geteuid() })
}

/// [`check_socket`] expecting owner `euid`.
fn check_socket_for(path: &Path, euid: u32) -> Result<()> {
    let shown = path.display();
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .ok_or_else(|| anyhow!("rex socket {shown}: the path has no parent directory"))?;
    let dir_meta = std::fs::symlink_metadata(dir)
        .with_context(|| format!("rex socket {shown}: directory {}", dir.display()))?;
    check_dir(dir, &dir_meta, euid).with_context(|| format!("rex socket {shown}"))?;
    let meta = std::fs::symlink_metadata(path).with_context(|| format!("rex socket {shown}"))?;
    check_file(path, &meta, euid)
}

/// The socket's directory: a real directory owned by `euid`, owner-only.
fn check_dir(dir: &Path, meta: &Metadata, euid: u32) -> Result<()> {
    let shown = dir.display();
    if meta.file_type().is_symlink() {
        bail!("directory {shown} is a symlink; point {REX_SOCKET_ENV} at a real directory");
    }
    if !meta.is_dir() {
        bail!("{shown} is not a directory");
    }
    if meta.uid() != euid {
        bail!(
            "directory {shown} is owned by uid {}, not by muxrd's uid {euid}",
            meta.uid()
        );
    }
    let mode = meta.mode() & 0o7777;
    if mode & 0o077 != 0 {
        bail!(
            "directory {shown} has unsafe permissions {mode:04o}: group or others \
             have access; use an owner-only directory (chmod 700)"
        );
    }
    Ok(())
}

/// The socket itself: a socket owned by `euid`, owner-only.
fn check_file(path: &Path, meta: &Metadata, euid: u32) -> Result<()> {
    let shown = path.display();
    if !meta.file_type().is_socket() {
        bail!("rex socket {shown} is not a socket");
    }
    if meta.uid() != euid {
        bail!(
            "rex socket {shown} is owned by uid {}, not by muxrd's uid {euid}",
            meta.uid()
        );
    }
    let mode = meta.mode() & 0o7777;
    if mode & 0o077 != 0 {
        bail!(
            "rex socket {shown} has unsafe permissions {mode:04o}: group or others \
             have access"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn os(s: &str) -> Option<OsString> {
        Some(s.into())
    }

    fn resolve(
        env: Option<OsString>,
        xdg: Option<OsString>,
        home: Option<OsString>,
        existing: &[&str],
    ) -> Result<RexSocket> {
        resolve_on(false, env, xdg, home, existing)
    }

    fn resolve_on(
        macos: bool,
        env: Option<OsString>,
        xdg: Option<OsString>,
        home: Option<OsString>,
        existing: &[&str],
    ) -> Result<RexSocket> {
        resolve_from(env, xdg, home, macos, |p| {
            existing.iter().any(|e| Path::new(e) == p)
        })
    }

    const APP_SUPPORT: &str = "/Users/u/Library/Application Support/rex/server.sock";

    // ── resolution order ─────────────────────────────────────────────────────

    #[test]
    fn env_socket_wins_over_both_defaults() {
        let s = resolve(
            os("/srv/rex.sock"),
            os("/run/user/7"),
            os("/home/u"),
            &[
                "/run/user/7/rex/server.sock",
                "/home/u/.local/state/rex/run/server.sock",
            ],
        )
        .unwrap();
        assert_eq!(s.path, Path::new("/srv/rex.sock"));
        assert_eq!(s.source, SocketSource::Env);
    }

    #[test]
    fn a_relative_env_socket_is_an_error_naming_the_variable() {
        let err = resolve(os("rex.sock"), os("/run/user/7"), None, &[]).unwrap_err();
        assert!(format!("{err:#}").contains(REX_SOCKET_ENV), "{err:#}");
    }

    #[test]
    fn runtime_dir_comes_before_the_state_dir() {
        let both = [
            "/run/user/7/rex/server.sock",
            "/home/u/.local/state/rex/run/server.sock",
        ];
        let s = resolve(None, os("/run/user/7"), os("/home/u"), &both).unwrap();
        assert_eq!(s.path, Path::new("/run/user/7/rex/server.sock"));
        assert_eq!(s.source, SocketSource::RuntimeDir);
    }

    #[test]
    fn state_dir_is_used_when_only_it_exists() {
        let s = resolve(
            None,
            os("/run/user/7"),
            os("/home/u"),
            &["/home/u/.local/state/rex/run/server.sock"],
        )
        .unwrap();
        assert_eq!(
            s.path,
            Path::new("/home/u/.local/state/rex/run/server.sock")
        );
        assert_eq!(s.source, SocketSource::StateDir);
    }

    #[test]
    fn state_dir_is_used_without_a_runtime_dir() {
        let s = resolve(None, None, os("/home/u"), &[]).unwrap();
        assert_eq!(
            s.path,
            Path::new("/home/u/.local/state/rex/run/server.sock")
        );
    }

    #[test]
    fn neither_existing_reports_the_first_candidate() {
        let s = resolve(None, os("/run/user/7"), os("/home/u"), &[]).unwrap();
        assert_eq!(s.path, Path::new("/run/user/7/rex/server.sock"));
    }

    #[test]
    fn relative_defaults_are_ignored_and_none_left_is_an_error() {
        let s = resolve(None, os("run"), os("/home/u"), &[]).unwrap();
        assert_eq!(s.source, SocketSource::StateDir);
        let err = resolve(None, os("run"), os("home"), &[]).unwrap_err();
        assert!(format!("{err:#}").contains(REX_SOCKET_ENV), "{err:#}");
        assert!(resolve(None, None, None, &[]).is_err());
    }

    #[test]
    fn macos_uses_application_support_when_only_it_exists() {
        let s = resolve_on(true, None, None, os("/Users/u"), &[APP_SUPPORT]).unwrap();
        assert_eq!(s.path, Path::new(APP_SUPPORT));
        assert_eq!(s.source, SocketSource::AppSupportDir);
    }

    #[test]
    fn macos_runtime_dir_wins_over_application_support() {
        let both = ["/run/user/7/rex/server.sock", APP_SUPPORT];
        let s = resolve_on(true, None, os("/run/user/7"), os("/Users/u"), &both).unwrap();
        assert_eq!(s.path, Path::new("/run/user/7/rex/server.sock"));
        assert_eq!(s.source, SocketSource::RuntimeDir);
    }

    #[test]
    fn macos_with_nothing_existing_reports_application_support() {
        let s = resolve_on(true, None, None, os("/Users/u"), &[]).unwrap();
        assert_eq!(s.path, Path::new(APP_SUPPORT));
        assert_eq!(s.source, SocketSource::AppSupportDir);
    }

    #[test]
    fn non_macos_never_yields_application_support() {
        let s = resolve_on(false, None, None, os("/Users/u"), &[APP_SUPPORT]).unwrap();
        assert_eq!(s.source, SocketSource::StateDir);
        assert_ne!(s.path, Path::new(APP_SUPPORT));
    }

    #[test]
    fn macos_uses_the_state_dir_when_only_it_exists() {
        let state = "/Users/u/.local/state/rex/run/server.sock";
        let s = resolve_on(true, None, None, os("/Users/u"), &[state]).unwrap();
        assert_eq!(s.path, Path::new(state));
        assert_eq!(s.source, SocketSource::StateDir);
    }

    #[test]
    fn a_relative_home_yields_no_home_candidate_on_either_platform() {
        for macos in [false, true] {
            assert!(resolve_on(macos, None, None, os("home"), &[]).is_err());
            let s = resolve_on(macos, None, os("/run/user/7"), os("home"), &[]).unwrap();
            assert_eq!(s.source, SocketSource::RuntimeDir);
        }
    }

    // ── check_socket ─────────────────────────────────────────────────────────

    static CASE: AtomicUsize = AtomicUsize::new(0);

    /// A fresh owner-only directory under the system temp dir, removed on drop.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "muxrd-rex-paths-{}-{}",
                std::process::id(),
                CASE.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            Self(dir)
        }

        fn dir(&self, name: &str, mode: u32) -> PathBuf {
            let dir = self.0.join(name);
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
            dir
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn euid() -> u32 {
        // SAFETY: geteuid has no preconditions and cannot fail.
        unsafe { libc::geteuid() }
    }

    /// A listening socket at `path` with `mode`.
    fn listen(path: &Path, mode: u32) -> std::os::unix::net::UnixListener {
        let listener = std::os::unix::net::UnixListener::bind(path).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        listener
    }

    #[test]
    fn check_accepts_an_owner_only_socket_in_an_owner_only_dir() {
        let s = Scratch::new();
        let sock = s.dir("ok", 0o700).join("server.sock");
        let _l = listen(&sock, 0o600);
        check_socket(&sock).expect("0600 socket in 0700 dir");
    }

    #[test]
    fn check_refuses_a_missing_socket_naming_it() {
        let s = Scratch::new();
        let sock = s.dir("d", 0o700).join("server.sock");
        let err = check_socket(&sock).unwrap_err();
        assert!(format!("{err:#}").contains("/d/server.sock"), "{err:#}");
    }

    #[test]
    fn check_refuses_a_group_or_other_accessible_directory() {
        let s = Scratch::new();
        for (name, mode) in [("g", 0o750), ("o", 0o705), ("t", 0o1777)] {
            let sock = s.dir(name, 0o700).join("server.sock");
            let _l = listen(&sock, 0o600);
            std::fs::set_permissions(
                sock.parent().unwrap(),
                std::fs::Permissions::from_mode(mode),
            )
            .unwrap();
            let err = check_socket(&sock).unwrap_err();
            let text = format!("{err:#}");
            assert!(text.contains("unsafe permissions"), "{text}");
            assert!(text.contains(&format!("/{name}/server.sock")), "{text}");
        }
    }

    #[test]
    fn check_refuses_a_group_or_other_accessible_socket() {
        let s = Scratch::new();
        let dir = s.dir("d", 0o700);
        for (name, mode) in [("g.sock", 0o660), ("o.sock", 0o606)] {
            let sock = dir.join(name);
            let _l = listen(&sock, mode);
            let err = check_socket(&sock).unwrap_err();
            let text = format!("{err:#}");
            assert!(text.contains("unsafe permissions"), "{text}");
            assert!(text.contains(name), "{text}");
        }
    }

    #[test]
    fn check_refuses_a_non_socket_and_a_symlink() {
        let s = Scratch::new();
        let dir = s.dir("d", 0o700);
        let file = dir.join("server.sock");
        std::fs::write(&file, "").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        let err = check_socket(&file).unwrap_err();
        assert!(format!("{err:#}").contains("not a socket"), "{err:#}");

        let real = dir.join("real.sock");
        let _l = listen(&real, 0o600);
        let link = dir.join("link.sock");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(check_socket(&link).is_err());
    }

    #[test]
    fn check_refuses_a_symlinked_directory() {
        let s = Scratch::new();
        let real = s.dir("real", 0o700);
        let _l = listen(&real.join("server.sock"), 0o600);
        let link = s.0.join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let err = check_socket(&link.join("server.sock")).unwrap_err();
        assert!(format!("{err:#}").contains("symlink"), "{err:#}");
    }

    /// Another owner, checked against a different expected uid so it runs
    /// unprivileged.
    #[test]
    fn check_refuses_another_owner() {
        let s = Scratch::new();
        let sock = s.dir("d", 0o700).join("server.sock");
        let _l = listen(&sock, 0o600);
        let other = euid().wrapping_add(1);
        let err = check_socket_for(&sock, other).unwrap_err();
        assert!(format!("{err:#}").contains("owned by uid"), "{err:#}");
        let meta = std::fs::symlink_metadata(&sock).unwrap();
        let err = check_file(&sock, &meta, other).unwrap_err();
        assert!(format!("{err:#}").contains("owned by uid"), "{err:#}");
    }
}
