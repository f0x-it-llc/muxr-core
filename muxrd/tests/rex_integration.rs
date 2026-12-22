//! rex integration suite: the live gate for the rex backend.
//!
//! Every test here is `#[ignore]`-gated so `cargo test --workspace` stays
//! green on a machine without rex. They need a live rex server, reached
//! through `MUXRD_REX_SOCKET`, and talk to it only through muxrd's public
//! surface: `muxrd::multiplexer::RexBackend` (`from_env`, the `MuxBackend`
//! trait, `spawn_event_kernel`), `multiplexer::detect`, `multiplexer::events`
//! and the neutral types. Nothing here widens the crate's API: rex-side state
//! is observed with `query_layout`, `query_session_size`, `list_sessions`,
//! `session_display_name`, `list_agents`, a read-only attach, or what a shell
//! in the pane prints (`stty size`).
//!
//! ```text
//! # Start a server (rex 1.0.1 or newer, control API revision 31) ...
//! rex server start
//!
//! # ... then run the suite against its socket:
//! MUXRD_REX_SOCKET=<sock> cargo test -p muxrd --test rex_integration -- --ignored --test-threads=1
//! ```
//!
//! `<sock>` is the server's `server.sock` (by default
//! `$XDG_RUNTIME_DIR/rex/server.sock` or `~/.local/state/rex/run/server.sock`, and
//! on macOS `~/Library/Application Support/rex/server.sock`). The socket must pass muxrd's
//! ownership check: owned by the caller, no group or world access.
//!
//! The suite was proven on rex 1.0.1 (API revision 31) on the devbox rig (a
//! rex server in a container, bash as the shell, the suite built natively on
//! the host and reaching the socket through a bind mount). The rex binary is
//! never vendored or redistributed here: its licence terms are not stated.
//!
//! Each test creates its own sessions, labelled `muxr-it-<random>`, and
//! destroys them in a `Drop` guard, so a failing assertion still cleans up.
//! A session the suite did not create is never touched. The tests wait with
//! polling deadlines, never a long fixed sleep, and print what they measured
//! (run with `--nocapture` to see it). Every test holds one process-wide lock
//! for its whole body, so the tests run one at a time by construction;
//! `--test-threads=1` only keeps their output from interleaving.
//!
//! ## What each test exercises
//!
//! | test | exercises |
//! |------|-----------|
//! | `smoke_probe_and_version` | `probe_rex`, `detect_backends(Some(Rex))`, `backend_version` |
//! | `smoke_create_list_rename_kill` | session ids, labels as display names, duplicate labels, rename, kill |
//! | `smoke_layout_tabs_and_splits` | tabs, `Right`/`Down` splits, geometry, focus, zoom, float, closes |
//! | `smoke_attach_seed_and_live` | seed with a pre-attach marker, 50x12 ownership, live input, no rex markers |
//! | `smoke_attach_quiet_terminal_is_byte_exact` | nothing duplicated from the seed on an idle shell |
//! | `smoke_attach_under_output_converges` | R1: attach during heavy output converges to the same final screen |
//! | `smoke_seed_is_bounded` | R2: a deep scrollback seed is bounded and quick |
//! | `smoke_resize_and_detach_releases_ownership` | resize, detach, a second attach takes the size |
//! | `smoke_read_only_attach_changes_nothing` | a read-only attach renders and changes nothing |
//! | `smoke_repoint_across_panes_and_tabs` | `focus_pane`/`go_to_tab` re-point a read-write attach only |
//! | `smoke_pane_exit_is_reported` | `exit` in the attached shell yields control `exit` `pane-exited` |
//! | `smoke_agent_status_from_osc_7501` | OSC 7501 -> `list_agents` and the event bus, `PaneClosed` |
//! | `smoke_mouse_modes` | a wheel event is an SGR report only when the program asked for mouse modes |
//! | `smoke_served_with_tmux` | rex and tmux served side by side, each id routes to its own backend |
//! | `smoke_pane_streams_mirror_a_window` | `watch_panes`: unfocused blocks render, the owner attach is untouched, hand-over, a flood within the byte budget, a closed block is `Gone` |

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use muxrd::cli::BackendKind;
use muxrd::multiplexer::detect::{detect_backends, probe_rex};
use muxrd::multiplexer::events::{self, EVENT_BUS_CAPACITY, EventScope};
use muxrd::multiplexer::{
    AgentStatus, BackendSet, ExcludedAttach, LayoutSnapshot, MuxBackend, MuxEvent, MuxMouseKind,
    MuxReceiver, MuxSender, MuxServerMsg, PANE_EXITED_REASON, PANE_STREAM_BUDGET_WINDOW,
    PANE_STREAM_BYTE_BUDGET, PaneRef, PaneSnapshot, PaneStream, PaneStreamItem, PaneStreamRequest,
    PaneStreamTab, ResumeTarget, RexBackend, SplitDirection, TabSnapshot, TmuxBackend,
};
use tokio::sync::{broadcast, watch};

// ─── constants ──────────────────────────────────────────────────────────────────

/// How long a state change may take to show. Generous: the rig can be loaded.
const WAIT: Duration = Duration::from_secs(20);

/// How long the stream must stay silent to count as settled.
const QUIET: Duration = Duration::from_millis(300);

/// What a seed starts with. The attach resets the client's terminal before it
/// paints the seed; the constant is the relay's own and is checked only as a
/// prefix, so a change shows as one clear failure.
const SEED_RESET: &[u8] = b"\x1bc\x1b[3J\x1b[H\x1b[2J";

/// The most seed bytes the relay sends besides [`SEED_RESET`].
const SEED_CAP: usize = 2 * 1024 * 1024;

/// The start of a rex APC message; none may ever reach a client.
const REX_APC: &[u8] = b"\x1b_rex1;";

// ─── harness ────────────────────────────────────────────────────────────────────

/// Held by every test for its whole body, so the suite runs one test at a
/// time whatever `--test-threads` says: some tests change the process
/// environment, which is sound only while no other thread reads it, and every
/// test drives the one shared rex server.
static SERIAL: Mutex<()> = Mutex::new(());

/// Take [`SERIAL`] for the rest of the calling test. It guards no data, so a
/// test that panicked while holding it leaves nothing broken: the poison is
/// ignored and the next test runs.
fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A unique suffix for labels and directories.
fn random_tag() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    format!(
        "{:x}{:x}{:x}",
        std::process::id(),
        nanos,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// Run `f` until it answers `Some`, polling every 50 ms, or panic after `within`.
fn poll<T>(what: &str, within: Duration, mut f: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + within;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < end, "timed out after {within:?}: {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

fn count(hay: &[u8], needle: &[u8]) -> usize {
    hay.windows(needle.len()).filter(|w| *w == needle).count()
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// The text of `bytes` with escape sequences removed, `\r` and `\n` both line
/// breaks.
fn plain(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b != 0x1b {
            out.push(if b == b'\r' { b'\n' } else { b });
            i += 1;
            continue;
        }
        i += 1;
        match bytes.get(i) {
            // CSI: parameters, then a final byte.
            Some(b'[') => {
                i += 1;
                while i < bytes.len() && !(0x40..=0x7e).contains(&bytes[i]) {
                    i += 1;
                }
                i += 1;
            }
            // OSC and APC: up to BEL or ST.
            Some(b']') | Some(b'_') | Some(b'P') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == 0x07 {
                        i += 1;
                        break;
                    }
                    if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b'\\') {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            // Charset designation and the like: intermediates, then a final.
            Some(0x20..=0x2f) => {
                while i < bytes.len() && (0x20..=0x2f).contains(&bytes[i]) {
                    i += 1;
                }
                i += 1;
            }
            // A two-byte escape.
            Some(_) => i += 1,
            None => {}
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The non-empty, trimmed lines of `bytes` once escapes are gone.
fn lines_of(bytes: &[u8]) -> Vec<String> {
    plain(bytes)
        .lines()
        .map(|l| l.trim().to_owned())
        .filter(|l| !l.is_empty())
        .collect()
}

/// A receiver pumped on a thread of its own, with everything it delivered kept.
struct Pump {
    rx: mpsc::Receiver<MuxServerMsg>,
    /// Every `Render` byte, in order.
    buf: Vec<u8>,
    /// Every `exit` control event's reason.
    exits: Vec<String>,
}

impl Pump {
    fn new(mut receiver: Box<dyn MuxReceiver>) -> Self {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            while let Some(msg) = receiver.recv() {
                if !matches!(msg, MuxServerMsg::Other) && tx.send(msg).is_err() {
                    break;
                }
            }
        });
        Self {
            rx,
            buf: Vec::new(),
            exits: Vec::new(),
        }
    }

    fn absorb(&mut self, msg: MuxServerMsg) {
        match msg {
            MuxServerMsg::Render(b) => self.buf.extend(b),
            MuxServerMsg::Event(MuxEvent::Exit { reason }) => self.exits.push(reason),
            _ => {}
        }
    }

    /// Take what arrives until `done` accepts `buf[from..]` or `within` passes.
    fn until(&mut self, within: Duration, from: usize, done: impl Fn(&[u8]) -> bool) -> bool {
        let end = Instant::now() + within;
        loop {
            if done(&self.buf[from..]) {
                return true;
            }
            let Some(left) = end.checked_duration_since(Instant::now()) else {
                return false;
            };
            match self.rx.recv_timeout(left) {
                Ok(msg) => self.absorb(msg),
                Err(_) => return done(&self.buf[from..]),
            }
        }
    }

    /// Wait until `needle` is in `buf[from..]`.
    fn wait(&mut self, from: usize, needle: &[u8]) -> bool {
        self.until(WAIT, from, |b| contains(b, needle))
    }

    /// Take messages until nothing has arrived for `gap`.
    fn quiet(&mut self, gap: Duration) {
        while let Ok(msg) = self.rx.recv_timeout(gap) {
            self.absorb(msg);
        }
    }

    /// The seed of a fresh attach: the bytes up to the first quiet moment.
    fn seed(&mut self) -> Vec<u8> {
        let from = self.buf.len();
        assert!(self.until(WAIT, from, |b| !b.is_empty()), "no seed arrived");
        self.quiet(QUIET);
        self.buf[from..].to_vec()
    }

    /// Wait for an `exit` control event and return its reason.
    fn wait_exit(&mut self, within: Duration) -> Option<String> {
        let end = Instant::now() + within;
        while self.exits.is_empty() {
            let left = end.checked_duration_since(Instant::now())?;
            match self.rx.recv_timeout(left) {
                Ok(msg) => self.absorb(msg),
                Err(_) => break,
            }
        }
        self.exits.first().cloned()
    }

    /// Whether the stream ended (its receiver returned `None`) within `within`.
    fn ended_within(&mut self, within: Duration) -> bool {
        let end = Instant::now() + within;
        loop {
            let Some(left) = end.checked_duration_since(Instant::now()) else {
                return false;
            };
            match self.rx.recv_timeout(left) {
                Ok(msg) => self.absorb(msg),
                Err(RecvTimeoutError::Disconnected) => return true,
                Err(RecvTimeoutError::Timeout) => return false,
            }
        }
    }
}

/// An open attach: the sender half and the pumped stream.
struct Attach {
    tx: Box<dyn MuxSender>,
    pump: Pump,
}

impl Attach {
    /// End the attach and wait for the stream to finish.
    fn detach(mut self) {
        self.tx.send_client_exited().expect("send_client_exited");
        assert!(
            self.pump.ended_within(Duration::from_secs(5)),
            "the stream did not end after a detach"
        );
    }
}

/// The rig: one backend on the server named by `MUXRD_REX_SOCKET`, and every
/// session this test created, destroyed on drop.
struct Rig {
    backend: Arc<RexBackend>,
    sessions: Mutex<Vec<String>>,
}

impl Rig {
    fn new() -> Self {
        let backend = RexBackend::from_env()
            .expect("MUXRD_REX_SOCKET must name a reachable rex socket that passes the check");
        Self {
            backend: Arc::new(backend),
            sessions: Mutex::new(Vec::new()),
        }
    }

    /// A fresh label of the form `muxr-it-<random>`.
    fn label() -> String {
        format!("muxr-it-{}", random_tag())
    }

    /// Create a session and remember it for cleanup. Returns the bare uuid.
    fn session(&self) -> String {
        self.session_labelled(&Self::label())
    }

    fn session_labelled(&self, label: &str) -> String {
        let ack = self
            .backend
            .create_session(label, None)
            .expect("create_session");
        assert!(ack.ok, "create_session({label}) failed: {ack:?}");
        let id = ack.info.expect("create_session answers the id");
        let bare = id
            .strip_prefix("rex:")
            .unwrap_or_else(|| panic!("the id is not rex:<uuid>: {id}"))
            .to_owned();
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(bare.clone());
        bare
    }

    fn forget(&self, bare: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|s| s != bare);
    }

    fn layout(&self, bare: &str) -> LayoutSnapshot {
        self.backend.query_layout(bare).expect("query_layout")
    }

    /// The active tab's id and the id of its first pane.
    fn first_pane(&self, bare: &str) -> (u64, u32) {
        let snap = self.layout(bare);
        let tab = snap.tabs.first().expect("a tab");
        (tab.tab_id, tab.panes.first().expect("a pane").id)
    }

    /// Run `cmd` in the pane, as typed.
    fn run(&self, bare: &str, pane: u32, cmd: &str) {
        let ack = self
            .backend
            .write_to_pane(
                bare,
                PaneRef::terminal(pane),
                format!("{cmd}\n").into_bytes(),
            )
            .expect("write_to_pane");
        assert!(ack.ok, "write_to_pane failed: {ack:?}");
    }

    fn new_pane(&self, bare: &str, dir: SplitDirection) -> u32 {
        let ack = self
            .backend
            .new_pane(bare, false, None, Some(dir))
            .expect("new_pane");
        assert!(ack.ok, "new_pane failed: {ack:?}");
        ack.info
            .as_deref()
            .and_then(|i| i.strip_prefix("terminal_"))
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("new_pane reported no pane id: {ack:?}"))
    }

    fn new_tab(&self, bare: &str, name: Option<&str>) -> u64 {
        let ack = self
            .backend
            .new_tab(bare, name.map(str::to_owned))
            .expect("new_tab");
        assert!(ack.ok, "new_tab failed: {ack:?}");
        ack.info
            .as_deref()
            .and_then(|i| i.parse().ok())
            .unwrap_or_else(|| panic!("new_tab reported no tab id: {ack:?}"))
    }

    /// Open an attach (read-write or read-only) on `pane` of `tab`.
    fn attach(&self, bare: &str, size: (u16, u16), read_only: bool, at: (u64, u32)) -> Attach {
        let resume = ResumeTarget {
            space_id: None,
            tab_id: Some(at.0),
            pane_id: Some(at.1),
        };
        let (tx, rx) = self
            .backend
            .open_attach_with_resume(bare, size.0, size.1, read_only, &resume)
            .expect("open_attach")
            .split();
        Attach {
            tx,
            pump: Pump::new(rx),
        }
    }

    /// An attach on whatever holds rex focus, with no resume hint.
    fn attach_focused(&self, bare: &str, size: (u16, u16), read_only: bool) -> Attach {
        let (tx, rx) = self
            .backend
            .open_attach(bare, size.0, size.1, read_only)
            .expect("open_attach")
            .split();
        Attach {
            tx,
            pump: Pump::new(rx),
        }
    }

    /// The plain text a read-only attach on `pane` seeds. A read-only attach
    /// changes nothing, so it is a safe way to look at a screen.
    fn screen(&self, bare: &str, at: (u64, u32)) -> String {
        let mut ro = self.attach(bare, (24, 80), true, at);
        let seed = ro.pump.seed();
        ro.detach();
        plain(&seed)
    }

    /// Wait until `needle` is on the pane's screen (or in its scrollback).
    fn wait_screen(&self, bare: &str, at: (u64, u32), needle: &str) {
        let mut last = String::new();
        let end = Instant::now() + WAIT;
        while Instant::now() < end {
            last = self.screen(bare, at);
            if last.contains(needle) {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
        panic!("{needle:?} never appeared on the screen; last seen: {last:?}");
    }

    fn size(&self, bare: &str) -> (u16, u16) {
        self.backend.query_session_size(bare).expect("size")
    }

    fn wait_size(&self, bare: &str, want: (u16, u16)) {
        poll(&format!("session size {want:?}"), WAIT, || {
            (self.size(bare) == want).then_some(())
        });
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let sessions =
            std::mem::take(&mut *self.sessions.lock().unwrap_or_else(PoisonError::into_inner));
        for bare in sessions {
            let result = self.backend.kill_session(&bare).map(|a| a.ok);
            println!("cleanup kill_session {bare}: {result:?}");
        }
    }
}

fn active_tab(snap: &LayoutSnapshot) -> &TabSnapshot {
    snap.tabs
        .iter()
        .find(|t| t.active)
        .expect("an active tab in the layout")
}

fn pane_of(snap: &LayoutSnapshot, id: u32) -> Option<&PaneSnapshot> {
    snap.tabs.iter().flat_map(|t| &t.panes).find(|p| p.id == id)
}

/// The focused pane of the active tab.
fn focused(snap: &LayoutSnapshot) -> Option<u32> {
    active_tab(snap)
        .panes
        .iter()
        .find(|p| p.is_focused)
        .map(|p| p.id)
}

/// The facts a read-only attach must leave alone: per pane, whether it is
/// focused, floating and fullscreen; per tab, whether it is active and
/// fullscreen.
fn focus_facts(snap: &LayoutSnapshot) -> Vec<(u64, bool, bool, u32, bool, bool, bool)> {
    let mut facts = Vec::new();
    for t in &snap.tabs {
        for p in &t.panes {
            facts.push((
                t.tab_id,
                t.active,
                t.fullscreen_active,
                p.id,
                p.is_focused,
                p.is_floating,
                p.is_fullscreen,
            ));
        }
    }
    facts.sort_by_key(|f| (f.0, f.3));
    facts
}

/// Whether the tiled panes of the active tab cover the grid exactly once.
fn tiled_panes_tile(snap: &LayoutSnapshot) -> bool {
    let tiled: Vec<_> = active_tab(snap)
        .panes
        .iter()
        .filter(|p| !p.is_floating)
        .collect();
    let cols = tiled.iter().map(|p| p.x + p.cols).max().unwrap_or(0);
    let rows = tiled.iter().map(|p| p.y + p.rows).max().unwrap_or(0);
    let mut seen = vec![0u8; (cols * rows) as usize];
    for p in &tiled {
        for y in p.y..p.y + p.rows {
            for x in p.x..p.x + p.cols {
                seen[(y * cols + x) as usize] += 1;
            }
        }
    }
    !seen.is_empty() && seen.iter().all(|&n| n == 1)
}

// ─── tests ──────────────────────────────────────────────────────────────────────

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_probe_and_version() {
    let _serial = serial();
    assert!(
        probe_rex(),
        "probe_rex: no usable rex server behind MUXRD_REX_SOCKET"
    );
    let kinds = detect_backends(Some(BackendKind::Rex)).expect("detect rex");
    assert_eq!(kinds, vec![BackendKind::Rex]);
    let rig = Rig::new();
    let version = rig.backend.backend_version();
    println!("backend_version: {version}");
    assert!(!version.is_empty(), "an empty version");
    assert_ne!(version, "unknown", "the server did not report a version");
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_create_list_rename_kill() {
    let _serial = serial();
    let rig = Rig::new();
    let b = &rig.backend;
    let label = Rig::label();

    let first = rig.session_labelled(&label);
    let listed = b.list_sessions().expect("list_sessions");
    assert!(
        listed.iter().any(|(name, _)| *name == first),
        "{first} is not listed in {listed:?}"
    );
    assert_eq!(
        b.session_display_name(&first).as_deref(),
        Some(label.as_str()),
        "the label is the display name"
    );

    // The same label again: a second session, a distinct id, both listed.
    let second = rig.session_labelled(&label);
    assert_ne!(first, second, "two sessions share an id");
    let listed = b.list_sessions().expect("list_sessions");
    for id in [&first, &second] {
        assert!(listed.iter().any(|(name, _)| name == id), "{id} not listed");
    }
    assert_eq!(
        b.session_display_name(&second).as_deref(),
        Some(label.as_str())
    );

    // A label is not a session name: nothing is resolved from it.
    assert!(
        b.query_layout(&label).is_err(),
        "a label was accepted where a session name is expected"
    );
    let kill_by_label = b.kill_session(&label);
    assert!(
        !matches!(&kill_by_label, Ok(ack) if ack.ok),
        "kill_session accepted a label: {kill_by_label:?}"
    );
    let listed = b.list_sessions().expect("list_sessions");
    assert!(
        [&first, &second]
            .iter()
            .all(|id| listed.iter().any(|(name, _)| name == *id)),
        "a kill by label removed a session"
    );

    // Rename: the display name changes, the id does not.
    let renamed = format!("{label}-renamed");
    let ack = b
        .rename_session(&first, renamed.clone())
        .expect("rename_session");
    assert!(ack.ok, "rename failed: {ack:?}");
    let listed = b.list_sessions().expect("list_sessions");
    assert!(listed.iter().any(|(name, _)| *name == first), "id changed");
    assert_eq!(
        b.session_display_name(&first).as_deref(),
        Some(renamed.as_str())
    );
    assert_eq!(
        b.session_display_name(&second).as_deref(),
        Some(label.as_str()),
        "the rename touched the other session"
    );

    // Kill removes exactly the named one.
    let ack = b.kill_session(&first).expect("kill_session");
    assert!(ack.ok, "kill failed: {ack:?}");
    rig.forget(&first);
    let listed = b.list_sessions().expect("list_sessions");
    assert!(!listed.iter().any(|(name, _)| *name == first), "not killed");
    assert!(
        listed.iter().any(|(name, _)| *name == second),
        "the other session went with it"
    );
    assert!(
        b.query_layout(&first).is_err(),
        "the killed session still answers"
    );
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_layout_tabs_and_splits() {
    let _serial = serial();
    let rig = Rig::new();
    let b = &rig.backend;
    let bare = rig.session();

    let snap = rig.layout(&bare);
    assert_eq!(snap.tabs.len(), 1);
    assert_eq!(snap.tabs[0].panes.len(), 1);
    let (tab1, p1) = rig.first_pane(&bare);

    // Right, then Down: p1 | p2 over p3.
    let p2 = rig.new_pane(&bare, SplitDirection::Right);
    let p3 = rig.new_pane(&bare, SplitDirection::Down);
    let snap = rig.layout(&bare);
    let tab = active_tab(&snap);
    assert_eq!(tab.panes.iter().filter(|p| !p.is_floating).count(), 3);
    assert!(
        tiled_panes_tile(&snap),
        "the tiled panes leave a gap or overlap: {:?}",
        tab.panes
    );
    let (a, c, d) = (
        pane_of(&snap, p1).unwrap(),
        pane_of(&snap, p2).unwrap(),
        pane_of(&snap, p3).unwrap(),
    );
    println!(
        "geometry: p1 {}x{}@{},{}  p2 {}x{}@{},{}  p3 {}x{}@{},{}",
        a.cols, a.rows, a.x, a.y, c.cols, c.rows, c.x, c.y, d.cols, d.rows, d.x, d.y
    );
    assert_eq!(c.x, a.x + a.cols, "Right puts p2 beside p1");
    assert_eq!(c.y, a.y, "p2 starts on p1's row");
    assert_eq!(d.x, c.x, "Down keeps p3 under p2");
    assert_eq!(d.cols, c.cols);
    assert_eq!(d.y, c.y + c.rows, "Down puts p3 below p2");
    assert_eq!(a.rows, c.rows + d.rows, "p1 spans p2 and p3");
    assert_eq!(focused(&snap), Some(p3), "a new pane takes focus");

    // Focus.
    let ack = b.focus_pane(&bare, PaneRef::terminal(p1)).unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("focus on p1", WAIT, || {
        (focused(&rig.layout(&bare)) == Some(p1)).then_some(())
    });

    // Zoom on and off.
    let ack = b
        .toggle_pane_fullscreen(&bare, PaneRef::terminal(p1))
        .unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("zoom on", WAIT, || {
        let snap = rig.layout(&bare);
        (active_tab(&snap).fullscreen_active && pane_of(&snap, p1).unwrap().is_fullscreen)
            .then_some(())
    });
    let ack = b
        .toggle_pane_fullscreen(&bare, PaneRef::terminal(p1))
        .unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("zoom off", WAIT, || {
        let snap = rig.layout(&bare);
        (!active_tab(&snap).fullscreen_active && !pane_of(&snap, p1).unwrap().is_fullscreen)
            .then_some(())
    });

    // Float and un-float.
    let ack = b
        .toggle_pane_floating(&bare, PaneRef::terminal(p1))
        .unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("p1 floating", WAIT, || {
        let snap = rig.layout(&bare);
        (pane_of(&snap, p1).unwrap().is_floating && active_tab(&snap).floating_panes_visible)
            .then_some(())
    });
    let snap = rig.layout(&bare);
    assert!(
        tiled_panes_tile(&snap),
        "the two tiled panes leave a gap once p1 floats"
    );
    let ack = b
        .toggle_pane_floating(&bare, PaneRef::terminal(p1))
        .unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("p1 tiled again", WAIT, || {
        let snap = rig.layout(&bare);
        (!pane_of(&snap, p1).unwrap().is_floating).then_some(())
    });

    // A second tab, then back, then the closes.
    let tab2 = rig.new_tab(&bare, Some("it-tab"));
    let snap = rig.layout(&bare);
    assert_eq!(snap.tabs.len(), 2);
    let t2 = snap.tabs.iter().find(|t| t.tab_id == tab2).expect("tab 2");
    assert!(t2.active, "a new tab takes focus");
    assert_eq!(t2.name, "it-tab");
    let ack = b.go_to_tab(&bare, tab1).unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("tab 1 active", WAIT, || {
        (active_tab(&rig.layout(&bare)).tab_id == tab1).then_some(())
    });
    let ack = b.close_pane(&bare, PaneRef::terminal(p3)).unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("p3 gone", WAIT, || {
        pane_of(&rig.layout(&bare), p3).is_none().then_some(())
    });
    let snap = rig.layout(&bare);
    assert!(pane_of(&snap, p1).is_some() && pane_of(&snap, p2).is_some());
    assert!(
        tiled_panes_tile(&snap),
        "the panes leave a gap after a close"
    );
    let ack = b.close_tab(&bare, tab2).unwrap();
    assert!(ack.ok, "{ack:?}");
    poll("tab 2 gone", WAIT, || {
        (rig.layout(&bare).tabs.len() == 1).then_some(())
    });
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_attach_seed_and_live() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);

    // A marker in the pane BEFORE the attach (the typed line holds the
    // arithmetic, so the result only exists once the shell ran it).
    rig.run(&bare, at.1, "echo pre-$((20+22))");
    rig.wait_screen(&bare, at, "pre-42");

    let mut rw = rig.attach(&bare, (12, 50), false, at);
    let seed = rw.pump.seed();
    println!("seed: {} bytes", seed.len());
    assert!(
        seed.starts_with(SEED_RESET),
        "the seed does not start with a reset"
    );
    assert!(
        contains(&seed, b"pre-42"),
        "the seed lacks the marker: {:?}",
        plain(&seed)
    );

    // The terminal is the attach's size (observed through rex, and through
    // what the shell itself sees).
    rig.wait_size(&bare, (12, 50));
    let mark = rw.pump.buf.len();
    rw.tx
        .send_input_chars("echo sz=$(stty size | tr ' ' x)\n")
        .unwrap();
    assert!(
        rw.pump.wait(mark, b"sz=12x50"),
        "stty size did not print 12 50: {:?}",
        plain(&rw.pump.buf[mark..])
    );

    // Live input.
    let mark = rw.pump.buf.len();
    rw.tx.send_input_chars("echo live-$((6*7))\n").unwrap();
    assert!(
        rw.pump.wait(mark, b"live-42"),
        "live-42 never arrived: {:?}",
        plain(&rw.pump.buf[mark..])
    );
    assert!(rw.pump.exits.is_empty(), "exits: {:?}", rw.pump.exits);
    assert!(
        !contains(&rw.pump.buf, REX_APC),
        "a rex APC message reached the client"
    );
    rw.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_attach_quiet_terminal_is_byte_exact() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);
    rig.run(&bare, at.1, "echo before-$((1+1))");
    rig.wait_screen(&bare, at, "before-2");

    let mut rw = rig.attach(&bare, (24, 80), false, at);
    let seed = rw.pump.seed();
    assert!(
        contains(&seed, b"before-2"),
        "the seed lacks the earlier output: {:?}",
        plain(&seed)
    );

    let mark = rw.pump.buf.len();
    rw.tx
        .send_input_chars("printf 'one-%s\\n' 1; printf 'two-%s\\n' 2\n")
        .unwrap();
    assert!(rw.pump.wait(mark, b"two-2"), "the output never arrived");
    rw.pump.quiet(QUIET);
    let after = &rw.pump.buf[mark..];
    println!("{} bytes after the seed", after.len());
    assert_eq!(count(after, b"one-1"), 1, "{:?}", plain(after));
    assert_eq!(count(after, b"two-2"), 1, "{:?}", plain(after));
    assert!(
        find(after, b"one-1").unwrap() < find(after, b"two-2").unwrap(),
        "out of order: {:?}",
        plain(after)
    );
    assert!(
        !contains(after, b"before-2"),
        "the seed's content came again after it: {:?}",
        plain(after)
    );
    assert!(!contains(&rw.pump.buf, REX_APC));
    rw.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_attach_under_output_converges() {
    let _serial = serial();
    // R1: attach while the pane is printing; the first attach's replayed
    // stream and a fresh attach's seed must agree on the final screen.
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);

    rig.run(&bare, at.1, "yes | head -n 200000");
    let mut first = rig.attach(&bare, (24, 80), false, at);
    first
        .pump
        .until(WAIT, 0, |b| !b.is_empty())
        .then_some(())
        .expect("no seed arrived");
    // Output may or may not still be running; either way wait for it to end.
    first.pump.quiet(Duration::from_millis(800));
    let y_lines = count(&first.pump.buf, b"y\r\n");
    println!(
        "R1: first attach received {} bytes, {y_lines} `y` lines (of 200000 printed)",
        first.pump.buf.len()
    );

    let mark = first.pump.buf.len();
    first
        .tx
        .send_input_chars("clear && echo done-$((1+1))\n")
        .unwrap();
    assert!(
        first.pump.wait(mark, b"done-2"),
        "done-2 never arrived: {:?}",
        plain(&first.pump.buf[mark..])
    );
    first.pump.quiet(QUIET);

    // The first attach's final screen: the text after its last clear.
    let stream = &first.pump.buf[mark..];
    let cut = ["\x1b[2J", "\x1b[3J"]
        .iter()
        .filter_map(|seq| {
            stream
                .windows(seq.len())
                .rposition(|w| w == seq.as_bytes())
                .map(|p| p + seq.len())
        })
        .max()
        .expect("the stream holds no clear-screen sequence");
    let from_stream = lines_of(&stream[cut..]);

    // A fresh attach (read-only: it must not disturb the first one's size).
    let mut second = rig.attach(&bare, (24, 80), true, at);
    let seed = second.pump.seed();
    second.detach();
    let from_seed = lines_of(&seed);

    let tail =
        |lines: &[String]| -> Vec<String> { lines[lines.len().saturating_sub(3)..].to_vec() };
    println!("R1: stream tail {:?}", tail(&from_stream));
    println!("R1: seed tail   {:?}", tail(&from_seed));
    assert!(from_seed.iter().any(|l| l == "done-2"), "{from_seed:?}");
    assert_eq!(
        tail(&from_stream),
        tail(&from_seed),
        "the final screens differ"
    );
    assert!(!contains(&first.pump.buf, REX_APC));
    first.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_seed_is_bounded() {
    let _serial = serial();
    // R2: a deep scrollback must not make the attach slow or the seed huge.
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);
    rig.run(&bare, at.1, "seq 1 100000; echo end-$((50000+50000))");
    rig.wait_screen(&bare, at, "end-100000");

    let started = Instant::now();
    let (tx, rx) = rig
        .backend
        .open_attach(&bare, 30, 100, false)
        .expect("open_attach")
        .split();
    let opened = started.elapsed();
    let mut rw = Attach {
        tx,
        pump: Pump::new(rx),
    };
    assert!(rw.pump.until(WAIT, 0, |b| !b.is_empty()), "no seed arrived");
    let first_render = started.elapsed();
    rw.pump.quiet(QUIET);
    let seed = rw.pump.buf.clone();
    println!(
        "R2: open_attach returned in {opened:?}, first render after {first_render:?}, \
         seed {} bytes (cap {SEED_CAP})",
        seed.len()
    );
    assert!(
        first_render < Duration::from_secs(2),
        "the attach took {first_render:?}"
    );
    assert!(
        seed.len() <= SEED_CAP + SEED_RESET.len() + 64,
        "the seed is {} bytes",
        seed.len()
    );
    for n in 99_990..=100_000 {
        assert!(
            contains(&seed, format!("{n}\r\n").as_bytes()),
            "{n} missing from the seed"
        );
    }
    rw.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_resize_and_detach_releases_ownership() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);

    let mut first = rig.attach(&bare, (20, 70), false, at);
    first.pump.seed();
    rig.wait_size(&bare, (20, 70));

    first.tx.send_resize(14, 60).unwrap();
    rig.wait_size(&bare, (14, 60));
    let mark = first.pump.buf.len();
    first
        .tx
        .send_input_chars("echo sz=$(stty size | tr ' ' x)\n")
        .unwrap();
    assert!(
        first.pump.wait(mark, b"sz=14x60"),
        "stty size did not print 14 60: {:?}",
        plain(&first.pump.buf[mark..])
    );
    first.detach();

    // Ownership is released: another read-write attach takes its own size.
    let second = rig.attach(&bare, (18, 90), false, at);
    rig.wait_size(&bare, (18, 90));
    second.detach();

    let snap = rig.layout(&bare);
    assert_eq!(snap.tabs.len(), 1);
    assert!(pane_of(&snap, at.1).is_some(), "the layout lost the pane");
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_read_only_attach_changes_nothing() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let (tab, p1) = rig.first_pane(&bare);
    let p2 = rig.new_pane(&bare, SplitDirection::Right);

    // A read-write attach owns the size and sits on p2 (the focused pane).
    let mut rw = rig.attach(&bare, (30, 100), false, (tab, p2));
    rw.pump.seed();
    rig.wait_size(&bare, (30, 100));
    let facts = focus_facts(&rig.layout(&bare));
    let size = rig.size(&bare);
    assert_eq!(focused(&rig.layout(&bare)), Some(p2));

    // A read-only attach aimed at the OTHER pane renders and moves nothing.
    let mut ro = rig.attach(&bare, (10, 40), true, (tab, p1));
    let seed = ro.pump.seed();
    assert!(
        seed.starts_with(SEED_RESET),
        "no seed on the read-only attach"
    );
    ro.tx.send_input_chars("echo nope-$((1+1))\n").unwrap();
    ro.tx
        .send_input_bytes(b"echo nope-$((2+0))\n".to_vec())
        .unwrap();
    ro.tx.send_mouse(MuxMouseKind::WheelUp, 5, 5).unwrap();
    ro.tx.send_mouse(MuxMouseKind::WheelDown, 5, 5).unwrap();
    ro.tx.send_resize(10, 40).unwrap();

    // The read-write attach's own shell prints something: the read-only
    // stream sees it (it is live), and by then everything the read-only
    // attach sent has long been handled.
    let pane1_text = rig.screen(&bare, (tab, p1));
    rw.tx.send_input_chars("echo both-$((5*5))\n").unwrap();
    let mark = ro.pump.buf.len();
    assert!(
        ro.pump.wait(mark, b"both-25") || {
            // The read-only stream follows p1 here, not p2: look at p2 itself.
            rig.screen(&bare, (tab, p2)).contains("both-25")
        },
        "the output of the read-write attach is not visible"
    );
    let end = Instant::now() + Duration::from_secs(1);
    while Instant::now() < end {
        thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(rig.size(&bare), size, "a read-only resize changed the size");
    assert_eq!(
        focus_facts(&rig.layout(&bare)),
        facts,
        "a read-only attach changed focus, fullscreen or the pane set"
    );
    for pane in [p1, p2] {
        let text = rig.screen(&bare, (tab, pane));
        assert!(
            !text.contains("nope-2"),
            "read-only input reached pane {pane}: {text:?}"
        );
    }
    assert!(!pane1_text.contains("nope-"));
    assert!(ro.pump.exits.is_empty(), "exits: {:?}", ro.pump.exits);
    ro.detach();
    rw.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_repoint_across_panes_and_tabs() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let (tab1, p1) = rig.first_pane(&bare);
    rig.run(&bare, p1, "echo pane-one-$((3*3))");
    let p2 = rig.new_pane(&bare, SplitDirection::Right);
    rig.run(&bare, p2, "echo pane-two-$((4*4))");
    rig.wait_screen(&bare, (tab1, p1), "pane-one-9");
    rig.wait_screen(&bare, (tab1, p2), "pane-two-16");

    // The reseed after a re-point: the text after the last reset.
    let after_last_reset = |buf: &[u8]| -> Vec<u8> {
        match buf.windows(SEED_RESET.len()).rposition(|w| w == SEED_RESET) {
            Some(s) => buf[s..].to_vec(),
            None => Vec::new(),
        }
    };

    let mut rw = rig.attach_focused(&bare, (30, 100), false);
    let seed = rw.pump.seed();
    assert!(contains(&seed, b"pane-two-16"), "attach did not land on p2");

    // focus_pane moves the stream and rex focus.
    rw.tx.focus_pane(PaneRef::terminal(p1)).unwrap();
    assert!(
        rw.pump
            .until(WAIT, 0, |b| contains(&after_last_reset(b), b"pane-one-9")),
        "no reseed with pane one"
    );
    poll("rex focus on p1", WAIT, || {
        (focused(&rig.layout(&bare)) == Some(p1)).then_some(())
    });
    rw.tx.focus_pane(PaneRef::terminal(p2)).unwrap();
    assert!(
        rw.pump
            .until(WAIT, 0, |b| contains(&after_last_reset(b), b"pane-two-16")),
        "no reseed with pane two"
    );
    poll("rex focus on p2", WAIT, || {
        (focused(&rig.layout(&bare)) == Some(p2)).then_some(())
    });

    // go_to_tab: a second tab with its own marker, then back and forth.
    let tab2 = rig.new_tab(&bare, None);
    let snap = rig.layout(&bare);
    let p4 = snap
        .tabs
        .iter()
        .find(|t| t.tab_id == tab2)
        .and_then(|t| t.panes.first())
        .expect("the second tab's pane")
        .id;
    rig.run(&bare, p4, "echo tab-two-$((5*5))");
    rig.wait_screen(&bare, (tab2, p4), "tab-two-25");
    rw.tx.go_to_tab(tab2).unwrap();
    assert!(
        rw.pump
            .until(WAIT, 0, |b| contains(&after_last_reset(b), b"tab-two-25")),
        "no reseed with the second tab"
    );
    poll("rex on tab 2", WAIT, || {
        (active_tab(&rig.layout(&bare)).tab_id == tab2).then_some(())
    });
    rw.tx.go_to_tab(tab1).unwrap();
    poll("rex on tab 1", WAIT, || {
        (active_tab(&rig.layout(&bare)).tab_id == tab1).then_some(())
    });
    assert!(
        rw.pump
            .until(WAIT, 0, |b| contains(&after_last_reset(b), b"pane-two-16")),
        "no reseed back on the first tab"
    );
    assert!(rw.pump.exits.is_empty(), "exits: {:?}", rw.pump.exits);

    // A read-only attach moves nothing: the same calls leave rex focus alone.
    rw.tx.focus_pane(PaneRef::terminal(p1)).unwrap();
    poll("rex focus on p1 again", WAIT, || {
        (focused(&rig.layout(&bare)) == Some(p1)).then_some(())
    });
    let before = focus_facts(&rig.layout(&bare));
    let mut ro = rig.attach(&bare, (30, 100), true, (tab1, p1));
    ro.pump.seed();
    // The calls may be accepted or refused; neither may move focus.
    let _ = ro.tx.focus_pane(PaneRef::terminal(p2));
    let _ = ro.tx.go_to_tab(tab2);
    let end = Instant::now() + Duration::from_secs(1);
    while Instant::now() < end {
        thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        focus_facts(&rig.layout(&bare)),
        before,
        "a read-only attach moved rex focus"
    );
    ro.detach();
    rw.detach();
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_pane_exit_is_reported() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let (_tab, _p1) = rig.first_pane(&bare);
    // Two panes, so the session outlives the shell that exits.
    let p2 = rig.new_pane(&bare, SplitDirection::Right);

    let mut rw = rig.attach_focused(&bare, (24, 80), false);
    rw.pump.seed();
    rw.tx.send_input_chars("exit\n").unwrap();
    let reason = rw.pump.wait_exit(WAIT);
    assert_eq!(
        reason.as_deref(),
        Some("pane-exited"),
        "exits: {:?}",
        rw.pump.exits
    );
    assert_eq!(PANE_EXITED_REASON, "pane-exited");
    // The session survives and the exited pane is gone from the layout.
    poll("the pane leaves the layout", WAIT, || {
        pane_of(&rig.layout(&bare), p2).is_none().then_some(())
    });
}

/// A shell command line printing one OSC 7501 report with `pairs`.
fn osc7501(pairs: &str) -> String {
    format!("printf '\\033]7501;{pairs}\\033\\\\'")
}

/// Stops the event kernel when the test ends, however it ends.
struct KernelGuard(watch::Sender<bool>);

impl Drop for KernelGuard {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

/// The first event on `rx` that `pred` accepts, within `within`.
fn wait_event(
    rx: &mut broadcast::Receiver<events::MuxEvent>,
    within: Duration,
    pred: &dyn Fn(&events::MuxEvent) -> bool,
) -> Option<events::MuxEvent> {
    let end = Instant::now() + within;
    loop {
        match rx.try_recv() {
            Ok(ev) if pred(&ev) => return Some(ev),
            Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(broadcast::error::TryRecvError::Empty) => {}
            Err(e) => panic!("bus: {e}"),
        }
        if Instant::now() >= end {
            return None;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_agent_status_from_osc_7501() {
    let _serial = serial();
    let rig = Rig::new();
    let (bus, mut rx) = broadcast::channel(EVENT_BUS_CAPACITY);
    let (stop, stop_rx) = watch::channel(false);
    let kernel = rig
        .backend
        .spawn_event_kernel(bus, stop_rx)
        .expect("spawn_event_kernel");
    let _stop = KernelGuard(stop);
    // The kernel's first inventory is a silent baseline: a report it read
    // there would never be announced, and identical resends publish nothing.
    // It ends with `Resynced`, so wait for that before the session exists.
    wait_event(&mut rx, WAIT, &|e| matches!(e, events::MuxEvent::Resynced))
        .expect("the kernel's first inventory never finished");

    let bare = rig.session();
    let (_tab, _p1) = rig.first_pane(&bare);
    // The agent runs in a second pane, which the test closes at the end.
    let pane = rig.new_pane(&bare, SplitDirection::Right);
    let scope = EventScope::new(BackendKind::Rex, bare.clone());
    let status_of = |want: AgentStatus| {
        let scope = scope.clone();
        move |e: &events::MuxEvent| {
            matches!(e, events::MuxEvent::AgentStatusChanged(ev)
                if ev.scope == scope && ev.pane == pane && ev.status == want)
        }
    };

    // A report sent before the kernel watches the pane is missed (the bus is a
    // level, not a log): send it again until it lands. A repeat of an identical
    // report publishes nothing, so resending is harmless.
    let report = |pairs: &str| rig.run(&bare, pane, &osc7501(pairs));
    let await_status =
        |rx: &mut broadcast::Receiver<events::MuxEvent>, pairs: &str, want: AgentStatus| {
            let end = Instant::now() + Duration::from_secs(60);
            loop {
                report(pairs);
                if let Some(ev) = wait_event(rx, Duration::from_secs(2), &status_of(want)) {
                    return ev;
                }
                assert!(Instant::now() < end, "no {want:?} event for the pane");
            }
        };

    let ev = await_status(
        &mut rx,
        "state=working:app=muxr-it-agent",
        AgentStatus::Working,
    );
    println!("working event: {ev:?}");
    let listed = rig.backend.list_agents(&bare).expect("list_agents");
    println!("list_agents: {listed:?}");
    let row = listed
        .iter()
        .find(|a| a.pane == pane)
        .expect("the pane is listed as an agent");
    assert_eq!(row.status, AgentStatus::Working);
    assert_eq!(row.kind, "muxr-it-agent");

    let ev = await_status(
        &mut rx,
        "state=blocked:kind=permission:app=muxr-it-agent",
        AgentStatus::Blocked,
    );
    println!("blocked event: {ev:?}");
    let listed = rig.backend.list_agents(&bare).expect("list_agents");
    let row = listed
        .iter()
        .find(|a| a.pane == pane)
        .expect("the pane is still listed");
    assert_eq!(row.status, AgentStatus::Blocked);

    // Closing the pane delivers PaneClosed for it.
    let ack = rig
        .backend
        .close_pane(&bare, PaneRef::terminal(pane))
        .expect("close_pane");
    assert!(ack.ok, "{ack:?}");
    let closed = {
        let scope = scope.clone();
        move |e: &events::MuxEvent| matches!(e, events::MuxEvent::PaneClosed(c) if c.scope == scope && c.pane == pane)
    };
    let ev = wait_event(&mut rx, WAIT, &closed).expect("PaneClosed for the closed pane");
    println!("closed event: {ev:?}");
    assert!(
        !rig.backend
            .list_agents(&bare)
            .expect("list_agents")
            .iter()
            .any(|a| a.pane == pane),
        "the closed pane is still an agent"
    );

    drop(_stop);
    kernel.join().expect("the event kernel ends cleanly");
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_mouse_modes() {
    let _serial = serial();
    let rig = Rig::new();
    let bare = rig.session();
    let at = rig.first_pane(&bare);

    let mut rw = rig.attach(&bare, (24, 80), false, at);
    rw.pump.seed();

    // The program asks for button reports in SGR form, then echoes whatever
    // reaches it with the escapes made visible.
    let mark = rw.pump.buf.len();
    rw.tx
        .send_input_chars("printf '\\033[?1000h\\033[?1006h'; echo mouse-ready-$((1+1)); cat -v\n")
        .unwrap();
    assert!(
        rw.pump.wait(mark, b"mouse-ready-2"),
        "the program never started"
    );
    rw.pump.quiet(QUIET);

    let mark = rw.pump.buf.len();
    rw.tx.send_mouse(MuxMouseKind::WheelUp, 5, 5).unwrap();
    assert!(
        rw.pump.wait(mark, b"^[[<64;"),
        "no SGR wheel-up report: {:?}",
        plain(&rw.pump.buf[mark..])
    );
    let mark = rw.pump.buf.len();
    rw.tx.send_mouse(MuxMouseKind::WheelDown, 5, 5).unwrap();
    assert!(
        rw.pump.wait(mark, b"^[[<65;"),
        "no SGR wheel-down report: {:?}",
        plain(&rw.pump.buf[mark..])
    );

    // Interrupt, drop the modes, and run the reader again: the wheel now
    // writes nothing to the program. Typed text then flushes the line, so
    // anything the wheel wrote would show with it.
    let mark = rw.pump.buf.len();
    rw.tx.send_input_bytes(vec![0x03]).unwrap();
    assert!(rw.pump.wait(mark, b"^C"), "the interrupt never showed");
    // Let the shell draw its prompt before typing again.
    rw.pump.quiet(QUIET);
    let mark = rw.pump.buf.len();
    rw.tx
        .send_input_chars("printf '\\033[?1000l\\033[?1006l'; echo mouse-off-$((2+2)); cat -v\n")
        .unwrap();
    assert!(
        rw.pump.wait(mark, b"mouse-off-4"),
        "the second run never started: {:?}",
        plain(&rw.pump.buf[mark..])
    );
    rw.pump.quiet(QUIET);
    let mark = rw.pump.buf.len();
    rw.tx.send_mouse(MuxMouseKind::WheelUp, 5, 5).unwrap();
    rw.tx.send_mouse(MuxMouseKind::WheelDown, 5, 5).unwrap();
    rw.tx.send_input_chars("flush-$((7*7))\n").unwrap();
    assert!(
        rw.pump.wait(mark, b"flush-$((7*7))"),
        "the reader never echoed: {:?}",
        plain(&rw.pump.buf[mark..])
    );
    rw.pump.quiet(QUIET);
    let after = &rw.pump.buf[mark..];
    assert!(
        !contains(after, b"^[[<6"),
        "a wheel event reached a program that asked for no mouse: {:?}",
        plain(after)
    );
    rw.tx.send_input_bytes(vec![0x03]).unwrap();
    rw.detach();
}

/// A private tmux server for the multi-backend test; killed and removed on drop.
struct PrivateTmux {
    dir: PathBuf,
    name: String,
}

impl PrivateTmux {
    fn start() -> Self {
        use std::os::unix::fs::DirBuilderExt;
        let tag = random_tag();
        let dir = std::env::temp_dir().join(format!("mxrx-{tag}"));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .unwrap_or_else(|e| panic!("create {}: {e}", dir.display()));
        let me = Self {
            dir,
            name: format!("muxr-it-{tag}"),
        };
        let out = me
            .tmux()
            .args([
                "-f",
                "/dev/null",
                "start-server",
                ";",
                "set-option",
                "-s",
                "exit-empty",
                "off",
                ";",
                "set-option",
                "-g",
                "default-shell",
                "/bin/sh",
            ])
            .output()
            .expect("run tmux");
        assert!(
            out.status.success(),
            "tmux start-server: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        // SAFETY: the calling test holds `SERIAL` for its whole body, so no
        // other test of this binary runs while the environment changes, and
        // no thread this test started reads it: the rex backend's connection
        // threads never touch the environment, and every tmux command is
        // spawned from this thread.
        unsafe {
            std::env::set_var("TMUX_TMPDIR", &me.dir);
            std::env::set_var("MUXRD_TMUX_SOCKET", &me.name);
        }
        me
    }

    fn tmux(&self) -> Command {
        let mut c = Command::new("tmux");
        c.args(["-L", &self.name])
            .env("TMUX_TMPDIR", &self.dir)
            .env_remove("TMUX")
            .env_remove("TMUX_PANE")
            .stdin(Stdio::null());
        c
    }
}

impl Drop for PrivateTmux {
    fn drop(&mut self) {
        let _ = self.tmux().arg("kill-server").output();
        // SAFETY: as in `start`: `drop` runs inside the test that holds
        // `SERIAL`, before its guard is released.
        unsafe {
            std::env::remove_var("TMUX_TMPDIR");
            std::env::remove_var("MUXRD_TMUX_SOCKET");
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_served_with_tmux() {
    let _serial = serial();
    if Command::new("tmux")
        .arg("-V")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| !s.success())
        .unwrap_or(true)
    {
        println!("smoke_served_with_tmux: skipped, tmux is not on PATH");
        return;
    }
    let rig = Rig::new();
    let tmux = PrivateTmux::start();

    // Detection per kind, then the set the way `bin/muxrd.rs` builds it.
    assert_eq!(
        detect_backends(Some(BackendKind::Tmux)).expect("detect tmux"),
        vec![BackendKind::Tmux]
    );
    assert_eq!(
        detect_backends(Some(BackendKind::Rex)).expect("detect rex"),
        vec![BackendKind::Rex]
    );
    let tmux_backend = TmuxBackend::from_env().expect("TmuxBackend::from_env");
    let set = BackendSet::new(vec![
        (
            BackendKind::Tmux,
            Arc::new(tmux_backend) as Arc<dyn MuxBackend>,
        ),
        (
            BackendKind::Rex,
            Arc::clone(&rig.backend) as Arc<dyn MuxBackend>,
        ),
    ]);
    let kinds: Vec<_> = set.kinds().collect();
    assert_eq!(kinds, vec![BackendKind::Tmux, BackendKind::Rex]);

    // A rex id and a tmux id, each made through its own backend.
    let rex_label = Rig::label();
    let rex_bare = rig.session_labelled(&rex_label);
    let rex_id = format!("rex:{rex_bare}");
    let tmux_name = format!("it-{}", random_tag());
    let ack = set
        .get(BackendKind::Tmux)
        .expect("tmux in the set")
        .create_session(&tmux_name, None)
        .expect("tmux create_session");
    assert!(ack.ok, "{ack:?}");
    let tmux_id = format!("tmux:{tmux_name}");
    println!("ids: {rex_id} and {tmux_id}");

    let names = |kind: BackendKind| -> Vec<String> {
        set.get(kind)
            .unwrap()
            .list_sessions()
            .expect("list_sessions")
            .into_iter()
            .map(|(n, _)| n)
            .collect()
    };
    let rex_names = names(BackendKind::Rex);
    let tmux_names = names(BackendKind::Tmux);
    assert!(rex_names.contains(&rex_bare), "{rex_names:?}");
    assert!(tmux_names.contains(&tmux_name), "{tmux_names:?}");
    assert!(
        !tmux_names.contains(&rex_bare),
        "tmux lists the rex session"
    );
    assert!(
        !rex_names.contains(&tmux_name),
        "rex lists the tmux session"
    );

    // Each backend answers for its own id and refuses the other's.
    let rex = set.get(BackendKind::Rex).unwrap();
    let tmux_b = set.get(BackendKind::Tmux).unwrap();
    assert_eq!(rex.query_layout(&rex_bare).unwrap().tabs.len(), 1);
    assert_eq!(tmux_b.query_layout(&tmux_name).unwrap().tabs.len(), 1);
    assert!(rex.query_layout(&tmux_name).is_err());
    assert!(tmux_b.query_layout(&rex_bare).is_err());

    let ack = tmux_b.kill_session(&tmux_name).expect("tmux kill_session");
    assert!(ack.ok, "{ack:?}");
    drop(tmux);
}

// ─── pane streams ───────────────────────────────────────────────────────────────

/// A pane stream read on a thread of its own, every item kept with the time it
/// arrived. Dropping it cancels the stream.
struct PaneFeed {
    rx: mpsc::Receiver<(Instant, PaneStreamItem)>,
    seen: Vec<(Instant, PaneStreamItem)>,
    cancel: Option<tokio::sync::oneshot::Sender<()>>,
    pump: Option<thread::JoinHandle<()>>,
}

impl PaneFeed {
    fn new(mut stream: PaneStream) -> Self {
        let (tx, rx) = mpsc::channel();
        let (cancel, mut cancelled) = tokio::sync::oneshot::channel::<()>();
        let pump = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for the pane stream");
            rt.block_on(async move {
                loop {
                    tokio::select! {
                        _ = &mut cancelled => break,
                        item = stream.recv() => match item {
                            Some(item) => {
                                if tx.send((Instant::now(), item)).is_err() {
                                    break;
                                }
                            }
                            None => break,
                        },
                    }
                }
            });
        });
        Self {
            rx,
            seen: Vec::new(),
            cancel: Some(cancel),
            pump: Some(pump),
        }
    }

    /// Take items until `done` accepts one; its index in `seen`.
    fn until(&mut self, what: &str, done: impl Fn(&PaneStreamItem) -> bool) -> usize {
        let end = Instant::now() + WAIT;
        loop {
            let left = end
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| panic!("timed out after {WAIT:?} waiting for {what}"));
            match self.rx.recv_timeout(left) {
                Ok(entry) => {
                    let accepted = done(&entry.1);
                    self.seen.push(entry);
                    if accepted {
                        return self.seen.len() - 1;
                    }
                }
                Err(RecvTimeoutError::Timeout) => panic!("timed out waiting for {what}"),
                Err(RecvTimeoutError::Disconnected) => panic!("the stream ended before {what}"),
            }
        }
    }

    /// Everything that arrives within `within`.
    fn take_for(&mut self, within: Duration) {
        let end = Instant::now() + within;
        while let Some(left) = end.checked_duration_since(Instant::now()) {
            match self.rx.recv_timeout(left) {
                Ok(entry) => self.seen.push(entry),
                Err(_) => break,
            }
        }
    }

    /// The bytes `pane` rendered since its last seed, the seed included.
    fn screen(&self, pane: u32) -> Vec<u8> {
        let mut out = Vec::new();
        for (_, item) in &self.seen {
            if let PaneStreamItem::Render(r) = item
                && r.pane_id == pane
            {
                if r.seed.is_some() {
                    out.clear();
                }
                out.extend_from_slice(&r.data);
            }
        }
        out
    }
}

impl Drop for PaneFeed {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        if let Some(pump) = self.pump.take() {
            let _ = pump.join();
        }
    }
}

fn is_seed_of(item: &PaneStreamItem, pane: u32) -> bool {
    matches!(item, PaneStreamItem::Render(r) if r.pane_id == pane && r.seed.is_some())
}

/// The size `<tag>=RxC` that `text` prints, if a line holds one.
fn printed_size(text: &str, tag: &str) -> Option<String> {
    let needle = format!("{tag}=");
    text.lines().rev().find_map(|line| {
        let at = line.find(&needle)? + needle.len();
        let size: String = line[at..]
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == 'x')
            .collect();
        let (rows, cols) = size.split_once('x')?;
        (!rows.is_empty() && !cols.is_empty()).then_some(size)
    })
}

/// The terminal size `stty` reports in the attach's pane, as `RxC`.
fn stty_size(attach: &mut Attach, tag: &str) -> String {
    let mark = attach.pump.buf.len();
    attach
        .tx
        .send_input_chars(&format!("echo {tag}=$(stty size | tr ' ' x)\n"))
        .unwrap();
    assert!(
        attach
            .pump
            .until(WAIT, mark, |b| printed_size(&plain(b), tag).is_some()),
        "stty size did not print"
    );
    printed_size(&plain(&attach.pump.buf[mark..]), tag).unwrap()
}

/// Pane streams on a live server: a window of three blocks, muxrd's own
/// read-write attach on one, a stream excluding it. Unfocused blocks render,
/// the owner is neither evicted nor resized, a hand-over swaps the mirror, a
/// flooding block stays within the byte budget, and a closed block is `Gone`
/// and then gone from the layout.
#[test]
#[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
fn smoke_pane_streams_mirror_a_window() {
    let _serial = serial();
    let rig = Rig::new();
    assert!(rig.backend.supports_pane_streams());
    let bare = rig.session();
    let (tab, p1) = rig.first_pane(&bare);
    let p2 = rig.new_pane(&bare, SplitDirection::Right);
    let p3 = rig.new_pane(&bare, SplitDirection::Down);

    // muxrd's own attach owns p1 at 30x100.
    let mut owner = rig.attach(&bare, (30, 100), false, (tab, p1));
    owner.pump.seed();
    assert_eq!(stty_size(&mut owner, "before"), "30x100");
    assert_eq!(owner.tx.attached_pane(), Some(PaneRef::terminal(p1)));

    // The stream follows the owner: p1 is listed but never mirrored.
    let (moves, pane) = watch::channel(owner.tx.attached_pane());
    let opened = Instant::now();
    let stream = rig
        .backend
        .watch_panes(PaneStreamRequest {
            session: bare.clone(),
            tab: PaneStreamTab::FollowAttach,
            max_panes: 8,
            exclude: Some(ExcludedAttach { pane }),
            read_only: false,
        })
        .expect("watch_panes");
    let open_ms = opened.elapsed().as_millis();
    let mut feed = PaneFeed::new(stream);
    let first = feed.until("the first layout", |_| true);
    let PaneStreamItem::Layout(layout) = &feed.seen[first].1 else {
        panic!("the first item is not a layout: {:?}", feed.seen[first].1)
    };
    let mut listed: Vec<u32> = layout.panes.iter().map(|p| p.id).collect();
    listed.sort_unstable();
    let mut want = vec![p1, p2, p3];
    want.sort_unstable();
    assert_eq!(listed, want, "{layout:?}");
    assert_eq!(layout.tab_id, tab);
    assert!(layout.unmirrored_pane_ids.is_empty());
    println!(
        "opened in {open_ms} ms; layout area {:?}, panes {:?}",
        layout.area,
        layout
            .panes
            .iter()
            .map(|p| (p.id, p.x, p.y, p.cols, p.rows))
            .collect::<Vec<_>>()
    );
    feed.until("p2's seed", |i| is_seed_of(i, p2));
    feed.until("p3's seed", |i| is_seed_of(i, p3));

    // Output of an unfocused block arrives on its render.
    rig.run(&bare, p2, "echo mirror-two-$((6*7))");
    let end = Instant::now() + WAIT;
    while !contains(&feed.screen(p2), b"mirror-two-42") {
        assert!(Instant::now() < end, "p2's output never reached its render");
        feed.take_for(Duration::from_millis(100));
    }
    // The owner is neither evicted nor resized, and its block never rendered.
    assert_eq!(stty_size(&mut owner, "during"), "30x100");
    assert!(owner.pump.exits.is_empty(), "exits: {:?}", owner.pump.exits);
    assert!(
        !feed
            .seen
            .iter()
            .any(|(_, i)| matches!(i, PaneStreamItem::Render(r) if r.pane_id == p1)),
        "the excluded pane was mirrored"
    );

    // A flood in p3 is held to the budget, one seed per window.
    let budget = PANE_STREAM_BYTE_BUDGET;
    let window = PANE_STREAM_BUDGET_WINDOW;
    rig.run(&bare, p3, "yes");
    let flood_from = feed.seen.len();
    let flooding = Instant::now();
    feed.take_for(Duration::from_secs(4));
    let ack = rig
        .backend
        .write_to_pane(&bare, PaneRef::terminal(p3), b"\x03".to_vec())
        .expect("write_to_pane");
    assert!(ack.ok, "{ack:?}");
    feed.take_for(window * 2);
    let flood_for = flooding.elapsed();
    let (mut increments, mut seeds, mut biggest_second) = (0usize, 0usize, 0usize);
    let mut per_second: HashMap<u64, usize> = HashMap::new();
    for (at, item) in &feed.seen[flood_from..] {
        if let PaneStreamItem::Render(r) = item
            && r.pane_id == p3
        {
            if r.seed.is_some() {
                seeds += 1;
            } else {
                increments += r.data.len();
                *per_second
                    .entry(at.duration_since(flooding).as_secs())
                    .or_default() += r.data.len();
            }
        }
    }
    for bytes in per_second.values() {
        biggest_second = biggest_second.max(*bytes);
    }
    let windows = (flood_for.as_millis() / window.as_millis()) as usize + 2;
    println!(
        "flood: `yes` in p3 for {flood_for:?}: {increments} increment bytes \
         ({biggest_second} in the busiest second) and {seeds} seed(s) over {windows} \
         budget windows of {budget} bytes"
    );
    assert!(
        increments <= budget * windows,
        "the flood passed the budget"
    );
    assert!(
        biggest_second <= 2 * budget,
        "a second carried {biggest_second} bytes"
    );
    assert!(seeds >= 2, "an over-budget pane is reseeded each window");
    assert!(
        seeds <= windows + 1,
        "more than one seed per window: {seeds}"
    );
    // The owner kept working through the flood.
    assert_eq!(stty_size(&mut owner, "flood"), "30x100");

    // Hand-over: the owner moves to p2; p2's mirror goes, p1's comes. The
    // focus move itself is a layout change, taken before the move is
    // published (the relay publishes after the control is routed).
    owner.tx.focus_pane(PaneRef::terminal(p2)).unwrap();
    let now_at = owner.tx.attached_pane();
    assert_eq!(now_at, Some(PaneRef::terminal(p2)));
    feed.take_for(Duration::from_millis(500));
    let moved = feed.seen.len();
    moves.send(now_at).unwrap();
    let seeded = feed.until("p1's seed after the hand-over", |i| is_seed_of(i, p1));
    let swap = &feed.seen[moved..=seeded];
    let gone = swap
        .iter()
        .position(|(_, i)| matches!(i, PaneStreamItem::Gone { pane_id } if *pane_id == p2))
        .expect("p2 left the mirror set");
    let relaid = swap[gone..]
        .iter()
        .position(|(_, i)| matches!(i, PaneStreamItem::Layout(_)))
        .expect("a layout after the Gone announced the swap");
    assert!(
        !swap[gone..]
            .iter()
            .any(|(_, i)| matches!(i, PaneStreamItem::Render(r) if r.pane_id == p2)),
        "p2 rendered after its Gone"
    );
    let _ = relaid;
    println!(
        "hand-over: p1 seeded {:?} after the move was published",
        feed.seen[seeded].0.duration_since(feed.seen[moved].0)
    );
    assert!(owner.pump.exits.is_empty(), "exits: {:?}", owner.pump.exits);

    // A closed block is Gone, then the layout loses it.
    let ack = rig
        .backend
        .close_pane(&bare, PaneRef::terminal(p3))
        .unwrap();
    assert!(ack.ok, "{ack:?}");
    let from = feed.seen.len();
    let relaid = feed.until(
        "a layout without p3",
        |i| matches!(i, PaneStreamItem::Layout(l) if !l.panes.iter().any(|p| p.id == p3)),
    );
    assert!(
        feed.seen[from..relaid]
            .iter()
            .any(|(_, i)| matches!(i, PaneStreamItem::Gone { pane_id } if *pane_id == p3)),
        "p3 was not Gone before the layout"
    );
    assert!(
        !feed
            .seen
            .iter()
            .any(|(_, i)| matches!(i, PaneStreamItem::Failed(_))),
        "the stream failed"
    );

    drop(feed);
    owner.detach();
}
