//! herdr integration smoke-test (P2.05).
//!
//! All tests here are `#[ignore]`-gated so `cargo test -p muxrd` stays green
//! without a live herdr instance.  Run them against a real herdr:
//!
//! ```text
//! # 1.  Start herdr (user-installed binary, unmodified).
//! #     herdr defaults to $HOME/.config/herdr/herdr.sock; or set HERDR_SOCKET_PATH:
//! herdr &
//!
//! # 2.  Point muxrd at it and run the ignored tests:
//! HERDR_SOCKET_PATH=/path/to/herdr.sock \
//!   cargo test -p muxrd --test herdr_integration -- --ignored
//! ```
//!
//! ## What each test exercises
//!
//! | test | exercises |
//! |------|-----------|
//! | `smoke_list_sessions`         | `HerdrBackend::list_sessions()` — JSON-API workspace list |
//! | `smoke_discovers_wire_protocol` | protocol discovery via `ping` (regression: herdr 0.7.2+) |
//! | `smoke_create_query_kill`     | `create_session` / `query_layout` / `kill_session` round-trip |
//! | `smoke_open_attach_render_input` | `open_attach` → read `Render` frames → send input → teardown |
//! | `smoke_space_scoped_layout_is_a_read_only_peek` | `query_layout_for_space` on a NON-focused workspace — right tree, no focus moved |
//! | `smoke_read_only_attach_observes_without_taking_ownership` | a read-only attach renders but never evicts the terminal's owner; a read-write one does |
//! | `smoke_observer_repoints_across_tabs_and_panes` | `go_to_tab` / `focus_pane` on a read-only attach — the re-point works in observe mode |
//! | `smoke_observer_resize_never_resizes_the_pane` | an observer's `Resize` is accepted and leaves the pane at the owner's size |
//! | `smoke_observer_wheel_scroll_does_not_reach_the_pane` | herdr drops an observer's wheel — read-only scroll is a no-op on this backend |
//! | `smoke_write_to_pane_reaches_a_non_focused_pane` | `write_to_pane` (`pane.send_text`) lands raw text in a NON-focused pane and leaves the focused pane unchanged (text only: non-UTF-8 is refused) |
//! | `smoke_pane_text_reads_a_non_focused_pane` | `pane_text` (`pane.read`, source `visible`) returns text printed in a NON-focused pane and leaves the focused pane unchanged |
//! | `smoke_list_agents_reports_a_reported_agent_pane` | `list_agents` + the `AgentMark` on `query_layout_for_space` agree on a pane herdr was told hosts an agent (herdr 0.9.0 and 0.9.5) |
//! | `smoke_relay_new_pane_lands_in_the_relays_space_and_keeps_daemon_focus` | `MuxSender::new_pane` on a relay attached in a NON-focused space: the pane lands there, the stream follows, the daemon's focus stays |
//! | `smoke_relay_new_tab_lands_in_the_relays_space_and_keeps_daemon_focus` | `MuxSender::new_tab`, same shape |
//! | `smoke_relay_create_space_switches_the_relay_and_keeps_daemon_focus` | `MuxSender::create_space`: a new space, the relay switched to it, the daemon's focus unchanged |
//! | `smoke_pane_streams_mirror_the_other_panes_of_a_tab` | `watch_panes` beside a read-write attach on a three-pane tab: one observer per other pane at its own grid, bytes from an unfocused pane, a full-width line uncropped, a closed pane gone then out of the layout, and no pane resized and no focus moved |
//!
//! The four observe-mode tests attach to the SAME workspace, so run them serially
//! (`-- --ignored --test-threads=1`): concurrent attaches take each other over by
//! design and would make the ownership assertions meaningless. They also need
//! herdr 0.9.0 or newer (`ObserveTerminal` is protocol 22's tag 7) and the herdr
//! CLI (`HERDR_BIN`, default `herdr` on `PATH`) for the server-side probes.
//!
//! ## Licence and attribution note
//!
//! These tests drive herdr solely through its public Unix-domain sockets (the
//! JSON-API control socket and the binary wire relay socket).  herdr runs as a
//! separate, unmodified, user-installed binary and no herdr source is linked.
//!
//! The message layouts they exercise live in `muxrd`'s
//! `multiplexer::herdr::wire`, which is **derived from herdr v0.9.0's
//! `src/protocol/wire.rs` (Apache-2.0) and modified**; this file is derived from
//! the same source to the extent that it pins that protocol's version floor.
//! Attribution is retained per Apache-2.0 §4, with the repository-level notice in
//! `THIRD-PARTY-NOTICES.md`.  (herdr relicensed from AGPL-3.0-or-later at v0.8.0;
//! nothing here is AGPL.)

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use muxrd::multiplexer::{
    AgentSummary, CreateOutcome, CreatedView, ExcludedAttach, HerdrBackend, MuxBackend, MuxEvent,
    MuxMouseKind, MuxReceiver, MuxSender, MuxServerMsg, PaneGrid, PaneRef, PaneStream,
    PaneStreamItem, PaneStreamRequest, PaneStreamTab, ResumeTarget,
};

// ─── helpers ──────────────────────────────────────────────────────────────────

/// A relay-routed create the connection must have followed: the smoke tests
/// treat a `CreatedNotAttached` (created, but the re-point failed) as a failure.
trait Followed {
    fn followed(self) -> CreatedView;
}

impl Followed for CreateOutcome {
    fn followed(self) -> CreatedView {
        match self {
            CreateOutcome::Attached(view) => view,
            CreateOutcome::CreatedNotAttached { view, cause } => {
                panic!("created {view:?} but the relay could not follow it: {cause}")
            }
        }
    }
}

/// Construct a `HerdrBackend` from the process environment.
///
/// Panics with an actionable message when `HERDR_SOCKET_PATH` is not set
/// *and* the XDG default does not exist — so test failures are diagnosed
/// immediately rather than producing a confusing socket-connect error.
fn backend() -> HerdrBackend {
    HerdrBackend::from_env()
}

/// A unique session name for tests that create a workspace.
///
/// `subsec_millis()` wraps every 1000 ms, so two creations within the same second
/// could collide; combine the full epoch-millis with a process-wide atomic counter
/// so every call is distinct regardless of timing.
fn test_session_name() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    format!("muxrd-smoke-{millis}-{seq}")
}

/// The bare-name sentinel muxrd collapses the whole herdr daemon onto
/// (`multiplexer::herdr::backend::HERDR_SESSION`, crate-private).
const HERDR_SESSION: &str = "herdr";

/// How long the observe-mode tests give herdr to apply a resize or a re-point
/// before probing it. herdr applies these on its render pass, so the probe has to
/// come after one; 1.5 s is the same settle the resize-lock e2e test uses.
const SETTLE: Duration = Duration::from_millis(1500);

/// How long a frame/teardown wait may take before the assertion fails.
const WAIT: Duration = Duration::from_secs(4);

/// A marker unique to this process and call, for the input-containment probes.
fn marker(tag: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("muxrd_{tag}_{}_{seq}", std::process::id())
}

// ─── herdr's own view, for the server-side assertions ─────────────────────────
//
// The observe-mode tests need to know what herdr itself thinks: which pane is
// focused, how many rows its pty has, and what text it holds. None of that is on
// `MuxBackend` (`query_session_size` reports the tab's layout AREA, which is
// herdr's view geometry and does not follow a direct attach's size), so these
// probes go through herdr's own CLI — another client of the same public socket,
// never a second implementation of its protocol.

/// The herdr CLI to probe with: `HERDR_BIN`, else `herdr` on `PATH`. It inherits
/// this process's `HERDR_SOCKET_PATH`, so it always talks to the same instance
/// the backend under test does.
fn herdr_bin() -> String {
    std::env::var("HERDR_BIN").unwrap_or_else(|_| "herdr".to_string())
}

/// Run the herdr CLI and return its stdout, panicking with the whole output on a
/// non-zero exit — a silent probe failure would turn into a misleading assertion.
fn herdr_cli(args: &[&str]) -> String {
    let bin = herdr_bin();
    let out = std::process::Command::new(&bin)
        .args(args)
        .output()
        .unwrap_or_else(|e| {
            panic!("could not run the herdr CLI ({bin} {args:?}): {e} — set HERDR_BIN")
        });
    assert!(
        out.status.success(),
        "herdr CLI failed ({bin} {args:?}): status={:?} stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// `(pane_id, viewport_rows)` of herdr's focused pane — the pane muxrd's attach
/// lands on, and `viewport_rows` is herdr's own report of that pane's pty rows.
fn focused_pane() -> (String, u64) {
    let raw = herdr_cli(&["pane", "list"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane list is not JSON: {e}\n{raw}"));
    let panes = parsed["result"]["panes"]
        .as_array()
        .unwrap_or_else(|| panic!("no panes array in herdr pane list:\n{raw}"));
    let pane = panes
        .iter()
        .find(|p| p["focused"].as_bool() == Some(true))
        .or_else(|| panes.first())
        .unwrap_or_else(|| panic!("herdr reports no panes at all:\n{raw}"));
    let id = pane["pane_id"]
        .as_str()
        .unwrap_or_else(|| panic!("pane without a pane_id:\n{raw}"))
        .to_string();
    let rows = pane["scroll"]["viewport_rows"]
        .as_u64()
        .unwrap_or_else(|| panic!("pane {id} reports no scroll.viewport_rows:\n{raw}"));
    (id, rows)
}

/// Every pane's `(pane_id, viewport_rows)`, for the tests that must prove a pane
/// they navigated AWAY from was left alone.
fn all_pane_rows() -> Vec<(String, u64)> {
    let raw = herdr_cli(&["pane", "list"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane list is not JSON: {e}\n{raw}"));
    parsed["result"]["panes"]
        .as_array()
        .unwrap_or_else(|| panic!("no panes array in herdr pane list:\n{raw}"))
        .iter()
        .map(|p| {
            (
                p["pane_id"].as_str().unwrap_or_default().to_string(),
                p["scroll"]["viewport_rows"].as_u64().unwrap_or_default(),
            )
        })
        .collect()
}

/// herdr's own text snapshot of one pane — how the input-containment probes tell
/// whether a keystroke actually reached the pty.
fn pane_text(pane_id: &str) -> String {
    herdr_cli(&["pane", "read", pane_id])
}

/// One pane's `(offset_from_bottom, max_offset_from_bottom)` — herdr's own report
/// of where its viewport sits in the scrollback, for the wheel-scroll probe.
fn pane_scroll(pane_id: &str) -> (u64, u64) {
    let raw = herdr_cli(&["pane", "list"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane list is not JSON: {e}\n{raw}"));
    let pane = parsed["result"]["panes"]
        .as_array()
        .unwrap_or_else(|| panic!("no panes array in herdr pane list:\n{raw}"))
        .iter()
        .find(|p| p["pane_id"].as_str() == Some(pane_id))
        .unwrap_or_else(|| panic!("pane {pane_id} is gone:\n{raw}"));
    (
        pane["scroll"]["offset_from_bottom"].as_u64().unwrap_or(0),
        pane["scroll"]["max_offset_from_bottom"]
            .as_u64()
            .unwrap_or(0),
    )
}

// ─── stream probe ─────────────────────────────────────────────────────────────

/// A drained attach stream: counts `Render` frames and notices the stream ending.
///
/// The receiver half blocks in `recv()`, so it has to be drained on its own
/// thread for the test to assert anything about it — and draining also keeps the
/// wire socket from backing up, exactly as the relay's reader thread does.
struct StreamProbe {
    frames: Arc<AtomicU64>,
    ended: Arc<AtomicBool>,
    exit_reason: Arc<std::sync::Mutex<Option<String>>>,
}

impl StreamProbe {
    fn start(mut receiver: Box<dyn MuxReceiver>, label: &'static str) -> Self {
        let frames = Arc::new(AtomicU64::new(0));
        let ended = Arc::new(AtomicBool::new(false));
        let exit_reason = Arc::new(std::sync::Mutex::new(None));
        let (f, e, r) = (
            Arc::clone(&frames),
            Arc::clone(&ended),
            Arc::clone(&exit_reason),
        );
        std::thread::spawn(move || {
            while let Some(msg) = receiver.recv() {
                match msg {
                    MuxServerMsg::Render(_) => {
                        f.fetch_add(1, Ordering::Relaxed);
                    }
                    MuxServerMsg::Event(MuxEvent::Exit { reason }) => {
                        println!("[observe] {label} stream exit: {reason:?}");
                        *r.lock().unwrap() = Some(reason);
                        break;
                    }
                    _ => {}
                }
            }
            e.store(true, Ordering::SeqCst);
        });
        Self {
            frames,
            ended,
            exit_reason,
        }
    }

    fn frames(&self) -> u64 {
        self.frames.load(Ordering::Relaxed)
    }

    fn ended(&self) -> bool {
        self.ended.load(Ordering::SeqCst) || self.exit_reason.lock().unwrap().is_some()
    }

    /// Wait until more than `mark` frames have arrived; `false` on timeout.
    fn frames_grow_past(&self, mark: u64) -> bool {
        let deadline = std::time::Instant::now() + WAIT;
        while std::time::Instant::now() < deadline {
            if self.frames() > mark {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    }

    /// Wait for the stream to end; `false` if it is still alive after `WAIT`.
    fn ends(&self) -> bool {
        let deadline = std::time::Instant::now() + WAIT;
        while std::time::Instant::now() < deadline {
            if self.ended() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    }
}

// ─── smoke_list_sessions ──────────────────────────────────────────────────────

/// Verify `list_sessions()` returns without error against a live herdr.
///
/// Does NOT assert on a specific workspace list (the operator's herdr may have
/// zero or many); just confirms the JSON-API round-trip succeeds.
///
/// # Run
/// ```text
/// HERDR_SOCKET_PATH=/path/to/herdr.sock \
///   cargo test -p muxrd --test herdr_integration smoke_list_sessions -- --ignored
/// ```
#[test]
#[ignore = "requires a live herdr instance (set HERDR_SOCKET_PATH)"]
fn smoke_list_sessions() {
    let b = backend();
    let sessions = b
        .list_sessions()
        .expect("list_sessions() failed against live herdr");
    println!(
        "[herdr smoke] list_sessions → {} workspace(s)",
        sessions.len()
    );
    for (name, age) in &sessions {
        println!("  workspace: {name:?}  age: {age:?}");
    }
}

// ─── smoke_discovers_wire_protocol ────────────────────────────────────────────

/// Verify muxrd **discovers** the connected herdr's wire protocol instead of
/// assuming one.
///
/// This is the regression guard for the herdr-0.7.2+ outage: muxrd hard-coded
/// protocol 14 while herdr shipped 16 (v0.7.2) then 17 (v0.7.5), and herdr enforces
/// strict equality on the handshake — rejecting clients that are older *or* newer —
/// so every `AttachTerminal` failed. `backend_version()` reports the negotiated
/// value, so a live server must yield a real protocol number here, never the
/// "unknown" fallback and never a constant.
///
/// The floor asserted below is muxrd's `HERDR_MIN_PROTOCOL` — 22, shipped by herdr
/// v0.9.0 — because the wire mirror carries exactly that one layout with no
/// compatibility branch: protocol 22 renamed and retyped the handshake and deleted a
/// server variant, so an older server is not a supported peer.
///
/// # Run
/// ```text
/// HERDR_SOCKET_PATH=/path/to/herdr.sock \
///   cargo test -p muxrd --test herdr_integration smoke_discovers_wire_protocol -- --ignored
/// ```
#[test]
#[ignore = "requires a live herdr instance (set HERDR_SOCKET_PATH)"]
fn smoke_discovers_wire_protocol() {
    let b = backend();
    let version = b.backend_version();
    println!("[herdr smoke] backend_version → {version}");

    assert_ne!(
        version, "herdr-wire-unknown",
        "protocol discovery failed against a live herdr — `ping` did not return a protocol"
    );
    assert!(
        version.starts_with("herdr-"),
        "unexpected backend_version format: {version}"
    );

    // The reported protocol must be a real number the server told us, and at least
    // the protocol muxrd's wire mirror is written against (`HERDR_MIN_PROTOCOL`).
    let protocol: u32 = version
        .rsplit("-wire-v")
        .next()
        .and_then(|p| p.parse().ok())
        .unwrap_or_else(|| panic!("no parseable wire protocol in {version:?}"));
    assert!(
        protocol >= 22,
        "discovered protocol {protocol} is older than the protocol muxrd mirrors (22, \
         herdr v0.9.0) — upgrade herdr"
    );
}

// ─── smoke_create_query_kill ──────────────────────────────────────────────────

/// Create a workspace, query its layout, then kill it.
///
/// Exercises the full JSON-API control round-trip:
/// `create_session` → `query_layout` → `kill_session`.
///
/// # Run
/// ```text
/// HERDR_SOCKET_PATH=/path/to/herdr.sock \
///   cargo test -p muxrd --test herdr_integration smoke_create_query_kill -- --ignored
/// ```
#[test]
#[ignore = "requires a live herdr instance (set HERDR_SOCKET_PATH); creates + destroys a workspace"]
fn smoke_create_query_kill() {
    let b = backend();
    let name = test_session_name();

    // Create.
    let ack = b
        .create_session(&name, None)
        .expect("create_session() failed");
    assert!(ack.ok, "create_session returned ok:false — {ack:?}");
    println!("[herdr smoke] created workspace {name:?}  ack={ack:?}");

    // Give herdr a moment to settle (workspace may not be immediately queryable).
    std::thread::sleep(Duration::from_millis(200));

    // Verify it appears in the session list.
    let sessions = b
        .list_sessions()
        .expect("list_sessions() failed after create");
    let found = sessions.iter().any(|(n, _)| n == &name);
    assert!(
        found,
        "workspace {name:?} not found in list after create: {sessions:?}"
    );

    // Query layout.
    let layout = b
        .query_layout(&name)
        .expect("query_layout() failed for newly created workspace");
    let total_panes: usize = layout.tabs.iter().map(|t| t.panes.len()).sum();
    println!(
        "[herdr smoke] layout tabs={} panes={}",
        layout.tabs.len(),
        total_panes,
    );

    // Kill.
    b.kill_session(&name).expect("kill_session() failed");
    println!("[herdr smoke] workspace {name:?} killed");

    // Confirm it is gone.
    std::thread::sleep(Duration::from_millis(100));
    let after = b
        .list_sessions()
        .expect("list_sessions() failed after kill");
    let still_present = after.iter().any(|(n, _)| n == &name);
    assert!(
        !still_present,
        "workspace {name:?} still listed after kill: {after:?}"
    );
}

// ─── smoke_open_attach_render_input ───────────────────────────────────────────

/// `open_attach` the focused pane of an existing workspace, read a few
/// `MuxServerMsg::Render` frames, send a test string, and tear down cleanly.
///
/// Requires at least one workspace to be present in herdr (create one manually
/// before running, or run `smoke_create_query_kill` first to prove creation works
/// then let a session linger).  The test selects the first listed workspace.
///
/// # Run
/// ```text
/// HERDR_SOCKET_PATH=/path/to/herdr.sock \
///   cargo test -p muxrd --test herdr_integration smoke_open_attach_render_input -- --ignored
/// ```
#[test]
#[ignore = "requires a live herdr instance with at least one workspace (set HERDR_SOCKET_PATH)"]
fn smoke_open_attach_render_input() {
    let b = backend();

    // Pick the first available workspace.
    let sessions = b.list_sessions().expect("list_sessions() failed");
    assert!(
        !sessions.is_empty(),
        "no workspaces found in herdr — create one before running this test"
    );
    let (session_name, _) = &sessions[0];
    println!("[herdr smoke] attaching to workspace {session_name:?}");

    // Open attach (24 rows × 80 cols, read-write).
    let handle = b
        .open_attach(session_name, 24, 80, false)
        .expect("open_attach() failed");
    println!(
        "[herdr smoke] attach open — session={:?}",
        handle.session_name
    );

    // Split into sender + receiver.
    let (mut sender, mut receiver) = handle.split();

    // Read up to 5 Render frames (or until EOF / 3-second wall clock).
    //
    // We move the receiver to a background thread so the wall-clock timeout
    // can be enforced on the main thread without blocking it indefinitely.
    let (frame_tx, frame_rx) = std::sync::mpsc::channel::<MuxServerMsg>();
    std::thread::spawn(move || {
        while let Some(msg) = receiver.recv() {
            let _ = frame_tx.send(msg);
        }
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    let mut render_count = 0usize;
    while render_count < 5 && std::time::Instant::now() < deadline {
        match frame_rx.recv_timeout(Duration::from_millis(500)) {
            Ok(MuxServerMsg::Render(bytes)) => {
                render_count += 1;
                println!(
                    "[herdr smoke] Render frame #{render_count}: {} bytes",
                    bytes.len()
                );
            }
            Ok(other) => {
                println!("[herdr smoke] non-Render frame: {other:?}");
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                println!("[herdr smoke] recv timeout after {render_count} Render frames");
                break;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                println!("[herdr smoke] receiver thread finished");
                break;
            }
        }
    }

    assert!(
        render_count > 0,
        "expected at least one Render frame from herdr attach; got none"
    );

    // Send some input.
    sender
        .send_input_chars("echo herdr-smoke-ok\r")
        .expect("send_input_chars() failed");
    println!("[herdr smoke] sent test input");

    // Clean teardown.
    sender.send_client_exited().ok();
    println!("[herdr smoke] client exited; test complete");
}

// ─── smoke_space_scoped_layout_is_a_read_only_peek ────────────────────────────

/// Read a **non-focused** workspace's layout by explicit space id and prove the
/// call is a pure read.
///
/// This is the daemon half of the terminal side-sheet tree: a client names a space
/// it is not currently viewing and gets that space's tabs/panes back — while
/// neither its own connection nor any co-attached desktop client is yanked to it.
///
/// Asserts both halves of the contract:
/// 1. the returned tree belongs to the **peeked** workspace (its tab ids are
///    disjoint from the session's own active-or-first workspace),
/// 2. the daemon's focused workspace is **unchanged** after the call — and
///    `space_id = None` still answers exactly like `query_layout` (back-compat).
///
/// # Harness (two workspaces, one of them not focused)
/// ```text
/// herdr workspace create        # so the daemon has ≥ 2 workspaces
/// HERDR_SOCKET_PATH=/path/to/herdr.sock \
///   cargo test -p muxrd --test herdr_integration \
///     smoke_space_scoped_layout_is_a_read_only_peek -- --ignored --nocapture
/// ```
#[test]
#[ignore = "requires a live herdr instance with at least TWO workspaces (set HERDR_SOCKET_PATH)"]
fn smoke_space_scoped_layout_is_a_read_only_peek() {
    // The bare-name sentinel muxrd collapses the whole herdr daemon onto
    // (`multiplexer::herdr::backend::HERDR_SESSION`, crate-private).
    const HERDR_SESSION: &str = "herdr";

    let b = backend();

    let before = b.list_spaces(HERDR_SESSION).expect("list_spaces() failed");
    assert!(
        before.len() >= 2,
        "this test needs ≥2 herdr workspaces (found {}) — create one before running",
        before.len()
    );
    let focused_before = before
        .iter()
        .find(|s| s.active)
        .map(|s| s.id.clone())
        .expect("herdr must report a focused workspace");
    let target = before
        .iter()
        .find(|s| !s.active)
        .expect("this test needs a NON-focused workspace to peek at");
    println!(
        "[herdr smoke] focused={focused_before:?}  peeking at {:?} ({:?})",
        target.id, target.name
    );

    // Baseline: the session's own (active-or-first) workspace layout.
    let own = b
        .query_layout(HERDR_SESSION)
        .expect("query_layout() failed");
    let own_tabs: Vec<u64> = own.tabs.iter().map(|t| t.tab_id).collect();

    // (a) The peek returns the TARGET workspace's tree.
    let scoped = b
        .query_layout_for_space(HERDR_SESSION, Some(&target.id))
        .expect("query_layout_for_space() failed for a non-focused workspace");
    let scoped_tabs: Vec<u64> = scoped.tabs.iter().map(|t| t.tab_id).collect();
    println!("[herdr smoke] own tabs={own_tabs:?}  peeked tabs={scoped_tabs:?}");
    assert!(
        !scoped.tabs.is_empty(),
        "the peeked workspace must report at least one tab"
    );
    assert!(
        scoped.tabs.iter().any(|t| !t.panes.is_empty()),
        "the peeked workspace must report at least one pane"
    );
    assert!(
        scoped_tabs.iter().all(|id| !own_tabs.contains(id)),
        "tabs must come from the PEEKED workspace, not the focused one \
         (own={own_tabs:?}, peeked={scoped_tabs:?})"
    );

    // (b) Nothing moved: the daemon's focused workspace is untouched.
    let after = b
        .list_spaces(HERDR_SESSION)
        .expect("list_spaces() failed after the peek");
    assert_eq!(
        after.iter().find(|s| s.active).map(|s| s.id.as_str()),
        Some(focused_before.as_str()),
        "a space-scoped layout read must NOT move the daemon's focused workspace"
    );

    // Back-compat: no explicit space → identical to `query_layout`.
    let none_tabs: Vec<u64> = b
        .query_layout_for_space(HERDR_SESSION, None)
        .expect("query_layout_for_space(None) failed")
        .tabs
        .iter()
        .map(|t| t.tab_id)
        .collect();
    assert_eq!(
        none_tabs, own_tabs,
        "space_id=None must be byte-identical to the ordinary query_layout() path"
    );
    println!("[herdr smoke] PASS — peeked a non-focused workspace, focus unchanged");
}

// ─── smoke_switch_restores_pane_sizes (resize-lock leak regression) ───────────

/// End-to-end regression for the herdr `direct_attach_resize_locks` leak
/// (workflow/plans/bug/herdr-pane-resize-leak/): a small muxrd attach that
/// navigates across tabs must leave every pane it LEAVES restored to the
/// desktop layout size — at switch time, not merely at detach — and after
/// teardown ALL panes must be back at desktop size.
///
/// Drives the REAL release-then-reconnect paths: `open_attach` (20×40) →
/// `MuxSender::go_to_tab` across every tab → teardown. Pane PTY sizes are
/// measured via `stty -F /dev/pts/N size` on the pane shells (children of the
/// herdr session server, in spawn order == tab order).
///
/// # Harness (isolated herdr session + REQUIRED attached desktop client)
/// ```text
/// tmux new-session -d -s e2e-desk -x 200 -y 50 'herdr --session muxrd-e2e'
/// herdr --session muxrd-e2e tab create && herdr --session muxrd-e2e tab create
/// HERDR_SOCKET_PATH=$HOME/.config/herdr/sessions/muxrd-e2e/herdr.sock \
/// HERDR_E2E_SERVER_PID=<pid of that session's `herdr server`> \
///   cargo test -p muxrd --test herdr_integration smoke_switch_restores_pane_sizes -- --ignored --nocapture
/// ```
/// The desktop client must stay attached: herdr re-imposes layout sizes during
/// its render/layout pass, which only runs while a full client is connected.
#[test]
#[ignore = "requires a live herdr session with an attached desktop client (set HERDR_SOCKET_PATH + HERDR_E2E_SERVER_PID)"]
fn smoke_switch_restores_pane_sizes() {
    const SMALL: (u16, u16) = (20, 40); // rows, cols

    let server_pid: u32 = std::env::var("HERDR_E2E_SERVER_PID")
        .expect("set HERDR_E2E_SERVER_PID to the herdr session server pid")
        .trim()
        .parse()
        .expect("HERDR_E2E_SERVER_PID must be a pid");

    /// `(rows, cols)` of every pane shell PTY under the session server, in
    /// spawn (pid) order — one shell per pane, one pane per tab in the harness.
    fn pane_sizes(server_pid: u32) -> Vec<(u16, u16)> {
        let out = std::process::Command::new("ps")
            .args(["--ppid", &server_pid.to_string(), "-o", "pid="])
            .output()
            .expect("ps failed");
        let mut pids: Vec<u32> = String::from_utf8_lossy(&out.stdout)
            .split_whitespace()
            .filter_map(|p| p.parse().ok())
            .collect();
        pids.sort_unstable();
        pids.iter()
            .map(|pid| {
                let pts =
                    std::fs::read_link(format!("/proc/{pid}/fd/0")).expect("readlink pane pty");
                let out = std::process::Command::new("stty")
                    .args(["-F", pts.to_str().unwrap(), "size"])
                    .output()
                    .expect("stty failed");
                let s = String::from_utf8_lossy(&out.stdout);
                let mut it = s.split_whitespace().filter_map(|n| n.parse().ok());
                (it.next().expect("rows"), it.next().expect("cols"))
            })
            .collect()
    }

    let b = backend();
    let sessions = b.list_sessions().expect("list_sessions() failed");
    assert!(!sessions.is_empty(), "harness session not found");
    let (session_name, _) = &sessions[0];

    let baseline = pane_sizes(server_pid);
    assert!(
        baseline.len() >= 3,
        "harness must create ≥3 tabs (one pane each); found {} pane shell(s)",
        baseline.len()
    );
    assert!(
        !baseline.contains(&SMALL),
        "baseline already contains the small size — stale state from a prior run? {baseline:?}"
    );
    println!("[e2e] baseline: {baseline:?}");

    let handle = b
        .open_attach(session_name, SMALL.0, SMALL.1, false)
        .expect("open_attach() failed");
    let (mut sender, mut receiver) = handle.split();
    // Drain frames on a background thread (so the wire socket never backs up),
    // counting Render frames — frames must KEEP FLOWING after every switch
    // (regression: herdr leaves Detached sockets open; without the sender-side
    // shutdown the reader never adopted the swapped connection and froze).
    let frames = std::sync::Arc::new(AtomicU64::new(0));
    let frames_in_drain = std::sync::Arc::clone(&frames);
    let drain = std::thread::spawn(move || {
        while let Some(msg) = receiver.recv() {
            if matches!(msg, MuxServerMsg::Render(_)) {
                frames_in_drain.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    let frames_grow_past = |mark: u64| {
        let deadline = std::time::Instant::now() + Duration::from_secs(4);
        while std::time::Instant::now() < deadline {
            if frames.load(Ordering::Relaxed) > mark {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    };

    // Populate the tab registry + learn the tab ids (position-ordered).
    let layout = sender
        .query_layout_result()
        .expect("herdr answers layout out-of-band")
        .expect("query_layout_result() failed");
    let mut tabs: Vec<_> = layout.tabs.iter().map(|t| (t.position, t.tab_id)).collect();
    tabs.sort_unstable();
    println!("[e2e] tabs (position, id): {tabs:?}");

    let settle = || std::thread::sleep(Duration::from_millis(1500));
    settle();
    let after_attach = pane_sizes(server_pid);
    println!("[e2e] after attach:  {after_attach:?}");
    assert_eq!(
        after_attach[0], SMALL,
        "attached pane (tab 1) should be at the small client size"
    );

    // Walk every tab; after each switch the pane we LEFT must be restored.
    let mut prev_idx = 0usize;
    for (idx, (_pos, tab_id)) in tabs.iter().enumerate().skip(1) {
        let frame_mark = frames.load(Ordering::Relaxed);
        sender.go_to_tab(*tab_id).expect("go_to_tab() failed");
        settle();
        let now = pane_sizes(server_pid);
        println!(
            "[e2e] on tab {}:     {now:?}  (frames: {})",
            idx + 1,
            frames.load(Ordering::Relaxed)
        );
        assert!(
            frames_grow_past(frame_mark),
            "frames must keep flowing after switching to tab {} — reader failed to \
             adopt the new connection",
            idx + 1
        );
        assert_eq!(
            now[idx],
            SMALL,
            "newly focused pane (tab {}) should be at the small size",
            idx + 1
        );
        assert_eq!(
            now[prev_idx],
            baseline[prev_idx],
            "pane LEFT behind (tab {}) must be restored to desktop size at switch time \
             — the resize-lock leak is back",
            prev_idx + 1
        );
        prev_idx = idx;
    }

    // Teardown: graceful detach; every pane must return to desktop size.
    sender.send_client_exited().ok();
    drop(sender);
    drain.join().ok();
    settle();
    let after_detach = pane_sizes(server_pid);
    println!("[e2e] after detach:  {after_detach:?}");
    assert_eq!(
        after_detach, baseline,
        "all panes must be back at desktop size after the mobile client detaches"
    );
    println!("[e2e] PASS — no pane left stuck at the small size");
}

// ─── observe mode (read-only attaches) ────────────────────────────────────────
//
// The three tests below answer, against a live herdr, what a read-only attach
// actually is on this backend. They need herdr 0.9.0 or newer (`ObserveTerminal`
// is protocol 22's tag 7) and they attach to the same workspace, so run them
// serially:
//
// ```text
// HERDR_SOCKET_PATH=/path/to/herdr.sock HERDR_BIN=/path/to/herdr \
//   cargo test -p muxrd --test herdr_integration smoke_observ -- --ignored --nocapture --test-threads=1
// HERDR_SOCKET_PATH=/path/to/herdr.sock HERDR_BIN=/path/to/herdr \
//   cargo test -p muxrd --test herdr_integration smoke_read_only -- --ignored --nocapture
// ```

/// A read-only attach must OBSERVE herdr's terminal, never own it.
///
/// Three server-side facts are asserted, each with the paired positive that makes
/// it mean something:
///
/// 1. the observer renders — it receives frames like any attach;
/// 2. the observer does not evict the terminal's owner, while a second
///    **read-write** attach does (that is `AttachTerminal { takeover: true }`, and
///    it is the behaviour a read-only attach used to have);
/// 3. input sent on the observing connection never reaches the pty, while the
///    owner's input does.
///
/// Fact 3 is the backstop the muxrd-side read-only filter used to be alone in
/// providing: with observe mode the server refuses the write too.
#[test]
#[ignore = "requires a live herdr 0.9.0 with at least one workspace (set HERDR_SOCKET_PATH, HERDR_BIN)"]
fn smoke_read_only_attach_observes_without_taking_ownership() {
    const OWNER: (u16, u16) = (28, 90); // rows, cols
    const OBSERVER: (u16, u16) = (11, 40);

    let b = backend();
    let (pane_id, rows_before) = focused_pane();
    println!("[observe] focused pane {pane_id} at {rows_before} rows before any attach");

    // (1) The owner: an ordinary read-write attach.
    let owner = b
        .open_attach(HERDR_SESSION, OWNER.0, OWNER.1, false)
        .expect("read-write open_attach() failed");
    let (mut owner_tx, owner_rx) = owner.split();
    let owner_stream = StreamProbe::start(owner_rx, "owner");
    assert!(
        owner_stream.frames_grow_past(0),
        "the read-write attach must receive at least one render frame"
    );

    // (2) The observer: a read-only attach on the same pane, at a size the pane
    //     must NOT adopt.
    let observer = b
        .open_attach(HERDR_SESSION, OBSERVER.0, OBSERVER.1, true)
        .expect("read-only open_attach() failed — herdr rejected the observe handshake");
    let (mut observer_tx, observer_rx) = observer.split();
    let observer_stream = StreamProbe::start(observer_rx, "observer");
    assert!(
        observer_stream.frames_grow_past(0),
        "a read-only attach must still receive render frames — an observer renders"
    );
    std::thread::sleep(SETTLE);

    assert!(
        !owner_stream.ended(),
        "a read-only attach must NOT evict the terminal's owner — the owner's \
         stream ended, so the observe attach took write ownership"
    );
    let (_, rows_with_observer) = focused_pane();
    assert_eq!(
        rows_with_observer,
        u64::from(OWNER.0),
        "the pane must stay at the OWNER's size while an observer watches \
         (owner {} rows, observer {} rows, herdr reports {rows_with_observer})",
        OWNER.0,
        OBSERVER.0
    );
    println!("[observe] owner alive, pane still {rows_with_observer} rows — no ownership taken");

    // (3) Input containment, both directions.
    let obs_marker = marker("obs_input");
    observer_tx
        .send_input_chars(&format!("echo {obs_marker}\r"))
        .expect("sending input on the observing connection must not fail at the wire level");
    std::thread::sleep(SETTLE);
    let text = pane_text(&pane_id);
    assert!(
        !text.contains(&obs_marker),
        "input sent on a read-only (observe) connection reached the pty — herdr \
         is not enforcing observe mode. Marker {obs_marker} found in pane {pane_id}"
    );

    let owner_marker = marker("owner_input");
    owner_tx
        .send_input_chars(&format!("echo {owner_marker}\r"))
        .expect("send_input_chars() on the owner failed");
    std::thread::sleep(SETTLE);
    let text = pane_text(&pane_id);
    assert!(
        text.contains(&owner_marker),
        "the OWNER's input must reach the pty — without this the containment \
         assertion above proves nothing. Marker {owner_marker} missing from pane {pane_id}"
    );
    println!("[observe] observer input dropped by herdr, owner input landed");

    // (4) The paired negative: a read-WRITE attach really does take the terminal
    //     over, so the "observer did not evict the owner" assertion is sensitive.
    let usurper = b
        .open_attach(HERDR_SESSION, OWNER.0, OWNER.1, false)
        .expect("second read-write open_attach() failed");
    let (mut usurper_tx, usurper_rx) = usurper.split();
    let usurper_stream = StreamProbe::start(usurper_rx, "usurper");
    assert!(
        owner_stream.ends(),
        "a second READ-WRITE attach must take the terminal over and end the first \
         owner's stream — if it does not, this test cannot detect an eviction at all"
    );
    println!("[observe] second read-write attach evicted the owner, as expected");
    assert!(
        !observer_stream.ended(),
        "the takeover must not disturb the observer: it owns nothing to lose"
    );

    usurper_tx.send_client_exited().ok();
    observer_tx.send_client_exited().ok();
    owner_tx.send_client_exited().ok();
    drop(usurper_stream);
    println!("[observe] PASS — read-only attaches observe; only read-write attaches own");
}

/// A read-only observer must still be able to re-point: `go_to_tab` and
/// `focus_pane` are a `Detach` plus a fresh connection, and that fresh connection
/// has to come back up in observe mode too.
///
/// Asserts both halves: frames keep flowing after the move (the re-point worked),
/// and no pane the observer visits is resized to the observer's size (the
/// re-point did not promote it to owner on the way).
#[test]
#[ignore = "requires a live herdr 0.9.0 with at least TWO tabs in the focused workspace (set HERDR_SOCKET_PATH, HERDR_BIN)"]
fn smoke_observer_repoints_across_tabs_and_panes() {
    const OBSERVER: (u16, u16) = (13, 44); // rows, cols — deliberately unusual

    let b = backend();
    let rows_before = all_pane_rows();
    println!("[observe] pane rows before: {rows_before:?}");
    assert!(
        !rows_before
            .iter()
            .any(|(_, rows)| *rows == u64::from(OBSERVER.0)),
        "a pane is already at the observer's row count — stale state from an \
         earlier run would make this test vacuous: {rows_before:?}"
    );

    let handle = b
        .open_attach(HERDR_SESSION, OBSERVER.0, OBSERVER.1, true)
        .expect("read-only open_attach() failed");
    let (mut sender, receiver) = handle.split();
    let stream = StreamProbe::start(receiver, "observer");
    assert!(
        stream.frames_grow_past(0),
        "the observer must receive frames before we re-point it"
    );

    // Learn the tabs (and populate the pane registry for focus_pane below).
    let layout = sender
        .query_layout_result()
        .expect("herdr answers layout out-of-band")
        .expect("query_layout_result() failed");
    let mut tabs: Vec<_> = layout.tabs.iter().map(|t| (t.position, t.tab_id)).collect();
    tabs.sort_unstable();
    assert!(
        tabs.len() >= 2,
        "this test needs ≥2 tabs in the focused workspace, found {}",
        tabs.len()
    );
    println!("[observe] tabs (position, id): {tabs:?}");

    // Re-point across every other tab: each one is a release-then-reconnect.
    for (position, tab_id) in tabs.iter().skip(1) {
        let mark = stream.frames();
        sender
            .go_to_tab(*tab_id)
            .expect("go_to_tab() on a read-only attach failed — the observe re-point is broken");
        assert!(
            stream.frames_grow_past(mark),
            "frames must keep flowing after an observer re-points to tab {position} \
             — the reconnect did not deliver the new pane"
        );
        println!("[observe] re-pointed to tab {position}, frames still flowing");
    }

    // And a pane-level re-point, the other caller of the same mechanism.
    let first_pane = layout
        .tabs
        .iter()
        .flat_map(|t| t.panes.iter())
        .map(|p| PaneRef::terminal(p.id))
        .next()
        .expect("the layout must report at least one pane");
    let mark = stream.frames();
    sender
        .focus_pane(first_pane)
        .expect("focus_pane() on a read-only attach failed");
    assert!(
        stream.frames_grow_past(mark),
        "frames must keep flowing after an observer's focus_pane re-point"
    );

    std::thread::sleep(SETTLE);
    let rows_after = all_pane_rows();
    println!("[observe] pane rows after:  {rows_after:?}");
    assert_eq!(
        rows_after, rows_before,
        "an observer that navigated across tabs and panes must not have resized \
         ANY of them — a re-point that came back as an owner would have"
    );

    sender.send_client_exited().ok();
    assert!(
        stream.ends(),
        "the observer's stream must end after its own Detach"
    );
    println!("[observe] PASS — an observer navigates, and leaves every pane's size alone");
}

/// An observer's `Resize` is accepted and changes nothing about the pane.
///
/// muxrd forwards `Resize` unconditionally (resizing is a read-only-PERMITTED
/// operation: it changes only what this viewer sees). On herdr that frame updates
/// the observing connection's own render viewport and stops there — the pane's pty
/// keeps the owner's size. The owner's `Resize` is the paired positive proving the
/// probe can see a real resize.
#[test]
#[ignore = "requires a live herdr 0.9.0 with at least one workspace (set HERDR_SOCKET_PATH, HERDR_BIN)"]
fn smoke_observer_resize_never_resizes_the_pane() {
    const OWNER: (u16, u16) = (26, 88); // rows, cols
    const OBSERVER: (u16, u16) = (9, 32);
    const OBSERVER_RESIZED: (u16, u16) = (17, 60);
    const OWNER_RESIZED: (u16, u16) = (34, 96);

    let b = backend();

    // The owner fixes the pane's size.
    let owner = b
        .open_attach(HERDR_SESSION, OWNER.0, OWNER.1, false)
        .expect("read-write open_attach() failed");
    let (mut owner_tx, owner_rx) = owner.split();
    let owner_stream = StreamProbe::start(owner_rx, "owner");
    assert!(
        owner_stream.frames_grow_past(0),
        "owner must receive frames"
    );
    std::thread::sleep(SETTLE);

    let (pane_id, owner_rows) = focused_pane();
    assert_eq!(
        owner_rows,
        u64::from(OWNER.0),
        "an owning attach must set the pane's pty size — without this the \
         observer assertions below would be vacuous (pane {pane_id})"
    );
    println!("[observe] owner holds pane {pane_id} at {owner_rows} rows");

    // The observer attaches at a very different size, then resizes again.
    let observer = b
        .open_attach(HERDR_SESSION, OBSERVER.0, OBSERVER.1, true)
        .expect("read-only open_attach() failed");
    let (mut observer_tx, observer_rx) = observer.split();
    let observer_stream = StreamProbe::start(observer_rx, "observer");
    assert!(
        observer_stream.frames_grow_past(0),
        "observer must receive frames"
    );
    std::thread::sleep(SETTLE);
    let (_, rows) = focused_pane();
    assert_eq!(
        rows,
        u64::from(OWNER.0),
        "an observer's ATTACH size must not resize the pane (owner {} rows, \
         observer attached at {} rows, herdr reports {rows})",
        OWNER.0,
        OBSERVER.0
    );

    let mark = observer_stream.frames();
    observer_tx
        .send_resize(OBSERVER_RESIZED.0, OBSERVER_RESIZED.1)
        .expect("herdr must ACCEPT a Resize from an observing connection");
    std::thread::sleep(SETTLE);
    let (_, rows) = focused_pane();
    assert_eq!(
        rows,
        u64::from(OWNER.0),
        "an observer's RESIZE must not resize the pane (owner {} rows, observer \
         resized to {} rows, herdr reports {rows})",
        OWNER.0,
        OBSERVER_RESIZED.0
    );
    assert!(
        !observer_stream.ended(),
        "the Resize must not tear the observing stream down — herdr accepts it"
    );
    assert!(
        observer_stream.frames_grow_past(mark),
        "herdr must repaint the observer after its own Resize — the frame is how \
         the viewer learns its new viewport"
    );
    println!("[observe] observer resized its own viewport; pane still {rows} rows");

    // The paired positive: the OWNER's resize does move the pane.
    owner_tx
        .send_resize(OWNER_RESIZED.0, OWNER_RESIZED.1)
        .expect("send_resize() on the owner failed");
    std::thread::sleep(SETTLE);
    let (_, rows) = focused_pane();
    assert_eq!(
        rows,
        u64::from(OWNER_RESIZED.0),
        "the OWNER's resize must reach the pty — otherwise this probe cannot see \
         a resize at all and the assertions above are vacuous"
    );
    println!("[observe] owner resize moved the pane to {rows} rows");

    observer_tx.send_client_exited().ok();
    owner_tx.send_client_exited().ok();
    println!("[observe] PASS — an observer never resizes the pane; the owner does");
}

/// Wheel scroll is read-only-PERMITTED in muxrd's own boundary — it changes only
/// what this viewer looks at — but herdr routes `AttachScroll` through the same
/// owner-only path as input, so an observer's wheel does nothing at all. That is a
/// backend difference worth pinning rather than discovering from a bug report:
/// muxrd keeps forwarding the frame, herdr keeps dropping it.
#[test]
#[ignore = "requires a live herdr 0.9.0 with at least one workspace (set HERDR_SOCKET_PATH, HERDR_BIN)"]
fn smoke_observer_wheel_scroll_does_not_reach_the_pane() {
    const OWNER: (u16, u16) = (24, 80); // rows, cols
    const OBSERVER: (u16, u16) = (24, 80);

    let b = backend();

    // Give the pane scrollback to scroll through, from the owning connection.
    let owner = b
        .open_attach(HERDR_SESSION, OWNER.0, OWNER.1, false)
        .expect("read-write open_attach() failed");
    let (mut owner_tx, owner_rx) = owner.split();
    let owner_stream = StreamProbe::start(owner_rx, "owner");
    assert!(
        owner_stream.frames_grow_past(0),
        "owner must receive frames"
    );
    owner_tx
        .send_input_chars("seq 1 400\r")
        .expect("send_input_chars() failed");
    std::thread::sleep(SETTLE);

    let (pane_id, _) = focused_pane();
    assert!(
        pane_scroll(&pane_id).1 > 0,
        "the pane needs scrollback for this test to mean anything (pane {pane_id})"
    );
    assert_eq!(
        pane_scroll(&pane_id).0,
        0,
        "the pane must start pinned to the bottom"
    );

    // The observer's wheel: accepted by muxrd, dropped by herdr.
    let observer = b
        .open_attach(HERDR_SESSION, OBSERVER.0, OBSERVER.1, true)
        .expect("read-only open_attach() failed");
    let (mut observer_tx, observer_rx) = observer.split();
    let observer_stream = StreamProbe::start(observer_rx, "observer");
    assert!(
        observer_stream.frames_grow_past(0),
        "observer must receive frames"
    );
    for _ in 0..3 {
        observer_tx
            .send_mouse(MuxMouseKind::WheelUp, 1, 1)
            .expect("herdr must ACCEPT a wheel frame from an observing connection");
    }
    std::thread::sleep(SETTLE);
    let (offset, _) = pane_scroll(&pane_id);
    assert_eq!(
        offset, 0,
        "an observer's wheel must not scroll the shared pane — herdr routes \
         AttachScroll through its owner-only path (pane {pane_id} at offset {offset})"
    );
    assert!(
        !observer_stream.ended(),
        "the wheel frame must not tear the observing stream down"
    );

    // Paired positive: the owner's wheel does scroll it.
    for _ in 0..3 {
        owner_tx
            .send_mouse(MuxMouseKind::WheelUp, 1, 1)
            .expect("send_mouse() on the owner failed");
    }
    std::thread::sleep(SETTLE);
    let (offset, _) = pane_scroll(&pane_id);
    assert!(
        offset > 0,
        "the OWNER's wheel must scroll the pane — otherwise the assertion above \
         cannot see a scroll at all (pane {pane_id} at offset {offset})"
    );
    println!("[observe] observer wheel ignored; owner wheel scrolled to offset {offset}");

    observer_tx.send_client_exited().ok();
    owner_tx.send_client_exited().ok();
    println!("[observe] PASS — an observer's wheel never scrolls the shared pane");
}

// ─── smoke_list_agents_reports_a_reported_agent_pane ──────────────────────────

/// First `pane_id` string found anywhere in a herdr CLI JSON reply — the CLI's
/// envelope differs per subcommand (`result.pane.pane_id`, `result.pane_id`, …).
fn find_pane_id(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Object(m) => {
            if let Some(id) = m.get("pane_id").and_then(|x| x.as_str()) {
                return Some(id.to_string());
            }
            m.values().find_map(find_pane_id)
        }
        serde_json::Value::Array(a) => a.iter().find_map(find_pane_id),
        _ => None,
    }
}

/// `write_to_pane` reaches a pane that is NOT focused, through herdr's JSON
/// `pane.send_text`: no attach, and the focused pane is the same one afterwards.
/// A pane is split off the focused one for the target and closed again (also on
/// panic). Bytes that are not UTF-8 are refused without being sent.
#[test]
#[ignore = "requires a live herdr 0.9.5 with at least one pane (set HERDR_SOCKET_PATH, HERDR_BIN); creates + closes a pane"]
fn smoke_write_to_pane_reaches_a_non_focused_pane() {
    use muxrd::multiplexer::PaneRef;

    let b = backend();
    let layout_panes = |b: &HerdrBackend| {
        b.query_layout_for_space(HERDR_SESSION, None)
            .expect("query_layout_for_space() failed")
            .tabs
            .into_iter()
            .flat_map(|t| t.panes)
            .collect::<Vec<_>>()
    };
    let before = layout_panes(&b);

    let (focused_before, _) = focused_pane();
    let raw = herdr_cli(&["pane", "split", &focused_before, "--direction", "down"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane split is not JSON: {e}\n{raw}"));
    let target = find_pane_id(&parsed)
        .unwrap_or_else(|| panic!("no pane_id in the pane split reply:\n{raw}"));
    let _cleanup = AgentPaneGuard(target.clone());
    let (focused_now, _) = focused_pane();
    assert_ne!(
        focused_now, target,
        "the split must leave the new pane unfocused for this test to mean anything"
    );

    let created = layout_panes(&b)
        .into_iter()
        .find(|p| !p.is_plugin && !before.iter().any(|old| old.id == p.id))
        .expect("the split must add a pane");

    let word = marker("send");
    let ack = b
        .write_to_pane(
            HERDR_SESSION,
            PaneRef::terminal(created.id),
            format!("echo {word}\r").into_bytes(),
        )
        .expect("write_to_pane() failed");
    assert!(ack.ok, "write_to_pane refused: {ack:?}");

    let deadline = std::time::Instant::now() + WAIT;
    loop {
        if pane_text(&target).contains(&word) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{word} never appeared in pane {target}:\n{}",
            pane_text(&target)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        focused_pane().0,
        focused_now,
        "writing to a pane must not move herdr's focus"
    );

    let bad = b
        .write_to_pane(
            HERDR_SESSION,
            PaneRef::terminal(created.id),
            vec![0x66, 0xff],
        )
        .expect("write_to_pane() failed on invalid UTF-8");
    assert!(!bad.ok, "non-UTF-8 bytes must be refused: {bad:?}");
}

/// `pane_text` reads a pane that is NOT focused, through herdr's JSON
/// `pane.read`: the text printed there comes back and the focused pane is the
/// same one afterwards. A pane is split off the focused one for the target and
/// closed again (also on panic).
#[test]
#[ignore = "requires a live herdr 0.9.5 with at least one pane (set HERDR_SOCKET_PATH, HERDR_BIN); creates + closes a pane"]
fn smoke_pane_text_reads_a_non_focused_pane() {
    use muxrd::multiplexer::{PaneRef, PaneTextRead};

    let b = backend();
    assert!(b.supports_pane_text());
    let layout_panes = |b: &HerdrBackend| {
        b.query_layout_for_space(HERDR_SESSION, None)
            .expect("query_layout_for_space() failed")
            .tabs
            .into_iter()
            .flat_map(|t| t.panes)
            .collect::<Vec<_>>()
    };
    let before = layout_panes(&b);

    let (focused_before, _) = focused_pane();
    let raw = herdr_cli(&["pane", "split", &focused_before, "--direction", "down"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane split is not JSON: {e}\n{raw}"));
    let target = find_pane_id(&parsed)
        .unwrap_or_else(|| panic!("no pane_id in the pane split reply:\n{raw}"));
    let _cleanup = AgentPaneGuard(target.clone());
    let (focused_now, _) = focused_pane();
    assert_ne!(
        focused_now, target,
        "the split must leave the new pane unfocused for this test to mean anything"
    );

    let created = layout_panes(&b)
        .into_iter()
        .find(|p| !p.is_plugin && !before.iter().any(|old| old.id == p.id))
        .expect("the split must add a pane");

    let word = marker("read");
    let ack = b
        .write_to_pane(
            HERDR_SESSION,
            PaneRef::terminal(created.id),
            format!("echo {word}\r").into_bytes(),
        )
        .expect("write_to_pane() failed");
    assert!(ack.ok, "write_to_pane refused: {ack:?}");

    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let read = b
            .pane_text(HERDR_SESSION, PaneRef::terminal(created.id))
            .expect("pane_text() failed");
        match read {
            PaneTextRead::Text(snap) if snap.text.contains(&word) => break,
            other => assert!(
                std::time::Instant::now() < deadline,
                "{word} never came back from pane_text of {target}: {other:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        focused_pane().0,
        focused_now,
        "reading a pane must not move herdr's focus"
    );
}

/// Closes the pane the agent test created even when an assertion panics, so a
/// failed run does not leave a stray agent pane behind in the operator's herdr.
struct AgentPaneGuard(String);

impl Drop for AgentPaneGuard {
    fn drop(&mut self) {
        let _ = std::process::Command::new(herdr_bin())
            .args(["pane", "close", &self.0])
            .output();
    }
}

/// `HerdrBackend::list_agents` surfaces an agent herdr was told about, and the
/// same pane carries its `AgentMark` in the space-scoped layout.
///
/// herdr 0.9.x's `agent start` needs a known `--kind` and a pane at a shell
/// prompt, which a headless rig cannot guarantee, so the agent is made the way an
/// integration would: `pane split` for a fresh pane, then `pane report-agent
/// --state working`. The agent is identified by diffing the inventory before and
/// after, so agents the operator already has are left out of the assertions.
/// `completion_seq` is `None` on a 0.9.0 server and may be `Some` on 0.9.5 —
/// deliberately not asserted.
///
/// The split pane is closed at the end (and on panic); the focused workspace is
/// never switched, so the observe-mode tests' ≥2-tabs precondition is untouched.
///
/// # Run
/// ```text
/// HERDR_SOCKET_PATH=/path/to/herdr.sock HERDR_BIN=herdr \
///   cargo test -p muxrd --test herdr_integration \
///     smoke_list_agents_reports_a_reported_agent_pane -- --ignored --nocapture
/// ```
#[test]
#[ignore = "requires a live herdr 0.9.0 or newer with at least one pane (set HERDR_SOCKET_PATH, HERDR_BIN)"]
fn smoke_list_agents_reports_a_reported_agent_pane() {
    let b = backend();
    let before: Vec<u32> = b
        .list_agents(HERDR_SESSION)
        .expect("list_agents() failed against live herdr")
        .iter()
        .map(|a| a.pane)
        .collect();

    // A fresh pane next to the focused one, then tell herdr an agent runs in it.
    let (focused, _) = focused_pane();
    let raw = herdr_cli(&["pane", "split", &focused, "--direction", "down"]);
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("herdr pane split is not JSON: {e}\n{raw}"));
    let new_pane = find_pane_id(&parsed)
        .unwrap_or_else(|| panic!("no pane_id in the pane split reply:\n{raw}"));
    let _cleanup = AgentPaneGuard(new_pane.clone());
    herdr_cli(&[
        "pane",
        "report-agent",
        &new_pane,
        "--source",
        "muxrd-smoke",
        "--agent",
        "pi",
        "--state",
        "working",
    ]);

    // The report is applied asynchronously on some releases: poll briefly.
    let deadline = std::time::Instant::now() + WAIT;
    let fresh = loop {
        let agents = b
            .list_agents(HERDR_SESSION)
            .expect("list_agents() failed after the report");
        let fresh: Vec<_> = agents
            .iter()
            .filter(|a| !before.contains(&a.pane))
            .cloned()
            .collect();
        if !fresh.is_empty() || std::time::Instant::now() >= deadline {
            break (agents, fresh);
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let (all, fresh) = fresh;
    assert_eq!(
        fresh.len(),
        1,
        "exactly one new agent expected for pane {new_pane}, got {fresh:?}"
    );
    let agent = &fresh[0];
    println!("[herdr smoke] agent: {agent:?}");
    assert!(!agent.kind.is_empty(), "agent kind must be non-empty");
    assert!(!agent.space_name.is_empty(), "space_name must be non-empty");
    assert!(!agent.tab_name.is_empty(), "tab_name must be non-empty");

    // The same pane carries its mark in the layout of the agent's own space.
    let layout = b
        .query_layout_for_space(HERDR_SESSION, Some(&agent.space_id))
        .expect("query_layout_for_space() failed for the agent's space");
    let pane = layout
        .tabs
        .iter()
        .flat_map(|t| t.panes.iter())
        .find(|p| p.id == agent.pane)
        .unwrap_or_else(|| {
            panic!(
                "pane {} missing from space {:?}",
                agent.pane, agent.space_id
            )
        });
    assert!(
        pane.agent.is_some(),
        "the layout must mark pane {} with its agent",
        agent.pane
    );

    let summary = AgentSummary::from(all.as_slice());
    assert!(summary.total >= 1, "summary.total must count the agent");

    // Cleanup is explicit so the removal is asserted, not only best-effort.
    herdr_cli(&["pane", "close", &new_pane]);
    println!("[herdr smoke] PASS — list_agents and the layout mark agree");
}

// ─── relay-routed creates (NewPane / NewTab / CreateSpace) ────────────────────
//
// The bug these pin: with the daemon's focus on space A (a desktop client), a
// phone attached in space B asked for a pane and got one next to the desktop's
// pane in A, focused there, while the phone's own view did not change. Through
// the relay's sender the create lands in the RELAY's space, its stream follows
// the new pane, and the daemon's focused workspace is still A afterwards.
//
// Harness: a herdr with at least two workspaces, one of them focused —
// `herdr workspace create` once if the daemon has only one. Each test creates
// one pane, tab or space and closes it again; run serially
// (`--test-threads=1`) like the observe-mode tests, since they share the
// daemon's focus.

/// `(focused space A, another space B)` — the precondition every create test
/// needs: the daemon's focus on one space and the relay attached in another.
fn focused_and_other_space(b: &HerdrBackend) -> (String, String) {
    let spaces = b.list_spaces(HERDR_SESSION).expect("list_spaces() failed");
    assert!(
        spaces.len() >= 2,
        "this test needs ≥2 herdr workspaces (found {}) — `herdr workspace create` first",
        spaces.len()
    );
    let focused = spaces
        .iter()
        .find(|s| s.active)
        .map(|s| s.id.clone())
        .expect("herdr must report a focused workspace");
    let other = spaces
        .iter()
        .find(|s| !s.active)
        .map(|s| s.id.clone())
        .expect("this test needs a NON-focused workspace to attach in");
    (focused, other)
}

/// The daemon's focused workspace, as herdr reports it.
fn daemon_focused_space(b: &HerdrBackend) -> Option<String> {
    b.list_spaces(HERDR_SESSION)
        .expect("list_spaces() failed")
        .into_iter()
        .find(|s| s.active)
        .map(|s| s.id)
}

/// Attach read-write in `space` (by resume hint — the daemon's focus does not
/// move) and start draining the stream. Returns the sender and the probe once
/// the first frame has arrived.
fn attach_in_space(b: &HerdrBackend, space: &str) -> (Box<dyn MuxSender>, StreamProbe) {
    let resume = ResumeTarget {
        space_id: Some(space.to_string()),
        tab_id: None,
        pane_id: None,
    };
    let handle = b
        .open_attach_with_resume(HERDR_SESSION, 24, 80, false, &resume)
        .expect("open_attach_with_resume() failed");
    assert_eq!(
        handle.resumed_view.as_ref().map(|v| v.space_id.as_str()),
        Some(space),
        "the attach must land in the hinted space"
    );
    let (sender, receiver) = handle.split();
    let probe = StreamProbe::start(receiver, "create");
    assert!(
        probe.frames_grow_past(0),
        "no initial frame from the attach"
    );
    (sender, probe)
}

/// NewPane through a relay attached in B lands in B (not next to the focused
/// pane in A), the relay's stream follows the new pane, and the daemon's focus
/// stays on A.
#[test]
#[ignore = "requires a live herdr instance with at least TWO workspaces (set HERDR_SOCKET_PATH); creates + closes a pane"]
fn smoke_relay_new_pane_lands_in_the_relays_space_and_keeps_daemon_focus() {
    let b = backend();
    let (focused, other) = focused_and_other_space(&b);
    let (mut sender, probe) = attach_in_space(&b, &other);
    let mark = probe.frames();

    let view = sender
        .new_pane(false, None, None)
        .expect("relay new_pane() failed")
        .followed();
    println!("[herdr smoke] relay NewPane → {view:?} (daemon focus {focused:?})");

    assert_eq!(
        view.space_id, other,
        "the pane must land in the relay's space"
    );
    let layout = b
        .query_layout_for_space(HERDR_SESSION, Some(&other))
        .expect("query_layout_for_space() failed");
    assert!(
        layout
            .tabs
            .iter()
            .any(|t| t.tab_id == view.tab_id && t.panes.iter().any(|p| p.id == view.pane.id)),
        "the new pane must be in the relay's space, in the reported tab: {layout:?}"
    );
    assert!(
        probe.frames_grow_past(mark),
        "the relay's stream must follow the new pane"
    );
    assert!(!probe.ended(), "the re-point must not end the stream");
    assert_eq!(
        daemon_focused_space(&b).as_deref(),
        Some(focused.as_str()),
        "a relay-routed NewPane must NOT move the daemon's focused workspace"
    );

    sender.send_client_exited().ok();
    let ack = b
        .close_pane(HERDR_SESSION, view.pane)
        .expect("close_pane() failed");
    assert!(ack.ok, "cleanup close_pane failed: {ack:?}");
}

/// A `Down` split through the legacy `new_pane` lands the new pane BELOW the
/// focused pane it split: same left edge, top edge at or past the split pane's
/// bottom edge.
#[test]
#[ignore = "requires a live herdr instance (set HERDR_SOCKET_PATH); creates + closes a pane"]
fn smoke_new_pane_down_splits_below_the_focused_pane() {
    use muxrd::multiplexer::{PaneRef, SplitDirection};

    let b = backend();
    let focused_panes = |b: &HerdrBackend| {
        let layout = b
            .query_layout_for_space(HERDR_SESSION, None)
            .expect("query_layout_for_space() failed");
        layout
            .tabs
            .into_iter()
            .flat_map(|t| t.panes)
            .collect::<Vec<_>>()
    };
    let before = focused_panes(&b);
    let split = before
        .iter()
        .find(|p| p.is_focused && !p.is_plugin)
        .cloned()
        .expect("a focused terminal pane must exist");

    let ack = b
        .new_pane(HERDR_SESSION, false, None, Some(SplitDirection::Down))
        .expect("new_pane(Down) failed");
    assert!(ack.ok, "new_pane(Down) refused: {ack:?}");

    let after = focused_panes(&b);
    let created = after
        .iter()
        .find(|p| !before.iter().any(|old| old.id == p.id) && !p.is_plugin)
        .cloned()
        .expect("the Down split must add a pane");
    // A Down split halves the original pane, so assert against the split
    // pane's geometry after the split, not the geometry read before it.
    let split_after = after
        .iter()
        .find(|p| p.id == split.id)
        .cloned()
        .expect("the split pane must still exist after the Down split");
    println!("[herdr smoke] Down split of {split:?} → {split_after:?} + {created:?}");

    assert_eq!(
        created.x, split_after.x,
        "a Down split keeps the split pane's left edge"
    );
    assert!(
        created.y >= split_after.y + split_after.rows,
        "the new pane must sit below the split pane: split {split_after:?}, new {created:?}"
    );

    let ack = b
        .close_pane(HERDR_SESSION, PaneRef::terminal(created.id))
        .expect("close_pane() failed");
    assert!(ack.ok, "cleanup close_pane failed: {ack:?}");
}

/// NewTab through a relay attached in B creates the tab in B, the stream
/// follows its root pane, and the daemon's focus stays on A.
#[test]
#[ignore = "requires a live herdr instance with at least TWO workspaces (set HERDR_SOCKET_PATH); creates + closes a tab"]
fn smoke_relay_new_tab_lands_in_the_relays_space_and_keeps_daemon_focus() {
    let b = backend();
    let (focused, other) = focused_and_other_space(&b);
    let (mut sender, probe) = attach_in_space(&b, &other);
    let mark = probe.frames();

    let view = sender
        .new_tab(Some(marker("tab")))
        .expect("relay new_tab() failed")
        .followed();
    println!("[herdr smoke] relay NewTab → {view:?} (daemon focus {focused:?})");

    assert_eq!(
        view.space_id, other,
        "the tab must land in the relay's space"
    );
    let layout = b
        .query_layout_for_space(HERDR_SESSION, Some(&other))
        .expect("query_layout_for_space() failed");
    assert!(
        layout
            .tabs
            .iter()
            .any(|t| t.tab_id == view.tab_id && t.panes.iter().any(|p| p.id == view.pane.id)),
        "the new tab and its pane must be in the relay's space: {layout:?}"
    );
    assert!(
        probe.frames_grow_past(mark),
        "the relay's stream must follow the new tab's pane"
    );
    assert!(!probe.ended(), "the re-point must not end the stream");
    assert_eq!(
        daemon_focused_space(&b).as_deref(),
        Some(focused.as_str()),
        "a relay-routed NewTab must NOT move the daemon's focused workspace"
    );

    sender.send_client_exited().ok();
    let ack = b
        .close_tab(HERDR_SESSION, view.tab_id)
        .expect("close_tab() failed");
    assert!(ack.ok, "cleanup close_tab failed: {ack:?}");
}

/// CreateSpace through a relay attached in B creates a new space and switches
/// THAT relay to it — its stream follows — while the daemon's focus stays on A.
#[test]
#[ignore = "requires a live herdr instance with at least TWO workspaces (set HERDR_SOCKET_PATH); creates + closes a workspace"]
fn smoke_relay_create_space_switches_the_relay_and_keeps_daemon_focus() {
    let b = backend();
    let (focused, other) = focused_and_other_space(&b);
    let before: Vec<String> = b
        .list_spaces(HERDR_SESSION)
        .expect("list_spaces() failed")
        .into_iter()
        .map(|s| s.id)
        .collect();
    let (mut sender, probe) = attach_in_space(&b, &other);
    let mark = probe.frames();

    let view = sender
        .create_space(Some(test_session_name()))
        .expect("relay create_space() failed")
        .followed();
    println!("[herdr smoke] relay CreateSpace → {view:?} (daemon focus {focused:?})");

    assert!(
        !before.contains(&view.space_id),
        "the relay must report the NEW space, got {:?} (existing: {before:?})",
        view.space_id
    );
    let layout = b
        .query_layout_for_space(HERDR_SESSION, Some(&view.space_id))
        .expect("query_layout_for_space() failed for the new space");
    assert!(
        layout
            .tabs
            .iter()
            .any(|t| t.tab_id == view.tab_id && t.panes.iter().any(|p| p.id == view.pane.id)),
        "the reported pane must be the new space's root pane: {layout:?}"
    );
    assert!(
        probe.frames_grow_past(mark),
        "the relay's stream must follow the new space"
    );
    assert!(!probe.ended(), "the switch must not end the stream");
    assert_eq!(
        daemon_focused_space(&b).as_deref(),
        Some(focused.as_str()),
        "a relay-routed CreateSpace must NOT move the daemon's focused workspace"
    );

    sender.send_client_exited().ok();
    let ack = b
        .close_space(&view.space_id, false)
        .expect("close_space() failed");
    assert!(ack.ok, "cleanup close_space failed: {ack:?}");
}

// ─── pane exit ────────────────────────────────────────────────────────────────

/// Records the relay's `herdr stream end: wire delivered …` debug lines, so the
/// pane-exit test can print the signal herdr's wire actually sent — the relay
/// maps a `ServerShutdown` and a bare EOF alike to `exit` / `pane-exited`, so
/// the stream itself no longer shows which one it was.
struct WireSignalLog(std::sync::Mutex<Vec<String>>);

impl WireSignalLog {
    const TARGET: &'static str = "muxrd::multiplexer::herdr::relay";
    const PREFIX: &'static str = "herdr stream end: ";

    /// Install the recorder as the process logger (idempotent) and return it.
    fn install() -> &'static Self {
        static LOG: WireSignalLog = WireSignalLog(std::sync::Mutex::new(Vec::new()));
        if log::set_logger(&LOG).is_ok() {
            log::set_max_level(log::LevelFilter::Debug);
        }
        &LOG
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl log::Log for WireSignalLog {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Debug && metadata.target() == Self::TARGET
    }

    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let line = record.args().to_string();
        if let Some(signal) = line.strip_prefix(Self::PREFIX) {
            self.0.lock().unwrap().push(signal.to_string());
        }
    }

    fn flush(&self) {}
}

/// Exit the shell of the attached pane while the workspace and a second pane
/// survive: the relay must end with `exit` / `pane-exited` (never a bare EOF),
/// and a fresh attach with resume hints at the surviving pane must work.
///
/// herdr's real signal on a pane exit (`ServerShutdown { reason }` or a bare
/// EOF) is not recorded anywhere else, so the test prints what the wire
/// delivered — on success too — from the relay's stream-end log line
/// ([`WireSignalLog`]); pass `--show-output` to see it on a passing run. Run
/// on its own (`--test-threads=1`).
#[test]
#[ignore = "requires a live herdr instance with at least TWO workspaces (set HERDR_SOCKET_PATH); creates + closes a space"]
fn smoke_relay_pane_exit_reports_pane_exited_and_survivor_reattaches() {
    let wire_log = WireSignalLog::install();
    let b = backend();
    let (_focused, other) = focused_and_other_space(&b);
    let (mut sender, probe) = attach_in_space(&b, &other);

    // A fresh space with one root pane (A), then a second pane (B) the relay
    // follows. A survives B's exit.
    let space = sender
        .create_space(Some(test_session_name()))
        .expect("relay create_space() failed")
        .followed();
    let survivor = space.pane;
    let mark = probe.frames();
    assert!(probe.frames_grow_past(mark), "stream must follow the space");
    let doomed = sender
        .new_pane(false, None, None)
        .expect("relay new_pane() failed")
        .followed();
    assert_ne!(doomed.pane.id, survivor.id, "a second pane must exist");
    let mark = probe.frames();
    assert!(
        probe.frames_grow_past(mark),
        "stream must follow the second pane"
    );

    // Make the attached pane's shell exit.
    let log_mark = wire_log.lines().len();
    sender
        .send_input_chars("exit\r")
        .expect("send_input_chars(exit) failed");
    let ended = probe.ends();
    let reason = probe.exit_reason.lock().unwrap().clone();
    // The stream-end line is logged before the probe sees the ending, so it is
    // recorded by now. Prefer the doomed pane's own (its pane is Absent).
    let signals = wire_log.lines().split_off(log_mark);
    let wire_signal = signals
        .iter()
        .find(|s| s.ends_with("attached pane Absent"))
        .or(signals.first())
        .cloned()
        .unwrap_or_else(|| "no stream-end line recorded".to_string());
    println!("[herdr smoke] pane exit wire signal: {wire_signal}");
    println!("[herdr smoke] pane exit: stream ended={ended}, exit reason={reason:?}");

    let cleanup = |sender: &mut Box<dyn MuxSender>| {
        sender.send_client_exited().ok();
        let _ = b.close_space(&space.space_id, false);
    };
    if !ended || reason.as_deref() != Some(muxrd::multiplexer::PANE_EXITED_REASON) {
        cleanup(&mut sender);
        panic!(
            "expected the relay to end with exit/{:?}; stream ended={ended}, exit reason={reason:?}, \
             wire signal: {wire_signal}",
            muxrd::multiplexer::PANE_EXITED_REASON
        );
    }

    // A fresh attach with resume hints at the surviving pane succeeds, and a
    // FocusPane on that new connection is acknowledged.
    let resume = ResumeTarget {
        space_id: Some(space.space_id.clone()),
        tab_id: Some(space.tab_id),
        pane_id: Some(survivor.id),
    };
    let handle = b
        .open_attach_with_resume(HERDR_SESSION, 24, 80, false, &resume)
        .expect("fresh attach with resume hints at the surviving pane failed");
    let view = handle.resumed_view.clone();
    let (mut sender2, receiver2) = handle.split();
    let probe2 = StreamProbe::start(receiver2, "survivor");
    let got_frame = probe2.frames_grow_past(0);
    let focus = sender2.focus_pane(survivor);
    sender2.send_client_exited().ok();
    cleanup(&mut sender);
    assert_eq!(
        view.as_ref().map(|v| (v.space_id.as_str(), v.pane.id)),
        Some((space.space_id.as_str(), survivor.id)),
        "the fresh attach must resolve to the surviving pane"
    );
    assert!(got_frame, "the fresh attach must stream the surviving pane");
    focus.expect("FocusPane on the fresh connection must be acknowledged ok");
}

// ─── smoke_pane_streams_mirror_the_other_panes_of_a_tab ──────────────────────

/// Closes a herdr tab on drop (also on panic).
struct TabGuard(String);

impl Drop for TabGuard {
    fn drop(&mut self) {
        let _ = std::process::Command::new(herdr_bin())
            .args(["tab", "close", &self.0])
            .output();
    }
}

/// The herdr id at `path` (`result.root_pane.pane_id`, …) of a herdr CLI reply.
fn cli_field(raw: &str, path: &[&str]) -> String {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .unwrap_or_else(|e| panic!("herdr CLI reply is not JSON: {e}\n{raw}"));
    let mut v = &parsed;
    for key in path {
        v = &v[*key];
    }
    v.as_str()
        .unwrap_or_else(|| panic!("no {path:?} in the herdr CLI reply:\n{raw}"))
        .to_string()
}

/// The next pane-stream item, or a panic naming what was awaited.
fn next_item(rt: &tokio::runtime::Runtime, stream: &mut PaneStream, what: &str) -> PaneStreamItem {
    rt.block_on(async { tokio::time::timeout(Duration::from_secs(8), stream.recv()).await })
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
        .unwrap_or_else(|| panic!("the stream ended while waiting for {what}"))
}

/// `watch_panes` on herdr, against a tab of three panes A | B / C made for the
/// test (unfocused, so nothing else on the daemon moves), with a read-write
/// attach on A standing in for the phone and excluded from the stream:
///
/// - the first item is the layout of all three panes, then one seed each for B
///   and C (never A), at each pane's own grid, and the open time is printed;
/// - bytes written to the unfocused pane B arrive on B's renders, and a line
///   exactly as wide as B's own terminal (`tput cols` in the pane) arrives
///   whole on one row, with B's seed grid equal to that width — neither cropped
///   nor padded;
/// - closing C yields `Gone` for C and then a layout without it;
/// - herdr's focus and every pane's pty rows are what they were before the
///   stream (observer resizes never reach a pty), and the attach on A keeps its
///   stream and its size.
///
/// Run it against an ISOLATED herdr, never a user's own server: it creates and
/// closes a tab in the daemon's focused workspace.
#[test]
#[ignore = "requires an isolated live herdr 0.9.5 with a workspace (set HERDR_SOCKET_PATH, HERDR_BIN); creates + closes a tab of three panes"]
fn smoke_pane_streams_mirror_the_other_panes_of_a_tab() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime for the stream");
    let b = backend();
    assert!(b.supports_pane_streams());
    let focus_before = focused_pane().0;

    // ── A tab of three panes: A | B / C, none focused ────────────────────────
    let raw = herdr_cli(&["tab", "create"]);
    let tab = cli_field(&raw, &["result", "tab", "tab_id"]);
    let _tab = TabGuard(tab.clone());
    let space = cli_field(&raw, &["result", "tab", "workspace_id"]);
    let label = cli_field(&raw, &["result", "tab", "label"]);
    let a = cli_field(&raw, &["result", "root_pane", "pane_id"]);
    let raw = herdr_cli(&["pane", "split", &a, "--direction", "right", "--no-focus"]);
    let pb = find_pane_id(&serde_json::from_str(&raw).unwrap()).expect("split reply names B");
    let raw = herdr_cli(&["pane", "split", &pb, "--direction", "down", "--no-focus"]);
    let pc = find_pane_id(&serde_json::from_str(&raw).unwrap()).expect("split reply names C");
    assert_eq!(
        focused_pane().0,
        focus_before,
        "building the tab moved no focus"
    );

    // Neutral ids, by geometry: A is left, B top right, C bottom right.
    let layout = b
        .query_layout_for_space(HERDR_SESSION, Some(&space))
        .expect("query_layout_for_space() failed");
    let shown = layout
        .tabs
        .iter()
        .find(|t| t.name == label && t.panes.len() == 3)
        .expect("the test tab is in the layout");
    let id_at = |pick: &dyn Fn(&muxrd::multiplexer::PaneSnapshot) -> bool| {
        shown
            .panes
            .iter()
            .find(|p| pick(p))
            .expect("pane by geometry")
            .id
    };
    let (ia, ib, ic) = (
        id_at(&|p| p.x == 0),
        id_at(&|p| p.x > 0 && p.y == 0),
        id_at(&|p| p.x > 0 && p.y > 0),
    );
    println!("[panes] tab {tab}: A={a}/{ia} B={pb}/{ib} C={pc}/{ic}");

    // ── The phone: a read-write attach on A at 70x20 ──────────────────────────
    let handle = b
        .open_attach_with_resume(
            HERDR_SESSION,
            20,
            70,
            false,
            &ResumeTarget {
                space_id: Some(space.clone()),
                tab_id: Some(shown.tab_id),
                pane_id: Some(ia),
            },
        )
        .expect("open_attach_with_resume() failed");
    assert_eq!(
        handle.resumed_view.as_ref().map(|v| v.pane),
        Some(PaneRef::terminal(ia)),
        "the attach must land on A"
    );
    let (mut owner, receiver) = handle.split();
    let owner_probe = StreamProbe::start(receiver, "owner");
    assert!(owner_probe.frames_grow_past(0), "no frame for the attach");
    std::thread::sleep(SETTLE);
    let rows_before = all_pane_rows();
    let rows_of = |rows: &[(String, u64)], id: &str| {
        rows.iter()
            .find(|(p, _)| p == id)
            .map(|(_, r)| *r)
            .unwrap_or_else(|| panic!("pane {id} not listed"))
    };
    assert_eq!(rows_of(&rows_before, &a), 20, "the attach sized A");

    // ── The stream ────────────────────────────────────────────────────────────
    let (_exclude_tx, exclude_rx) = tokio::sync::watch::channel(Some(PaneRef::terminal(ia)));
    let opened = std::time::Instant::now();
    let mut stream = {
        let _enter = rt.enter();
        b.watch_panes(PaneStreamRequest {
            session: HERDR_SESSION.to_string(),
            tab: PaneStreamTab::FollowAttach,
            max_panes: 8,
            exclude: Some(ExcludedAttach { pane: exclude_rx }),
            read_only: false,
        })
        .unwrap_or_else(|e| panic!("watch_panes() failed: {e}"))
    };
    let open_call = opened.elapsed();
    let PaneStreamItem::Layout(first) = next_item(&rt, &mut stream, "the first layout") else {
        panic!("the first item must be a layout");
    };
    let ids: Vec<u32> = first.panes.iter().map(|p| p.id).collect();
    assert_eq!(
        ids,
        [ia, ib, ic],
        "all three panes, A included, in layout order"
    );
    assert!(first.unmirrored_pane_ids.is_empty());

    let mut seeds: std::collections::HashMap<u32, PaneGrid> = Default::default();
    let mut b_bytes: Vec<u8> = Vec::new();
    while seeds.len() < 2 {
        match next_item(&rt, &mut stream, "the seeds of B and C") {
            PaneStreamItem::Render(r) => {
                assert_ne!(r.pane_id, ia, "the excluded pane is never mirrored");
                if let Some(grid) = r.seed {
                    seeds.insert(r.pane_id, grid);
                }
                if r.pane_id == ib {
                    b_bytes.extend_from_slice(&r.data);
                }
            }
            other => panic!("expected seeds, got {other:?}"),
        }
    }
    println!(
        "[panes] watch_panes returned in {open_call:?}, both seeds in {:?}; seeds {seeds:?}",
        opened.elapsed()
    );
    let rows_now = all_pane_rows();
    assert_eq!(
        seeds[&ib].rows as u64,
        rows_of(&rows_now, &pb),
        "B's seed has B's pty rows"
    );
    assert_eq!(
        seeds[&ic].rows as u64,
        rows_of(&rows_now, &pc),
        "C's seed has C's pty rows"
    );

    // ── Bytes from the unfocused pane B, and a line exactly B's width ──────────
    let word = marker("mirror");
    let ack = b
        .write_to_pane(
            HERDR_SESSION,
            PaneRef::terminal(ib),
            format!(
                "clear; sleep 0.5; echo {word}:COLS=$(tput cols); \
                 s=$(printf '0123456789%.0s' $(seq 1 40)); printf '%s\\n' \"${{s:0:$(tput cols)}}\"\r"
            )
            .into_bytes(),
        )
        .expect("write_to_pane() failed");
    assert!(ack.ok, "write_to_pane refused: {ack:?}");
    // herdr sends cell diffs, skipping cells that did not change; the screen is
    // cleared (and rendered blank) first, and neither line has a blank cell, so
    // each arrives as one contiguous run.
    let cols_marker = format!("{word}:COLS=");
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    let pane_cols: usize = loop {
        let text = String::from_utf8_lossy(&b_bytes).into_owned();
        if let Some(at) = text.find(&cols_marker) {
            let digits: String = text[at + cols_marker.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            if let Ok(cols) = digits.parse::<usize>() {
                let line: String = "0123456789".repeat(40).chars().take(cols).collect();
                if text.contains(&line) {
                    break cols;
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "B's full-width line never arrived; B's bytes: {text:?}"
        );
        match next_item(&rt, &mut stream, "B's output") {
            PaneStreamItem::Render(r) if r.pane_id == ib => {
                if let Some(grid) = r.seed {
                    seeds.insert(ib, grid);
                    b_bytes.clear();
                }
                b_bytes.extend_from_slice(&r.data);
            }
            PaneStreamItem::Render(_) | PaneStreamItem::Layout(_) => {}
            other => panic!("unexpected item while waiting for B's output: {other:?}"),
        }
    };
    println!(
        "[panes] B reports {pane_cols} columns; its seed grid is {:?}",
        seeds[&ib]
    );
    assert_eq!(
        seeds[&ib].cols as usize, pane_cols,
        "B's observer is exactly as wide as B's terminal: a full-width line is neither \
         cropped nor padded"
    );

    // ── The other client: the stream resized no pty and moved no focus ────────
    // (Observing at each pane's grid, and the reseeds, are all observer-side.)
    let rows_streaming = all_pane_rows();
    for (pane, name) in [(&a, "A"), (&pb, "B"), (&pc, "C")] {
        assert_eq!(
            rows_of(&rows_streaming, pane),
            rows_of(&rows_before, pane),
            "the stream never resized {name}"
        );
    }
    assert_eq!(focused_pane().0, focus_before, "the stream moved no focus");

    // ── Closing C: gone, then a layout without it ──────────────────────────────
    herdr_cli(&["pane", "close", &pc]);
    let mut gone = false;
    let mut b_seed = seeds[&ib];
    let layout = loop {
        match next_item(&rt, &mut stream, "C gone and the new layout") {
            PaneStreamItem::Gone { pane_id } if pane_id == ic => gone = true,
            PaneStreamItem::Layout(l) if !l.panes.iter().any(|p| p.id == ic) => break l,
            PaneStreamItem::Render(r) => {
                assert_ne!(r.pane_id, ic, "no render for C after it closed");
                if let (true, Some(grid)) = (r.pane_id == ib, r.seed) {
                    b_seed = grid;
                }
            }
            PaneStreamItem::Layout(_) | PaneStreamItem::Gone { .. } => {}
            PaneStreamItem::Failed(e) => panic!("the stream failed: {e}"),
        }
    };
    assert!(gone, "C's Gone precedes the layout without it");
    let ids: Vec<u32> = layout.panes.iter().map(|p| p.id).collect();
    assert_eq!(ids, [ia, ib]);

    // herdr itself may re-lay B out to the full height (it does when a desktop
    // client is attached; headless it keeps B's pty): if B's pty changed, the
    // stream reseeds B at its new rows.
    std::thread::sleep(SETTLE);
    let b_rows = rows_of(&all_pane_rows(), &pb);
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while u64::from(b_seed.rows) != b_rows {
        assert!(
            std::time::Instant::now() < deadline,
            "B's pty has {b_rows} rows but its last seed is {b_seed:?}"
        );
        if let PaneStreamItem::Render(r) = next_item(&rt, &mut stream, "B's reseed")
            && let (true, Some(grid)) = (r.pane_id == ib, r.seed)
        {
            b_seed = grid;
        }
    }
    println!("[panes] after C closed: B has {b_rows} pty rows, its seed is {b_seed:?}");
    assert_eq!(focused_pane().0, focus_before, "the stream moved no focus");
    assert_eq!(
        rows_of(&all_pane_rows(), &a),
        20,
        "A keeps its owner's size"
    );
    assert!(
        !owner_probe.ended(),
        "the attach on A was never taken over or ended"
    );
    let frames = owner_probe.frames();
    owner
        .send_input_chars("echo still-mine\r")
        .expect("owner input");
    assert!(
        owner_probe.frames_grow_past(frames),
        "the attach on A still streams"
    );

    // ── Teardown ──────────────────────────────────────────────────────────────
    drop(stream);
    std::thread::sleep(Duration::from_millis(300));
    owner.send_client_exited().ok();
    println!("[panes] PASS");
}
