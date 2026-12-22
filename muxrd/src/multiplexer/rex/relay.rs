//! The Rex attach relay: one terminal block of one session as a
//! [`DualHandle`], seeded from `format`, forwarded from the block's data
//! connection, and driven through the attach's own control connection.
//!
//! ## One control connection per attach
//! [`open_attach`] opens a control connection of its own and attaches it to
//! the session (`session.attach`), so the block ownership it takes, the data
//! stream it opens and the order of its `write`s belong to this client alone.
//! Rex allows one data connection per client and block, which is one more
//! reason two attaches never share a connection.
//!
//! ## The attach sequence
//! 1. Pick the block ([`select_target`]): the resume hint's pane when it is a
//!    terminal in the hinted tab, else the hinted tab's terminal, else the
//!    active window's; in a window, its focused block when that is a terminal,
//!    else its first terminal. None is the attach error [`NO_TERMINAL_MSG`].
//! 2. Read-write only: `session.own_block` (`take`), then terminal `resize`
//!    to the client's size.
//! 3. `data.connect` and the data connection, read until the snapshot is
//!    behind (the first `resize` message).
//! 4. Seed: the terminal's `modes`, then `format` as VT with every extra,
//!    bounded by [`Tuning::seed_cap`] ([`build_seed`]). The `format` reply is
//!    the snapshot: the moment it is in, and before any `blob_read`, the
//!    stream bytes the data connection has already received are read off
//!    without waiting and dropped (they are in the seed). Everything received
//!    after that is forwarded. The client gets [`SEED_RESET`] and the seed as
//!    `Render`s before any forwarded byte. The residual race is accepted
//!    (plan D4/R1) and is only the snapshot instant's: output written after
//!    the snapshot but received before its reply is missed, output written
//!    before it but not yet received is repeated. No time window is involved.
//!
//! ## The bounded seed
//! Measured on Rex 1.0.1: `format` VT puts the mode extras (`ESC [ ? n h`)
//! first, then the screen and scrollback one line per `\r\n`, then every other
//! extra (scrolling region, keyboard modes, cursor, style, charsets) last. A
//! seed within the cap is sent whole. A larger one keeps the leading mode
//! extras, skips to a line boundary, and sends the tail: the visible screen,
//! as much scrollback as fits, and the trailing extras.
//!
//! ## Forwarding ([`RexReceiver`])
//! Program output becomes `Render`. A `resize` message updates the attach's
//! known size, which draws the layout and is a read-only attach's only size
//! source; its owner may re-seed the block (see Ownership below).
//! A `child_exited` ends the stream with the `pane-exited` exit once
//! `process` confirms it; a close with status 4000 does too. Status 1001 (or
//! a dropped socket) gets one `resume` with the exact byte count, then a fresh
//! ticket; 1013 gets a fresh ticket and a fresh seed. A lost control
//! connection ends the stream as a session exit. The receiver wakes at least
//! every 250 ms so the relay can observe its stop flag.
//!
//! ## Input and size ([`RexSender`])
//! Text goes to terminal `write` (UTF-8 only: other bytes are refused with a
//! rate-limited warning), in chunks of at most 64 KiB, wrapped in bracketed
//! paste when the program asked for it. A wheel event becomes an SGR (or
//! printable legacy) mouse report only while the program has mouse reporting
//! on; otherwise it is dropped and the client scrolls its own seeded
//! scrollback. `block.event` is never used for keys or the mouse (plan R6).
//! Writes and resizes go through a bounded outbox drained by one worker
//! thread, so a slow or dead Rex never blocks the relay's inbound loop: a send
//! waits for outbox room only until [`Tuning::input_wait`].
//!
//! ## Ownership
//! Rex's model is one active client per block: a block has one owner client,
//! and the terminal uses its owner's last requested size. A read-write attach
//! tracks whether its own client (the `session.attach` result's `client_id`,
//! else the welcome's) owns the attached block: ours, another client's or
//! nobody's, or unknown. The latest word wins among three sources: the
//! `session.own_block` result (at attach, re-point and reclaim); each
//! `block_owner_changed` event for the attached block on the attach's own
//! control connection, ordered against a result by `seq` as the spec asks (an
//! event at or below a result's `seq` is already in it); and the `owner` of
//! each stream `resize` message. A take's own result that names this client
//! counts as ours whatever its `seq`, since it answers this client's fresh
//! call; a later event still overrides it. The attach's control connection
//! queues only `block_owner_changed` events: every other event is dropped by
//! its reader and never queued, so a session busy with other events cannot
//! overflow the queue of an attach whose client stopped reading. What is
//! queued is drained every time the receiver wakes, while a stream starts and
//! before each input. A re-point starts the new block unknown, then takes it.
//!
//! Reclaim: while the block is not ours (another client's, nobody's, or
//! unknown), text input, a wheel event (also one dropped for lack of mouse
//! reporting) and a client resize first queue a `session.own_block` `take` on
//! the outbox, which the one worker runs before the write or resize behind
//! it. At most one take per block is queued or in flight, and none is queued
//! while the block is ours. No `resize` follows a reclaim: Rex re-applies this
//! client's last requested size. A failed take (an error or no answer in
//! time, at attach, re-point or reclaim) is logged (rate-limited) and the
//! input still goes through; for [`Tuning::take_backoff`] after it no take is
//! queued and inputs are written without one. A read-only attach never takes,
//! and its control connection drops events. An attach whose client has no id
//! (neither the `session.attach` result nor the welcome names one) cannot tell
//! its own ownership from another's: it takes only at attach and re-point,
//! drops its events, and never reclaims or re-seeds on ownership.
//!
//! Two read-write clients typing into the same block at once therefore
//! alternate ownership: each input of one takes the block from the other.
//! The takes stay as they are (user-driven, one in flight); the re-seeds each
//! return causes are bounded, as below.
//!
//! Re-seed on return: while another client owns the block, program output is
//! formatted for that client's size and the client's emulator (fixed at its
//! own grid) fills with mis-wrapped lines. So a read-write attach notes when
//! a stream `resize` names an owner other than its own client (another
//! client, or none): the terminal took a foreign size since the last seed.
//! When a later stream `resize` names its own client again, the size is
//! updated as always and the same block is re-seeded through the 1013 path
//! (the data connection closed with status 1000, a new ticket and stream with
//! no further take, then [`SEED_RESET`] and the seed), which reaches the
//! client as a fresh screen, never as an exit; if it fails, the attach ends
//! as a failed 1013 reopen does. The re-seed waits for the first stream item
//! that is not a `resize`, so several owner flips read together re-seed at
//! most once, for the final owner; output read off the old connection in
//! that moment is dropped, being in the new seed. A re-seed due sooner than
//! [`Tuning::reseed_interval`] after this attach's previous seed (any seed:
//! attach, re-point, reopen, re-seed) is deferred, not dropped: output is
//! forwarded meanwhile, and once the interval has passed (the receiver wakes
//! on a short poll) it runs for the state at that moment, so alternating
//! owners re-seed at most once per interval; if the block is foreign again by
//! then, nothing runs and the note stays. After every seed the note reflects
//! the owner named by the last `resize` the new stream delivered up to the
//! seed (its opening one, and any read off while seeding): set for another
//! client or none, cleared for this client. So a seed taken while another
//! client owns the block (a 1013 reopen, a re-seed's own reopen, an attach or
//! re-point whose take failed) is re-seeded once the block comes back. A
//! `resize` while the block stayed ours (the client's own rotation or
//! keyboard) re-seeds nothing, and a read-only attach never re-seeds on a
//! resize.
//!
//! ## Focus and re-point
//! `focus_pane` and `go_to_tab` check the id against the session; read-write
//! also calls `session.focus_block` / `session.focus_window` so desktop
//! clients follow. The stream is then re-pointed: the old block disowned
//! (read-write), its data connection closed with status 1000, and steps 2-4
//! run for the new block, which reaches the client as a fresh reset and seed
//! and never as the stream's exit. A read-only attach re-points without
//! touching Rex focus.
//!
//! ## Read-only (plan D6)
//! No `own_block`, `resize`, `write`, focus, zoom or layout change. Input and
//! wheel are dropped, a resize is accepted without a call, a zoom is refused.
//!
//! ## Teardown
//! `send_client_exited`, or dropping the last half, disowns the block
//! (read-write), lets the receiver close the data connection with status 1000
//! and closes the control connection. It runs once and its one call has a
//! sub-second deadline. A relay-ended attach raises
//! [`MuxSender::relay_teardown_flag`] first, so its stream end is never
//! classified as a pane exit.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::multiplexer::types::{
    FullscreenHint, LayoutSnapshot, MuxEvent, MuxMouseKind, MuxServerMsg, PaneRef, ResumeTarget,
    ResumedView, UnknownSession,
};
use crate::multiplexer::{DualHandle, MuxReceiver, MuxSender, PANE_EXITED_REASON};

use super::api::{
    self, AttachResult, BlobReadResult, BlockList, ErrorCode, Event, FormatResult, MAX_PAGE_BYTES,
    OwnBlockResult, SessionEvent, SessionEventEnvelope, SessionView, TerminalModes,
    TerminalProcess, TerminalTitle, method,
};
use super::backend::UNKNOWN_SESSION_MSG;
use super::control::{ControlClient, DEFAULT_CONNECT_TIMEOUT, EventReceiver, Reply, RexError};
use super::layout::{self, Grid};
use super::registry::{BlockRegistry, WindowRegistry};
use super::stream::{
    self, Chunk, CloseReason, DataConnection, HANDSHAKE_TIMEOUT, RexStreamMsg, StreamResize,
};
use super::subscribe::RexAgents;

/// The seed's default bound: a larger `format` output is cut to its tail.
pub const SEED_CAP: usize = 2 * 1024 * 1024;
/// What the client gets before every seed: reset the terminal, clear its
/// scrollback and screen, home the cursor.
pub const SEED_RESET: &[u8] = b"\x1bc\x1b[3J\x1b[H\x1b[2J";
/// The attach error when the chosen window has no terminal block.
pub const NO_TERMINAL_MSG: &str = "no terminal pane";
/// The error a read-only attach answers a layout change with.
pub const READ_ONLY_REFUSAL: &str = "read-only attach cannot change the rex layout";
/// The exit reason when the attached session is gone.
pub const SESSION_CLOSED_REASON: &str = "rex session closed";
/// The exit reason when the attach's control connection is gone.
pub const CONTROL_LOST_REASON: &str = "rex connection lost";

/// The largest `Render` a seed is cut into.
const SEED_CHUNK: usize = 64 * 1024;
/// The largest `write` sent at once.
const WRITE_CHUNK: usize = 64 * 1024;
/// The longest the receiver goes without returning to the relay.
const WAKE: Duration = Duration::from_millis(250);
/// One wait on the data connection or the command channel.
const POLL: Duration = Duration::from_millis(50);
/// The deadline of teardown's one call.
const TEARDOWN_CALL_TIMEOUT: Duration = Duration::from_millis(750);
/// How long a re-point waits for the receiver to close the old stream.
const REPOINT_CLOSE_WAIT: Duration = Duration::from_secs(2);
/// How often a refused-input warning may repeat.
const WARN_EVERY: Duration = Duration::from_secs(30);
/// The most control events one drain takes, so a flood never holds a wake.
const DRAIN_MAX: usize = 4096;
/// The shortest time between a seed and a re-seed on ownership return.
const RESEED_INTERVAL: Duration = Duration::from_secs(1);
/// How long no take is queued after a failed one.
const TAKE_BACKOFF: Duration = Duration::from_secs(2);
/// Longest parameter string kept for one `ESC [ ? ... h|l` sequence.
const MODE_PARAMS_MAX: usize = 32;
/// Bracketed-paste delimiters.
const PASTE_START: &str = "\x1b[200~";
const PASTE_END: &str = "\x1b[201~";

// ─── Tuning ──────────────────────────────────────────────────────────────────

/// The attach's bounds and deadlines; tests shrink them.
#[derive(Debug, Clone, Copy)]
pub struct Tuning {
    /// The most seed bytes sent (plus [`SEED_RESET`]).
    pub seed_cap: usize,
    /// The deadline of one control call.
    pub call_timeout: Duration,
    /// How long a write or resize waits for outbox room.
    pub input_wait: Duration,
    /// Bytes of writes queued for the worker before a send waits.
    pub outbox_cap: usize,
    /// How long the data connection may take to get past its snapshot.
    pub live_timeout: Duration,
    /// The shortest time from any seed of the attach to a re-seed caused by
    /// the block's return to this client; a sooner one is deferred.
    pub reseed_interval: Duration,
    /// How long after a failed take no other take is queued.
    pub take_backoff: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            seed_cap: SEED_CAP,
            call_timeout: Duration::from_secs(5),
            input_wait: Duration::from_millis(500),
            outbox_cap: 1024 * 1024,
            live_timeout: Duration::from_secs(10),
            reseed_interval: RESEED_INTERVAL,
            take_backoff: TAKE_BACKOFF,
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn decode<T: DeserializeOwned>(value: Value, what: &str) -> Result<T> {
    serde_json::from_value(value)
        .map_err(|e| anyhow::Error::new(RexError::Protocol(format!("undecodable {what}: {e}"))))
}

/// At most one message per [`WARN_EVERY`].
#[derive(Debug, Default)]
struct RateLimit {
    last: Mutex<Option<Instant>>,
    suppressed: AtomicU64,
}

impl RateLimit {
    /// `Some(suppressed since the last one)` when a message may go out now.
    fn allow(&self) -> Option<u64> {
        let mut last = lock(&self.last);
        if last.is_some_and(|t| t.elapsed() < WARN_EVERY) {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        *last = Some(Instant::now());
        Some(self.suppressed.swap(0, Ordering::Relaxed))
    }
}

// ─── Terminal modes ──────────────────────────────────────────────────────────

/// The DEC private modes the program switched on, as `modes` reported just
/// before the seed's snapshot, then as the seed and the program's later
/// output set them. Written by the receiver (and a seed), read by the
/// sender.
#[derive(Debug, Default)]
struct ModeState {
    mouse_normal: AtomicBool,
    mouse_button: AtomicBool,
    mouse_motion: AtomicBool,
    sgr_mouse: AtomicBool,
    bracketed_paste: AtomicBool,
}

/// The modes [`ModeState`] tracks.
const TRACKED_MODES: [u32; 5] = [1000, 1002, 1003, 1006, 2004];

impl ModeState {
    /// Any mouse-reporting mode (1000, 1002 or 1003) is on.
    fn mouse_any(&self) -> bool {
        self.mouse_normal.load(Ordering::Relaxed)
            || self.mouse_button.load(Ordering::Relaxed)
            || self.mouse_motion.load(Ordering::Relaxed)
    }

    fn sgr_mouse(&self) -> bool {
        self.sgr_mouse.load(Ordering::Relaxed)
    }

    fn bracketed_paste(&self) -> bool {
        self.bracketed_paste.load(Ordering::Relaxed)
    }

    fn apply(&self, mode: u32, on: bool) {
        let flag = match mode {
            1000 => &self.mouse_normal,
            1002 => &self.mouse_button,
            1003 => &self.mouse_motion,
            1006 => &self.sgr_mouse,
            2004 => &self.bracketed_paste,
            _ => return,
        };
        flag.store(on, Ordering::Relaxed);
    }

    /// Every tracked mode off, as after a terminal reset.
    fn reset(&self) {
        for mode in TRACKED_MODES {
            self.apply(mode, false);
        }
    }

    /// The tracked modes as `modes` reports them.
    fn set_from(&self, modes: &TerminalModes) {
        for mode in TRACKED_MODES {
            self.apply(mode, modes.is_dec_set(mode));
        }
    }
}

/// Incremental scanner for `ESC [ ? <n>[;<n>...] h|l`; a sequence split
/// between two chunks is still recognised.
#[derive(Debug, Default)]
struct DecModeScanner {
    state: ScanState,
    params: Vec<u8>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ScanState {
    #[default]
    Ground,
    Escape,
    Csi,
    Private,
}

impl DecModeScanner {
    fn feed(&mut self, bytes: &[u8], modes: &ModeState) {
        self.feed_with(bytes, &mut |mode, on| modes.apply(mode, on));
    }

    /// As [`Self::feed`], handing each switch to `apply` in stream order.
    fn feed_with(&mut self, bytes: &[u8], apply: &mut dyn FnMut(u32, bool)) {
        for &b in bytes {
            self.state = match (self.state, b) {
                (_, 0x1b) => ScanState::Escape,
                (ScanState::Ground, _) => ScanState::Ground,
                (ScanState::Escape, b'[') => ScanState::Csi,
                (ScanState::Csi, b'?') => {
                    self.params.clear();
                    ScanState::Private
                }
                (ScanState::Private, b'0'..=b'9' | b';') if self.params.len() < MODE_PARAMS_MAX => {
                    self.params.push(b);
                    ScanState::Private
                }
                (ScanState::Private, b'h' | b'l') => {
                    for param in self.params.split(|&p| p == b';') {
                        if let Some(mode) = std::str::from_utf8(param)
                            .ok()
                            .and_then(|s| s.parse::<u32>().ok())
                        {
                            apply(mode, b == b'h');
                        }
                    }
                    ScanState::Ground
                }
                _ => ScanState::Ground,
            };
        }
    }
}

/// The last switch the dropped stream bytes made to each tracked mode.
///
/// `modes` is read before the snapshot and a seed can only switch a mode on,
/// so a mode the program switched off between the two would stay on. The
/// switch itself is in the bytes dropped at the `format` reply: replayed over
/// the seed, in stream order, it leaves the tracked modes as the program last
/// set them.
#[derive(Debug, Default)]
struct DroppedModes {
    scanner: DecModeScanner,
    last: [Option<bool>; TRACKED_MODES.len()],
}

impl DroppedModes {
    fn feed(&mut self, bytes: &[u8]) {
        let last = &mut self.last;
        self.scanner.feed_with(bytes, &mut |mode, on| {
            if let Some(slot) = TRACKED_MODES.iter().position(|&m| m == mode) {
                last[slot] = Some(on);
            }
        });
    }

    fn apply_to(&self, modes: &ModeState) {
        for (mode, on) in TRACKED_MODES.iter().zip(self.last) {
            if let Some(on) = on {
                modes.apply(*mode, on);
            }
        }
    }
}

/// Text input, wrapped in bracketed-paste delimiters when the program asked
/// for bracketed paste and the text looks pasted (a newline, or more than one
/// character) and holds no control character but newlines and tabs.
///
/// One line whose only newline ends it is a typed command line and is sent
/// as is: wrapped, a shell such as bash (which turns bracketed paste on)
/// would insert it without running it.
fn input_payload(text: &str, bracketed_paste: bool) -> String {
    let typed_line = text
        .strip_suffix('\n')
        .is_some_and(|line| !line.contains('\n'));
    let looks_pasted = text.contains('\n') || text.chars().nth(1).is_some();
    let plain = !text
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\t');
    if bracketed_paste && looks_pasted && plain && !typed_line {
        format!("{PASTE_START}{text}{PASTE_END}")
    } else {
        text.to_owned()
    }
}

/// A wheel report at zero-based (`col`, `row`): SGR (one-based) when the
/// program turned SGR encoding on, else the legacy `ESC [ M` form while every
/// byte of it stays printable ASCII (Rex takes text only).
fn encode_wheel(kind: MuxMouseKind, col: u16, row: u16, sgr: bool) -> Option<String> {
    let button: u32 = match kind {
        MuxMouseKind::WheelUp => 64,
        MuxMouseKind::WheelDown => 65,
    };
    let (x, y) = (u32::from(col) + 1, u32::from(row) + 1);
    if sgr {
        return Some(format!("\x1b[<{button};{x};{y}M"));
    }
    let byte = |v: u32| char::from_u32(v + 32).filter(|c| c.is_ascii() && !c.is_control());
    Some(format!("\x1b[M{}{}{}", byte(button)?, byte(x)?, byte(y)?))
}

/// Split `text` into pieces of at most `max` bytes, on character boundaries.
fn utf8_chunks(text: &str, max: usize) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let mut cut = rest.len().min(max);
        while !rest.is_char_boundary(cut) {
            cut -= 1;
        }
        if cut == 0 {
            // `max` is smaller than one character: take the character.
            cut = rest.chars().next().map_or(rest.len(), char::len_utf8);
        }
        out.push(&rest[..cut]);
        rest = &rest[cut..];
    }
    out
}

// ─── Target selection ────────────────────────────────────────────────────────

/// The block an attach shows, and the window holding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub block: String,
    pub window: String,
}

/// Choose the block to attach in `view` of `session_id` (see the module docs).
///
/// The pane hint is honoured only with a tab hint it sits in, as
/// [`ResumeTarget`] specifies; ids that name another session's pane or tab
/// are ignored. A stale hint falls through, it never fails the attach.
pub fn select_target(
    view: &SessionView,
    session_id: &str,
    resume: &ResumeTarget,
    blocks: &BlockRegistry,
    windows: &WindowRegistry,
) -> Result<Target> {
    let target = |window: &api::Window, block: &str| Target {
        block: block.to_owned(),
        window: window.window_id.clone().unwrap_or_default(),
    };
    let hinted = resume
        .tab_id
        .and_then(|tab| windows.lookup(tab))
        .filter(|(_, session)| session == session_id)
        .and_then(|(window, _)| layout::find_window(view, &window));
    if let Some(window) = hinted {
        if let Some((block, _)) = resume
            .pane_id
            .and_then(|pane| blocks.lookup(pane))
            .filter(|(_, session)| session == session_id)
            .filter(|(block, _)| layout::is_terminal_in(window, block))
        {
            return Ok(target(window, &block));
        }
        if let Some(block) = layout::terminal_target(window) {
            return Ok(target(window, block));
        }
    }
    let active = view
        .active_window_id
        .as_deref()
        .and_then(|id| layout::find_window(view, id))
        .or_else(|| view.windows.first());
    if let Some(window) = active
        && let Some(block) = layout::terminal_target(window)
    {
        return Ok(target(window, block));
    }
    bail!(NO_TERMINAL_MSG)
}

// ─── The seed ────────────────────────────────────────────────────────────────

/// The leading run of mode settings (`ESC [ ? n h|l`, `ESC [ n h|l`) at the
/// start of a VT `format` output: its mode extras.
fn mode_prefix(content: &[u8]) -> &[u8] {
    let mut end = 0;
    loop {
        let rest = &content[end..];
        let Some(body) = rest.strip_prefix(b"\x1b[") else {
            break;
        };
        let body = body.strip_prefix(b"?").unwrap_or(body);
        let digits = body
            .iter()
            .take_while(|b| b.is_ascii_digit() || **b == b';')
            .count();
        match body.get(digits) {
            Some(b'h' | b'l') if digits > 0 => end += rest.len() - body.len() + digits + 1,
            _ => break,
        }
    }
    &content[..end]
}

/// `tail` from its first line start: the bytes after its first `\r\n`, or
/// all of it when it holds none.
fn from_line_start(tail: &[u8]) -> &[u8] {
    match tail.windows(2).position(|w| w == b"\r\n") {
        Some(pos) => &tail[pos + 2..],
        None => tail,
    }
}

/// A whole output cut to `cap`: its mode prefix, then its tail from a line
/// start.
fn bound_in_memory(output: &[u8], cap: usize) -> Vec<u8> {
    if output.len() <= cap {
        return output.to_vec();
    }
    let prefix = mode_prefix(output);
    let budget = cap.saturating_sub(prefix.len());
    let tail = from_line_start(&output[output.len() - budget..]);
    let mut seed = Vec::with_capacity(prefix.len() + tail.len());
    seed.extend_from_slice(prefix);
    seed.extend_from_slice(tail);
    seed
}

/// The arguments of the seeding `format`: VT with every extra that restores
/// the terminal's state.
fn format_args(max_bytes: u64) -> Value {
    json!({
        "format": "vt",
        "extra_cursor": true,
        "extra_modes": true,
        "extra_style": true,
        "extra_scrolling_region": true,
        "extra_charsets": true,
        "extra_keyboard": true,
        "extra_kitty_keyboard": true,
        "max_bytes": max_bytes,
    })
}

/// A block call: the [`ControlClient`] call a seed and a layout make.
pub(super) trait BlockCalls {
    fn block_call(&self, method: &str, args: Value) -> Result<Value, RexError>;
}

/// Read `block`'s seed: the `format` output within `cap` (see the module
/// docs). Pages through `blob_read`. `at_snapshot` runs once, as soon as the
/// `format` reply is in and before any page is read.
fn build_seed(
    calls: &dyn BlockCalls,
    cap: usize,
    at_snapshot: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u8>> {
    build_seed_paged(calls, cap, MAX_PAGE_BYTES, at_snapshot)
}

/// [`build_seed`] whose `format` call returns at most `first_page` bytes,
/// the rest read through `blob_read`. A cap far below [`MAX_PAGE_BYTES`]
/// (a pane stream's seed) then reads only about the tail it keeps, not a
/// first page that is mostly cut away.
pub(super) fn build_seed_paged(
    calls: &dyn BlockCalls,
    cap: usize,
    first_page: u64,
    at_snapshot: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u8>> {
    let first = calls.block_call(method::TERMINAL_FORMAT, format_args(first_page))?;
    at_snapshot()?;
    let first: FormatResult = decode(first, method::TERMINAL_FORMAT)?;
    let content = first.content.into_bytes();
    let Some(id) = first.id else {
        return Ok(bound_in_memory(&content, cap));
    };
    let total = first
        .total
        .and_then(|t| usize::try_from(t).ok())
        .unwrap_or(usize::MAX);
    // Read `from` .. the end; never more than `limit` bytes.
    let read_from = |from: usize, limit: usize| -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut offset = from;
        loop {
            let args = json!({"id": id, "offset": offset, "max_bytes": MAX_PAGE_BYTES});
            let page: BlobReadResult = decode(
                calls.block_call(method::TERMINAL_BLOB_READ, args)?,
                method::TERMINAL_BLOB_READ,
            )?;
            offset += page.data.len();
            out.extend_from_slice(page.data.as_bytes());
            if page.eof || page.data.is_empty() || out.len() > limit {
                return Ok(out);
            }
        }
    };
    if total <= cap {
        let mut all = content;
        let rest = read_from(all.len(), cap)?;
        all.extend(rest);
        return Ok(bound_in_memory(&all, cap));
    }
    let prefix = mode_prefix(&content).to_vec();
    let budget = cap.saturating_sub(prefix.len());
    let start = total.saturating_sub(budget);
    let mut tail = if start < content.len() {
        content[start..].to_vec()
    } else {
        Vec::new()
    };
    let rest = read_from(start.max(content.len()), budget)?;
    tail.extend(rest);
    let tail = from_line_start(&tail);
    // A total that grew between the reads can overshoot: keep the newest.
    let tail = &tail[tail.len().saturating_sub(budget)..];
    let mut seed = prefix;
    seed.extend_from_slice(tail);
    Ok(seed)
}

/// The seed as `Render`s: [`SEED_RESET`] first, at most [`SEED_CHUNK`] each.
fn seed_messages(seed: &[u8]) -> Vec<MuxServerMsg> {
    let mut all = Vec::with_capacity(SEED_RESET.len() + seed.len());
    all.extend_from_slice(SEED_RESET);
    all.extend_from_slice(seed);
    all.chunks(SEED_CHUNK)
        .map(|c| MuxServerMsg::Render(c.to_vec()))
        .collect()
}

// ─── The outbox ──────────────────────────────────────────────────────────────

/// A call the worker makes for the sender: terminal `write`, terminal
/// `resize`, or `session.own_block` (`take`) to take the block back.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    Write { block: String, data: String },
    Resize { block: String, cols: u16, rows: u16 },
    Own { block: String },
}

impl Op {
    fn bytes(&self) -> usize {
        match self {
            Self::Write { data, .. } => data.len(),
            Self::Resize { .. } | Self::Own { .. } => 16,
        }
    }
}

/// The `session.own_block` payload that takes `block` for this client.
fn take_payload(session_id: &str, block: &str) -> Value {
    json!({"session_id": session_id, "block_ids": [block], "mode": "take"})
}

/// The events an attach's control connection queues: owner changes only
/// (see the module docs).
fn owner_changes_only(event: &Event) -> bool {
    matches!(
        event,
        Event::Session(SessionEventEnvelope {
            event: SessionEvent::BlockOwnerChanged(_),
            ..
        })
    )
}

#[derive(Default)]
struct OutboxState {
    ops: VecDeque<Op>,
    bytes: usize,
    closed: bool,
}

/// Writes and resizes waiting for the worker, bounded in bytes.
struct Outbox {
    state: Mutex<OutboxState>,
    changed: Condvar,
    cap: usize,
}

impl Outbox {
    fn new(cap: usize) -> Self {
        Self {
            state: Mutex::new(OutboxState::default()),
            changed: Condvar::new(),
            cap,
        }
    }

    /// Queue `op`, waiting for room until `deadline`.
    fn push(&self, op: Op, deadline: Instant) -> Result<()> {
        let mut state = lock(&self.state);
        loop {
            if state.closed {
                bail!("the rex attach is closed");
            }
            if state.bytes == 0 || state.bytes + op.bytes() <= self.cap {
                state.bytes += op.bytes();
                state.ops.push_back(op);
                self.changed.notify_all();
                return Ok(());
            }
            let Some(wait) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                bail!("rex input queue is full: the server is not answering");
            };
            state = self
                .changed
                .wait_timeout(state, wait)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The next op, waiting for one; `None` once closed. Adjacent writes to
    /// one block are joined up to [`WRITE_CHUNK`]; of adjacent resizes of one
    /// block only the last is kept.
    fn pop(&self) -> Option<Op> {
        let mut state = lock(&self.state);
        loop {
            if state.closed {
                return None;
            }
            if let Some(mut op) = state.ops.pop_front() {
                state.bytes -= op.bytes();
                loop {
                    let joined = match (&mut op, state.ops.front()) {
                        (Op::Write { block, data }, Some(Op::Write { block: b, data: d }))
                            if b == block && data.len() + d.len() <= WRITE_CHUNK =>
                        {
                            data.push_str(d);
                            true
                        }
                        (Op::Resize { block, .. }, Some(next @ Op::Resize { block: b, .. }))
                            if b == block =>
                        {
                            op = next.clone();
                            true
                        }
                        _ => false,
                    };
                    if !joined {
                        break;
                    }
                    if let Some(next) = state.ops.pop_front() {
                        state.bytes -= next.bytes();
                    }
                }
                self.changed.notify_all();
                return Some(op);
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// No more ops: drop what is queued and wake every waiter.
    fn close(&self) {
        let mut state = lock(&self.state);
        state.closed = true;
        state.ops.clear();
        state.bytes = 0;
        self.changed.notify_all();
    }
}

/// Drain the outbox until it closes or the attach is gone.
fn worker_loop(outbox: &Outbox, core: &Weak<Core>, session_id: &str) {
    let failures = RateLimit::default();
    while let Some(op) = outbox.pop() {
        // Take what the call needs, then let go of the attach, so a call
        // never keeps it alive.
        let Some((client, timeout)) = core
            .upgrade()
            .and_then(|c| c.client().ok().map(|cl| (cl, c.tuning.call_timeout)))
        else {
            break;
        };
        let (method, payload) = match &op {
            Op::Write { block, data } => (
                method::TERMINAL_WRITE,
                api::block_call_payload(session_id, block, json!({ "data": data })),
            ),
            Op::Resize { block, cols, rows } => (
                method::TERMINAL_RESIZE,
                api::block_call_payload(
                    session_id,
                    block,
                    json!({ "columns": cols, "rows": rows }),
                ),
            ),
            Op::Own { block } => (method::SESSION_OWN_BLOCK, take_payload(session_id, block)),
        };
        let outcome = client.call_reply(method, payload, Instant::now() + timeout);
        if let Op::Own { block } = &op
            && let Some(attach) = core.upgrade()
        {
            attach.took(block, outcome.as_ref().ok());
        }
        match outcome {
            Ok(_) => {}
            Err(RexError::Disconnected(why)) => {
                log::debug!("rex attach: input stopped, the connection is gone: {why}");
                outbox.close();
                break;
            }
            Err(e) => {
                if let Some(more) = failures.allow() {
                    log::warn!("rex attach: {method} failed: {e} ({more} more since the last)");
                }
            }
        }
    }
}

// ─── The shared attach ───────────────────────────────────────────────────────

/// Who owns the attached block, as the attach last heard (see the module
/// docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    /// Nothing heard since the attach or the last re-point.
    Unknown,
    /// This attach's own client.
    Ours,
    /// Another client, or nobody.
    Elsewhere,
}

/// What the attach shows now.
#[derive(Debug, Clone)]
struct AttachView {
    block: String,
    window: String,
    /// The terminal's size from the stream's last `resize`, `(cols, rows)`.
    size: Option<(u32, u32)>,
    /// The client's size, `(rows, cols)`.
    requested: (u16, u16),
    /// Who owns `block`.
    owner: Owner,
    /// The control connection's event `seq` that `owner` is known as of:
    /// events at or below it are already in it.
    owner_seq: u64,
    /// A take of `block` is queued or in flight.
    reclaiming: bool,
    /// A take of `block` failed: no other is queued before this instant.
    take_retry_at: Option<Instant>,
}

/// From the sender to the receiver: the stream a re-point swaps in.
enum StreamCmd {
    /// Close the current stream with status 1000, then acknowledge.
    Close { ack: mpsc::SyncSender<()> },
    /// Forward this stream from now on, after its seed.
    Adopt {
        stream: Box<LiveStream>,
        seed: Vec<u8>,
    },
    /// The re-point failed: end the stream.
    Failed { why: String },
}

/// The state both halves share.
struct Core {
    socket: PathBuf,
    session_id: String,
    bare: String,
    read_only: bool,
    tuning: Tuning,
    /// Taken by teardown.
    client: Mutex<Option<Arc<ControlClient>>>,
    /// The attach's own Rex client id, which an owner is compared with.
    /// Without one the attach does not track ownership.
    client_id: Option<String>,
    /// The control connection's owner events (read-write with a client id
    /// only), drained by [`Core::drain_events`].
    events: Option<Mutex<EventReceiver>>,
    blocks: Arc<BlockRegistry>,
    windows: Arc<WindowRegistry>,
    /// The event kernel's agent rows, which mark the layout's panes.
    agents: Arc<RexAgents>,
    view: Mutex<AttachView>,
    modes: ModeState,
    /// Raised by the relay when it ends the attach.
    relay_ending: Arc<AtomicBool>,
    torn_down: AtomicBool,
    /// The receiver is done; a re-point has nothing to swap into.
    stream_ended: AtomicBool,
    cmds: mpsc::Sender<StreamCmd>,
    outbox: Arc<Outbox>,
    /// Serialises re-points.
    repoint: Mutex<()>,
    dropped_mouse: AtomicU64,
    refused_input: RateLimit,
}

/// How a probe found the attached block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Probe {
    /// The block still runs.
    Alive,
    /// The block is gone or its program exited.
    PaneGone,
    /// The session is gone.
    SessionGone,
    /// The control connection is gone.
    ControlLost,
}

impl Probe {
    /// The exit reason for an ended stream, `None` for a block still alive.
    fn exit_reason(self) -> Option<&'static str> {
        match self {
            Self::Alive => None,
            Self::PaneGone => Some(PANE_EXITED_REASON),
            Self::SessionGone => Some(SESSION_CLOSED_REASON),
            Self::ControlLost => Some(CONTROL_LOST_REASON),
        }
    }
}

/// A probe's reading of a failed call.
fn probe_error(e: &RexError) -> Option<Probe> {
    match e {
        RexError::Disconnected(_) => Some(Probe::ControlLost),
        RexError::Server {
            code: ErrorCode::SessionNotFound,
            ..
        } => Some(Probe::SessionGone),
        _ => None,
    }
}

struct CoreCalls<'a> {
    core: &'a Core,
    client: &'a ControlClient,
    block: &'a str,
}

impl BlockCalls for CoreCalls<'_> {
    fn block_call(&self, method: &str, args: Value) -> Result<Value, RexError> {
        self.client.call_timeout(
            method,
            api::block_call_payload(&self.core.session_id, self.block, args),
            self.core.tuning.call_timeout,
        )
    }
}

impl Core {
    fn client(&self) -> Result<Arc<ControlClient>> {
        lock(&self.client)
            .clone()
            .ok_or_else(|| anyhow!("the rex attach is closed"))
    }

    fn control_alive(&self) -> bool {
        lock(&self.client).as_ref().is_some_and(|c| c.is_alive())
    }

    /// The relay or a teardown ended the attach.
    fn ending(&self) -> bool {
        self.relay_ending.load(Ordering::SeqCst) || self.torn_down.load(Ordering::SeqCst)
    }

    fn call(&self, client: &ControlClient, method: &str, payload: Value) -> Result<Value> {
        client
            .call_timeout(method, payload, self.tuning.call_timeout)
            .map_err(anyhow::Error::new)
    }

    fn current(&self) -> AttachView {
        lock(&self.view).clone()
    }

    /// A stream `resize` from `block`'s stream: the terminal's size, and its
    /// owner when `block` is still the attached one.
    fn set_size(&self, block: &str, r: &StreamResize) {
        let mut view = lock(&self.view);
        if r.cols > 0 && r.rows > 0 {
            view.size = Some((r.cols, r.rows));
        }
        if view.block == block {
            let owner = self.owner_named(r.owner.as_deref());
            self.set_owner(&mut view, owner, "stream resize");
        }
    }

    /// How an owner Rex names (`None`: no owner) stands to this attach.
    fn owner_named(&self, owner: Option<&str>) -> Owner {
        match (owner, self.client_id.as_deref()) {
            (_, None) => Owner::Unknown,
            (Some(owner), Some(me)) if owner == me => Owner::Ours,
            _ => Owner::Elsewhere,
        }
    }

    fn set_owner(&self, view: &mut AttachView, owner: Owner, source: &str) {
        if view.owner != owner {
            log::debug!(
                "rex attach [{}]: block owner {:?} -> {owner:?} ({source})",
                self.bare,
                view.owner
            );
            view.owner = owner;
        }
    }

    /// A `session.own_block` reply for `block`: the owner it lists, unless
    /// `block` is no longer attached or an event newer than the reply was
    /// already applied. A reply naming this client is taken whatever its
    /// `seq`: it answers this client's own fresh take, and only a later
    /// event overrides it.
    fn owner_from_reply(&self, block: &str, reply: &Reply) {
        let owner = match decode::<OwnBlockResult>(reply.payload.clone(), method::SESSION_OWN_BLOCK)
        {
            Ok(result) => result
                .owner_of(block)
                .map_or(Owner::Unknown, |owner| self.owner_named(owner)),
            Err(e) => {
                log::debug!("rex attach [{}]: {e:#}", self.bare);
                Owner::Unknown
            }
        };
        let mut view = lock(&self.view);
        if view.block == block && (owner == Owner::Ours || reply.seq >= view.owner_seq) {
            self.set_owner(&mut view, owner, "own_block");
            view.owner_seq = view.owner_seq.max(reply.seq);
        }
    }

    /// A take of `block` failed: no other is queued for the back-off.
    fn take_failed(&self, block: &str) {
        let mut view = lock(&self.view);
        if view.block == block {
            view.take_retry_at = Some(Instant::now() + self.tuning.take_backoff);
        }
    }

    /// No take of `block` is queued or in flight any more.
    fn clear_reclaiming(&self, block: &str) {
        let mut view = lock(&self.view);
        if view.block == block {
            view.reclaiming = false;
        }
    }

    /// The worker's take of `block` is done: its reply (`None` when the
    /// call failed, which starts the back-off) is recorded, then another
    /// take may be queued.
    fn took(&self, block: &str, reply: Option<&Reply>) {
        match reply {
            Some(reply) => self.owner_from_reply(block, reply),
            None => self.take_failed(block),
        }
        self.clear_reclaiming(block);
    }

    /// Take every queued control event (at most [`DRAIN_MAX`]), applying the
    /// attached block's owner changes and discarding the rest.
    fn drain_events(&self) {
        let Some(events) = self.events.as_ref() else {
            return;
        };
        let events = lock(events);
        for _ in 0..DRAIN_MAX {
            let Ok(envelope) = events.try_recv() else {
                return;
            };
            if let Event::Session(SessionEventEnvelope {
                session_id,
                event: SessionEvent::BlockOwnerChanged(change),
            }) = envelope.event
                && session_id == self.session_id
            {
                let mut view = lock(&self.view);
                if change.block_id == view.block && envelope.seq > view.owner_seq {
                    let owner = self.owner_named(change.owner.as_deref());
                    self.set_owner(&mut view, owner, "block_owner_changed");
                    view.owner_seq = envelope.seq;
                }
            }
        }
    }

    /// The grid a layout is drawn on: the terminal's size, else the
    /// client's.
    fn grid(&self) -> Grid {
        let view = self.current();
        let (cols, rows) = view
            .size
            .unwrap_or((u32::from(view.requested.1), u32::from(view.requested.0)));
        Grid { cols, rows }
    }

    fn read_view(&self, client: &ControlClient) -> Result<SessionView> {
        let value = self.call(
            client,
            method::SESSION_VIEW,
            api::session_payload(&self.session_id),
        )?;
        decode(value, method::SESSION_VIEW)
    }

    /// The block a pane id names, if it is one of this session's.
    fn block_of(&self, pane: PaneRef) -> Result<String> {
        if pane.is_plugin {
            bail!("pane {} is not a terminal", pane.id);
        }
        match self.blocks.lookup(pane.id) {
            None => bail!("unknown pane {}; re-read the layout", pane.id),
            Some((_, session)) if session != self.session_id => {
                bail!("pane {} is not in this session", pane.id)
            }
            Some((block, _)) => Ok(block),
        }
    }

    /// The window a tab id names, if it is one of this session's.
    fn window_of(&self, tab: u64) -> Result<String> {
        match self.windows.lookup(tab) {
            None => bail!("unknown tab {tab}; re-read the layout"),
            Some((_, session)) if session != self.session_id => {
                bail!("tab {tab} is not in this session")
            }
            Some((window, _)) => Ok(window),
        }
    }

    /// The modes before a seed: reset, then what `modes` reports. Read
    /// before the snapshot, so it adds no round trip after it; the seed's own
    /// mode settings are applied over these once it is read, and then the
    /// switches in the dropped stream bytes ([`DroppedModes`]).
    fn modes_before_seed(&self, calls: &dyn BlockCalls) {
        self.modes.reset();
        match calls
            .block_call(method::TERMINAL_MODES, json!({}))
            .map_err(anyhow::Error::new)
            .and_then(|v| decode::<TerminalModes>(v, method::TERMINAL_MODES))
        {
            Ok(modes) => self.modes.set_from(&modes),
            Err(e) => log::debug!("rex attach: modes unread ({e:#}); keeping the seed's"),
        }
    }

    /// Attach steps 2-4 for `block` (see the module docs): own and size it
    /// when `take` on a read-write attach, open its stream past the
    /// snapshot, seed, and drop what the stream had received by the `format`
    /// reply. The stream records who the last `resize` it delivered up to
    /// the seed named as the owner ([`LiveStream::seeded_under`]).
    fn open_stream(&self, block: &str, take: bool) -> Result<(LiveStream, Vec<u8>)> {
        let client = self.client()?;
        if take && !self.read_only {
            match client.call_reply(
                method::SESSION_OWN_BLOCK,
                take_payload(&self.session_id, block),
                Instant::now() + self.tuning.call_timeout,
            ) {
                Ok(reply) => self.owner_from_reply(block, &reply),
                Err(e) => {
                    log::warn!("rex attach [{}]: own_block failed: {e}", self.bare);
                    self.take_failed(block);
                }
            }
            let (rows, cols) = self.current().requested;
            let args = json!({"columns": cols, "rows": rows});
            let payload = api::block_call_payload(&self.session_id, block, args);
            if let Err(e) = self.call(&client, method::TERMINAL_RESIZE, payload) {
                log::warn!("rex attach [{}]: resize failed: {e:#}", self.bare);
            }
        }
        let ticket =
            stream::request_ticket(&client, &self.session_id, block, self.tuning.call_timeout)?;
        let mut conn = DataConnection::open(&self.socket, &ticket, HANDSHAKE_TIMEOUT)?;
        let mut events = VecDeque::new();
        let deadline = Instant::now() + self.tuning.live_timeout;
        let mut seeded_under = loop {
            let left = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| anyhow!("rex terminal stream did not start in time"))?;
            self.drain_events();
            match conn.recv(left.min(POLL))? {
                Chunk::Message(RexStreamMsg::Resize(r)) => {
                    self.set_size(block, &r);
                    break self.owner_named(r.owner.as_deref());
                }
                Chunk::Message(other) => events.push_back(other),
                Chunk::Bytes(_) | Chunk::Idle => {}
                Chunk::Closed(reason) => {
                    bail!("rex data connection closed before its stream began: {reason:?}")
                }
            }
        };
        let calls = CoreCalls {
            core: self,
            client: &client,
            block,
        };
        self.modes_before_seed(&calls);
        let mut dropped = 0usize;
        let mut dropped_modes = DroppedModes::default();
        // The `format` reply is in: what the stream has received by now came
        // before it and is in the seed. Take only that, never wait for more;
        // what arrives later stays on the connection and is forwarded.
        let mut drop_received = || -> Result<()> {
            loop {
                match conn.recv_buffered()? {
                    Chunk::Bytes(b) => {
                        dropped += b.len();
                        dropped_modes.feed(&b);
                    }
                    Chunk::Message(RexStreamMsg::Resize(r)) => {
                        self.set_size(block, &r);
                        seeded_under = self.owner_named(r.owner.as_deref());
                    }
                    Chunk::Message(other) => events.push_back(other),
                    Chunk::Idle | Chunk::Closed(_) => return Ok(()),
                }
            }
        };
        let seed = build_seed(&calls, self.tuning.seed_cap, &mut drop_received)?;
        DecModeScanner::default().feed(&seed, &self.modes);
        dropped_modes.apply_to(&self.modes);
        log::debug!(
            "rex attach [{}]: seeded {} bytes (snapshot {:?} bytes skipped, {dropped} bytes \
             received before the format reply dropped, stream kept {} ms)",
            self.bare,
            seed.len(),
            conn.snapshot_discarded(),
            conn.keep_ms()
        );
        Ok((
            LiveStream {
                conn,
                block: block.to_owned(),
                events,
                seeded_under,
            },
            seed,
        ))
    }

    /// Probe `block` after its program reported an exit: `process` says
    /// whether it exited.
    fn probe_exited(&self, block: &str) -> Probe {
        let Ok(client) = self.client() else {
            return Probe::ControlLost;
        };
        let payload = api::block_call_payload(&self.session_id, block, json!({}));
        match self.call(&client, method::TERMINAL_PROCESS, payload) {
            Ok(v) => match decode::<TerminalProcess>(v, method::TERMINAL_PROCESS) {
                Ok(p) if p.last_exit.is_none() => Probe::Alive,
                _ => Probe::PaneGone,
            },
            Err(e) => e
                .downcast_ref::<RexError>()
                .and_then(probe_error)
                .unwrap_or(Probe::PaneGone),
        }
    }

    /// Probe whether `block` is still one of the session's blocks.
    fn probe_present(&self, block: &str) -> Probe {
        let Ok(client) = self.client() else {
            return Probe::ControlLost;
        };
        let payload = api::session_payload(&self.session_id);
        match self.call(&client, method::SESSION_LIST_BLOCKS, payload) {
            Ok(v) => match decode::<BlockList>(v, method::SESSION_LIST_BLOCKS) {
                Ok(list)
                    if list
                        .blocks
                        .iter()
                        .any(|b| b.block_id.as_deref() == Some(block)) =>
                {
                    Probe::Alive
                }
                Ok(_) => Probe::PaneGone,
                Err(_) => Probe::Alive,
            },
            Err(e) => e
                .downcast_ref::<RexError>()
                .and_then(probe_error)
                .unwrap_or(Probe::Alive),
        }
    }

    /// Re-point the stream at `target` (see the module docs).
    fn repoint(&self, target: Target) -> Result<()> {
        let _serial = lock(&self.repoint);
        if self.ending() || self.stream_ended.load(Ordering::SeqCst) {
            bail!("the rex attach has ended");
        }
        let old = self.current();
        if old.block == target.block {
            lock(&self.view).window = target.window;
            return Ok(());
        }
        let client = self.client()?;
        if !self.read_only {
            let payload = json!({"session_id": self.session_id, "block_ids": [old.block]});
            if let Err(e) = self.call(&client, method::SESSION_DISOWN_BLOCK, payload) {
                log::debug!("rex attach [{}]: disown on re-point: {e:#}", self.bare);
            }
        }
        let (ack, acked) = mpsc::sync_channel(1);
        self.cmds
            .send(StreamCmd::Close { ack })
            .map_err(|_| anyhow!("the rex attach stream has ended"))?;
        if acked.recv_timeout(REPOINT_CLOSE_WAIT).is_err() {
            log::warn!(
                "rex attach [{}]: the old stream was not closed in time",
                self.bare
            );
        }
        {
            let mut view = lock(&self.view);
            view.block = target.block.clone();
            view.window = target.window;
            view.size = None;
            view.owner = Owner::Unknown;
            view.reclaiming = false;
            view.take_retry_at = None;
        }
        match self.open_stream(&target.block, true) {
            Ok((stream, seed)) => self
                .cmds
                .send(StreamCmd::Adopt {
                    stream: Box::new(stream),
                    seed,
                })
                .map_err(|_| anyhow!("the rex attach stream has ended")),
            Err(e) => {
                let _ = self.cmds.send(StreamCmd::Failed {
                    why: format!("{e:#}"),
                });
                Err(e.context("re-point the rex attach"))
            }
        }
    }

    /// Disown (read-write), let the receiver close the stream, close the
    /// control connection. Runs once.
    fn teardown(&self) {
        if self.torn_down.swap(true, Ordering::SeqCst) {
            return;
        }
        self.outbox.close();
        let client = lock(&self.client).take();
        if let Some(client) = client
            && !self.read_only
            && client.is_alive()
        {
            let block = self.current().block;
            let payload = json!({"session_id": self.session_id, "block_ids": [block]});
            match client.call_timeout(method::SESSION_DISOWN_BLOCK, payload, TEARDOWN_CALL_TIMEOUT)
            {
                Ok(_) => log::debug!("rex attach [{}]: block disowned", self.bare),
                Err(e) => log::debug!("rex attach [{}]: disown on teardown: {e}", self.bare),
            }
        }
        // The client's last holder sends the close frame as it drops.
        log::debug!("rex attach [{}]: torn down", self.bare);
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        self.teardown();
    }
}

// ─── The stream ──────────────────────────────────────────────────────────────

/// One block's data connection and what it reported while it was seeded.
struct LiveStream {
    conn: DataConnection,
    block: String,
    events: VecDeque<RexStreamMsg>,
    /// The owner the last `resize` delivered up to the seed named: the
    /// size the seeded content was formatted for.
    seeded_under: Owner,
}

impl LiveStream {
    fn next(&mut self, timeout: Duration) -> Result<Chunk, stream::StreamError> {
        match self.events.pop_front() {
            Some(msg) => Ok(Chunk::Message(msg)),
            None => self.conn.recv(timeout),
        }
    }
}

/// What the receiver does after one step.
enum Flow {
    Continue,
    Return(Option<MuxServerMsg>),
}

/// The render half of a Rex attach. See the module docs.
pub struct RexReceiver {
    core: Arc<Core>,
    cmds: mpsc::Receiver<StreamCmd>,
    stream: Option<LiveStream>,
    pending: VecDeque<MuxServerMsg>,
    scanner: DecModeScanner,
    finished: bool,
    /// The terminal took a size under another owner since the last seed
    /// (read-write only; see the module docs).
    foreign_size: bool,
    /// The terminal is back under this attach after a foreign size: re-seed
    /// at the first stream item that is not a `resize`, once
    /// [`Tuning::reseed_interval`] has passed since `last_seed`.
    reseed_due: bool,
    /// When the client was last seeded (attach, re-point, reopen, re-seed).
    last_seed: Instant,
}

impl RexReceiver {
    /// End without a verdict.
    fn quit(&mut self) -> Option<MuxServerMsg> {
        self.finished = true;
        self.core.stream_ended.store(true, Ordering::SeqCst);
        self.pending.clear();
        drop(self.stream.take());
        None
    }

    /// End with an exit event.
    fn exit(&mut self, reason: &str) -> Option<MuxServerMsg> {
        log::info!("rex attach [{}]: stream ended: {reason}", self.core.bare);
        self.quit();
        Some(MuxServerMsg::Event(MuxEvent::Exit {
            reason: reason.to_owned(),
        }))
    }

    /// End after `probe`: an exit for a gone pane, session or connection, a
    /// plain end otherwise.
    fn end_after(&mut self, probe: Probe) -> Option<MuxServerMsg> {
        if self.core.ending() {
            return self.quit();
        }
        match probe.exit_reason() {
            Some(reason) => self.exit(reason),
            None => self.quit(),
        }
    }

    fn on_command(&mut self, cmd: StreamCmd) {
        match cmd {
            StreamCmd::Close { ack } => {
                if let Some(old) = self.stream.take() {
                    old.conn.close();
                }
                let _ = ack.send(());
            }
            StreamCmd::Adopt { stream, seed } => {
                let under = stream.seeded_under;
                self.stream = Some(*stream);
                self.seeded(&seed, under);
            }
            StreamCmd::Failed { why } => {
                log::warn!(
                    "rex attach [{}]: re-point failed, ending the stream: {why}",
                    self.core.bare
                );
                self.quit();
            }
        }
    }

    /// A new stream's `seed` is queued for the client: the scanner starts
    /// over, and the foreign-size note follows the owner the seeded content
    /// was sized for (`under`; see the module docs).
    fn seeded(&mut self, seed: &[u8], under: Owner) {
        self.scanner = DecModeScanner::default();
        self.pending.extend(seed_messages(seed));
        self.foreign_size = !self.core.read_only && under == Owner::Elsewhere;
        self.reseed_due = false;
        self.last_seed = Instant::now();
        if self.foreign_size {
            log::debug!(
                "rex attach [{}]: seeded while another client owns the block",
                self.core.bare
            );
        }
    }

    /// A due re-seed may run now: the interval since the last seed passed.
    fn reseed_allowed(&self) -> bool {
        self.last_seed.elapsed() >= self.core.tuning.reseed_interval
    }

    /// Note who a mid-stream `resize` names as the owner (read-write only;
    /// see the module docs): another client or none marks a foreign size,
    /// this attach's client after one makes a re-seed due.
    fn note_resize_owner(&mut self, r: &StreamResize) {
        if self.core.read_only {
            return;
        }
        match self.core.owner_named(r.owner.as_deref()) {
            Owner::Elsewhere => {
                self.foreign_size = true;
                self.reseed_due = false;
            }
            Owner::Ours if self.foreign_size => self.reseed_due = true,
            Owner::Ours | Owner::Unknown => {}
        }
    }

    /// Re-seed the current block after a foreign size: close its data
    /// connection with status 1000, then reopen it without a take.
    fn reseed(&mut self) -> Flow {
        let Some(old) = self.stream.take() else {
            return Flow::Continue;
        };
        log::debug!(
            "rex attach [{}]: the terminal is back at this attach's size; re-seeding",
            self.core.bare
        );
        let block = old.block;
        old.conn.close();
        self.reopen(block)
    }

    /// Open the current block's stream afresh with a new ticket and seed.
    fn reopen(&mut self, block: String) -> Flow {
        drop(self.stream.take());
        match self.core.open_stream(&block, false) {
            Ok((stream, seed)) => {
                let under = stream.seeded_under;
                self.stream = Some(stream);
                self.seeded(&seed, under);
                Flow::Continue
            }
            Err(e) => {
                log::warn!(
                    "rex attach [{}]: could not reopen the stream: {e:#}",
                    self.core.bare
                );
                let probe = if self.core.control_alive() {
                    self.core.probe_present(&block)
                } else {
                    Probe::ControlLost
                };
                Flow::Return(self.end_after(probe))
            }
        }
    }

    fn on_closed(&mut self, reason: CloseReason) -> Flow {
        if self.core.ending() {
            return Flow::Return(self.quit());
        }
        let Some(block) = self.stream.as_ref().map(|s| s.block.clone()) else {
            return Flow::Continue;
        };
        log::debug!(
            "rex attach [{}]: data connection closed: {reason:?}",
            self.core.bare
        );
        match reason {
            CloseReason::BlockClosed => {
                let probe = match self.core.probe_present(&block) {
                    Probe::Alive => Probe::PaneGone,
                    other => other,
                };
                Flow::Return(self.end_after(probe))
            }
            CloseReason::KeepaliveTimeout
            | CloseReason::Dropped(_)
            | CloseReason::ProviderCanceled(_) => {
                let resumed = match self.stream.as_mut() {
                    Some(s) => s.conn.resume(&self.core.socket, HANDSHAKE_TIMEOUT),
                    None => return Flow::Continue,
                };
                match resumed {
                    Ok(()) => {
                        log::debug!(
                            "rex attach [{}]: stream resumed after {} bytes",
                            self.core.bare,
                            self.stream.as_ref().map_or(0, |s| s.conn.consumed())
                        );
                        Flow::Continue
                    }
                    Err(e) => {
                        log::debug!(
                            "rex attach [{}]: resume failed ({e}); taking a new ticket",
                            self.core.bare
                        );
                        self.reopen(block)
                    }
                }
            }
            CloseReason::ReconnectRequired | CloseReason::Other { .. } => self.reopen(block),
            CloseReason::Ended
            | CloseReason::ProviderUnavailable(_)
            | CloseReason::ProviderFailed(_) => {
                let probe = self.core.probe_present(&block);
                Flow::Return(self.end_after(probe))
            }
        }
    }

    fn step(&mut self) -> Flow {
        self.core.drain_events();
        let chunk = match self.stream.as_mut() {
            Some(stream) => stream.next(POLL),
            None => {
                // Between a re-point's close and its new stream.
                match self.cmds.recv_timeout(POLL) {
                    Ok(cmd) => self.on_command(cmd),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return Flow::Return(self.quit()),
                }
                return Flow::Continue;
            }
        };
        // A due re-seed waits out every `resize` read together, so the flips
        // coalesce, and the interval since the last seed, so alternating
        // owners re-seed at most once per interval; until then output is
        // forwarded. Output read off the old stream now is in the new seed.
        if self.reseed_due
            && self.reseed_allowed()
            && matches!(
                chunk,
                Ok(Chunk::Bytes(_) | Chunk::Idle | Chunk::Message(RexStreamMsg::Theme(_)))
            )
        {
            return self.reseed();
        }
        match chunk {
            Ok(Chunk::Bytes(bytes)) => {
                self.scanner.feed(&bytes, &self.core.modes);
                Flow::Return(Some(MuxServerMsg::Render(bytes)))
            }
            Ok(Chunk::Message(RexStreamMsg::Resize(r))) => {
                if let Some(stream) = self.stream.as_ref() {
                    self.core.set_size(&stream.block, &r);
                    self.note_resize_owner(&r);
                }
                Flow::Continue
            }
            Ok(Chunk::Message(RexStreamMsg::Theme(_))) => Flow::Continue,
            Ok(Chunk::Message(RexStreamMsg::ChildExited(c))) => {
                if self.core.ending() {
                    return Flow::Return(self.quit());
                }
                let Some(block) = self.stream.as_ref().map(|s| s.block.clone()) else {
                    return Flow::Continue;
                };
                log::debug!(
                    "rex attach [{}]: program exited with {}",
                    self.core.bare,
                    c.exit_code
                );
                match self.core.probe_exited(&block) {
                    Probe::Alive => Flow::Continue,
                    probe => Flow::Return(self.end_after(probe)),
                }
            }
            Ok(Chunk::Idle) => {
                if !self.core.control_alive() && !self.core.ending() {
                    return Flow::Return(self.exit(CONTROL_LOST_REASON));
                }
                Flow::Continue
            }
            Ok(Chunk::Closed(reason)) => self.on_closed(reason),
            Err(e) => {
                log::warn!("rex attach [{}]: {e}; ending the stream", self.core.bare);
                Flow::Return(self.quit())
            }
        }
    }
}

impl MuxReceiver for RexReceiver {
    fn recv(&mut self) -> Option<MuxServerMsg> {
        let woke = Instant::now();
        loop {
            if let Some(msg) = self.pending.pop_front() {
                return Some(msg);
            }
            if self.finished {
                return None;
            }
            if self.core.ending() {
                return self.quit();
            }
            while let Ok(cmd) = self.cmds.try_recv() {
                self.on_command(cmd);
            }
            if !self.pending.is_empty() || self.finished {
                continue;
            }
            if let Flow::Return(msg) = self.step() {
                return msg;
            }
            if woke.elapsed() >= WAKE {
                return Some(MuxServerMsg::Other);
            }
        }
    }
}

impl Drop for RexReceiver {
    fn drop(&mut self) {
        self.core.stream_ended.store(true, Ordering::SeqCst);
    }
}

// ─── The sender ──────────────────────────────────────────────────────────────

/// The input/control half of a Rex attach. See the module docs.
pub struct RexSender {
    core: Arc<Core>,
}

impl RexSender {
    /// Whether input must be dropped (read-only attach); logs the drop.
    fn refuse_input(&self, what: &str) -> bool {
        if self.core.read_only {
            log::trace!(
                "rex attach [{}]: dropping {what} (read-only attach)",
                self.core.bare
            );
        }
        self.core.read_only
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.core.tuning.input_wait
    }

    /// The attached block, after queueing a take of it when this read-write
    /// attach tracks ownership, does not own the block, no take of it is
    /// already on its way and no failed take's back-off is running (see the
    /// module docs). `Err` only when the take could not be queued.
    fn reclaim_if_needed(&self, deadline: Instant) -> Result<String> {
        if self.core.read_only || self.core.client_id.is_none() {
            return Ok(self.core.current().block);
        }
        self.core.drain_events();
        let block = {
            let mut view = lock(&self.core.view);
            let backing_off = view.take_retry_at.is_some_and(|at| Instant::now() < at);
            if view.owner == Owner::Ours || view.reclaiming || backing_off {
                return Ok(view.block.clone());
            }
            view.take_retry_at = None;
            view.reclaiming = true;
            view.block.clone()
        };
        log::debug!(
            "rex attach [{}]: the block is not ours; taking it back",
            self.core.bare
        );
        let queued = self.core.outbox.push(
            Op::Own {
                block: block.clone(),
            },
            deadline,
        );
        if let Err(e) = queued {
            self.core.clear_reclaiming(&block);
            return Err(e);
        }
        Ok(block)
    }

    /// Write `text` to the attached block, taking it back first when needed.
    fn write(&self, text: &str) -> Result<()> {
        let deadline = self.deadline();
        let block = self.reclaim_if_needed(deadline)?;
        self.write_to(&block, text, deadline)
    }

    fn write_to(&self, block: &str, text: &str, deadline: Instant) -> Result<()> {
        for piece in utf8_chunks(text, WRITE_CHUNK) {
            self.core.outbox.push(
                Op::Write {
                    block: block.to_owned(),
                    data: piece.to_owned(),
                },
                deadline,
            )?;
        }
        Ok(())
    }

    fn drop_mouse(&self, why: &str) {
        let n = self.core.dropped_mouse.fetch_add(1, Ordering::Relaxed) + 1;
        log::trace!(
            "rex attach [{}]: dropping wheel event ({why}; {n} dropped)",
            self.core.bare
        );
    }

    /// The window holding `block` in a fresh view, when `block` is a
    /// terminal there.
    fn locate_terminal(&self, block: &str) -> Result<Target> {
        let client = self.core.client()?;
        let view = self.core.read_view(&client)?;
        let place = layout::locate(&view, block).context("the pane is not placed in a window")?;
        if !layout::is_terminal_in(place.window, block) {
            bail!("the pane is not a terminal");
        }
        Ok(Target {
            block: block.to_owned(),
            window: place.window.window_id.clone().unwrap_or_default(),
        })
    }
}

impl MuxSender for RexSender {
    fn go_to_tab(&mut self, tab_id: u64) -> Result<()> {
        let window = self.core.window_of(tab_id)?;
        let client = self.core.client()?;
        let view = self.core.read_view(&client)?;
        let found = layout::find_window(&view, &window).context("the tab is gone")?;
        let block = layout::terminal_target(found).context(NO_TERMINAL_MSG)?;
        let target = Target {
            block: block.to_owned(),
            window: window.clone(),
        };
        if !self.core.read_only {
            let payload = json!({"session_id": self.core.session_id, "window_id": window});
            self.core
                .call(&client, method::SESSION_FOCUS_WINDOW, payload)?;
        }
        self.core.repoint(target)
    }

    fn focus_pane(&mut self, pane: PaneRef) -> Result<()> {
        let block = self.core.block_of(pane)?;
        let target = self.locate_terminal(&block)?;
        if !self.core.read_only {
            let client = self.core.client()?;
            let payload = json!({"session_id": self.core.session_id, "block_id": block});
            self.core
                .call(&client, method::SESSION_FOCUS_BLOCK, payload)?;
        }
        self.core.repoint(target)
    }

    fn relay_teardown_flag(&self) -> Option<Arc<AtomicBool>> {
        Some(Arc::clone(&self.core.relay_ending))
    }

    /// The block the stream shows now, as its pane id: it follows every
    /// re-point (`focus_pane`, `go_to_tab`), so a pane stream that excludes
    /// this attach follows it across panes and windows.
    fn attached_pane(&self) -> Option<PaneRef> {
        let block = self.core.current().block;
        Some(PaneRef::terminal(
            self.core.blocks.assign(&block, &self.core.session_id),
        ))
    }

    fn toggle_fullscreen(&mut self, pane: PaneRef, hint: FullscreenHint) -> Result<()> {
        // Rex zoom has no floating-pane variants to choose between.
        let _ = hint;
        if self.core.read_only {
            bail!(READ_ONLY_REFUSAL);
        }
        let block = self.core.block_of(pane)?;
        let client = self.core.client()?;
        let payload = json!({"session_id": self.core.session_id, "block_id": block});
        self.core
            .call(&client, method::SESSION_ZOOM_BLOCK, payload)
            .map(drop)
    }

    fn has_sync_layout(&self) -> bool {
        true
    }

    fn query_layout_result(&mut self) -> Option<Result<LayoutSnapshot>> {
        Some(attach_layout(&self.core))
    }

    fn query_layout(&mut self) -> Result<()> {
        log::debug!("rex attach: in-band layout query ignored (answered out of band)");
        Ok(())
    }

    fn send_input_chars(&mut self, text: &str) -> Result<()> {
        if self.refuse_input("text input") {
            return Ok(());
        }
        self.write(&input_payload(text, self.core.modes.bracketed_paste()))
    }

    fn send_input_bytes(&mut self, bytes: Vec<u8>) -> Result<()> {
        if self.refuse_input("byte input") {
            return Ok(());
        }
        match String::from_utf8(bytes) {
            Ok(text) => self.write(&text),
            Err(e) => {
                if let Some(more) = self.core.refused_input.allow() {
                    log::warn!(
                        "rex attach [{}]: refusing {} bytes of input that are not UTF-8 \
                         (rex takes text only; {more} more refused since the last warning)",
                        self.core.bare,
                        e.as_bytes().len()
                    );
                }
                Ok(())
            }
        }
    }

    fn send_mouse(&mut self, kind: MuxMouseKind, col: u16, row: u16) -> Result<()> {
        if self.refuse_input("wheel event") {
            return Ok(());
        }
        // A wheel is the user's: take the block back even when it is dropped.
        let deadline = self.deadline();
        let reclaimed = self.reclaim_if_needed(deadline);
        if !self.core.modes.mouse_any() {
            // The wheel is dropped either way: a take that could not be
            // queued is not this event's failure.
            if let Err(e) = reclaimed {
                log::debug!(
                    "rex attach [{}]: no take for a dropped wheel event: {e:#}",
                    self.core.bare
                );
            }
            self.drop_mouse("mouse reporting is off");
            return Ok(());
        }
        let block = reclaimed?;
        match encode_wheel(kind, col, row, self.core.modes.sgr_mouse()) {
            Some(report) => self.write_to(&block, &report, deadline),
            None => {
                self.drop_mouse("position beyond the legacy encoding");
                Ok(())
            }
        }
    }

    fn send_resize(&mut self, rows: u16, cols: u16) -> Result<()> {
        if self.core.ending() {
            return Ok(());
        }
        lock(&self.core.view).requested = (rows, cols);
        if self.core.read_only {
            return Ok(());
        }
        let deadline = self.deadline();
        let block = self.reclaim_if_needed(deadline)?;
        self.core
            .outbox
            .push(Op::Resize { block, cols, rows }, deadline)
    }

    fn send_client_exited(&mut self) -> Result<()> {
        self.core.teardown();
        Ok(())
    }

    fn box_clone(&self) -> Box<dyn MuxSender> {
        Box::new(Self {
            core: Arc::clone(&self.core),
        })
    }
}

/// The session's layout at the attach's size, with the attached block's tab
/// marked active and the attached pane focused in it.
fn attach_layout(core: &Core) -> Result<LayoutSnapshot> {
    let client = core.client()?;
    let view = core.read_view(&client)?;
    let mut titles = HashMap::new();
    for block in layout::unlabelled_terminals(&view) {
        let payload = api::block_call_payload(&core.session_id, block, json!({}));
        match client.call_timeout(method::TERMINAL_TITLE, payload, core.tuning.call_timeout) {
            Ok(value) => {
                let title: TerminalTitle = decode(value, method::TERMINAL_TITLE)?;
                if !title.title.is_empty() {
                    titles.insert(block.to_owned(), title.title);
                }
            }
            Err(RexError::Server { .. }) => {}
            Err(e) => return Err(anyhow::Error::new(e)),
        }
    }
    let mut snapshot = layout::transcode(
        &view,
        &core.session_id,
        core.grid(),
        &titles,
        &core.blocks,
        &core.windows,
    );
    core.agents.stamp(&mut snapshot);
    let pane = core.blocks.assign(&core.current().block, &core.session_id);
    mark_attached(&mut snapshot, pane);
    Ok(snapshot)
}

/// Mark the tab holding `pane` as the active one and `pane` as its focus.
fn mark_attached(snapshot: &mut LayoutSnapshot, pane: u32) {
    let holds =
        |t: &crate::multiplexer::TabSnapshot| t.panes.iter().any(|p| p.id == pane && !p.is_plugin);
    let Some(index) = snapshot.tabs.iter().position(holds) else {
        return;
    };
    for (i, tab) in snapshot.tabs.iter_mut().enumerate() {
        tab.active = i == index;
        if i == index {
            for p in &mut tab.panes {
                p.is_focused = p.id == pane && !p.is_plugin;
            }
        }
    }
}

// ─── Opening ─────────────────────────────────────────────────────────────────

/// What [`open_attach`] needs from the backend.
pub struct AttachParams<'a> {
    pub socket: &'a Path,
    /// The muxr session name (the session's uuid).
    pub bare: &'a str,
    /// The Rex session id (`session:<uuid>`).
    pub session_id: String,
    pub rows: u16,
    pub cols: u16,
    pub read_only: bool,
    pub resume: &'a ResumeTarget,
    pub blocks: Arc<BlockRegistry>,
    pub windows: Arc<WindowRegistry>,
    /// The event kernel's agent rows.
    pub agents: Arc<RexAgents>,
    pub tuning: Tuning,
}

/// Open an attach (see the module docs).
pub fn open_attach(p: AttachParams<'_>) -> Result<DualHandle> {
    open_attach_core(p).map(|(_, handle)| handle)
}

/// [`open_attach`], also handing back the shared state.
fn open_attach_core(p: AttachParams<'_>) -> Result<(Arc<Core>, DualHandle)> {
    // Only a read-write attach follows the block's owner, and queues only
    // owner changes; a read-only one lets its connection drop events.
    let (client, events) = if p.read_only {
        (
            ControlClient::connect(p.socket, DEFAULT_CONNECT_TIMEOUT)?,
            None,
        )
    } else {
        let (client, events) = ControlClient::connect_with_event_filter(
            p.socket,
            DEFAULT_CONNECT_TIMEOUT,
            owner_changes_only,
        )?;
        (client, Some(events))
    };
    let attached = client
        .call_timeout(
            method::SESSION_ATTACH,
            api::session_payload(&p.session_id),
            p.tuning.call_timeout,
        )
        .map_err(|e| match e.code() {
            Some(ErrorCode::SessionNotFound) => {
                anyhow::Error::new(UnknownSession::new(p.bare)).context(UNKNOWN_SESSION_MSG)
            }
            _ => anyhow::Error::new(e),
        })?;
    let AttachResult { client_id, view } = decode(attached, method::SESSION_ATTACH)?;
    let client_id = client_id.or_else(|| client.client_id().map(str::to_owned));
    // Without its own id the attach cannot tell its ownership from another
    // client's: it drops its events and does not track the owner.
    let events = match client_id {
        Some(_) => events.map(Mutex::new),
        None => {
            if !p.read_only {
                log::debug!(
                    "rex open_attach session='{}': no client id; ownership not tracked",
                    p.bare
                );
            }
            None
        }
    };
    let target = select_target(&view, &p.session_id, p.resume, &p.blocks, &p.windows)?;
    let focused = layout::focused_block(&view) == Some(target.block.as_str());

    let (cmds, cmd_rx) = mpsc::channel();
    let outbox = Arc::new(Outbox::new(p.tuning.outbox_cap));
    let core = Arc::new(Core {
        socket: p.socket.to_path_buf(),
        session_id: p.session_id.clone(),
        bare: p.bare.to_owned(),
        read_only: p.read_only,
        tuning: p.tuning,
        client: Mutex::new(Some(Arc::new(client))),
        client_id,
        events,
        blocks: p.blocks,
        windows: p.windows,
        agents: p.agents,
        view: Mutex::new(AttachView {
            block: target.block.clone(),
            window: target.window.clone(),
            size: None,
            requested: (p.rows, p.cols),
            owner: Owner::Unknown,
            owner_seq: 0,
            reclaiming: false,
            take_retry_at: None,
        }),
        modes: ModeState::default(),
        relay_ending: Arc::new(AtomicBool::new(false)),
        torn_down: AtomicBool::new(false),
        stream_ended: AtomicBool::new(false),
        cmds,
        outbox: Arc::clone(&outbox),
        repoint: Mutex::new(()),
        dropped_mouse: AtomicU64::new(0),
        refused_input: RateLimit::default(),
    });
    {
        let weak = Arc::downgrade(&core);
        let session_id = p.session_id.clone();
        thread::Builder::new()
            .name("rex-attach-input".into())
            .spawn(move || worker_loop(&outbox, &weak, &session_id))
            .context("spawn the rex input thread")?;
    }
    log::debug!(
        "rex open_attach session='{}' {}x{} read_only={} block chosen{}",
        p.bare,
        p.rows,
        p.cols,
        p.read_only,
        if p.resume.is_empty() {
            ""
        } else {
            " from a resume hint"
        }
    );
    let (stream, seed) = core.open_stream(&target.block, true)?;
    let resumed_view = (!p.resume.is_empty() || !focused).then(|| ResumedView {
        space_id: String::new(),
        tab_id: core.windows.assign(&target.window, &p.session_id),
        pane: PaneRef::terminal(core.blocks.assign(&target.block, &p.session_id)),
    });
    let under = stream.seeded_under;
    let mut receiver = RexReceiver {
        core: Arc::clone(&core),
        cmds: cmd_rx,
        stream: Some(stream),
        pending: VecDeque::new(),
        scanner: DecModeScanner::default(),
        finished: false,
        foreign_size: false,
        reseed_due: false,
        last_seed: Instant::now(),
    };
    receiver.seeded(&seed, under);
    let handle = DualHandle {
        sender: Box::new(RexSender {
            core: Arc::clone(&core),
        }),
        receiver: Box::new(receiver),
        session_name: p.bare.to_owned(),
        resumed_view,
    };
    Ok((core, handle))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::net::UnixStream;
    use std::thread::JoinHandle;

    use tungstenite::handshake::server::{ErrorResponse, Request, Response};
    use tungstenite::protocol::CloseFrame;
    use tungstenite::protocol::frame::coding::CloseCode;
    use tungstenite::{Message, WebSocket};

    use super::super::control::tests::welcome_json;
    use super::super::ws::tests::Scratch;

    type Ws = WebSocket<UnixStream>;

    const BARE: &str = "0000000a-0000-4000-8000-000000000001";
    const S: &str = "session:0000000a-0000-4000-8000-000000000001";
    const OTHER: &str = "session:0000000b-0000-4000-8000-000000000002";
    const NONCE: u64 = 4_242_424_242;
    /// The attach's own client id, as the fake's `session.attach` names it.
    const ME: &str = "client:c";
    /// Another client of the session: a desktop.
    const DESK: &str = "client:desk";
    const TICKET: &str = "AAECAwQFBgcICQoLDA0ODw";
    const T: Duration = Duration::from_secs(5);

    // ─── Pure parts ──────────────────────────────────────────────────────

    fn term(id: &str) -> Value {
        json!({"block_id": id, "creator_name": "com.superlogical.terminal"})
    }

    fn plugin(id: &str) -> Value {
        json!({"block_id": id, "label": "files", "creator_name": "com.superlogical.files"})
    }

    /// Window w1: a1 | a2 tiled, a1 focused. Window w2: plugin p1 (focused)
    /// tiled, terminal t3 floating.
    fn view_json() -> Value {
        json!({"revision": 2, "session_id": S, "active_window_id": "window:w1",
        "windows": [
            {"window_id": "window:w1", "label": "main", "focused_block_id": "block:a1",
             "layers": [{"layer_id": "layer:1", "kind": "tiled", "bounds": [0, 0, 1, 1],
                "layout": {"rect": [0, 0, 1, 1], "split": {"split_id": "split:1",
                    "direction": "horizontal", "ratio": 0.5,
                    "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:a1"},
                    "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:a2"}}},
                "blocks": [term("block:a1"), term("block:a2")]}]},
            {"window_id": "window:w2", "label": "tools", "focused_block_id": "block:p1",
             "layers": [
                {"layer_id": "layer:2", "kind": "tiled", "bounds": [0, 0, 1, 1],
                 "layout": {"rect": [0, 0, 1, 1], "block_id": "block:p1"},
                 "blocks": [plugin("block:p1")]},
                {"layer_id": "layer:3", "kind": "floating", "bounds": [0.1, 0.1, 0.8, 0.8],
                 "layout": {"rect": [0.1, 0.1, 0.8, 0.8], "block_id": "block:t3"},
                 "blocks": [term("block:t3")]}]}
        ]})
    }

    fn view() -> SessionView {
        serde_json::from_value(view_json()).unwrap()
    }

    struct Regs {
        blocks: Arc<BlockRegistry>,
        windows: Arc<WindowRegistry>,
        agents: Arc<RexAgents>,
    }

    impl Regs {
        fn new() -> Self {
            let regs = Self {
                blocks: Arc::new(BlockRegistry::new()),
                windows: Arc::new(WindowRegistry::new()),
                agents: Arc::new(RexAgents::new()),
            };
            for b in ["block:a1", "block:a2", "block:p1", "block:t3"] {
                regs.blocks.assign(b, S);
            }
            regs.blocks.assign("block:x", OTHER);
            for w in ["window:w1", "window:w2"] {
                regs.windows.assign(w, S);
            }
            regs.windows.assign("window:x", OTHER);
            regs
        }

        fn pane(&self, block: &str) -> u32 {
            self.blocks.pane_of(block).unwrap()
        }

        fn tab(&self, window: &str) -> u64 {
            self.windows.tab_of(window).unwrap()
        }
    }

    #[test]
    fn target_selection_follows_the_resume_ladder() {
        let regs = Regs::new();
        let v = view();
        let pick = |resume: ResumeTarget| {
            select_target(&v, S, &resume, &regs.blocks, &regs.windows).map(|t| t.block)
        };
        let hint = |tab: Option<&str>, pane: Option<&str>| ResumeTarget {
            space_id: None,
            tab_id: tab.map(|w| regs.tab(w)),
            pane_id: pane.map(|b| regs.pane(b)),
        };
        // Resume pane, corroborated by its tab.
        assert_eq!(
            pick(hint(Some("window:w1"), Some("block:a2"))).unwrap(),
            "block:a2"
        );
        // A pane-only hint is ignored; a pane outside the hinted tab too.
        assert_eq!(pick(hint(None, Some("block:a2"))).unwrap(), "block:a1");
        assert_eq!(
            pick(hint(Some("window:w2"), Some("block:a2"))).unwrap(),
            "block:t3"
        );
        // Resume tab: its focused block is a plugin, so its first terminal.
        assert_eq!(pick(hint(Some("window:w2"), None)).unwrap(), "block:t3");
        // Focused block of the active window.
        assert_eq!(pick(ResumeTarget::default()).unwrap(), "block:a1");
        // Another session's ids fall through.
        let foreign = ResumeTarget {
            space_id: None,
            tab_id: Some(regs.tab("window:x")),
            pane_id: Some(regs.pane("block:x")),
        };
        assert_eq!(pick(foreign).unwrap(), "block:a1");
        // A plugin pane is never a target, even when named.
        assert_eq!(
            pick(hint(Some("window:w2"), Some("block:p1"))).unwrap(),
            "block:t3"
        );
        let target = select_target(
            &v,
            S,
            &hint(Some("window:w2"), None),
            &regs.blocks,
            &regs.windows,
        )
        .unwrap();
        assert_eq!(target.window, "window:w2");

        // Active window focused on a plugin: its first terminal.
        let mut j = view_json();
        j["active_window_id"] = json!("window:w2");
        let v2: SessionView = serde_json::from_value(j).unwrap();
        let t = select_target(
            &v2,
            S,
            &ResumeTarget::default(),
            &regs.blocks,
            &regs.windows,
        );
        assert_eq!(t.unwrap().block, "block:t3");

        // No terminal at all.
        let none: SessionView = serde_json::from_value(json!({"session_id": S,
            "active_window_id": "window:w2", "windows": [{"window_id": "window:w2",
            "focused_block_id": "block:p1", "layers": [{"kind": "tiled",
            "layout": {"rect": [0, 0, 1, 1], "block_id": "block:p1"},
            "blocks": [plugin("block:p1")]}]}]}))
        .unwrap();
        let err = select_target(
            &none,
            S,
            &ResumeTarget::default(),
            &regs.blocks,
            &regs.windows,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), NO_TERMINAL_MSG);
    }

    #[test]
    fn mode_prefix_and_line_start() {
        assert_eq!(
            mode_prefix(b"\x1b[?1h\x1b[?66h\x1b[4h\x1b[?2004l123\r\n"),
            b"\x1b[?1h\x1b[?66h\x1b[4h\x1b[?2004l"
        );
        assert_eq!(mode_prefix(b"\x1b[0m\x1b[?1hx"), b"");
        assert_eq!(mode_prefix(b"\x1b[?h"), b"");
        assert_eq!(mode_prefix(b"plain"), b"");
        assert_eq!(from_line_start(b"12\r\nabc\r\n"), b"abc\r\n");
        assert_eq!(from_line_start(b"no line end"), b"no line end");
        let small = b"\x1b[?2004habc\r\n".to_vec();
        assert_eq!(bound_in_memory(&small, 1024), small);
    }

    /// `format` and `blob_read` over an in-memory output, honouring
    /// `max_bytes` and recording the reads.
    struct MemCalls {
        output: Vec<u8>,
        reads: Mutex<Vec<(String, u64)>>,
    }

    impl BlockCalls for MemCalls {
        fn block_call(&self, method: &str, args: Value) -> Result<Value, RexError> {
            let max = args["max_bytes"].as_u64().unwrap() as usize;
            let total = self.output.len();
            let text = |from: usize, len: usize| {
                String::from_utf8(self.output[from..(from + len).min(total)].to_vec()).unwrap()
            };
            match method {
                method::TERMINAL_FORMAT => {
                    lock(&self.reads).push(("format".into(), 0));
                    let content = text(0, max);
                    let more = content.len() < total;
                    let mut r = json!({"content": content, "total": total, "eof": !more});
                    if more {
                        r["id"] = json!(9);
                    }
                    Ok(r)
                }
                method::TERMINAL_BLOB_READ => {
                    assert_eq!(args["id"], 9);
                    let offset = args["offset"].as_u64().unwrap();
                    lock(&self.reads).push(("blob_read".into(), offset));
                    let data = text(offset as usize, max);
                    let eof = offset as usize + data.len() >= total;
                    Ok(json!({"id": 9, "data": data, "total": total, "eof": eof}))
                }
                other => panic!("unexpected {other}"),
            }
        }
    }

    const PREFIX: &str = "\x1b[?1h\x1b[?2004h";
    const SUFFIX: &str = "\x1b[5;25r\x1b[30;3H\x1b[0m\x1b(0";

    fn deep_output(lines: usize) -> Vec<u8> {
        let mut out = PREFIX.to_owned();
        for i in 1..=lines {
            out.push_str(&format!("line-{i:07}\r\n"));
        }
        out.push_str("$ ");
        out.push_str(SUFFIX);
        out.into_bytes()
    }

    #[test]
    fn a_seed_larger_than_the_cap_is_its_mode_prefix_and_a_line_aligned_tail() {
        // ~1.7 MB: more than one page, so the tail is paged from the end.
        let calls = MemCalls {
            output: deep_output(120_000),
            reads: Mutex::default(),
        };
        let total = calls.output.len() as u64;
        let cap = 64 * 1024;
        // The snapshot hook runs once, right after `format`, before a page.
        let mut seen = Vec::new();
        let seed = build_seed(&calls, cap, &mut || {
            seen.push(lock(&calls.reads).len());
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, [1]);
        assert!(seed.len() <= cap, "{} > {cap}", seed.len());
        assert!(seed.starts_with(PREFIX.as_bytes()));
        let body = &seed[PREFIX.len()..];
        assert!(
            body.starts_with(b"line-"),
            "the tail starts at a line start"
        );
        assert!(seed.ends_with(format!("line-0120000\r\n$ {SUFFIX}").as_bytes()));
        let reads = lock(&calls.reads).clone();
        assert_eq!(reads[0].0, "format");
        assert!(
            reads[1..]
                .iter()
                .all(|(m, off)| m == "blob_read" && *off >= total - cap as u64),
            "only the tail is read: {reads:?}"
        );

        // Within the cap, the whole output, paged.
        let calls = MemCalls {
            output: deep_output(120_000),
            reads: Mutex::default(),
        };
        let seed = build_seed(&calls, SEED_CAP, &mut || Ok(())).unwrap();
        assert_eq!(seed, calls.output);
        assert!(lock(&calls.reads).len() >= 2);

        // One page, over a small cap: bounded in memory the same way.
        let calls = MemCalls {
            output: deep_output(5_000),
            reads: Mutex::default(),
        };
        let seed = build_seed(&calls, 4096, &mut || Ok(())).unwrap();
        assert!(seed.len() <= 4096);
        assert!(seed.starts_with(format!("{PREFIX}line-").as_bytes()));
        assert!(seed.ends_with(SUFFIX.as_bytes()));

        // The messages: the reset first, chunks of at most 64 KiB.
        let msgs = seed_messages(&vec![b'x'; 150_000]);
        assert_eq!(msgs.len(), 3);
        let MuxServerMsg::Render(first) = &msgs[0] else {
            panic!()
        };
        assert!(first.starts_with(SEED_RESET));
    }

    #[test]
    fn wheel_and_paste_encodings() {
        assert_eq!(
            encode_wheel(MuxMouseKind::WheelUp, 3, 4, true).unwrap(),
            "\x1b[<64;4;5M"
        );
        assert_eq!(
            encode_wheel(MuxMouseKind::WheelDown, 0, 0, false).unwrap(),
            "\x1b[Ma!!"
        );
        // A legacy coordinate past printable ASCII cannot be sent as text.
        assert!(encode_wheel(MuxMouseKind::WheelUp, 200, 0, false).is_none());
        assert_eq!(
            input_payload("ls\n-l\n", true),
            "\x1b[200~ls\n-l\n\x1b[201~"
        );
        assert_eq!(input_payload("ls -l", true), "\x1b[200~ls -l\x1b[201~");
        assert_eq!(input_payload("ls -l\n", true), "ls -l\n", "a typed line");
        assert_eq!(input_payload("ls\n-l\n", false), "ls\n-l\n");
        assert_eq!(input_payload("\r", true), "\r");
        assert_eq!(utf8_chunks("aé€", 2), ["a", "é", "€"]);
        let modes = ModeState::default();
        let mut scanner = DecModeScanner::default();
        scanner.feed(b"\x1b[?1000;10", &modes);
        scanner.feed(b"06h", &modes);
        assert!(modes.mouse_any() && modes.sgr_mouse());
        scanner.feed(b"\x1b[?1000l", &modes);
        assert!(!modes.mouse_any());
    }

    #[test]
    fn mark_attached_moves_the_active_tab_and_focus() {
        let regs = Regs::new();
        let mut snap = layout::transcode(
            &view(),
            S,
            Grid { cols: 80, rows: 24 },
            &HashMap::new(),
            &regs.blocks,
            &regs.windows,
        );
        mark_attached(&mut snap, regs.pane("block:t3"));
        assert!(!snap.tabs[0].active && snap.tabs[1].active);
        let focused: Vec<_> = snap.tabs[1]
            .panes
            .iter()
            .filter(|p| p.is_focused)
            .map(|p| p.id)
            .collect();
        assert_eq!(focused, [regs.pane("block:t3")]);
    }

    // ─── A fake Rex server ───────────────────────────────────────────────

    #[derive(Debug, Clone)]
    struct Call {
        conn: usize,
        method: String,
        payload: Value,
    }

    enum Answer {
        Ok(Value),
        /// A result whose `seq` is this one, not the last event's.
        OkAt(Value, u64),
        Fail(&'static str, u16),
        /// Never answer.
        Hang,
        /// Drop the control connection.
        DropConn,
    }

    enum DataAct {
        Send(Vec<u8>, mpsc::SyncSender<()>),
        Close(u16, &'static str),
    }

    /// An event payload for a control connection, and its sent signal.
    type EventPush = (Value, mpsc::SyncSender<()>);

    #[derive(Default)]
    struct State {
        calls: Vec<Call>,
        controls: usize,
        /// Event pushers, one per control connection.
        events: Vec<mpsc::Sender<EventPush>>,
        data: Vec<mpsc::Sender<DataAct>>,
        /// Stream bytes sent on each data connection.
        sent: Vec<u64>,
        /// The owner a new data connection's opening `resize` names; `None`
        /// names the attach's own client.
        opening_owner: Option<&'static str>,
        /// Neither the welcome nor `session.attach` names a client id.
        anonymous: bool,
    }

    type Shared = Arc<Mutex<State>>;
    type Handler = Arc<dyn Fn(&Shared, &str, &Value) -> Answer + Send + Sync>;

    fn record(shared: &Shared, conn: usize, method: &str, payload: Value) {
        lock(shared).calls.push(Call {
            conn,
            method: method.to_owned(),
            payload,
        });
    }

    /// Send `bytes` on data connection `index` (the latest when `None`) and
    /// wait until they are written.
    fn push_data(shared: &Shared, index: Option<usize>, bytes: &[u8]) {
        let tx = {
            let st = lock(shared);
            let i = index.unwrap_or(st.data.len() - 1);
            st.data[i].clone()
        };
        let (ack, acked) = mpsc::sync_channel(1);
        tx.send(DataAct::Send(bytes.to_vec(), ack)).unwrap();
        acked.recv_timeout(T).unwrap();
    }

    fn close_data(shared: &Shared, code: u16, reason: &'static str) {
        let tx = lock(shared).data.last().unwrap().clone();
        tx.send(DataAct::Close(code, reason)).unwrap();
    }

    fn marker_apc(json: &Value) -> Vec<u8> {
        let mut v = format!("\x1b_rex1;{NONCE};").into_bytes();
        v.extend_from_slice(json.to_string().as_bytes());
        v.extend_from_slice(b"\x1b\\");
        v
    }

    fn resize_apc(cols: u32, rows: u32) -> Vec<u8> {
        marker_apc(&json!({"type": "resize", "cols": cols, "rows": rows}))
    }

    fn owned_resize_apc(cols: u32, rows: u32, owner: &str) -> Vec<u8> {
        marker_apc(&json!({"type": "resize", "cols": cols, "rows": rows, "owner": owner}))
    }

    /// Send each event payload, in order, on control connection `conn` and
    /// wait until all are written.
    fn push_events(shared: &Shared, conn: usize, payloads: impl IntoIterator<Item = Value>) {
        let tx = lock(shared).events[conn].clone();
        let mut sent = Vec::new();
        for payload in payloads {
            let (ack, acked) = mpsc::sync_channel(1);
            tx.send((payload, ack)).unwrap();
            sent.push(acked);
        }
        for acked in sent {
            acked.recv_timeout(T).unwrap();
        }
    }

    fn push_event(shared: &Shared, conn: usize, payload: Value) {
        push_events(shared, conn, [payload]);
    }

    /// A `block_owner_changed` event of session S.
    fn owner_event(block: &str, owner: &str) -> Value {
        json!({"type": "session_event", "payload": {"session_id": S, "event": {
            "type": "block_owner_changed",
            "payload": {"block_id": block, "owner": owner, "previous": ME, "reason": "take"}}}})
    }

    fn welcome(token: u8) -> Vec<u8> {
        let mut w = vec![0x81];
        w.extend_from_slice(&[token; 16]);
        w.extend_from_slice(&[0, 0, 0]);
        w.extend_from_slice(&60_000u32.to_le_bytes());
        w.extend_from_slice(&NONCE.to_le_bytes());
        w
    }

    struct Fake {
        _scratch: Scratch,
        path: PathBuf,
        shared: Shared,
        stop: Arc<AtomicBool>,
        acceptor: Option<JoinHandle<()>>,
    }

    impl Fake {
        fn start(
            handler: impl Fn(&Shared, &str, &Value) -> Answer + Send + Sync + 'static,
        ) -> Self {
            let scratch = Scratch::new("relay");
            let path = scratch.sock();
            let listener = scratch.listen();
            let shared: Shared = Arc::default();
            let stop = Arc::new(AtomicBool::new(false));
            let handler: Handler = Arc::new(handler);
            let (s, st) = (Arc::clone(&shared), Arc::clone(&stop));
            let acceptor = thread::spawn(move || {
                for stream in listener.incoming() {
                    if st.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    let (s, h) = (Arc::clone(&s), Arc::clone(&handler));
                    thread::spawn(move || serve(stream, &s, &h));
                }
            });
            Self {
                _scratch: scratch,
                path,
                shared,
                stop,
                acceptor: Some(acceptor),
            }
        }

        fn calls(&self) -> Vec<Call> {
            lock(&self.shared).calls.clone()
        }

        fn methods_on(&self, conn: usize) -> Vec<String> {
            self.calls()
                .into_iter()
                .filter(|c| c.conn == conn)
                .map(|c| c.method)
                .collect()
        }

        fn count(&self, method: &str) -> usize {
            self.calls().iter().filter(|c| c.method == method).count()
        }

        /// Wait up to `within` for a call `want` accepts.
        fn wait_call(&self, within: Duration, want: impl Fn(&Call) -> bool) -> Option<Call> {
            let end = Instant::now() + within;
            while Instant::now() < end {
                if let Some(c) = self.calls().into_iter().find(&want) {
                    return Some(c);
                }
                thread::sleep(Duration::from_millis(5));
            }
            None
        }
    }

    impl Drop for Fake {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            let _ = UnixStream::connect(&self.path);
            if let Some(h) = self.acceptor.take() {
                let _ = h.join();
            }
        }
    }

    #[allow(clippy::result_large_err)] // tungstenite's handshake callback returns its large HTTP error response
    fn serve(stream: UnixStream, shared: &Shared, handler: &Handler) {
        let mut path = String::new();
        let callback = |req: &Request, mut resp: Response| {
            path = req.uri().path().to_owned();
            let proto = if path == "/api/data" {
                "rex.data.terminal.v1"
            } else {
                "rex.control.v1"
            };
            resp.headers_mut()
                .insert("Sec-WebSocket-Protocol", proto.parse().unwrap());
            Ok::<_, ErrorResponse>(resp)
        };
        let Ok(ws) = tungstenite::accept_hdr(stream, callback) else {
            return;
        };
        if path == "/api/data" {
            serve_data(ws, shared);
        } else {
            serve_control(ws, shared, handler);
        }
    }

    fn serve_control(mut ws: Ws, shared: &Shared, handler: &Handler) {
        let (events_tx, events) = mpsc::channel::<EventPush>();
        let conn = {
            let mut st = lock(shared);
            st.controls += 1;
            st.events.push(events_tx);
            st.controls - 1
        };
        loop {
            match ws.read() {
                Ok(Message::Text(t)) => {
                    let hello: Value = serde_json::from_str(t.as_str()).unwrap();
                    assert_eq!(hello["type"], "hello");
                    break;
                }
                Ok(_) => {}
                Err(_) => return,
            }
        }
        let mut greeting: Value = serde_json::from_str(&welcome_json(1 << 22, 31)).unwrap();
        if lock(shared).anonymous {
            greeting.as_object_mut().unwrap().remove("client");
        }
        ws.send(Message::text(greeting.to_string())).unwrap();
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        // The `seq` of the last event sent, which every response carries.
        let mut seq = 0u64;
        loop {
            while let Ok((payload, ack)) = events.try_recv() {
                seq += 1;
                let event = json!({"type": "event", "seq": seq, "payload": payload});
                if ws.send(Message::text(event.to_string())).is_err() {
                    return;
                }
                let _ = ack.send(());
            }
            let text = match ws.read() {
                Ok(Message::Text(t)) => t.to_string(),
                Ok(Message::Close(_)) => {
                    record(shared, conn, "control.closed", Value::Null);
                    let _ = ws.flush();
                    return;
                }
                Ok(_) => continue,
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => {
                    record(shared, conn, "control.gone", Value::Null);
                    return;
                }
            };
            let req: Value = serde_json::from_str(&text).unwrap();
            let method = req["method"].as_str().unwrap().to_owned();
            let payload = req.get("payload").cloned().unwrap_or(Value::Null);
            record(shared, conn, &method, payload.clone());
            let reply = match handler(shared, &method, &payload) {
                Answer::Ok(p) => {
                    json!({"type": "response", "id": req["id"], "seq": seq, "payload": p})
                }
                Answer::OkAt(p, at) => {
                    json!({"type": "response", "id": req["id"], "seq": at, "payload": p})
                }
                Answer::Fail(code, status) => json!({"type": "response", "id": req["id"],
                    "seq": seq, "error": {"code": code, "message": "fake", "status": status}}),
                Answer::Hang => continue,
                Answer::DropConn => return,
            };
            if ws.send(Message::text(reply.to_string())).is_err() {
                return;
            }
        }
    }

    fn serve_data(mut ws: Ws, shared: &Shared) {
        let (tx, rx) = mpsc::channel();
        let index = {
            let mut st = lock(shared);
            st.data.push(tx);
            st.sent.push(0);
            st.data.len() - 1
        };
        let first = loop {
            match ws.read() {
                Ok(Message::Binary(b)) => break b.to_vec(),
                Ok(_) => {}
                Err(_) => return,
            }
        };
        let send = |ws: &mut Ws, bytes: &[u8]| {
            ws.send(Message::binary(bytes.to_vec())).unwrap();
            lock(shared).sent[index] += bytes.len() as u64;
        };
        match first[0] {
            0x01 => {
                assert_eq!(first.len(), 17);
                record(shared, index, "data.hello", json!({"index": index}));
                ws.send(Message::binary(welcome(1))).unwrap();
                let mut opening = b"GHOSTSNP\x01\x00\x00\x00snapshot bytes".to_vec();
                // The attach owns the block it reads (a read-only one never
                // looks at the owner), unless the test says otherwise.
                let owner = lock(shared).opening_owner.unwrap_or(ME);
                opening.extend(owned_resize_apc(80, 24, owner));
                send(&mut ws, &opening);
            }
            0x02 => {
                let mut n = [0u8; 8];
                n.copy_from_slice(&first[17..25]);
                record(
                    shared,
                    index,
                    "data.resume",
                    json!({"index": index, "consumed": u64::from_le_bytes(n)}),
                );
                ws.send(Message::binary(welcome(2))).unwrap();
            }
            other => panic!("unexpected handshake 0x{other:02x}"),
        }
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        loop {
            match rx.try_recv() {
                Ok(DataAct::Send(bytes, ack)) => {
                    send(&mut ws, &bytes);
                    let _ = ack.send(());
                    continue;
                }
                Ok(DataAct::Close(code, reason)) => {
                    let _ = ws.close(Some(CloseFrame {
                        code: CloseCode::from(code),
                        reason: reason.into(),
                    }));
                    let end = Instant::now() + Duration::from_secs(1);
                    while Instant::now() < end && ws.read().is_ok() {}
                    return;
                }
                Err(_) => {}
            }
            match ws.read() {
                Ok(Message::Close(frame)) => {
                    let code = frame.map(|f| u16::from(f.code));
                    record(
                        shared,
                        index,
                        "data.close",
                        json!({"index": index, "code": code}),
                    );
                    let _ = ws.flush();
                    return;
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => {
                    record(shared, index, "data.gone", json!({"index": index}));
                    return;
                }
            }
        }
    }

    fn block_of(payload: &Value) -> String {
        payload["block_id"].as_str().unwrap_or_default().to_owned()
    }

    /// The fake's default answers for session S.
    fn standard(shared: &Shared, method: &str, payload: &Value) -> Answer {
        match method {
            "session.attach" if lock(shared).anonymous => Answer::Ok(json!({"view": view_json()})),
            "session.attach" => Answer::Ok(json!({"client_id": ME, "view": view_json()})),
            "session.view" => Answer::Ok(view_json()),
            "session.own_block" => {
                let blocks: Vec<Value> = payload["block_ids"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|b| json!({"block_id": b, "owner": ME}))
                    .collect();
                Answer::Ok(json!({ "blocks": blocks }))
            }
            "session.disown_block" => Answer::Ok(json!({"blocks": []})),
            "data.connect" => Answer::Ok(json!({"ticket": TICKET, "expires_in_ms": 60000})),
            "com.superlogical.terminal.format" => {
                let content = format!("SEED<{}>", block_of(payload));
                Answer::Ok(json!({"content": content, "total": content.len(), "eof": true}))
            }
            "com.superlogical.terminal.modes" => {
                Answer::Ok(json!({"screen": "primary", "modes": []}))
            }
            "com.superlogical.terminal.write" => Answer::Ok(json!({"bytes_written": 1})),
            "com.superlogical.terminal.title" => Answer::Ok(json!({"title": ""})),
            "com.superlogical.terminal.process" => {
                Answer::Ok(json!({"last_exit": {"exit_code": 0}}))
            }
            "session.list_blocks" => Answer::Ok(json!({"blocks": [
                {"block_id": "block:a1", "label": "", "placement": "placed"},
                {"block_id": "block:a2", "label": "", "placement": "placed"}]})),
            _ => Answer::Ok(json!({})),
        }
    }

    /// Short deadlines, and re-seeds as soon as they are due: the tests of
    /// the re-seed interval set their own.
    fn tuning() -> Tuning {
        Tuning {
            call_timeout: Duration::from_secs(2),
            live_timeout: Duration::from_secs(2),
            reseed_interval: Duration::ZERO,
            ..Tuning::default()
        }
    }

    fn open(
        fake: &Fake,
        regs: &Regs,
        read_only: bool,
        resume: &ResumeTarget,
        tuning: Tuning,
    ) -> DualHandle {
        open_attach(AttachParams {
            socket: &fake.path,
            bare: BARE,
            session_id: S.to_owned(),
            rows: 30,
            cols: 100,
            read_only,
            resume,
            blocks: Arc::clone(&regs.blocks),
            windows: Arc::clone(&regs.windows),
            agents: Arc::clone(&regs.agents),
            tuning,
        })
        .expect("open_attach")
    }

    /// [`open`] with no hint, also handing back the shared state.
    fn open_core(
        fake: &Fake,
        regs: &Regs,
        read_only: bool,
    ) -> (Arc<Core>, Box<dyn MuxSender>, Box<dyn MuxReceiver>) {
        open_core_tuned(fake, regs, read_only, tuning())
    }

    /// [`open_core`] with `tuning`.
    fn open_core_tuned(
        fake: &Fake,
        regs: &Regs,
        read_only: bool,
        tuning: Tuning,
    ) -> (Arc<Core>, Box<dyn MuxSender>, Box<dyn MuxReceiver>) {
        let resume = ResumeTarget::default();
        let (core, handle) = open_attach_core(AttachParams {
            socket: &fake.path,
            bare: BARE,
            session_id: S.to_owned(),
            rows: 30,
            cols: 100,
            read_only,
            resume: &resume,
            blocks: Arc::clone(&regs.blocks),
            windows: Arc::clone(&regs.windows),
            agents: Arc::clone(&regs.agents),
            tuning,
        })
        .expect("open_attach");
        let (sender, receiver) = handle.split();
        (core, sender, receiver)
    }

    fn owner_now(core: &Core) -> Owner {
        lock(&core.view).owner
    }

    /// Whether the attach's owner state becomes `want` within `within`.
    fn wait_owner(core: &Core, want: Owner, within: Duration) -> bool {
        let end = Instant::now() + within;
        while Instant::now() < end {
            if owner_now(core) == want {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        owner_now(core) == want
    }

    /// Bytes of control events the attach has not taken yet.
    fn queued_events(core: &Core) -> usize {
        core.events
            .as_ref()
            .map_or(0, |events| lock(events).queued_bytes())
    }

    /// A read-write attach on a1 that owns it, its receiver pumping.
    fn owned_attach(fake: &Fake, regs: &Regs) -> (Arc<Core>, Box<dyn MuxSender>, Pump) {
        owned_attach_tuned(fake, regs, tuning())
    }

    /// [`owned_attach`] with `tuning`.
    fn owned_attach_tuned(
        fake: &Fake,
        regs: &Regs,
        tuning: Tuning,
    ) -> (Arc<Core>, Box<dyn MuxSender>, Pump) {
        let (core, sender, receiver) = open_core_tuned(fake, regs, false, tuning);
        let pump = pump(receiver);
        pump.first_render();
        assert!(
            wait_owner(&core, Owner::Ours, T),
            "the attach owns its block"
        );
        assert_eq!(core.client_id.as_deref(), Some(ME));
        (core, sender, pump)
    }

    /// The methods called on control connection 0 since call `from`.
    fn methods_since(fake: &Fake, from: usize) -> Vec<String> {
        fake.calls()[from..]
            .iter()
            .filter(|c| c.conn == 0 && !c.method.starts_with("data."))
            .map(|c| c.method.clone())
            .collect()
    }

    /// The receiver on a thread of its own, its messages (but `Other`) on a
    /// channel.
    struct Pump {
        rx: mpsc::Receiver<MuxServerMsg>,
        done: Arc<AtomicBool>,
        handle: Option<JoinHandle<()>>,
    }

    fn pump(mut receiver: Box<dyn MuxReceiver>) -> Pump {
        let (tx, rx) = mpsc::channel();
        let done = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&done);
        let handle = thread::spawn(move || {
            while let Some(msg) = receiver.recv() {
                if !matches!(msg, MuxServerMsg::Other) && tx.send(msg).is_err() {
                    break;
                }
            }
            drop(receiver);
            d.store(true, Ordering::SeqCst);
        });
        Pump {
            rx,
            done,
            handle: Some(handle),
        }
    }

    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }

    impl Pump {
        /// Render chunks, and every exit, until `want` accepts the joined
        /// renders or `within` passes.
        fn renders_until(
            &self,
            within: Duration,
            mut want: impl FnMut(&[u8]) -> bool,
        ) -> (Vec<Vec<u8>>, Vec<String>, bool) {
            let end = Instant::now() + within;
            let (mut chunks, mut exits, mut all) = (Vec::new(), Vec::new(), Vec::new());
            while let Some(left) = end.checked_duration_since(Instant::now()) {
                match self.rx.recv_timeout(left) {
                    Ok(MuxServerMsg::Render(b)) => {
                        all.extend_from_slice(&b);
                        chunks.push(b);
                        if want(&all) {
                            return (chunks, exits, true);
                        }
                    }
                    Ok(MuxServerMsg::Event(MuxEvent::Exit { reason })) => exits.push(reason),
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            (chunks, exits, false)
        }

        fn first_render(&self) -> Vec<u8> {
            loop {
                match self.rx.recv_timeout(T).expect("a render") {
                    MuxServerMsg::Render(b) => return b,
                    MuxServerMsg::Event(e) => panic!("event before the seed: {e:?}"),
                    _ => {}
                }
            }
        }

        fn next_event(&self, within: Duration) -> Option<MuxEvent> {
            let end = Instant::now() + within;
            while let Some(left) = end.checked_duration_since(Instant::now()) {
                match self.rx.recv_timeout(left) {
                    Ok(MuxServerMsg::Event(e)) => return Some(e),
                    Ok(_) => {}
                    Err(_) => return None,
                }
            }
            None
        }

        /// Whether the receiver thread ended within `within`.
        fn ended_within(&mut self, within: Duration) -> bool {
            let end = Instant::now() + within;
            while Instant::now() < end {
                if self.done.load(Ordering::SeqCst) {
                    if let Some(h) = self.handle.take() {
                        h.join().unwrap();
                    }
                    return true;
                }
                thread::sleep(Duration::from_millis(5));
            }
            false
        }
    }

    fn position(methods: &[String], m: &str) -> usize {
        methods
            .iter()
            .position(|x| x == m)
            .unwrap_or_else(|| panic!("{m} was not called: {methods:?}"))
    }

    // ─── Against the fake ────────────────────────────────────────────────

    #[test]
    fn a_read_write_attach_owns_resizes_connects_and_seeds_in_order() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let handle = open(&fake, &regs, false, &ResumeTarget::default(), tuning());
        assert_eq!(handle.session_name, BARE);
        assert!(
            handle.resumed_view.is_none(),
            "a hint-less attach on the focus"
        );
        let m = fake.methods_on(0);
        assert_eq!(m[0], "session.attach");
        let own = position(&m, "session.own_block");
        let resize = position(&m, "com.superlogical.terminal.resize");
        let connect = position(&m, "data.connect");
        let format = position(&m, "com.superlogical.terminal.format");
        assert!(
            own < resize && resize < connect && connect < format,
            "{m:?}"
        );
        let calls = fake.calls();
        let own_call = calls
            .iter()
            .find(|c| c.method == "session.own_block")
            .unwrap();
        assert_eq!(
            own_call.payload,
            json!({"session_id": S, "block_ids": ["block:a1"], "mode": "take"})
        );
        let resize_call = calls
            .iter()
            .find(|c| c.method == "com.superlogical.terminal.resize")
            .unwrap();
        assert_eq!(
            resize_call.payload,
            json!({"session_id": S, "block_id": "block:a1",
                   "args": {"columns": 100, "rows": 30}})
        );
        let fmt = calls
            .iter()
            .find(|c| c.method == "com.superlogical.terminal.format")
            .unwrap();
        assert_eq!(fmt.payload["args"]["format"], "vt");
        assert_eq!(fmt.payload["args"]["extra_kitty_keyboard"], true);
        drop(handle);

        // Read-only: neither own nor resize, on its own control connection.
        let fake = Fake::start(standard);
        let handle = open(&fake, &regs, true, &ResumeTarget::default(), tuning());
        let m = fake.methods_on(0);
        assert!(
            !m.iter()
                .any(|x| x == "session.own_block" || x.ends_with(".resize")),
            "{m:?}"
        );
        assert!(m.contains(&"com.superlogical.terminal.format".to_owned()));
        drop(handle);
    }

    #[test]
    fn the_seed_comes_first_and_bytes_before_the_format_reply_are_dropped() {
        let fake = Fake::start(|shared, method, payload| {
            if method == "com.superlogical.terminal.format" {
                // Output that lands before the reply: already in the seed.
                push_data(shared, None, b"PRE-REPLY");
            }
            standard(shared, method, payload)
        });
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        push_data(&fake.shared, None, b"AFTER");
        let pump = pump(receiver);
        let first = pump.first_render();
        assert!(first.starts_with(SEED_RESET), "{first:?}");
        assert!(contains(&first, b"SEED<block:a1>"));
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"AFTER"));
        assert!(found && exits.is_empty());
        assert!(
            !chunks.iter().any(|c| contains(c, b"PRE-REPLY")),
            "{chunks:?}"
        );
    }

    #[test]
    fn output_after_the_format_reply_is_forwarded_and_before_it_dropped() {
        // X reaches the stream before the `format` reply. Y is written while
        // the seed's next page is served, which muxrd asks for only once the
        // reply is in: it follows the reply as closely as the fake can make
        // it, and no time passes between the two that a drain could rely on.
        const HEAD: &str = "SEED-HEAD";
        const TAIL: &str = "-TAIL";
        let fake = Fake::start(|shared, method, payload| match method {
            "com.superlogical.terminal.format" => {
                push_data(shared, None, b"BEFORE-X");
                Answer::Ok(json!({"content": HEAD, "id": 5,
                    "total": HEAD.len() + TAIL.len(), "eof": false}))
            }
            "com.superlogical.terminal.blob_read" => {
                push_data(shared, None, b"AFTER-Y");
                Answer::Ok(json!({"id": 5, "data": TAIL, "eof": true}))
            }
            _ => standard(shared, method, payload),
        });
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        let first = pump.first_render();
        assert!(first.starts_with(SEED_RESET), "{first:?}");
        assert!(contains(&first, b"SEED-HEAD-TAIL"), "{first:?}");
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"AFTER-Y"));
        assert!(found && exits.is_empty(), "Y was not forwarded: {chunks:?}");
        assert!(
            !chunks.iter().any(|c| contains(c, b"BEFORE-X")),
            "X is in the seed and must not be forwarded: {chunks:?}"
        );
        // `modes` is read before the snapshot, the page after it.
        let m = fake.methods_on(0);
        let modes = position(&m, "com.superlogical.terminal.modes");
        let format = position(&m, "com.superlogical.terminal.format");
        let page = position(&m, "com.superlogical.terminal.blob_read");
        assert!(modes < format && format < page, "{m:?}");
    }

    #[test]
    fn a_mid_stream_resize_redraws_the_layout_at_the_new_size() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, true, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        let a1 = regs.pane("block:a1");
        let pane = |snap: &LayoutSnapshot| {
            let tab = snap.tabs.iter().find(|t| t.active).unwrap();
            tab.panes.iter().find(|p| p.id == a1).unwrap().clone()
        };
        assert!(sender.has_sync_layout());
        // The snapshot's resize: 80x24, split in half.
        let snap = sender.query_layout_result().unwrap().unwrap();
        let p = pane(&snap);
        assert_eq!((p.cols, p.rows, p.is_focused), (40, 24, true));
        let mut bytes = resize_apc(60, 14);
        bytes.extend_from_slice(b"MARK");
        push_data(&fake.shared, None, &bytes);
        assert!(pump.renders_until(T, |all| contains(all, b"MARK")).2);
        let snap = sender.query_layout_result().unwrap().unwrap();
        let p = pane(&snap);
        assert_eq!((p.cols, p.rows), (30, 14));
        assert!(snap.tabs[0].active && !snap.tabs[1].active);
        assert!(p.agent.is_none(), "no kernel rows, no marks");

        // The kernel's rows mark the attach's layout too.
        let root = super::super::subscribe::RootStatus {
            status: crate::multiplexer::AgentStatus::Blocked,
            kind: "claude".into(),
            title: None,
            summary: Some("permission".into()),
        };
        let row = super::super::subscribe::agent_row(&root, BARE, 1, "main", None);
        regs.agents.set_row_for_test(a1, row);
        let snap = sender.query_layout_result().unwrap().unwrap();
        let mark = pane(&snap).agent.expect("a1 carries its agent");
        assert_eq!(
            (mark.kind.as_str(), mark.status),
            ("claude", crate::multiplexer::AgentStatus::Blocked)
        );
    }

    #[test]
    fn a_re_point_disowns_closes_with_1000_and_re_seeds_without_an_exit() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        assert!(contains(&pump.first_render(), b"SEED<block:a1>"));
        let before = fake.calls().len();
        sender
            .focus_pane(PaneRef::terminal(regs.pane("block:a2")))
            .unwrap();
        let after: Vec<Call> = fake.calls()[before..].to_vec();
        let names: Vec<String> = after.iter().map(|c| c.method.clone()).collect();
        let focus = position(&names, "session.focus_block");
        let disown = position(&names, "session.disown_block");
        let closed = position(&names, "data.close");
        let own = position(&names, "session.own_block");
        let connect = position(&names, "data.connect");
        let format = position(&names, "com.superlogical.terminal.format");
        assert!(
            focus < disown && disown < closed && closed < own && own < connect && connect < format,
            "{names:?}"
        );
        assert_eq!(after[disown].payload["block_ids"], json!(["block:a1"]));
        assert_eq!(after[closed].payload, json!({"index": 0, "code": 1000}));
        assert_eq!(after[own].payload["block_ids"], json!(["block:a2"]));
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a2>"));
        assert!(found, "{chunks:?}");
        assert!(exits.is_empty());
        let reseed = chunks
            .iter()
            .find(|c| contains(c, b"SEED<block:a2>"))
            .unwrap();
        assert!(reseed.starts_with(SEED_RESET));
        // The new stream is forwarded; still no exit.
        push_data(&fake.shared, None, b"FROM-A2");
        let (_, exits, found) = pump.renders_until(T, |all| contains(all, b"FROM-A2"));
        assert!(found && exits.is_empty());
        // The new stream's layout marks a2.
        let snap = sender.query_layout_result().unwrap().unwrap();
        let tab = snap.tabs.iter().find(|t| t.active).unwrap();
        assert!(
            tab.panes
                .iter()
                .any(|p| p.id == regs.pane("block:a2") && p.is_focused)
        );

        // A tab move picks the window's terminal: t3 behind a plugin focus.
        sender.go_to_tab(regs.tab("window:w2")).unwrap();
        assert!(
            pump.renders_until(T, |all| contains(all, b"SEED<block:t3>"))
                .2
        );
        let calls = fake.calls();
        let focus_window = calls
            .iter()
            .find(|c| c.method == "session.focus_window")
            .unwrap();
        assert_eq!(focus_window.payload["window_id"], "window:w2");
        // Another session's pane is refused without a call.
        let before = fake.calls().len();
        assert!(
            sender
                .focus_pane(PaneRef::terminal(regs.pane("block:x")))
                .is_err()
        );
        assert!(sender.focus_pane(PaneRef::terminal(9999)).is_err());
        assert!(sender.go_to_tab(regs.tab("window:x")).is_err());
        assert_eq!(fake.calls().len(), before);
    }

    /// What a pane stream excluding this attach follows: the block the
    /// stream shows, across pane and window moves, read-only included.
    #[test]
    fn the_attached_pane_follows_every_re_point() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        for read_only in [false, true] {
            let (mut sender, receiver) =
                open(&fake, &regs, read_only, &ResumeTarget::default(), tuning()).split();
            let pump = pump(receiver);
            pump.first_render();
            let pane = |b: &str| Some(PaneRef::terminal(regs.pane(b)));
            assert_eq!(sender.attached_pane(), pane("block:a1"));
            sender
                .focus_pane(PaneRef::terminal(regs.pane("block:a2")))
                .unwrap();
            assert_eq!(sender.attached_pane(), pane("block:a2"));
            sender.go_to_tab(regs.tab("window:w2")).unwrap();
            assert_eq!(sender.attached_pane(), pane("block:t3"));
            sender.send_client_exited().unwrap();
        }
    }

    #[test]
    fn a_read_only_attach_changes_nothing_on_rex() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, true, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        // The program turned mouse reporting on: still no wheel on read-only.
        push_data(&fake.shared, None, b"\x1b[?1000h\x1b[?1006hM");
        assert!(pump.renders_until(T, |all| contains(all, b"hM")).2);
        sender.send_input_chars("echo nope\n").unwrap();
        sender.send_input_bytes(b"x".to_vec()).unwrap();
        sender.send_mouse(MuxMouseKind::WheelUp, 1, 1).unwrap();
        sender.send_resize(10, 40).unwrap();
        let err = sender
            .toggle_fullscreen(
                PaneRef::terminal(regs.pane("block:a1")),
                FullscreenHint {
                    is_floating: false,
                    floating_visible: false,
                    is_focused_floating: false,
                    tab_fullscreen: false,
                    target_is_relay_focus: true,
                },
            )
            .unwrap_err();
        assert_eq!(err.to_string(), READ_ONLY_REFUSAL);
        // A focus move re-points this stream without moving Rex focus.
        sender
            .focus_pane(PaneRef::terminal(regs.pane("block:a2")))
            .unwrap();
        assert!(
            pump.renders_until(T, |all| contains(all, b"SEED<block:a2>"))
                .2
        );
        thread::sleep(Duration::from_millis(100));
        for c in fake.calls() {
            assert!(
                !matches!(
                    c.method.as_str(),
                    "com.superlogical.terminal.write"
                        | "com.superlogical.terminal.resize"
                        | "session.own_block"
                        | "session.disown_block"
                        | "session.focus_block"
                        | "session.focus_window"
                        | "session.zoom_block"
                ),
                "read-only attach called {}",
                c.method
            );
        }
        drop(sender);
    }

    // ─── Ownership ───────────────────────────────────────────────────────

    const WRITE: &str = "com.superlogical.terminal.write";
    const RESIZE: &str = "com.superlogical.terminal.resize";
    const OWN: &str = "session.own_block";

    #[test]
    fn input_wheel_and_resize_while_the_block_is_ours_take_nothing_more() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, mut sender, _pump) = owned_attach(&fake, &regs);
        sender.send_input_chars("a").unwrap();
        sender.send_mouse(MuxMouseKind::WheelUp, 1, 1).unwrap();
        sender.send_resize(20, 50).unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        assert!(
            fake.wait_call(T, |c| c.method == RESIZE
                && c.payload["args"]["columns"] == 50)
                .is_some()
        );
        assert_eq!(fake.count(OWN), 1, "only the attach's own take");
    }

    #[test]
    fn an_owner_event_for_another_client_makes_the_next_input_take_first() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, _pump) = owned_attach(&fake, &regs);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        let before = fake.calls().len();
        sender.send_input_chars("x").unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        assert_eq!(methods_since(&fake, before), [OWN, WRITE]);
        let take = fake.calls().into_iter().rfind(|c| c.method == OWN).unwrap();
        assert_eq!(take.payload, take_payload(S, "block:a1"));
        // The take's result names this client: no second take.
        assert_eq!(owner_now(&core), Owner::Ours);
        sender.send_input_chars("y").unwrap();
        assert!(
            fake.wait_call(T, |c| c.method == WRITE && c.payload["args"]["data"] == "y")
                .is_some()
        );
        assert_eq!(fake.count(OWN), 2);

        // A block left with no owner is not ours either.
        let nobody = json!({"type": "session_event", "payload": {"session_id": S, "event": {
            "type": "block_owner_changed",
            "payload": {"block_id": "block:a1", "previous": ME, "reason": "disown"}}}});
        push_event(&fake.shared, 0, nobody);
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        sender.send_input_chars("z").unwrap();
        assert!(
            fake.wait_call(T, |c| c.method == WRITE && c.payload["args"]["data"] == "z")
                .is_some()
        );
        assert_eq!(fake.count(OWN), 3);
    }

    #[test]
    fn a_stream_resize_owned_by_another_client_makes_the_next_input_take_first() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, pump) = owned_attach(&fake, &regs);
        let mut bytes = owned_resize_apc(120, 40, DESK);
        bytes.extend_from_slice(b"MARK");
        push_data(&fake.shared, None, &bytes);
        assert!(pump.renders_until(T, |all| contains(all, b"MARK")).2);
        assert_eq!(owner_now(&core), Owner::Elsewhere);
        let before = fake.calls().len();
        sender.send_input_chars("x").unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        assert_eq!(methods_since(&fake, before), [OWN, WRITE]);
        sender.send_input_chars("y").unwrap();
        assert!(
            fake.wait_call(T, |c| c.method == WRITE && c.payload["args"]["data"] == "y")
                .is_some()
        );
        assert_eq!(fake.count(OWN), 2);
    }

    #[test]
    fn a_wheel_takes_the_block_back_even_with_mouse_reporting_off() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, _pump) = owned_attach(&fake, &regs);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        sender.send_mouse(MuxMouseKind::WheelUp, 3, 4).unwrap();
        let end = Instant::now() + T;
        while fake.count(OWN) < 2 && Instant::now() < end {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(fake.count(OWN), 2, "the wheel took the block");
        assert!(wait_owner(&core, Owner::Ours, T));
        thread::sleep(Duration::from_millis(50));
        assert_eq!(fake.count(WRITE), 0, "the wheel itself was dropped");
    }

    #[test]
    fn a_client_resize_takes_the_block_back_before_resizing() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, _pump) = owned_attach(&fake, &regs);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        let before = fake.calls().len();
        sender.send_resize(20, 50).unwrap();
        let resize = fake
            .wait_call(T, |c| {
                c.method == RESIZE && c.payload["args"] == json!({"columns": 50, "rows": 20})
            })
            .is_some();
        assert!(resize);
        assert_eq!(methods_since(&fake, before), [OWN, RESIZE]);
    }

    #[test]
    fn an_owner_event_for_another_block_changes_nothing() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, _pump) = owned_attach(&fake, &regs);
        push_event(&fake.shared, 0, owner_event("block:a2", DESK));
        // The event went out before this call's reply, so it is queued once
        // the reply is in; the receiver then drains it.
        sender.query_layout_result().unwrap().unwrap();
        let end = Instant::now() + T;
        while queued_events(&core) > 0 && Instant::now() < end {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(queued_events(&core), 0);
        assert_eq!(owner_now(&core), Owner::Ours);
        sender.send_input_chars("x").unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        assert_eq!(fake.count(OWN), 1);
    }

    #[test]
    fn a_read_only_attach_never_takes_whoever_owns_the_block() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, mut sender, receiver) = open_core(&fake, &regs, true);
        assert!(core.events.is_none(), "a read-only connection drops events");
        let pump = pump(receiver);
        pump.first_render();
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        let mut bytes = owned_resize_apc(120, 40, DESK);
        bytes.extend_from_slice(b"MARK");
        push_data(&fake.shared, None, &bytes);
        assert!(pump.renders_until(T, |all| contains(all, b"MARK")).2);
        sender.send_input_chars("echo nope\n").unwrap();
        sender.send_input_bytes(b"x".to_vec()).unwrap();
        sender.send_mouse(MuxMouseKind::WheelUp, 1, 1).unwrap();
        sender.send_resize(20, 50).unwrap();
        thread::sleep(Duration::from_millis(200));
        for m in [OWN, WRITE, RESIZE] {
            assert_eq!(fake.count(m), 0, "read-only attach called {m}");
        }
    }

    #[test]
    fn unrelated_events_at_an_idle_attach_are_drained() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (core, _sender, _pump) = owned_attach(&fake, &regs);
        let unrelated = (0..500).map(|n| {
            json!({"type": "session_event", "payload": {"session_id": S, "event": {
                "type": "session_view_changed", "payload": {"revision": n}}}})
        });
        push_events(&fake.shared, 0, unrelated);
        // An owner event behind them is seen promptly: they were taken.
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, Duration::from_secs(1)));
        let end = Instant::now() + T;
        while queued_events(&core) > 0 && Instant::now() < end {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(queued_events(&core), 0, "nothing is left queued");
        assert_eq!(fake.count(OWN), 1, "no input, no take");
    }

    #[test]
    fn an_attach_never_polled_survives_unrelated_events_and_sees_an_owner_change() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        // The receiver is never polled (a backgrounded client): only this
        // test drains the queue.
        let (core, _sender, _receiver) = open_core(&fake, &regs, false);
        assert_eq!(owner_now(&core), Owner::Ours);
        let unrelated = (0..20_000).map(|n| {
            json!({"type": "session_event", "payload": {"session_id": S, "event": {
                "type": "session_view_changed", "payload": {"revision": n}}}})
        });
        push_events(&fake.shared, 0, unrelated);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        // Only the owner event is queued, once the reader has read them all.
        let end = Instant::now() + T;
        while queued_events(&core) == 0 && Instant::now() < end {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(queued_events(&core) > 0, "the owner event never arrived");
        assert!(
            core.control_alive(),
            "the event flood closed the connection"
        );
        assert_eq!(owner_now(&core), Owner::Ours, "nothing drained yet");
        core.drain_events();
        assert_eq!(owner_now(&core), Owner::Elsewhere);
        assert_eq!(queued_events(&core), 0);
    }

    #[test]
    fn a_failed_take_backs_off_before_the_next_take() {
        const BACKOFF: Duration = Duration::from_millis(500);
        // The attach's own take answers; the first reclaim is refused.
        let fake = Fake::start(|shared, method, payload| {
            let takes = lock(shared)
                .calls
                .iter()
                .filter(|c| c.method == OWN)
                .count();
            if method == OWN && takes == 2 {
                return Answer::Fail("conflict", 409);
            }
            standard(shared, method, payload)
        });
        let regs = Regs::new();
        let tuning = Tuning {
            take_backoff: BACKOFF,
            ..tuning()
        };
        let (core, mut sender, _pump) = owned_attach_tuned(&fake, &regs, tuning);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        let written = |text: char| {
            move |c: &Call| {
                c.method == WRITE
                    && c.payload["args"]["data"]
                        .as_str()
                        .is_some_and(|d| d.contains(text))
            }
        };
        let sent_a = Instant::now();
        sender.send_input_chars("a").unwrap();
        assert!(fake.wait_call(T, written('a')).is_some());
        assert_eq!(fake.count(OWN), 2, "the reclaim took first, and failed");
        // Inside the back-off: written without a take.
        let before = fake.calls().len();
        sender.send_input_chars("b").unwrap();
        sender.send_input_chars("c").unwrap();
        assert!(
            sent_a.elapsed() < BACKOFF,
            "the inputs came after the back-off: {:?}",
            sent_a.elapsed()
        );
        assert!(fake.wait_call(T, written('c')).is_some());
        assert!(methods_since(&fake, before).iter().all(|m| m == WRITE));
        assert_eq!(fake.count(OWN), 2, "no take inside the back-off");
        assert_eq!(owner_now(&core), Owner::Elsewhere);
        // After it, the next input takes again.
        thread::sleep(BACKOFF);
        let before = fake.calls().len();
        sender.send_input_chars("d").unwrap();
        assert!(fake.wait_call(T, written('d')).is_some());
        assert_eq!(methods_since(&fake, before), [OWN, WRITE]);
        assert!(wait_owner(&core, Owner::Ours, T));
    }

    #[test]
    fn a_take_naming_this_client_counts_whatever_its_seq() {
        // Every take answers as of seq 0, older than the owner event.
        let fake = Fake::start(
            |shared, method, payload| match standard(shared, method, payload) {
                Answer::Ok(p) if method == OWN => Answer::OkAt(p, 0),
                other => other,
            },
        );
        let regs = Regs::new();
        let (core, mut sender, _pump) = owned_attach(&fake, &regs);
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        assert_eq!(lock(&core.view).owner_seq, 1);
        let before = fake.calls().len();
        sender.send_input_chars("x").unwrap();
        assert!(
            fake.wait_call(T, |c| c.method == WRITE && c.payload["args"]["data"] == "x")
                .is_some()
        );
        assert_eq!(methods_since(&fake, before), [OWN, WRITE]);
        assert!(wait_owner(&core, Owner::Ours, T));
        sender.send_input_chars("y").unwrap();
        assert!(
            fake.wait_call(T, |c| c.method == WRITE && c.payload["args"]["data"] == "y")
                .is_some()
        );
        assert_eq!(fake.count(OWN), 2, "the stale-seq result was ours: no take");
        // A later event still overrides it.
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
    }

    #[test]
    fn an_attach_without_a_client_id_takes_only_at_attach_and_never_re_seeds() {
        let fake = Fake::start(standard);
        lock(&fake.shared).anonymous = true;
        let regs = Regs::new();
        let (core, mut sender, receiver) = open_core(&fake, &regs, false);
        assert!(core.client_id.is_none());
        assert!(
            core.events.is_none(),
            "an anonymous attach drops its events"
        );
        let pump = pump(receiver);
        pump.first_render();
        assert_eq!(fake.count(OWN), 1, "the attach's own take");
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"WIDE");
        push_marked(&fake, &pump, &owned_resize_apc(100, 30, ME), b"BACK");
        sender.send_input_chars("x").unwrap();
        sender.send_mouse(MuxMouseKind::WheelUp, 1, 1).unwrap();
        sender.send_resize(20, 50).unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        assert!(
            fake.wait_call(T, |c| c.method == RESIZE
                && c.payload["args"]["columns"] == 50)
                .is_some()
        );
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(OWN), 1, "no reclaim");
        assert_eq!(fake.count(FORMAT), 1, "no re-seed");
        assert_eq!(fake.count(CONNECT), 1);
    }

    #[test]
    fn a_dropped_wheel_is_ok_when_its_take_cannot_be_queued() {
        let fake = Fake::start(|shared, method, payload| match method {
            WRITE => Answer::Hang,
            _ => standard(shared, method, payload),
        });
        let regs = Regs::new();
        let tuning = Tuning {
            input_wait: Duration::from_millis(200),
            outbox_cap: 64,
            call_timeout: Duration::from_secs(3),
            ..tuning()
        };
        let (core, mut sender, _pump) = owned_attach_tuned(&fake, &regs, tuning);
        // The worker hangs on the first write; the second fills the outbox.
        sender.send_input_chars(&"a".repeat(60)).unwrap();
        assert!(fake.wait_call(T, |c| c.method == WRITE).is_some());
        sender.send_input_chars(&"b".repeat(60)).unwrap();
        push_event(&fake.shared, 0, owner_event("block:a1", DESK));
        assert!(wait_owner(&core, Owner::Elsewhere, T));
        assert!(!core.modes.mouse_any());
        let wheel = sender.send_mouse(MuxMouseKind::WheelUp, 1, 1);
        assert!(wheel.is_ok(), "{wheel:?}");
        // The take could not be queued, as input then reports.
        assert!(sender.send_input_chars("c").is_err());
        assert_eq!(fake.count(OWN), 1);
    }

    // ─── Re-seed on return ───────────────────────────────────────────────

    const FORMAT: &str = "com.superlogical.terminal.format";
    const CONNECT: &str = "data.connect";

    /// Push `bytes` on the latest data connection, then wait until the
    /// client got `mark` behind them.
    fn push_marked(fake: &Fake, pump: &Pump, bytes: &[u8], mark: &[u8]) -> Vec<Vec<u8>> {
        let mut all = bytes.to_vec();
        all.extend_from_slice(mark);
        push_data(&fake.shared, None, &all);
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, mark));
        assert!(found, "{mark:?} never arrived: {chunks:?}");
        assert!(exits.is_empty(), "{exits:?}");
        chunks
    }

    /// Wait up to `within` for `method` to have been called `n` times.
    fn wait_count(fake: &Fake, method: &str, n: usize, within: Duration) -> bool {
        let end = Instant::now() + within;
        while fake.count(method) < n && Instant::now() < end {
            thread::sleep(Duration::from_millis(5));
        }
        fake.count(method) >= n
    }

    #[test]
    fn the_terminal_back_at_our_size_after_a_foreign_one_re_seeds_without_an_exit() {
        // The re-seed's `format` reply comes after output it already holds.
        let fake = Fake::start(|shared, method, payload| {
            let formats = lock(shared)
                .calls
                .iter()
                .filter(|c| c.method == FORMAT)
                .count();
            if method == FORMAT && formats == 2 {
                push_data(shared, None, b"PRE-REPLY");
            }
            standard(shared, method, payload)
        });
        let regs = Regs::new();
        let (core, _sender, pump) = owned_attach(&fake, &regs);
        // The desktop owns the block at 120x40: output is formatted for it.
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"WIDE");
        assert_eq!(
            fake.count(FORMAT),
            1,
            "a foreign size alone re-seeds nothing"
        );
        let before = fake.calls().len();
        // Back to this client at its own size; the program's redraw follows.
        let mut back = owned_resize_apc(100, 30, ME);
        back.extend_from_slice(b"REDRAW-OLD");
        push_data(&fake.shared, None, &back);
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found, "no re-seed: {chunks:?}");
        assert!(exits.is_empty(), "{exits:?}");
        let reseed = chunks
            .iter()
            .position(|c| contains(c, b"SEED<block:a1>"))
            .unwrap();
        assert!(chunks[reseed].starts_with(SEED_RESET), "{chunks:?}");
        assert_eq!(fake.count(CONNECT), 2);
        assert_eq!(fake.count(FORMAT), 2);
        assert_eq!(fake.count(OWN), 1, "the re-seed takes nothing");
        // The size is the new stream's (the fake opens every stream at 80x24).
        assert_eq!(lock(&core.view).size, Some((80, 24)));
        let after: Vec<Call> = fake.calls()[before..].to_vec();
        let names: Vec<String> = after.iter().map(|c| c.method.clone()).collect();
        let closed = position(&names, "data.close");
        let connect = position(&names, CONNECT);
        assert!(closed < connect, "{names:?}");
        assert_eq!(after[closed].payload, json!({"index": 0, "code": 1000}));
        // Output after the re-seed reaches the client once; what the old
        // stream and the new one held before the reply is in the seed.
        push_data(&fake.shared, None, b"AFTER");
        let (more, exits, found) = pump.renders_until(T, |all| contains(all, b"AFTER"));
        assert!(found && exits.is_empty());
        let all: Vec<Vec<u8>> = chunks.into_iter().chain(more).collect();
        for dup in [&b"PRE-REPLY"[..], b"REDRAW-OLD"] {
            assert!(!all.iter().any(|c| contains(c, dup)), "{dup:?} forwarded");
        }
        assert_eq!(all.iter().filter(|c| contains(c, b"AFTER")).count(), 1);
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 2, "one re-seed");
    }

    #[test]
    fn a_resize_while_the_block_stayed_ours_re_seeds_nothing() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, mut sender, pump) = owned_attach(&fake, &regs);
        let chunks = push_marked(&fake, &pump, &owned_resize_apc(60, 14, ME), b"MARK");
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 1);
        assert_eq!(fake.count(CONNECT), 1);
        assert!(!chunks.iter().any(|c| contains(c, SEED_RESET)));
        // The layout still follows the size.
        let snap = sender.query_layout_result().unwrap().unwrap();
        let tab = snap.tabs.iter().find(|t| t.active).unwrap();
        let a1 = tab
            .panes
            .iter()
            .find(|p| p.id == regs.pane("block:a1"))
            .unwrap();
        assert_eq!((a1.cols, a1.rows), (30, 14));
    }

    #[test]
    fn a_foreign_size_re_seeds_nothing_while_another_client_owns_the_block() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, _sender, pump) = owned_attach(&fake, &regs);
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"ONE");
        // No owner at all is foreign too.
        push_marked(&fake, &pump, &resize_apc(110, 35), b"TWO");
        push_marked(&fake, &pump, &owned_resize_apc(90, 30, DESK), b"THREE");
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 1);
        assert_eq!(fake.count(CONNECT), 1);
    }

    #[test]
    fn a_read_only_attach_never_re_seeds_on_a_resize() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, _sender, receiver) = open_core(&fake, &regs, true);
        let pump = pump(receiver);
        pump.first_render();
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"ONE");
        push_marked(&fake, &pump, &owned_resize_apc(100, 30, ME), b"TWO");
        push_marked(&fake, &pump, &resize_apc(100, 30), b"THREE");
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 1);
        assert_eq!(fake.count(OWN), 0);
    }

    #[test]
    fn owner_flips_read_together_re_seed_at_most_once_for_the_final_owner() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, _sender, pump) = owned_attach(&fake, &regs);
        // Ending foreign: nothing.
        let mut flips = owned_resize_apc(120, 40, DESK);
        flips.extend(owned_resize_apc(100, 30, ME));
        flips.extend(owned_resize_apc(120, 40, DESK));
        push_marked(&fake, &pump, &flips, b"ONE");
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 1);
        // Ending ours, after two returns: one re-seed.
        let mut flips = owned_resize_apc(100, 30, ME);
        flips.extend(owned_resize_apc(120, 40, DESK));
        flips.extend(owned_resize_apc(100, 30, ME));
        push_data(&fake.shared, None, &flips);
        assert!(wait_count(&fake, FORMAT, 2, T));
        let (chunks, exits, found) = pump.renders_until(T, |all| {
            all.windows(SEED_RESET.len())
                .rposition(|w| w == SEED_RESET)
                .is_some_and(|s| contains(&all[s..], b"SEED<block:a1>"))
        });
        assert!(found && exits.is_empty(), "{chunks:?} {exits:?}");
        thread::sleep(Duration::from_millis(300));
        assert_eq!(fake.count(FORMAT), 2, "one re-seed for all the flips");
        assert_eq!(fake.count(CONNECT), 2);
        assert_eq!(fake.count(OWN), 1);
    }

    #[test]
    fn a_failed_re_seed_ends_as_a_failed_reopen_does() {
        let fake = Fake::start(|shared, method, payload| {
            if method == CONNECT
                && lock(shared)
                    .calls
                    .iter()
                    .filter(|c| c.method == CONNECT)
                    .count()
                    > 1
            {
                return Answer::Fail("internal", 500);
            }
            standard(shared, method, payload)
        });
        let regs = Regs::new();
        let (_core, _sender, mut pump) = owned_attach(&fake, &regs);
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"WIDE");
        push_data(&fake.shared, None, &owned_resize_apc(100, 30, ME));
        // The block is still there: the stream ends, without an exit.
        assert!(pump.ended_within(T));
        assert!(
            fake.count("session.list_blocks") >= 1,
            "the reopen's probe ran"
        );
        assert!(pump.next_event(Duration::from_millis(10)).is_none());
    }

    /// Five foreign/ours resize pairs, each read on its own (output between
    /// them), then `last` if any; waits until the client got every mark.
    fn flap(fake: &Fake, pump: &Pump, last: Option<&[u8]>) {
        for n in 0..5 {
            let mut pair = owned_resize_apc(120, 40, DESK);
            pair.extend(owned_resize_apc(100, 30, ME));
            push_marked(fake, pump, &pair, format!("FLIP{n}").as_bytes());
        }
        if let Some(last) = last {
            push_marked(fake, pump, last, b"LAST");
        }
    }

    #[test]
    fn owners_flapping_within_the_interval_re_seed_once_after_it() {
        const INTERVAL: Duration = Duration::from_millis(600);
        let tuned = Tuning {
            reseed_interval: INTERVAL,
            ..tuning()
        };

        // Ending ours: one re-seed, once the interval since the attach's
        // seed has passed; output is forwarded until then.
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let opened = Instant::now();
        let (_core, _sender, pump) = owned_attach_tuned(&fake, &regs, tuned);
        flap(&fake, &pump, None);
        assert!(
            opened.elapsed() < INTERVAL,
            "the flips took longer than the interval: {:?}",
            opened.elapsed()
        );
        assert_eq!(fake.count(FORMAT), 1, "no re-seed before the interval");
        assert_eq!(fake.count(CONNECT), 1);
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty(), "{chunks:?} {exits:?}");
        // It came no sooner than the interval after the attach's seed.
        assert!(opened.elapsed() >= INTERVAL, "{:?}", opened.elapsed());
        thread::sleep(INTERVAL + Duration::from_millis(300));
        assert_eq!(fake.count(FORMAT), 2, "exactly one re-seed");
        assert_eq!(fake.count(CONNECT), 2);
        assert_eq!(fake.count(OWN), 1);

        // Ending foreign: the deferred re-seed finds the block foreign
        // again, and nothing runs.
        let fake = Fake::start(standard);
        let opened = Instant::now();
        let (_core, _sender, pump) = owned_attach_tuned(&fake, &regs, tuned);
        flap(&fake, &pump, Some(&owned_resize_apc(120, 40, DESK)));
        assert!(opened.elapsed() < INTERVAL, "{:?}", opened.elapsed());
        thread::sleep(INTERVAL + Duration::from_millis(400));
        assert_eq!(fake.count(FORMAT), 1, "no re-seed for a foreign block");
        assert_eq!(fake.count(CONNECT), 1);
    }

    #[test]
    fn a_single_return_long_after_the_last_seed_re_seeds_promptly() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let tuned = Tuning {
            reseed_interval: RESEED_INTERVAL,
            ..tuning()
        };
        let (_core, _sender, pump) = owned_attach_tuned(&fake, &regs, tuned);
        thread::sleep(RESEED_INTERVAL + Duration::from_millis(100));
        push_marked(&fake, &pump, &owned_resize_apc(120, 40, DESK), b"WIDE");
        let returned = Instant::now();
        let mut back = owned_resize_apc(100, 30, ME);
        back.extend_from_slice(b"REDRAW-OLD");
        push_data(&fake.shared, None, &back);
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty(), "{chunks:?} {exits:?}");
        assert!(
            returned.elapsed() < RESEED_INTERVAL / 2,
            "the re-seed was held back: {:?}",
            returned.elapsed()
        );
        assert!(!chunks.iter().any(|c| contains(c, b"REDRAW-OLD")));
        assert_eq!(fake.count(FORMAT), 2);
    }

    #[test]
    fn a_reopen_seeded_under_another_client_re_seeds_once_the_block_returns() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_core, _sender, pump) = owned_attach(&fake, &regs);
        // The 1013 reopen's stream opens while the desktop owns the block.
        lock(&fake.shared).opening_owner = Some(DESK);
        close_data(&fake.shared, 1013, "data reconnect required");
        let (_, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty(), "{exits:?}");
        assert_eq!(fake.count(FORMAT), 2);
        lock(&fake.shared).opening_owner = None;
        // Back at this client: the reopen's seed was sized for the desktop.
        let mut back = owned_resize_apc(100, 30, ME);
        back.extend_from_slice(b"X");
        push_data(&fake.shared, None, &back);
        assert!(
            wait_count(&fake, FORMAT, 3, T),
            "no re-seed after the return"
        );
        let (_, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty(), "{exits:?}");

        // A reopen seeded under this client: a later own resize re-seeds
        // nothing.
        close_data(&fake.shared, 1013, "data reconnect required");
        assert!(wait_count(&fake, FORMAT, 4, T));
        let (_, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty(), "{exits:?}");
        push_marked(&fake, &pump, &owned_resize_apc(100, 30, ME), b"MARK");
        thread::sleep(Duration::from_millis(200));
        assert_eq!(fake.count(FORMAT), 4);
        assert_eq!(fake.count(OWN), 1, "neither reopen nor re-seed takes");
    }

    #[test]
    fn a_block_close_4000_ends_with_pane_exited() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let mut pump = pump(receiver);
        pump.first_render();
        close_data(&fake.shared, 4000, "block closed");
        assert_eq!(
            pump.next_event(T),
            Some(MuxEvent::Exit {
                reason: PANE_EXITED_REASON.into()
            })
        );
        assert!(pump.ended_within(T));
    }

    #[test]
    fn a_child_exit_confirmed_by_process_ends_with_pane_exited() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        push_data(
            &fake.shared,
            None,
            &marker_apc(&json!({"type": "child_exited", "exit_code": 0})),
        );
        assert_eq!(
            pump.next_event(T),
            Some(MuxEvent::Exit {
                reason: PANE_EXITED_REASON.into()
            })
        );
        assert_eq!(fake.count("com.superlogical.terminal.process"), 1);
    }

    #[test]
    fn a_1001_resumes_with_the_exact_byte_count() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        push_data(&fake.shared, None, b"one ");
        assert!(pump.renders_until(T, |all| contains(all, b"one ")).2);
        let sent = lock(&fake.shared).sent[0];
        close_data(&fake.shared, 1001, "keepalive timeout");
        let resume = fake
            .wait_call(T, |c| c.method == "data.resume")
            .expect("a RESUME");
        assert_eq!(resume.payload["consumed"], json!(sent));
        push_data(&fake.shared, Some(1), b"two");
        let (_, exits, found) = pump.renders_until(T, |all| contains(all, b"two"));
        assert!(found && exits.is_empty());
        assert_eq!(
            fake.count("com.superlogical.terminal.format"),
            1,
            "no re-seed"
        );
        assert_eq!(fake.count("data.connect"), 1, "no new ticket");
    }

    #[test]
    fn a_1013_takes_a_new_ticket_and_re_seeds() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (_sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        close_data(&fake.shared, 1013, "data reconnect required");
        let (chunks, exits, found) = pump.renders_until(T, |all| contains(all, b"SEED<block:a1>"));
        assert!(found && exits.is_empty());
        assert!(chunks.last().unwrap().starts_with(SEED_RESET));
        assert_eq!(fake.count("data.connect"), 2);
        assert_eq!(
            fake.count("session.own_block"),
            1,
            "a recovery does not re-own"
        );
    }

    #[test]
    fn input_is_utf8_text_in_64k_writes_and_other_bytes_are_refused() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, _receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        sender.send_input_bytes(vec![0xff, 0xfe, b'x']).unwrap();
        sender.send_input_chars("hi").unwrap();
        let w = fake
            .wait_call(T, |c| c.method == "com.superlogical.terminal.write")
            .unwrap();
        assert_eq!(
            w.payload,
            json!({"session_id": S, "block_id": "block:a1", "args": {"data": "hi"}})
        );
        let big = "é".repeat(75_000);
        sender.send_input_chars(&big).unwrap();
        let end = Instant::now() + T;
        let written = loop {
            let writes: Vec<String> = fake
                .calls()
                .into_iter()
                .filter(|c| c.method == "com.superlogical.terminal.write")
                .map(|c| c.payload["args"]["data"].as_str().unwrap().to_owned())
                .collect();
            let total: usize = writes.iter().map(String::len).sum();
            if total >= 2 + big.len() || Instant::now() > end {
                break writes;
            }
            thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(written[0], "hi", "the refused bytes never reached rex");
        assert!(written.iter().all(|w| w.len() <= WRITE_CHUNK));
        assert_eq!(written[1..].concat(), big);
    }

    #[test]
    fn a_wheel_is_dropped_without_mouse_mode_and_sgr_encoded_with_it() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        sender.send_mouse(MuxMouseKind::WheelUp, 3, 4).unwrap();
        sender.send_input_chars("|").unwrap();
        let first = fake
            .wait_call(T, |c| c.method == "com.superlogical.terminal.write")
            .unwrap();
        assert_eq!(first.payload["args"]["data"], "|", "the wheel was dropped");
        push_data(&fake.shared, None, b"\x1b[?1000h\x1b[?1006h\x1b[?2004h.");
        assert!(pump.renders_until(T, |all| contains(all, b"h.")).2);
        sender.send_mouse(MuxMouseKind::WheelUp, 3, 4).unwrap();
        let wheel = fake
            .wait_call(T, |c| {
                c.method == "com.superlogical.terminal.write"
                    && c.payload["args"]["data"] == "\x1b[<64;4;5M"
            })
            .is_some();
        assert!(wheel);
        sender.send_input_chars("ls\ncd\n").unwrap();
        assert!(
            fake.wait_call(T, |c| c.payload["args"]["data"]
                == "\x1b[200~ls\ncd\n\x1b[201~")
                .is_some(),
            "bracketed paste"
        );

        // Mouse mode reported by `modes` at seed time counts too.
        let fake = Fake::start(|shared, method, payload| {
            if method == "com.superlogical.terminal.modes" {
                return Answer::Ok(json!({"screen": "alternate", "modes": [
                    {"name": "mouse_event_normal", "number": 1000, "set": true},
                    {"name": "mouse_format_sgr", "number": 1006, "set": true}]}));
            }
            standard(shared, method, payload)
        });
        let (mut sender, _receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        sender.send_mouse(MuxMouseKind::WheelDown, 0, 0).unwrap();
        assert!(
            fake.wait_call(T, |c| c.payload["args"]["data"] == "\x1b[<65;1;1M")
                .is_some()
        );
    }

    #[test]
    fn dropped_bytes_replay_their_last_switch_of_each_tracked_mode() {
        let modes = ModeState::default();
        modes.apply(1000, true);
        modes.apply(2004, true);
        let mut dropped = DroppedModes::default();
        // Split across chunks; 1000 goes on then off, 1006 on, 25 is untracked.
        dropped.feed(b"x\x1b[?1000h\x1b[?10");
        dropped.feed(b"06h\x1b[?25l\x1b[?1000l");
        dropped.apply_to(&modes);
        assert!(!modes.mouse_any(), "the last switch of 1000 was off");
        assert!(modes.sgr_mouse());
        assert!(
            modes.bracketed_paste(),
            "a mode the bytes never touch keeps"
        );
    }

    #[test]
    fn a_mode_switched_off_between_modes_and_the_snapshot_is_tracked_as_off() {
        // `modes` reports mouse and bracketed paste on. The program then
        // switches them off before the snapshot: the switch reaches the
        // stream before the `format` reply, so it is dropped as already in
        // the seed, and the seed (which only ever switches modes on) carries
        // nothing for them.
        let fake = Fake::start(|shared, method, payload| match method {
            "com.superlogical.terminal.modes" => Answer::Ok(json!({"screen": "main", "modes": [
                {"name": "mouse_event_normal", "number": 1000, "set": true},
                {"name": "mouse_format_sgr", "number": 1006, "set": true},
                {"name": "bracketed_paste", "number": 2004, "set": true}]})),
            "com.superlogical.terminal.format" => {
                push_data(shared, None, b"\x1b[?1000l\x1b[?1006l\x1b[?2004l");
                standard(shared, method, payload)
            }
            _ => standard(shared, method, payload),
        });
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        sender.send_mouse(MuxMouseKind::WheelUp, 3, 4).unwrap();
        sender.send_input_chars("ls\ncd\n").unwrap();
        let first = fake
            .wait_call(T, |c| c.method == "com.superlogical.terminal.write")
            .unwrap();
        assert_eq!(
            first.payload["args"]["data"], "ls\ncd\n",
            "the wheel was dropped and the paste left unwrapped"
        );
    }

    #[test]
    fn teardown_runs_once_disowns_and_closes_both_connections() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let mut pump = pump(receiver);
        pump.first_render();
        let mut nudge = sender.box_clone();
        sender.send_client_exited().unwrap();
        nudge.send_client_exited().unwrap();
        assert!(pump.ended_within(Duration::from_secs(2)));
        drop(sender);
        drop(nudge);
        assert!(
            fake.wait_call(T, |c| c.method == "data.close" && c.payload["code"] == 1000)
                .is_some()
        );
        assert!(
            fake.wait_call(T, |c| c.method == "control.closed")
                .is_some()
        );
        let disowns: Vec<Call> = fake
            .calls()
            .into_iter()
            .filter(|c| c.method == "session.disown_block")
            .collect();
        assert_eq!(disowns.len(), 1, "{disowns:?}");
        assert_eq!(disowns[0].payload["block_ids"], json!(["block:a1"]));

        // Dropping both halves tears down the same way.
        let fake = Fake::start(standard);
        let (sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        drop(receiver);
        drop(sender);
        assert!(
            fake.wait_call(T, |c| c.method == "session.disown_block")
                .is_some()
        );
        assert!(
            fake.wait_call(T, |c| c.method == "control.closed")
                .is_some()
        );
    }

    #[test]
    fn a_relay_ended_stream_is_not_a_pane_exit() {
        let fake = Fake::start(standard);
        let regs = Regs::new();
        let (sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let mut pump = pump(receiver);
        pump.first_render();
        sender
            .relay_teardown_flag()
            .unwrap()
            .store(true, Ordering::SeqCst);
        close_data(&fake.shared, 4000, "block closed");
        assert!(pump.ended_within(Duration::from_secs(2)));
        assert!(pump.next_event(Duration::from_millis(50)).is_none());
        assert_eq!(fake.count("session.list_blocks"), 0, "no probe");
    }

    #[test]
    fn a_lost_control_connection_ends_as_a_session_exit() {
        let fake = Fake::start(|shared, method, payload| {
            if method == "session.view" {
                return Answer::DropConn;
            }
            standard(shared, method, payload)
        });
        let regs = Regs::new();
        let (mut sender, receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning()).split();
        let pump = pump(receiver);
        pump.first_render();
        assert!(sender.query_layout_result().unwrap().is_err());
        assert_eq!(
            pump.next_event(T),
            Some(MuxEvent::Exit {
                reason: CONTROL_LOST_REASON.into()
            })
        );
    }

    #[test]
    fn a_hung_server_blocks_neither_input_nor_teardown_past_their_deadlines() {
        let fake = Fake::start(|shared, method, payload| match method {
            "com.superlogical.terminal.write" | "session.disown_block" => Answer::Hang,
            _ => standard(shared, method, payload),
        });
        let regs = Regs::new();
        let wait = Duration::from_millis(200);
        let tuning = Tuning {
            input_wait: wait,
            outbox_cap: 64,
            ..tuning()
        };
        let (mut sender, _receiver) =
            open(&fake, &regs, false, &ResumeTarget::default(), tuning).split();
        let mut refused = false;
        for _ in 0..6 {
            let started = Instant::now();
            let result = sender.send_input_chars(&"a".repeat(40));
            let took = started.elapsed();
            assert!(took < wait + Duration::from_millis(300), "took {took:?}");
            refused |= result.is_err();
        }
        assert!(refused, "a full outbox refuses once its wait is over");
        let started = Instant::now();
        sender.send_client_exited().unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn the_backend_opens_an_attach_and_resumes_a_hinted_pane() {
        use super::super::backend::RexBackend;
        use crate::multiplexer::MuxBackend;

        let fake = Fake::start(|shared, method, payload| match method {
            "session.list" => Answer::Ok(json!({"sessions": [{"session_id": S, "label": "w"}]})),
            "com.superlogical.terminal.size" => Answer::Ok(json!({"columns": 100, "rows": 30})),
            _ => standard(shared, method, payload),
        });
        let backend = RexBackend::new(fake.path.clone());
        let snap = backend.query_layout(BARE).unwrap();
        let tab = snap.tabs[0].tab_id;
        let a2 = snap.tabs[0].panes[1].id;
        let resume = ResumeTarget {
            space_id: None,
            tab_id: Some(tab),
            pane_id: Some(a2),
        };
        let handle = backend
            .open_attach_with_resume(BARE, 30, 100, false, &resume)
            .unwrap();
        assert_eq!(
            handle.resumed_view,
            Some(ResumedView {
                space_id: String::new(),
                tab_id: tab,
                pane: PaneRef::terminal(a2),
            })
        );
        let (_s, receiver) = handle.split();
        let pump = pump(receiver);
        assert!(contains(&pump.first_render(), b"SEED<block:a2>"));

        // A session Rex does not know is an unknown session.
        let fake = Fake::start(|_, method, _| match method {
            "session.attach" => Answer::Fail("session_not_found", 404),
            _ => Answer::Ok(json!({})),
        });
        let backend = RexBackend::new(fake.path.clone());
        let Err(err) = backend.open_attach(BARE, 30, 100, false) else {
            panic!("attached to a missing session");
        };
        assert!(UnknownSession::in_chain(&err), "{err:#}");
    }

    // ─── Live smoke ──────────────────────────────────────────────────────

    /// A control client of the test's own, attached to the smoke session,
    /// to read what Rex reports.
    struct Probe {
        client: ControlClient,
        session: String,
    }

    impl Probe {
        fn call(&self, method: &str, payload: Value) -> Value {
            self.client
                .call_timeout(method, payload, T)
                .unwrap_or_else(|e| panic!("{method}: {e}"))
        }

        fn block_call(&self, method: &str, block: &str, args: Value) -> Value {
            self.call(method, api::block_call_payload(&self.session, block, args))
        }

        fn view(&self) -> SessionView {
            decode(
                self.call(method::SESSION_VIEW, api::session_payload(&self.session)),
                "view",
            )
            .unwrap()
        }

        fn blocks(&self) -> Vec<String> {
            self.view()
                .windows
                .iter()
                .flat_map(|w| &w.layers)
                .flat_map(|l| &l.blocks)
                .filter_map(|b| b.block_id.clone())
                .collect()
        }

        /// The last 4 KiB of `block`'s screen as text.
        fn text_tail(&self, block: &str) -> String {
            let first = self.block_call(
                method::TERMINAL_FORMAT,
                block,
                json!({"format": "text", "max_bytes": 4096}),
            );
            let first: FormatResult = decode(first, "format").unwrap();
            let Some(id) = first.id else {
                return first.content;
            };
            let total = first.total.unwrap_or(0);
            let tail = self.block_call(
                method::TERMINAL_BLOB_READ,
                block,
                json!({"id": id, "offset": total.saturating_sub(4096), "max_bytes": 8192}),
            );
            decode::<BlobReadResult>(tail, "blob_read").unwrap().data
        }

        fn wait_text(&self, block: &str, needle: &str) {
            let end = Instant::now() + Duration::from_secs(20);
            while Instant::now() < end {
                if self.text_tail(block).contains(needle) {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
            panic!("{needle} never appeared in {block}");
        }

        fn size(&self, block: &str) -> (u32, u32) {
            let v = self.block_call(method::TERMINAL_SIZE, block, json!({}));
            let s: api::TerminalSize = decode(v, "size").unwrap();
            (s.columns, s.rows)
        }

        fn wait_size(&self, block: &str, want: (u32, u32)) {
            let end = Instant::now() + T;
            while Instant::now() < end {
                if self.size(block) == want {
                    return;
                }
                thread::sleep(Duration::from_millis(20));
            }
            panic!("{block} never became {want:?}: {:?}", self.size(block));
        }

        fn owner(&self, block: &str) -> Option<String> {
            let v = self.call(
                method::SESSION_LIST_BLOCKS,
                api::session_payload(&self.session),
            );
            let list: BlockList = decode(v, "list_blocks").unwrap();
            list.blocks
                .into_iter()
                .find(|b| b.block_id.as_deref() == Some(block))
                .and_then(|b| b.owner)
        }
    }

    struct KillOnDrop<'a> {
        backend: &'a super::super::backend::RexBackend,
        bare: String,
    }

    impl Drop for KillOnDrop<'_> {
        fn drop(&mut self) {
            use crate::multiplexer::MuxBackend;
            println!(
                "cleanup kill_session {}: {:?}",
                self.bare,
                self.backend.kill_session(&self.bare).map(|a| a.ok)
            );
        }
    }

    fn pane_from_ack(ack: &crate::multiplexer::ActionAck) -> u32 {
        ack.info
            .as_deref()
            .and_then(|i| i.strip_prefix("terminal_"))
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no pane in {ack:?}"))
    }

    /// The seed of a fresh attach: every render until the output is quiet.
    fn seed_of(pump: &Pump) -> Vec<u8> {
        let mut seed = Vec::new();
        while let Ok(msg) = pump.rx.recv_timeout(Duration::from_millis(1500)) {
            if let MuxServerMsg::Render(b) = msg {
                seed.extend(b);
            }
        }
        seed
    }

    /// Run against a live Rex server on devbox:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_attach_smoke -- --ignored --nocapture`
    ///
    /// Touches only the session it creates (label `muxr-smoke`) and destroys
    /// it at the end, also when an assertion fails.
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_attach_smoke() {
        use super::super::backend::{REX_ID_PREFIX, RexBackend};
        use super::super::paths::RexSocket;
        use crate::multiplexer::{MuxBackend, SplitDirection};

        let socket = RexSocket::resolve_checked()
            .expect("MUXRD_REX_SOCKET must name a rex socket that passes the ownership check");
        let backend = RexBackend::connect(socket.path.clone()).expect("connect");
        let created = backend.create_session("muxr-smoke", None).unwrap();
        assert!(created.ok, "{created:?}");
        let bare = created
            .info
            .as_deref()
            .and_then(|i| i.strip_prefix(REX_ID_PREFIX))
            .unwrap()
            .to_owned();
        let _guard = KillOnDrop {
            backend: &backend,
            bare: bare.clone(),
        };
        let probe = Probe {
            client: ControlClient::connect(&socket.path, T).unwrap(),
            session: format!("session:{bare}"),
        };
        probe.call(method::SESSION_ATTACH, api::session_payload(&probe.session));
        let snap = backend.query_layout(&bare).unwrap();
        let tab = snap.tabs[0].tab_id;
        let p1 = snap.tabs[0].panes[0].id;
        let block1 = probe.blocks()[0].clone();
        println!("session {bare}: tab {tab}, pane {p1} = {block1}");

        // (a) seed, size, input, no rex markers.
        let ack = backend
            .write_to_pane(
                &bare,
                PaneRef::terminal(p1),
                b"echo seeded-$((40+2))\n".to_vec(),
            )
            .unwrap();
        assert!(ack.ok);
        probe.wait_text(&block1, "seeded-42");
        let started = Instant::now();
        let (mut rw, rw_rx) = backend.open_attach(&bare, 30, 100, false).unwrap().split();
        let mut rw_pump = pump(rw_rx);
        let first = rw_pump.first_render();
        println!(
            "(a) attached in {:?}; first render {} bytes",
            started.elapsed(),
            first.len()
        );
        assert!(first.starts_with(SEED_RESET));
        assert!(
            contains(&first, b"seeded-42"),
            "{:?}",
            String::from_utf8_lossy(&first)
        );
        probe.wait_size(&block1, (100, 30));
        rw.send_input_chars("echo live-$((6*7))\n").unwrap();
        let (chunks, exits, found) = rw_pump.renders_until(T, |all| contains(all, b"live-42"));
        assert!(
            found && exits.is_empty(),
            "exits {exits:?}, output {:?}",
            String::from_utf8_lossy(&chunks.concat())
        );
        assert!(!chunks.iter().any(|c| contains(c, b"\x1b_rex1;")));
        println!("(a) ok: seed, 100x30, live-42 forwarded");

        // (b) resize.
        rw.send_resize(25, 90).unwrap();
        probe.wait_size(&block1, (90, 25));
        println!("(b) ok: 90x25");

        // (c) layout at the current size.
        let end = Instant::now() + T;
        let pane = loop {
            let snap = rw.query_layout_result().unwrap().unwrap();
            assert_eq!(snap.tabs.len(), 1);
            let p = snap.tabs[0]
                .panes
                .iter()
                .find(|p| p.id == p1)
                .unwrap()
                .clone();
            if (p.cols, p.rows) == (90, 25) || Instant::now() > end {
                break p;
            }
            thread::sleep(Duration::from_millis(20));
        };
        assert_eq!((pane.cols, pane.rows), (90, 25));
        println!("(c) ok: {pane:?}");

        // (d) a second pane, a re-point to it, and back.
        let ack = backend
            .new_pane(&bare, false, None, Some(SplitDirection::Right))
            .unwrap();
        let p2 = pane_from_ack(&ack);
        let block2 = probe.blocks().into_iter().find(|b| *b != block1).unwrap();
        backend
            .write_to_pane(
                &bare,
                PaneRef::terminal(p2),
                b"echo pane-two-$((3*3))\n".to_vec(),
            )
            .unwrap();
        probe.wait_text(&block2, "pane-two-9");
        rw.focus_pane(PaneRef::terminal(p2)).unwrap();
        let (chunks, exits, found) = rw_pump.renders_until(T, |all| {
            let start = all.windows(SEED_RESET.len()).rposition(|w| w == SEED_RESET);
            start.is_some_and(|s| contains(&all[s..], b"pane-two-9"))
        });
        assert!(found, "no re-seed with the marker: {} chunks", chunks.len());
        assert!(exits.is_empty(), "{exits:?}");
        rw.focus_pane(PaneRef::terminal(p1)).unwrap();
        let (_, exits, found) = rw_pump.renders_until(T, |all| {
            let start = all.windows(SEED_RESET.len()).rposition(|w| w == SEED_RESET);
            start.is_some_and(|s| contains(&all[s..], b"live-42"))
        });
        assert!(found && exits.is_empty());
        println!("(d) ok: re-pointed to pane {p2} and back, no exit");

        // (e) a read-only attach to the first pane.
        let resume = ResumeTarget {
            space_id: None,
            tab_id: Some(tab),
            pane_id: Some(p1),
        };
        let (mut ro, ro_rx) = backend
            .open_attach_with_resume(&bare, 30, 100, true, &resume)
            .unwrap()
            .split();
        let mut ro_pump = pump(ro_rx);
        let ro_first = ro_pump.first_render();
        assert!(ro_first.starts_with(SEED_RESET) && contains(&ro_first, b"live-42"));
        ro.send_input_chars("echo nope-$((1+1))\n").unwrap();
        ro.send_resize(10, 40).unwrap();
        thread::sleep(Duration::from_millis(500));
        assert_eq!(probe.size(&block1), (90, 25));
        assert!(!probe.text_tail(&block1).contains("nope-2"));
        rw.send_input_chars("echo both-$((5*5))\n").unwrap();
        let (_, exits, found) = ro_pump.renders_until(T, |all| contains(all, b"both-25"));
        assert!(found && exits.is_empty());
        println!("(e) ok: read-only attach saw both-25 and changed nothing");

        // (f) teardown of both.
        let started = Instant::now();
        rw.send_client_exited().unwrap();
        ro.send_client_exited().unwrap();
        assert!(rw_pump.ended_within(Duration::from_secs(2)));
        assert!(ro_pump.ended_within(Duration::from_secs(2)));
        assert!(rw_pump.next_event(Duration::from_millis(10)).is_none());
        assert!(ro_pump.next_event(Duration::from_millis(10)).is_none());
        let end = Instant::now() + Duration::from_secs(2);
        while probe.owner(&block1).is_some() && Instant::now() < end {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(probe.owner(&block1), None);
        println!(
            "(f) ok: both ended in {:?}, owner cleared",
            started.elapsed()
        );
        drop((rw, ro));

        // (g) deep scrollback.
        let ack = backend
            .new_pane(&bare, false, None, Some(SplitDirection::Down))
            .unwrap();
        let p3 = pane_from_ack(&ack);
        println!("(g) pane {p3}");
        let block3 = probe
            .blocks()
            .into_iter()
            .find(|b| *b != block1 && *b != block2)
            .unwrap();
        backend
            .write_to_pane(&bare, PaneRef::terminal(p3), b"seq 1 200000\n".to_vec())
            .unwrap();
        probe.wait_text(&block3, "\n200000");
        // The new pane holds Rex focus, so a hint-less attach lands on it
        // (each backend below numbers panes in its own registry).
        assert_eq!(layout::focused_block(&probe.view()), Some(block3.as_str()));
        for cap in [SEED_CAP, 256 * 1024] {
            let mut b = RexBackend::new(socket.path.clone());
            b.set_attach_tuning(Tuning {
                seed_cap: cap,
                ..Tuning::default()
            });
            let started = Instant::now();
            let (mut deep, deep_rx) = b.open_attach(&bare, 30, 100, false).unwrap().split();
            let took = started.elapsed();
            let deep_pump = pump(deep_rx);
            let seed = seed_of(&deep_pump);
            println!(
                "(g) cap {cap}: seed {} bytes, attach took {took:?}",
                seed.len()
            );
            assert!(seed.len() <= cap + SEED_RESET.len() + 64, "{}", seed.len());
            for n in 199_990..=200_000 {
                assert!(
                    contains(&seed, format!("{n}\r\n").as_bytes()),
                    "{n} missing"
                );
            }
            deep.send_client_exited().unwrap();
        }
        println!("(g) ok");

        // (h) output written right after the snapshot is forwarded: the drop
        // ends at the `format` reply, not after a window.
        let ack = backend.new_tab(&bare, Some("ticks".into())).unwrap();
        let tick_tab: u64 = ack.info.as_deref().unwrap().parse().unwrap();
        let snap = backend.query_layout(&bare).unwrap();
        let tick_pane = snap
            .tabs
            .iter()
            .find(|t| t.tab_id == tick_tab)
            .unwrap()
            .panes[0]
            .id;
        let tick_block = probe
            .blocks()
            .into_iter()
            .find(|b| *b != block1 && *b != block2 && *b != block3)
            .unwrap();
        backend
            .write_to_pane(
                &bare,
                PaneRef::terminal(tick_pane),
                b"i=0; while :; do echo tick-$((i++)); sleep 0.01; done\n".to_vec(),
            )
            .unwrap();
        probe.wait_text(&tick_block, "tick-30");
        let resume = ResumeTarget {
            space_id: None,
            tab_id: Some(tick_tab),
            pane_id: Some(tick_pane),
        };
        let (mut ticks_tx, ticks_rx) = backend
            .open_attach_with_resume(&bare, 30, 100, true, &resume)
            .unwrap()
            .split();
        let ticks_pump = pump(ticks_rx);
        let (chunks, exits, _) = ticks_pump.renders_until(Duration::from_secs(1), |_| false);
        backend
            .write_to_pane(&bare, PaneRef::terminal(tick_pane), b"\x03".to_vec())
            .unwrap();
        ticks_tx.send_client_exited().unwrap();
        assert!(exits.is_empty(), "{exits:?}");
        let all = chunks.concat();
        assert!(all.starts_with(SEED_RESET));
        // The seed ends with its escape-sequence extras (cursor, style); the
        // loop's own output holds no escape, so every tick after the last
        // ESC was forwarded.
        let last_esc = all.iter().rposition(|&b| b == 0x1b).unwrap();
        let mut seeded = Vec::new();
        let mut forwarded = Vec::new();
        let mut at = 0;
        while let Some(found) = all[at..].windows(5).position(|w| w == b"tick-") {
            let start = at + found + 5;
            let digits = all[start..]
                .iter()
                .take_while(|b| b.is_ascii_digit())
                .count();
            at = start + digits;
            let Ok(n) = std::str::from_utf8(&all[start..at]).unwrap().parse::<u64>() else {
                continue;
            };
            if start < last_esc {
                seeded.push(n);
            } else {
                forwarded.push(n);
            }
        }
        let seed_last = *seeded.last().expect("ticks in the seed");
        println!(
            "(h) seed ticks ..{:?}, forwarded {:?}..{:?} ({} ticks)",
            &seeded[seeded.len().saturating_sub(3)..],
            &forwarded[..forwarded.len().min(3)],
            forwarded.last(),
            forwarded.len()
        );
        assert!(
            forwarded.len() >= 20,
            "too few forwarded ticks: {forwarded:?}"
        );
        for w in forwarded.windows(2) {
            assert_eq!(w[1], w[0] + 1, "a gap inside the forwarded stream");
        }
        let first = forwarded[0];
        let missed = first.saturating_sub(seed_last + 1);
        let repeated = (seed_last + 1).saturating_sub(first);
        println!(
            "(h) seam: seed ends at tick-{seed_last}, stream resumes at tick-{first}: {missed} missed, {repeated} repeated"
        );
        assert!(
            missed <= 2 && repeated <= 2,
            "the seam is wider than the snapshot-instant race"
        );
        println!("(h) ok");
    }

    /// Run against a live Rex server on devbox:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_reclaim_smoke -- --ignored --nocapture`
    ///
    /// A second client of the session (the probe, standing in for Rex
    /// desktop) takes the block at its own size; input, then a wheel, through
    /// the relay take it back at the relay's size. Touches only the session it
    /// creates (label `muxr-reclaim-smoke`) and destroys it at the end, also
    /// when an assertion fails.
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_reclaim_smoke() {
        use super::super::backend::{REX_ID_PREFIX, RexBackend};
        use super::super::paths::RexSocket;
        use crate::multiplexer::MuxBackend;

        let socket = RexSocket::resolve_checked()
            .expect("MUXRD_REX_SOCKET must name a rex socket that passes the ownership check");
        let backend = RexBackend::connect(socket.path.clone()).expect("connect");
        let created = backend.create_session("muxr-reclaim-smoke", None).unwrap();
        assert!(created.ok, "{created:?}");
        let bare = created
            .info
            .as_deref()
            .and_then(|i| i.strip_prefix(REX_ID_PREFIX))
            .unwrap()
            .to_owned();
        let _guard = KillOnDrop {
            backend: &backend,
            bare: bare.clone(),
        };
        let probe = Probe {
            client: ControlClient::connect(&socket.path, T).unwrap(),
            session: format!("session:{bare}"),
        };
        let attached: AttachResult = decode(
            probe.call(method::SESSION_ATTACH, api::session_payload(&probe.session)),
            "attach",
        )
        .unwrap();
        let desk = attached.client_id.expect("the probe's client id");
        let block = probe.blocks()[0].clone();

        // The relay attaches read-write at 40x20 and owns the block.
        let (mut rw, rw_rx) = backend.open_attach(&bare, 20, 40, false).unwrap().split();
        let mut rw_pump = pump(rw_rx);
        assert!(rw_pump.first_render().starts_with(SEED_RESET));
        probe.wait_size(&block, (40, 20));
        let relay = probe.owner(&block).expect("the relay owns the block");
        assert_ne!(relay, desk);
        println!("session {bare}: block {block}, relay {relay}, desktop {desk}");

        let desktop_takes = || {
            probe.block_call(
                method::TERMINAL_RESIZE,
                &block,
                json!({"columns": 120, "rows": 40}),
            );
            probe.call(
                method::SESSION_OWN_BLOCK,
                take_payload(&probe.session, &block),
            );
            probe.wait_size(&block, (120, 40));
            assert_eq!(probe.owner(&block).as_deref(), Some(desk.as_str()));
            // Let the relay hear of it: the owner event and the stream resize.
            thread::sleep(Duration::from_millis(300));
        };
        let wait_reclaimed = |what: &str| {
            let started = Instant::now();
            let end = started + Duration::from_secs(5);
            while probe.owner(&block).as_deref() != Some(relay.as_str()) && Instant::now() < end {
                thread::sleep(Duration::from_millis(20));
            }
            assert_eq!(
                probe.owner(&block).as_deref(),
                Some(relay.as_str()),
                "{what} did not take the block back"
            );
            probe.wait_size(&block, (40, 20));
            println!("{what}: block back at 40x20 in {:?}", started.elapsed());
        };

        // (a) The desktop takes the block; input through the relay takes it
        // back, and the input still runs.
        desktop_takes();
        println!("(a) desktop owns the block at 120x40");
        rw.send_input_chars("echo reclaimed-$((6*7))\n").unwrap();
        wait_reclaimed("(a) input");
        let (chunks, exits, found) = rw_pump.renders_until(T, |all| contains(all, b"reclaimed-42"));
        assert!(
            found && exits.is_empty(),
            "exits {exits:?}, output {:?}",
            String::from_utf8_lossy(&chunks.concat())
        );
        println!("(a) ok");

        // (b) Again; a wheel takes it back (the shell has mouse reporting
        // off, so the wheel itself is dropped).
        desktop_takes();
        println!("(b) desktop owns the block at 120x40");
        rw.send_mouse(MuxMouseKind::WheelUp, 0, 0).unwrap();
        wait_reclaimed("(b) wheel");
        println!("(b) ok");

        // Whatever (a) and (b) delivered, re-seeds included, is behind us.
        seed_of(&rw_pump);
        // The last seed in `all` and everything after it.
        let since_last_seed = |all: &[u8]| -> Option<usize> {
            all.windows(SEED_RESET.len()).rposition(|w| w == SEED_RESET)
        };

        // (c) Output under the desktop's size is re-seeded at ours once the
        // relay takes the block back.
        rw.send_input_chars("echo marker-$((2+3))\n").unwrap();
        let (_, exits, found) = rw_pump.renders_until(T, |all| contains(all, b"marker-5"));
        assert!(found && exits.is_empty(), "exits {exits:?}");
        desktop_takes();
        println!("(c) desktop owns the block at 120x40");
        probe.block_call(
            method::TERMINAL_WRITE,
            &block,
            json!({"data": "echo wide-$(printf '%050d' 7)-end\n"}),
        );
        probe.wait_text(&block, "0007-end");
        rw.send_input_chars("stty size\n").unwrap();
        wait_reclaimed("(c) input");
        let (chunks, exits, found) = rw_pump.renders_until(T, |all| {
            since_last_seed(all)
                .is_some_and(|s| contains(&all[s..], b"marker-5") && contains(&all[s..], b"20 40"))
        });
        let all = chunks.concat();
        assert!(
            found && exits.is_empty(),
            "exits {exits:?}, output {:?}",
            String::from_utf8_lossy(&all)
        );
        let s = since_last_seed(&all).unwrap();
        println!(
            "(c) ok: re-seeded after the reclaim ({} bytes from the reset), stty size 20 40",
            all.len() - s
        );

        // (d) The desktop takes the block, then goes away without any input
        // from the relay: the terminal returns to 40x20 and is re-seeded.
        seed_of(&rw_pump);
        let leaving = Probe {
            client: ControlClient::connect(&socket.path, T).unwrap(),
            session: probe.session.clone(),
        };
        let left: AttachResult = decode(
            leaving.call(
                method::SESSION_ATTACH,
                api::session_payload(&leaving.session),
            ),
            "attach",
        )
        .unwrap();
        let leaver = left.client_id.expect("the leaving desktop's client id");
        leaving.block_call(
            method::TERMINAL_RESIZE,
            &block,
            json!({"columns": 120, "rows": 40}),
        );
        leaving.call(
            method::SESSION_OWN_BLOCK,
            take_payload(&leaving.session, &block),
        );
        probe.wait_size(&block, (120, 40));
        assert_eq!(probe.owner(&block).as_deref(), Some(leaver.as_str()));
        thread::sleep(Duration::from_millis(300));
        seed_of(&rw_pump);
        println!("(d) a second desktop owns the block at 120x40; dropping it");
        let dropped = Instant::now();
        drop(leaving);
        probe.wait_size(&block, (40, 20));
        println!(
            "(d) back at 40x20 in {:?}, owner {:?}",
            dropped.elapsed(),
            probe.owner(&block)
        );
        let (chunks, exits, found) = rw_pump.renders_until(T, |all| since_last_seed(all).is_some());
        assert!(
            found && exits.is_empty(),
            "no re-seed after the desktop left: exits {exits:?}, {} chunks",
            chunks.len()
        );
        println!("(d) ok: re-seeded after the desktop left");

        rw.send_client_exited().unwrap();
        assert!(rw_pump.ended_within(Duration::from_secs(2)));
    }
}
