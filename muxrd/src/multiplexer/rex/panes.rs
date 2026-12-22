//! Pane streams on Rex (`WatchPanes`): read-only mirrors of the terminal
//! blocks of one window, beside the caller's own attach. The wire contract is
//! `proto/README.md#pane-streams`; the neutral entry is
//! [`MuxBackend::watch_panes`](crate::multiplexer::MuxBackend::watch_panes).
//!
//! ## Connections
//! A stream opens one control connection of its own and joins the session
//! with `session.attach`, because only an attached client may open data
//! connections. Each mirrored block gets one data connection on that client.
//! Rex refuses a second data connection to the same block from the same
//! client (REJECT `0x02`, `already connected to this stream`), so a mirror
//! can never collide with muxrd's own attach of a block: every attach is a
//! client of its own, on a control connection of its own. Inside the stream's
//! client the rule bites only when a block is mirrored again just after its
//! mirror closed (a hand-over and straight back); that reject is retried with
//! a new ticket. One client per stream rather than one per mirror keeps a
//! stream of 16 panes one entry in the session's client list, for one
//! handshake per mirror.
//!
//! ## Read-only
//! Rex has no viewer mode: `terminal.write` works without owning a block.
//! Read-only is this module's discipline. It calls `session.attach`,
//! `session.view`, `data.connect` and the terminal's `format`, `blob_read`,
//! `size` and `title`, and nothing else: never `own_block`, `resize`, `write`
//! or a focus or zoom call, whatever the credential.
//!
//! ## Layout
//! Rex pushes hints only: `session_view_changed { revision }` on split,
//! focus, zoom and owner changes, `active_window_changed` on a window switch,
//! and a terminal's `size_changed` block event on a pty resize. The stream's
//! connection queues just those (and `block_closed`, `window_closed`,
//! `session_destroyed`, `event_dropped`); a burst of hints is coalesced for
//! [`StreamTuning::coalesce`] into one `session.view` read, a
//! `session_view_changed` at or below the revision already read is skipped,
//! and only the shown window's `size_changed` counts. The view is transcoded
//! by [`layout::transcode`] on the window's grid (`window_grid`: a
//! reference terminal's size divided by its share of the window, so a pane's
//! rect is about the size its seed is rendered at), and a layout item goes out
//! when the shown window's layout, or the set of mirrored panes, differs from
//! the last one sent.
//!
//! The shown window is the excluded attach's (followed through
//! [`ExcludedAttach::pane`](crate::multiplexer::ExcludedAttach)), the
//! session's active one, or a fixed one. While the attach's pane is unknown
//! nothing is shown: the layout is empty. A fixed window that is not the
//! session's, or no longer placed, at open is refused
//! (`PaneStreamError::UnknownTab`); one that closes later ends the
//! stream without an error (the sender is dropped); a session that goes ends
//! it with an [`UnknownSession`] failure, a lost control connection with a
//! plain one.
//!
//! ## Hand-over
//! When the excluded attach moves, the mirror of the block it now shows is
//! stopped (its data connection closed with status 1000) and announced
//! `Gone`, the layout follows, and the block it left is mirrored afresh, its
//! seed after that layout. Stopping a mirror waits for its thread, so no
//! render of a stopped mirror follows its `Gone`.
//!
//! A move there and back between two looks (`excluded_moved` compares
//! values) is not seen here, yet the gRPC layer may have dropped renders of
//! the block the attach briefly showed. It then asks for a fresh seed of that
//! pane (`PaneStream::request_reseed`); the stream's thread takes the
//! requests on every wake and raises the mirror's reseed signal, and the
//! mirror drops what it holds and sends a seed before any further increment
//! (unless a seed is already due).
//!
//! ## Mirrors
//! Each mirror runs on a thread of its own (`Mirror`): it reads its data
//! connection past the snapshot to the first `resize`, then seeds the pane
//! with [`SEED_RESET`] and the block's `format` VT, bounded by
//! [`StreamTuning::seed_cap`] (a line-aligned tail, as the attach's seed),
//! and marked with the block's size. Bytes received by the `format` reply are
//! in the seed and dropped. Program output after it is forwarded as
//! increments, gathered for [`StreamTuning::flush_delay`] or up to
//! [`StreamTuning::flush_bytes`]. A stream `resize` that changes the size
//! drops what is queued and reseeds at the new size: Rex sends a redraw but
//! no seed. Status 4000 (block closed) or another final close ends the
//! mirror with `Gone`; 1001 and a dropped socket resume, 1013 and the like
//! reopen with a new ticket and a new seed.
//!
//! ## Byte budget
//! Rex forwards every byte a program writes. Each mirror may forward
//! [`StreamTuning::byte_budget`] bytes of increments per
//! [`StreamTuning::budget_window`] ([`PANE_STREAM_BYTE_BUDGET`] per
//! [`PANE_STREAM_BUDGET_WINDOW`]). A flush that would pass it, or that finds
//! the channel full, puts the pane over budget: what is queued and everything
//! after is dropped for the rest of the window, and when the window ends one
//! fresh seed goes out. The reader keeps draining the data connection the
//! whole time, so Rex is never held back by a mirror. A seed that finds the
//! channel full is retried at the next window's end, and no increment is
//! forwarded before a seed lands.
//!
//! ## Cancel
//! Dropping the [`PaneStream`] closes the channel; the stream's thread sees
//! it within `POLL` (25 ms), stops and joins every mirror (each closes its data
//! connection with 1000) and then drops the control connection.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self as std_mpsc, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::anyhow;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::watch;

use crate::multiplexer::types::{
    MirrorSelection, PANE_STREAM_BUDGET_WINDOW, PANE_STREAM_BYTE_BUDGET, PaneGrid, PaneRef,
    PaneStream, PaneStreamError, PaneStreamItem, PaneStreamLayout, PaneStreamRender,
    PaneStreamRequest, PaneStreamTab, ReseedRequests, UnknownSession, pane_stream_channel,
    select_mirrored_panes,
};

use super::api::{
    self, AttachResult, ErrorCode, Event, EventEnvelope, SessionEvent, SessionEventEnvelope,
    SessionView, TerminalSize, TerminalTitle, Window, method,
};
use super::backend::UNKNOWN_SESSION_MSG;
use super::control::{ControlClient, DEFAULT_CONNECT_TIMEOUT, EventReceiver, RexError};
use super::layout::{self, DEFAULT_GRID, Grid, TERMINAL_CREATOR};
use super::registry::{BlockRegistry, WindowRegistry};
use super::relay::{BlockCalls, SEED_RESET, build_seed_paged};
use super::stream::{
    self, Chunk, CloseReason, DataConnection, HANDSHAKE_TIMEOUT, RejectReason, RexStreamMsg,
    StreamError, StreamResize,
};
use super::subscribe::RexAgents;

/// The longest a stream or mirror thread waits before it looks at its stop
/// signals again.
const POLL: Duration = Duration::from_millis(25);
/// The most queued control events one wake takes.
const DRAIN_MAX: usize = 1024;
/// The `format` page a seed asks for first: enough for the mode settings the
/// seed keeps from its head; the tail is read with `blob_read`.
const FIRST_PAGE: u64 = 16 * 1024;
/// How often a data connection rejected as `already connected` is retried.
const ALREADY_CONNECTED_TRIES: u32 = 6;
/// The wait before such a retry.
const ALREADY_CONNECTED_GAP: Duration = Duration::from_millis(40);
/// How long a pane whose mirror failed waits before it is opened again.
const RETRY_AFTER: Duration = Duration::from_secs(2);
/// The wait between two tries of an item that must not be dropped.
const SEND_RETRY: Duration = Duration::from_millis(5);
/// A terminal's `block_event` for a pty resize.
const SIZE_CHANGED: &str = "size_changed";

// ─── Tuning ──────────────────────────────────────────────────────────────────

/// A stream's bounds and deadlines; tests shrink them.
#[derive(Debug, Clone, Copy)]
pub struct StreamTuning {
    /// Increment bytes one mirror may forward per window.
    pub byte_budget: usize,
    /// The window the budget is counted over.
    pub budget_window: Duration,
    /// The most seed bytes sent (plus [`SEED_RESET`]).
    pub seed_cap: usize,
    /// The deadline of one control call.
    pub call_timeout: Duration,
    /// How long a data connection may take to get past its snapshot.
    pub live_timeout: Duration,
    /// How long layout hints are gathered before the view is read.
    pub coalesce: Duration,
    /// Increment bytes gathered before they are sent at once.
    pub flush_bytes: usize,
    /// The longest increment bytes wait to be sent.
    pub flush_delay: Duration,
    /// The shortest time between two seeds of one mirror.
    pub reseed_gap: Duration,
}

impl Default for StreamTuning {
    fn default() -> Self {
        Self {
            byte_budget: PANE_STREAM_BYTE_BUDGET,
            budget_window: PANE_STREAM_BUDGET_WINDOW,
            seed_cap: PANE_STREAM_BYTE_BUDGET,
            call_timeout: Duration::from_secs(5),
            live_timeout: Duration::from_secs(10),
            coalesce: Duration::from_millis(20),
            flush_bytes: 16 * 1024,
            flush_delay: Duration::from_millis(15),
            reseed_gap: Duration::from_millis(100),
        }
    }
}

// ─── Opening ─────────────────────────────────────────────────────────────────

/// What [`open_pane_stream`] needs from the backend.
pub struct PaneStreamParams {
    pub socket: PathBuf,
    /// The muxr session name (the session's uuid).
    pub bare: String,
    /// The Rex session id (`session:<uuid>`).
    pub session_id: String,
    /// Shared with the backend and every attach, so a pane or tab id means
    /// the same block or window everywhere.
    pub blocks: Arc<BlockRegistry>,
    pub windows: Arc<WindowRegistry>,
    /// The event kernel's agent rows, which mark the layout's panes.
    pub agents: Arc<RexAgents>,
    pub tuning: StreamTuning,
}

/// Open a pane stream (see the module docs). Blocking: it connects, joins
/// the session, sends the first layout and opens the first mirrors'
/// data connections before it returns.
pub fn open_pane_stream(
    p: PaneStreamParams,
    req: PaneStreamRequest,
) -> Result<PaneStream, PaneStreamError> {
    open(p, req).map(|(stream, _)| stream)
}

/// [`open_pane_stream`], also handing back the stream's thread.
fn open(
    p: PaneStreamParams,
    req: PaneStreamRequest,
) -> Result<(PaneStream, JoinHandle<()>), PaneStreamError> {
    let (client, events) =
        ControlClient::connect_with_event_filter(&p.socket, DEFAULT_CONNECT_TIMEOUT, layout_hints)
            .map_err(|e| {
                PaneStreamError::Failed(
                    anyhow::Error::new(e).context("rex pane stream: open a control connection"),
                )
            })?;
    let attached = client
        .call_timeout(
            method::SESSION_ATTACH,
            api::session_payload(&p.session_id),
            p.tuning.call_timeout,
        )
        .map_err(|e| call_error(&p.bare, method::SESSION_ATTACH, e))?;
    let AttachResult { view, .. } =
        decode(attached, method::SESSION_ATTACH).map_err(PaneStreamError::Failed)?;
    let label = p.bare.get(..8).unwrap_or(&p.bare).to_owned();
    log::debug!(
        "rex pane stream [{label}]: {:?}, up to {} pane(s){}",
        req.tab,
        req.max_panes,
        if req.read_only {
            " for a read-only credential"
        } else {
            ""
        }
    );
    let ctx = Arc::new(Ctx {
        socket: p.socket,
        bare: p.bare,
        session_id: p.session_id,
        label,
        blocks: p.blocks,
        windows: p.windows,
        agents: p.agents,
        tuning: p.tuning,
        client,
    });
    let (tx, stream, reseeds) = pane_stream_channel();
    let (notes_tx, notes) = std_mpsc::channel();
    let mut excluded = req.exclude.map(|e| e.pane);
    let excluded_pane = excluded.as_mut().and_then(|rx| *rx.borrow_and_update());
    let mut watcher = Watcher {
        ctx,
        tab: req.tab,
        max_panes: req.max_panes,
        excluded,
        excluded_pane,
        events,
        tx,
        reseeds,
        notes_tx,
        notes,
        revision: view.revision,
        view,
        sent: None,
        mirrored: Vec::new(),
        mirrors: HashMap::new(),
        failed: HashMap::new(),
        dirty_since: None,
        opened: false,
    };
    watcher
        .refresh(false)
        .map_err(|end| end.at_open(&watcher))?;
    watcher.opened = true;
    let handle = thread::Builder::new()
        .name("rex-pane-stream".into())
        .spawn(move || watcher.run())
        .map_err(|e| {
            PaneStreamError::Failed(anyhow::Error::new(e).context("spawn the rex pane stream"))
        })?;
    Ok((stream, handle))
}

/// The events a stream's connection queues: layout hints and endings (see
/// the module docs). Everything else is dropped by its reader.
fn layout_hints(event: &Event) -> bool {
    match event {
        Event::SessionDestroyed(_) | Event::EventDropped(_) => true,
        Event::Session(SessionEventEnvelope { event, .. }) => match event {
            SessionEvent::SessionViewChanged(_)
            | SessionEvent::ActiveWindowChanged(_)
            | SessionEvent::WindowClosed(_)
            | SessionEvent::BlockClosed(_) => true,
            SessionEvent::BlockEvent(e) => api::terminal_event_name(&e.name) == SIZE_CHANGED,
            _ => false,
        },
        _ => false,
    }
}

fn decode<T: DeserializeOwned>(value: Value, what: &str) -> anyhow::Result<T> {
    serde_json::from_value(value)
        .map_err(|e| anyhow::Error::new(RexError::Protocol(format!("undecodable {what}: {e}"))))
}

fn unknown_session(bare: &str) -> anyhow::Error {
    anyhow::Error::new(UnknownSession::new(bare)).context(UNKNOWN_SESSION_MSG)
}

/// A server error that says this server does not have what a pane stream
/// needs: the run-time capability check.
fn lacks_method(e: &RexError) -> bool {
    matches!(
        e.code(),
        Some(ErrorCode::MethodNotFound | ErrorCode::RevisionTooLow | ErrorCode::NotSupported)
    )
}

/// A data connection that failed because this server cannot stream a
/// terminal to a joined client.
fn lacks_streams(e: &StreamError) -> bool {
    match e {
        StreamError::Control(e) => lacks_method(e),
        StreamError::Rejected(RejectReason::WrongSubprotocol) => true,
        _ => false,
    }
}

/// An open-time call's failure as the open's error.
fn call_error(bare: &str, what: &str, e: RexError) -> PaneStreamError {
    if e.code() == Some(&ErrorCode::SessionNotFound) {
        PaneStreamError::Failed(unknown_session(bare))
    } else if lacks_method(&e) {
        PaneStreamError::Unavailable(format!("this rex server does not serve {what} ({e})"))
    } else {
        PaneStreamError::Failed(anyhow::Error::new(e).context(format!("rex pane stream: {what}")))
    }
}

// ─── Shared state ────────────────────────────────────────────────────────────

/// What a stream and its mirrors share. The control connection closes when
/// the last holder drops it: the stream's thread, after every mirror ended.
struct Ctx {
    socket: PathBuf,
    bare: String,
    session_id: String,
    /// The session uuid's first 8 characters, for logs.
    label: String,
    blocks: Arc<BlockRegistry>,
    windows: Arc<WindowRegistry>,
    agents: Arc<RexAgents>,
    tuning: StreamTuning,
    client: ControlClient,
}

impl Ctx {
    fn call(&self, method: &str, payload: Value) -> Result<Value, RexError> {
        self.client
            .call_timeout(method, payload, self.tuning.call_timeout)
    }

    fn block_call(&self, block: &str, method: &str, args: Value) -> Result<Value, RexError> {
        self.call(
            method,
            api::block_call_payload(&self.session_id, block, args),
        )
    }
}

/// [`BlockCalls`] on one block, for a seed.
struct OnBlock<'a> {
    ctx: &'a Ctx,
    block: &'a str,
}

impl BlockCalls for OnBlock<'_> {
    fn block_call(&self, method: &str, args: Value) -> Result<Value, RexError> {
        self.ctx.block_call(self.block, method, args)
    }
}

/// Open a data connection to `block` on the stream's client, retrying a
/// reject as `already connected` (see the module docs).
fn open_data(ctx: &Ctx, block: &str) -> Result<DataConnection, StreamError> {
    let mut tries = 0;
    loop {
        tries += 1;
        let ticket =
            stream::request_ticket(&ctx.client, &ctx.session_id, block, ctx.tuning.call_timeout)?;
        match DataConnection::open(&ctx.socket, &ticket, HANDSHAKE_TIMEOUT) {
            Err(StreamError::Rejected(RejectReason::AlreadyConnected))
                if tries < ALREADY_CONNECTED_TRIES =>
            {
                log::debug!(
                    "rex pane stream [{}]: a mirror's old stream is still open; retrying",
                    ctx.label
                );
                thread::sleep(ALREADY_CONNECTED_GAP);
            }
            other => return other,
        }
    }
}

/// Hand `item` to the channel, waiting for room: for the items the ordering
/// contract rests on (layouts, `Gone`, the last failure), which must not be
/// dropped. `false` once the receiver is gone or `stop` is raised.
fn send_ordered(tx: &Sender<PaneStreamItem>, mut item: PaneStreamItem, stop: &AtomicBool) -> bool {
    loop {
        match tx.try_send(item) {
            Ok(()) => return true,
            Err(TrySendError::Closed(_)) => return false,
            Err(TrySendError::Full(back)) => {
                if stop.load(Ordering::SeqCst) {
                    return false;
                }
                item = back;
                thread::sleep(SEND_RETRY);
            }
        }
    }
}

// ─── Geometry ────────────────────────────────────────────────────────────────

/// The terminal whose size the window's grid is worked out from: the
/// focused block when it is a terminal of the tiled layer, else the tiled
/// layer's first terminal, else any terminal of the window.
fn reference_terminal(window: &Window) -> Option<&str> {
    let is_terminal = |b: &api::ViewBlock| b.creator_name.as_deref() == Some(TERMINAL_CREATOR);
    let tiled = window.layers.iter().find(|l| l.kind.is_tiled());
    let in_tiled = |id: &str| {
        tiled.is_some_and(|l| {
            l.blocks
                .iter()
                .any(|b| b.block_id.as_deref() == Some(id) && is_terminal(b))
        })
    };
    window
        .focused_block_id
        .as_deref()
        .filter(|id| in_tiled(id))
        .or_else(|| {
            tiled.and_then(|l| {
                l.blocks
                    .iter()
                    .filter(|b| is_terminal(b))
                    .find_map(|b| b.block_id.as_deref())
            })
        })
        .or_else(|| layout::terminal_target(window))
}

/// The window's size in cells, from `block`'s terminal size (`cols` x
/// `rows`) and its share of the window: a block filling half the width at 80
/// columns makes a window of 160. A zoomed block fills the window; a block
/// outside the tiled layout, or a size Rex did not report, is taken as the
/// window's own size ([`DEFAULT_GRID`] for none).
fn window_grid(window: &Window, block: &str, cols: u32, rows: u32) -> Grid {
    if cols == 0 || rows == 0 {
        return DEFAULT_GRID;
    }
    let zoomed = [&window.tiled_zoomed_block_id, &window.zoomed_block_id]
        .iter()
        .any(|z| z.as_deref() == Some(block));
    let rect = window
        .layers
        .iter()
        .filter(|l| l.kind.is_tiled())
        .find_map(|l| {
            l.layout
                .as_ref()
                .and_then(|root| layout::find_leaf(root, block))
        })
        .map(|node| node.rect);
    match rect {
        Some([_, _, w, h]) if !zoomed => Grid {
            cols: scale_up(cols, w),
            rows: scale_up(rows, h),
        },
        _ => Grid { cols, rows },
    }
}

/// `cells` divided by `fraction`, rounded: never below `cells`, never above
/// `u16::MAX`.
fn scale_up(cells: u32, fraction: f64) -> u32 {
    if fraction.is_nan() || fraction <= 0.0 || fraction >= 1.0 {
        return cells;
    }
    let v = (f64::from(cells) / fraction).round();
    if !v.is_finite() || v <= f64::from(cells) {
        cells
    } else if v >= f64::from(u16::MAX) {
        u32::from(u16::MAX)
    } else {
        // In range and integral: the cast is exact.
        v as u32
    }
}

// ─── The stream ──────────────────────────────────────────────────────────────

/// Why a stream ended.
#[derive(Debug)]
enum End {
    /// The receiver went away.
    Cancelled,
    /// The excluded attach ended.
    AttachEnded,
    /// The fixed window shown is gone.
    TabClosed,
    /// The session is gone.
    SessionGone,
    /// The control connection is gone.
    Lost(String),
    /// This server lacks what the stream needs (open only).
    Unavailable(String),
    Failed(anyhow::Error),
}

impl End {
    /// The open's error for an end met while opening.
    fn at_open(self, w: &Watcher) -> PaneStreamError {
        match self {
            Self::Unavailable(why) => PaneStreamError::Unavailable(why),
            Self::SessionGone => PaneStreamError::Failed(unknown_session(&w.ctx.bare)),
            // Only a fixed window closes the stream: one this session does not
            // hold, or no longer places.
            Self::TabClosed => match w.tab {
                PaneStreamTab::Fixed(tab_id) => PaneStreamError::UnknownTab(tab_id),
                other => {
                    PaneStreamError::Failed(anyhow!("{other:?}: not a window of this rex session"))
                }
            },
            Self::Lost(why) => PaneStreamError::Failed(anyhow!("rex connection lost: {why}")),
            Self::Failed(e) => PaneStreamError::Failed(e),
            Self::Cancelled | Self::AttachEnded => {
                PaneStreamError::Failed(anyhow!("the pane stream ended while it opened"))
            }
        }
    }
}

/// From a mirror to its stream.
enum Note {
    /// The mirror of this pane ended on its own (it already sent `Gone`).
    Ended { pane: u32 },
}

/// A running mirror, as its stream holds it.
struct MirrorHandle {
    stop: Arc<AtomicBool>,
    /// Raised by the mirror when it announced its own `Gone`.
    gone: Arc<AtomicBool>,
    /// Raised by the stream to have the mirror send a fresh seed.
    reseed: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

/// One stream: its connection, its window and its mirrors. Runs on the
/// thread [`open`] spawns.
struct Watcher {
    ctx: Arc<Ctx>,
    tab: PaneStreamTab,
    max_panes: usize,
    /// The excluded attach's pane; its sender drops when the attach ends.
    excluded: Option<watch::Receiver<Option<PaneRef>>>,
    excluded_pane: Option<PaneRef>,
    events: EventReceiver,
    tx: Sender<PaneStreamItem>,
    /// Panes the gRPC layer dropped a render of: each mirror still running
    /// is told to reseed.
    reseeds: ReseedRequests,
    notes_tx: std_mpsc::Sender<Note>,
    notes: std_mpsc::Receiver<Note>,
    /// The last view read.
    view: SessionView,
    /// The highest view revision read.
    revision: u64,
    /// The last layout sent.
    sent: Option<PaneStreamLayout>,
    /// The panes the last layout mirrors.
    mirrored: Vec<u32>,
    mirrors: HashMap<u32, MirrorHandle>,
    /// Panes whose mirror failed, and when.
    failed: HashMap<u32, Instant>,
    /// A layout hint arrived at this instant and is not read yet.
    dirty_since: Option<Instant>,
    /// The first layout is out: a failure is the stream's last item from now
    /// on, not the open's error.
    opened: bool,
}

impl Watcher {
    fn run(mut self) {
        let end = self.serve();
        // Every mirror ends before the last item, so none follows it.
        self.stop_all();
        let last = match end {
            End::Cancelled | End::AttachEnded => {
                log::debug!("rex pane stream [{}]: ended ({end:?})", self.ctx.label);
                None
            }
            End::TabClosed => {
                log::info!(
                    "rex pane stream [{}]: the window it shows closed; ending",
                    self.ctx.label
                );
                None
            }
            End::SessionGone => Some(PaneStreamError::Failed(unknown_session(&self.ctx.bare))),
            End::Lost(why) => Some(PaneStreamError::Failed(anyhow!(
                "rex connection lost: {why}"
            ))),
            End::Unavailable(why) => Some(PaneStreamError::Unavailable(why)),
            End::Failed(e) => Some(PaneStreamError::Failed(e)),
        };
        if let Some(e) = last {
            log::info!("rex pane stream [{}]: ending: {e}", self.ctx.label);
            let never = AtomicBool::new(false);
            send_ordered(&self.tx, PaneStreamItem::Failed(e), &never);
        }
    }

    fn serve(&mut self) -> End {
        loop {
            if self.tx.is_closed() {
                return End::Cancelled;
            }
            let wait = match self.dirty_since {
                Some(t) => self
                    .ctx
                    .tuning
                    .coalesce
                    .saturating_sub(t.elapsed())
                    .min(POLL),
                None => POLL,
            };
            match self.events.recv_timeout(wait.max(Duration::from_millis(1))) {
                Ok(envelope) => {
                    if let Err(end) = self.on_event(envelope) {
                        return end;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return End::Lost(
                        self.ctx
                            .client
                            .disconnect_reason()
                            .unwrap_or_else(|| "the control connection closed".to_owned()),
                    );
                }
            }
            for _ in 0..DRAIN_MAX {
                let Ok(envelope) = self.events.try_recv() else {
                    break;
                };
                if let Err(end) = self.on_event(envelope) {
                    return end;
                }
            }
            while let Ok(Note::Ended { pane }) = self.notes.try_recv() {
                self.mirror_ended(pane);
            }
            self.take_reseeds();
            let moved = match self.excluded_moved() {
                Ok(moved) => moved,
                Err(end) => return end,
            };
            let due = self
                .dirty_since
                .is_some_and(|t| t.elapsed() >= self.ctx.tuning.coalesce);
            let result = if due || moved {
                // A move to a block the last view does not hold needs a read.
                let unseen = moved && self.excluded_block().is_some_and(|b| !self.holds(&b));
                self.refresh(due || unseen)
            } else {
                self.retry_failed()
            };
            if let Err(end) = result {
                return end;
            }
        }
    }

    fn mark_dirty(&mut self) {
        self.dirty_since.get_or_insert_with(Instant::now);
    }

    /// Pass the gRPC layer's reseed requests to the mirrors they name; a
    /// pane no longer mirrored needs nothing (a new mirror starts with a
    /// seed).
    fn take_reseeds(&self) {
        for pane in self.reseeds.take() {
            if let Some(handle) = self.mirrors.get(&pane) {
                log::debug!(
                    "rex pane stream [{}]: pane {pane} reseeds (a render of it was dropped)",
                    self.ctx.label
                );
                handle.reseed.store(true, Ordering::SeqCst);
            }
        }
    }

    fn on_event(&mut self, envelope: EventEnvelope) -> Result<(), End> {
        match envelope.event {
            Event::SessionDestroyed(s) if s.session_id == self.ctx.session_id => {
                return Err(End::SessionGone);
            }
            Event::EventDropped(d)
                if d.session_id
                    .as_deref()
                    .is_none_or(|s| s == self.ctx.session_id) =>
            {
                self.mark_dirty();
            }
            Event::Session(SessionEventEnvelope { session_id, event })
                if session_id == self.ctx.session_id =>
            {
                match event {
                    SessionEvent::SessionViewChanged(v) if v.revision > self.revision => {
                        self.mark_dirty();
                    }
                    SessionEvent::ActiveWindowChanged(_)
                    | SessionEvent::WindowClosed(_)
                    | SessionEvent::BlockClosed(_) => self.mark_dirty(),
                    SessionEvent::BlockEvent(e) if self.shows(&e.block_id) => self.mark_dirty(),
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Whether `block` is in the window the last layout showed.
    fn shows(&self, block: &str) -> bool {
        let Some(pane) = self.ctx.blocks.pane_of(block) else {
            return false;
        };
        self.sent
            .as_ref()
            .is_some_and(|l| l.panes.iter().any(|p| p.id == pane))
    }

    /// Whether the last view places `block`.
    fn holds(&self, block: &str) -> bool {
        layout::locate(&self.view, block).is_some()
    }

    /// Take a move of the excluded attach: `Ok(true)` when its pane changed.
    fn excluded_moved(&mut self) -> Result<bool, End> {
        let Some(rx) = self.excluded.as_mut() else {
            return Ok(false);
        };
        match rx.has_changed() {
            Ok(false) => Ok(false),
            Ok(true) => {
                let pane = *rx.borrow_and_update();
                if pane == self.excluded_pane {
                    return Ok(false);
                }
                log::debug!(
                    "rex pane stream [{}]: the excluded attach moved",
                    self.ctx.label
                );
                self.excluded_pane = pane;
                Ok(true)
            }
            Err(_) => Err(End::AttachEnded),
        }
    }

    /// The block the excluded attach shows, when it is one of this session's.
    fn excluded_block(&self) -> Option<String> {
        let pane = self.excluded_pane.filter(|p| !p.is_plugin)?;
        match self.ctx.blocks.lookup(pane.id) {
            Some((block, session)) if session == self.ctx.session_id => Some(block),
            _ => None,
        }
    }

    /// Read the view. `Ok(None)` for a read that may succeed later (a
    /// timeout); the session's end and a lost connection end the stream.
    fn read_view(&self) -> Result<Option<SessionView>, End> {
        match self.ctx.call(
            method::SESSION_VIEW,
            api::session_payload(&self.ctx.session_id),
        ) {
            Ok(value) => decode(value, method::SESSION_VIEW)
                .map(Some)
                .map_err(End::Failed),
            Err(e) if e.code() == Some(&ErrorCode::SessionNotFound) => Err(End::SessionGone),
            Err(RexError::Disconnected(why)) => Err(End::Lost(why)),
            Err(e) => {
                log::warn!(
                    "rex pane stream [{}]: view read failed ({e}); retrying",
                    self.ctx.label
                );
                Ok(None)
            }
        }
    }

    /// The window shown now, `None` for nothing (see the module docs).
    fn shown_window(&self) -> Result<Option<String>, End> {
        let placed = |window: &str| layout::find_window(&self.view, window).is_some();
        match self.tab {
            PaneStreamTab::Fixed(tab) => match self.ctx.windows.lookup(tab) {
                Some((window, session)) if session == self.ctx.session_id && placed(&window) => {
                    Ok(Some(window))
                }
                _ => Err(End::TabClosed),
            },
            PaneStreamTab::Active => Ok(self.view.active_window_id.clone().filter(|w| placed(w))),
            PaneStreamTab::FollowAttach => Ok(self.excluded_block().and_then(|block| {
                layout::locate(&self.view, &block).and_then(|p| p.window.window_id.clone())
            })),
        }
    }

    /// A call's soft failure is `None`; a lost connection ends the stream.
    fn soft<T>(&self, result: Result<T, RexError>, what: &str) -> Result<Option<T>, End> {
        match result {
            Ok(v) => Ok(Some(v)),
            Err(RexError::Disconnected(why)) => Err(End::Lost(why)),
            Err(e) => {
                log::debug!("rex pane stream [{}]: {what}: {e}", self.ctx.label);
                Ok(None)
            }
        }
    }

    /// The titles of `window`'s terminals that have no label.
    fn titles(&self, window: &Window) -> Result<HashMap<String, String>, End> {
        let mut titles = HashMap::new();
        let unlabelled = window
            .layers
            .iter()
            .flat_map(|l| &l.blocks)
            .filter(|b| b.label.as_deref().is_none_or(str::is_empty))
            .filter(|b| b.creator_name.as_deref() == Some(TERMINAL_CREATOR))
            .filter_map(|b| b.block_id.as_deref());
        for block in unlabelled {
            let read = self
                .ctx
                .block_call(block, method::TERMINAL_TITLE, json!({}));
            if let Some(value) = self.soft(read, "title")?
                && let Ok(title) = decode::<TerminalTitle>(value, method::TERMINAL_TITLE)
                && !title.title.is_empty()
            {
                titles.insert(block.to_owned(), title.title);
            }
        }
        Ok(titles)
    }

    /// The grid `window` is drawn on ([`window_grid`]).
    fn grid(&self, window: &Window) -> Result<Grid, End> {
        let Some(block) = reference_terminal(window) else {
            return Ok(DEFAULT_GRID);
        };
        let read = self.ctx.block_call(block, method::TERMINAL_SIZE, json!({}));
        let size = self
            .soft(read, "size")?
            .and_then(|v| decode::<TerminalSize>(v, method::TERMINAL_SIZE).ok())
            .unwrap_or_default();
        Ok(window_grid(window, block, size.columns, size.rows))
    }

    /// The layout of `window_id` and which of its panes are mirrored.
    fn compute(&self, window_id: &str) -> Result<(PaneStreamLayout, MirrorSelection), End> {
        let Some(window) = layout::find_window(&self.view, window_id) else {
            return Ok(Default::default());
        };
        let titles = self.titles(window)?;
        let grid = self.grid(window)?;
        let ctx = &self.ctx;
        let mut snapshot = layout::transcode(
            &self.view,
            &ctx.session_id,
            grid,
            &titles,
            &ctx.blocks,
            &ctx.windows,
        );
        ctx.agents.stamp(&mut snapshot);
        let tab_id = ctx.windows.assign(window_id, &ctx.session_id);
        let Some(tab) = snapshot.tabs.into_iter().find(|t| t.tab_id == tab_id) else {
            return Ok(Default::default());
        };
        let selection = select_mirrored_panes(&tab.panes, self.excluded_pane, self.max_panes);
        let layout = PaneStreamLayout {
            tab_id,
            area: Some(PaneGrid {
                cols: grid.cols,
                rows: grid.rows,
            }),
            panes: tab.panes,
            focused_pane_id: window
                .focused_block_id
                .as_deref()
                .map(|b| ctx.blocks.assign(b, &ctx.session_id)),
            unmirrored_pane_ids: selection.unmirrored.clone(),
        };
        Ok((layout, selection))
    }

    /// Bring the layout and the mirrors up to date, reading the view first
    /// when `reread`. A layout goes out when it, or the mirrored set,
    /// changed; then mirrors leave and join (see the module docs).
    fn refresh(&mut self, reread: bool) -> Result<(), End> {
        self.dirty_since = None;
        if reread {
            match self.read_view()? {
                Some(view) => {
                    self.revision = self.revision.max(view.revision);
                    self.view = view;
                }
                None => {
                    self.mark_dirty();
                    return Ok(());
                }
            }
        }
        let shown = self.shown_window()?;
        if shown.is_none()
            && !reread
            && matches!(self.tab, PaneStreamTab::FollowAttach)
            && self.excluded_block().is_some()
        {
            // The attach shows a block the last view does not place.
            return self.refresh(true);
        }
        let (layout, selection) = match shown.as_deref() {
            Some(window) => self.compute(window)?,
            None => Default::default(),
        };
        if self.sent.as_ref() == Some(&layout) && self.mirrored == selection.mirrored {
            return self.retry_failed();
        }
        let leaving: Vec<u32> = self
            .mirrors
            .keys()
            .filter(|p| !selection.mirrored.contains(p))
            .copied()
            .collect();
        for pane_id in self.stop(&leaving) {
            self.send(PaneStreamItem::Gone { pane_id })?;
        }
        self.failed.retain(|p, _| selection.mirrored.contains(p));
        log::debug!(
            "rex pane stream [{}]: layout of tab {} with {} pane(s), mirroring {:?}",
            self.ctx.label,
            layout.tab_id,
            layout.panes.len(),
            selection.mirrored
        );
        self.send(PaneStreamItem::Layout(layout.clone()))?;
        self.sent = Some(layout);
        self.mirrored = selection.mirrored;
        for pane in self.mirrored.clone() {
            if !self.mirrors.contains_key(&pane) && !self.failed.contains_key(&pane) {
                self.start(pane)?;
            }
        }
        Ok(())
    }

    /// Open again, once [`RETRY_AFTER`] has passed, the mirrors of listed
    /// panes that failed.
    fn retry_failed(&mut self) -> Result<(), End> {
        let due: Vec<u32> = self
            .failed
            .iter()
            .filter(|(p, at)| at.elapsed() >= RETRY_AFTER && self.mirrored.contains(p))
            .map(|(p, _)| *p)
            .collect();
        for pane in due {
            self.failed.remove(&pane);
            if !self.mirrors.contains_key(&pane) {
                self.start(pane)?;
            }
        }
        Ok(())
    }

    /// Send an item the ordering contract needs; a gone receiver ends the
    /// stream.
    fn send(&self, item: PaneStreamItem) -> Result<(), End> {
        let never = AtomicBool::new(false);
        if send_ordered(&self.tx, item, &never) {
            Ok(())
        } else {
            Err(End::Cancelled)
        }
    }

    /// Start mirroring `pane`: its data connection is opened here, the rest
    /// on the mirror's own thread. A failure is the pane's `Gone`, or, while
    /// the stream opens, its [`End::Unavailable`] when the server cannot
    /// stream terminals at all.
    fn start(&mut self, pane: u32) -> Result<(), End> {
        let Some((block, _)) = self.ctx.blocks.lookup(pane) else {
            return Ok(());
        };
        let opened = open_data(&self.ctx, &block).map_err(|e| {
            if !self.opened && lacks_streams(&e) {
                return Err(End::Unavailable(format!(
                    "this rex server does not stream terminals to a pane stream ({e})"
                )));
            }
            Ok(anyhow::Error::new(e))
        });
        let failure = match opened {
            Ok(conn) => {
                let stop = Arc::new(AtomicBool::new(false));
                let gone = Arc::new(AtomicBool::new(false));
                let reseed = Arc::new(AtomicBool::new(false));
                let mirror = Mirror::new(
                    Arc::clone(&self.ctx),
                    pane,
                    block,
                    conn,
                    self.tx.clone(),
                    Signals {
                        stop: Arc::clone(&stop),
                        gone: Arc::clone(&gone),
                        reseed: Arc::clone(&reseed),
                        notes: self.notes_tx.clone(),
                    },
                );
                match thread::Builder::new()
                    .name("rex-pane-mirror".into())
                    .spawn(move || mirror.run())
                {
                    Ok(thread) => {
                        self.mirrors.insert(
                            pane,
                            MirrorHandle {
                                stop,
                                gone,
                                reseed,
                                thread,
                            },
                        );
                        return Ok(());
                    }
                    Err(e) => anyhow::Error::new(e).context("spawn a mirror thread"),
                }
            }
            Err(Err(end)) => return Err(end),
            Err(Ok(e)) => e,
        };
        log::warn!(
            "rex pane stream [{}]: pane {pane} cannot be mirrored: {failure:#}",
            self.ctx.label
        );
        self.failed.insert(pane, Instant::now());
        self.send(PaneStreamItem::Gone { pane_id: pane })
    }

    /// A mirror ended on its own: forget it, hold it back for a while, and
    /// read the view (a closed block leaves the layout).
    fn mirror_ended(&mut self, pane: u32) {
        if let Some(handle) = self.mirrors.remove(&pane) {
            let _ = handle.thread.join();
        }
        self.failed.insert(pane, Instant::now());
        self.mark_dirty();
    }

    /// Stop the mirrors of `panes` and wait for their threads, so nothing of
    /// theirs follows. Answers the panes whose mirror had not announced its
    /// own `Gone`.
    fn stop(&mut self, panes: &[u32]) -> Vec<u32> {
        for pane in panes {
            if let Some(handle) = self.mirrors.get(pane) {
                handle.stop.store(true, Ordering::SeqCst);
            }
        }
        let mut silent = Vec::new();
        for pane in panes {
            if let Some(handle) = self.mirrors.remove(pane) {
                let _ = handle.thread.join();
                if !handle.gone.load(Ordering::SeqCst) {
                    silent.push(*pane);
                }
            }
        }
        silent
    }

    fn stop_all(&mut self) {
        let all: Vec<u32> = self.mirrors.keys().copied().collect();
        self.stop(&all);
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.stop_all();
    }
}

// ─── A mirror ────────────────────────────────────────────────────────────────

/// Why a mirror stopped.
enum MirrorEnd {
    /// Its stream stopped it, or the receiver is gone: nothing to report.
    Stopped,
    /// Its block's stream ended: the pane is `Gone`.
    Gone(String),
}

/// How a mirror and its stream signal each other.
struct Signals {
    /// Raised by the stream to stop the mirror.
    stop: Arc<AtomicBool>,
    /// Raised by the mirror as it announces its own `Gone`.
    gone: Arc<AtomicBool>,
    /// Raised by the stream when the gRPC layer asked for a fresh seed.
    reseed: Arc<AtomicBool>,
    notes: std_mpsc::Sender<Note>,
}

/// One mirrored block's reader (see the module docs).
struct Mirror {
    ctx: Arc<Ctx>,
    pane: u32,
    block: String,
    conn: DataConnection,
    tx: Sender<PaneStreamItem>,
    signals: Signals,
    /// The terminal's size from the stream's last `resize`, `(cols, rows)`.
    size: Option<(u32, u32)>,
    /// Increment bytes not sent yet, and since when.
    pending: Vec<u8>,
    pending_since: Option<Instant>,
    /// The budget window: its start, the increment bytes sent in it, and
    /// whether the pane went over.
    window_start: Instant,
    used: usize,
    over: bool,
    /// Bytes dropped in this window, for the log.
    dropped: usize,
    /// No increment goes out before a seed lands.
    need_seed: bool,
    /// A seed is to be sent once [`StreamTuning::reseed_gap`] allows.
    reseed_due: bool,
    last_seed: Option<Instant>,
}

impl Mirror {
    fn new(
        ctx: Arc<Ctx>,
        pane: u32,
        block: String,
        conn: DataConnection,
        tx: Sender<PaneStreamItem>,
        signals: Signals,
    ) -> Self {
        Self {
            ctx,
            pane,
            block,
            conn,
            tx,
            signals,
            size: None,
            pending: Vec::new(),
            pending_since: None,
            window_start: Instant::now(),
            used: 0,
            over: false,
            dropped: 0,
            need_seed: true,
            reseed_due: true,
            last_seed: None,
        }
    }

    fn run(mut self) {
        let end = self.serve();
        if let MirrorEnd::Gone(why) = end
            && !self.stopped()
        {
            log::debug!(
                "rex pane stream [{}]: pane {} gone: {why}",
                self.ctx.label,
                self.pane
            );
            self.signals.gone.store(true, Ordering::SeqCst);
            send_ordered(
                &self.tx,
                PaneStreamItem::Gone { pane_id: self.pane },
                &self.signals.stop,
            );
            let _ = self.signals.notes.send(Note::Ended { pane: self.pane });
        }
        // `self.conn` drops here: status 1000 ends the stream on the server.
    }

    fn stopped(&self) -> bool {
        self.signals.stop.load(Ordering::SeqCst) || self.tx.is_closed()
    }

    fn serve(&mut self) -> MirrorEnd {
        if let Err(end) = self.wait_live() {
            return end;
        }
        loop {
            if let Err(end) = self.settle() {
                return end;
            }
            if self.stopped() {
                return MirrorEnd::Stopped;
            }
            let wait = match self.pending_since {
                Some(t) => self
                    .ctx
                    .tuning
                    .flush_delay
                    .saturating_sub(t.elapsed())
                    .max(Duration::from_millis(1)),
                None => POLL,
            };
            match self.conn.recv(wait) {
                Ok(Chunk::Bytes(bytes)) => self.on_bytes(&bytes),
                Ok(Chunk::Message(RexStreamMsg::Resize(r))) => self.on_resize(&r),
                Ok(Chunk::Message(_) | Chunk::Idle) => {}
                Ok(Chunk::Closed(reason)) => {
                    if let Some(end) = self.on_closed(reason) {
                        return end;
                    }
                }
                Err(e) => return MirrorEnd::Gone(e.to_string()),
            }
        }
    }

    /// Read the stream past its snapshot, to the first `resize`.
    fn wait_live(&mut self) -> Result<(), MirrorEnd> {
        let deadline = Instant::now() + self.ctx.tuning.live_timeout;
        loop {
            if self.stopped() {
                return Err(MirrorEnd::Stopped);
            }
            if Instant::now() >= deadline {
                return Err(MirrorEnd::Gone(
                    "the terminal stream did not start in time".to_owned(),
                ));
            }
            match self.conn.recv(POLL) {
                Ok(Chunk::Message(RexStreamMsg::Resize(r))) => {
                    self.set_size(&r);
                    return Ok(());
                }
                Ok(Chunk::Closed(reason)) => {
                    return Err(MirrorEnd::Gone(format!(
                        "closed before its stream began: {reason:?}"
                    )));
                }
                Ok(_) => {}
                Err(e) => return Err(MirrorEnd::Gone(e.to_string())),
            }
        }
    }

    fn set_size(&mut self, r: &StreamResize) -> bool {
        let size = (r.cols, r.rows);
        if r.cols == 0 || r.rows == 0 || self.size == Some(size) {
            return false;
        }
        self.size = Some(size);
        true
    }

    /// The timed work after each read: send what waited long enough, end
    /// the budget window, and reseed when one is due.
    fn settle(&mut self) -> Result<(), MirrorEnd> {
        let tuning = self.ctx.tuning;
        if self.signals.reseed.swap(false, Ordering::SeqCst) && !self.need_seed {
            // The gRPC layer dropped a render of this pane: nothing more of
            // it goes out before a fresh seed. With `need_seed` already set
            // one is on its way (a budget window's end keeps its own pace).
            log::debug!(
                "rex pane stream [{}]: pane {} reseeds (a render of it was dropped)",
                self.ctx.label,
                self.pane
            );
            self.dropped += self.pending.len();
            self.pending.clear();
            self.pending_since = None;
            self.need_seed = true;
            self.reseed_due = true;
        }
        if self.pending.len() >= tuning.flush_bytes
            || self
                .pending_since
                .is_some_and(|t| t.elapsed() >= tuning.flush_delay)
        {
            self.flush()?;
        }
        if self.window_start.elapsed() >= tuning.budget_window {
            if self.over {
                log::debug!(
                    "rex pane stream [{}]: pane {} over budget: {} bytes sent, {} dropped; \
                     reseeding",
                    self.ctx.label,
                    self.pane,
                    self.used,
                    self.dropped
                );
                self.reseed_due = true;
            }
            self.window_start = Instant::now();
            self.used = 0;
            self.dropped = 0;
            self.over = false;
        }
        if self.reseed_due
            && self
                .last_seed
                .is_none_or(|t| t.elapsed() >= tuning.reseed_gap)
        {
            self.reseed()?;
        }
        Ok(())
    }

    fn on_bytes(&mut self, bytes: &[u8]) {
        if self.need_seed || self.over {
            self.dropped += bytes.len();
            return;
        }
        self.pending.extend_from_slice(bytes);
        self.pending_since.get_or_insert_with(Instant::now);
    }

    /// A size change: what is queued was written for the old size; the next
    /// render is a seed at the new one.
    fn on_resize(&mut self, r: &StreamResize) {
        if self.set_size(r) {
            self.dropped += self.pending.len();
            self.pending.clear();
            self.pending_since = None;
            self.need_seed = true;
            self.reseed_due = true;
        }
    }

    /// The pane went over budget: drop what is queued and what follows until
    /// the window's end brings a seed.
    fn go_over(&mut self, bytes: usize) {
        if !self.over {
            log::debug!(
                "rex pane stream [{}]: pane {} over budget; dropping until the window ends",
                self.ctx.label,
                self.pane
            );
        }
        self.over = true;
        self.need_seed = true;
        self.dropped += bytes;
    }

    fn flush(&mut self) -> Result<(), MirrorEnd> {
        self.pending_since = None;
        let data = std::mem::take(&mut self.pending);
        if data.is_empty() {
            return Ok(());
        }
        let len = data.len();
        if self.used + len > self.ctx.tuning.byte_budget {
            self.go_over(len);
            return Ok(());
        }
        let render = PaneStreamRender {
            pane_id: self.pane,
            data,
            seed: None,
        };
        match self.tx.try_send(PaneStreamItem::Render(render)) {
            Ok(()) => {
                self.used += len;
                Ok(())
            }
            // A full channel counts as over budget.
            Err(TrySendError::Full(_)) => {
                self.go_over(len);
                Ok(())
            }
            Err(TrySendError::Closed(_)) => Err(MirrorEnd::Stopped),
        }
    }

    /// Send a fresh seed: what is queued is dropped, the stream bytes
    /// received by the `format` reply too (they are in the seed).
    fn reseed(&mut self) -> Result<(), MirrorEnd> {
        self.reseed_due = false;
        self.need_seed = true;
        self.dropped += self.pending.len();
        self.pending.clear();
        self.pending_since = None;
        let ctx = Arc::clone(&self.ctx);
        let calls = OnBlock {
            ctx: &ctx,
            block: &self.block,
        };
        let conn = &mut self.conn;
        let size = &mut self.size;
        let mut drop_received = || -> anyhow::Result<()> {
            loop {
                match conn.recv_buffered()? {
                    Chunk::Message(RexStreamMsg::Resize(r)) if r.cols > 0 && r.rows > 0 => {
                        *size = Some((r.cols, r.rows));
                    }
                    Chunk::Idle | Chunk::Closed(_) => return Ok(()),
                    _ => {}
                }
            }
        };
        let seed =
            match build_seed_paged(&calls, ctx.tuning.seed_cap, FIRST_PAGE, &mut drop_received) {
                Ok(seed) => seed,
                Err(e) => {
                    if e.downcast_ref::<RexError>()
                        .is_some_and(|e| matches!(e, RexError::Disconnected(_)))
                    {
                        // The stream's thread ends everything on a lost connection.
                        return Err(MirrorEnd::Stopped);
                    }
                    log::debug!(
                        "rex pane stream [{}]: pane {} seed failed ({e:#}); retrying at the \
                     window's end",
                        ctx.label,
                        self.pane
                    );
                    self.over = true;
                    return Ok(());
                }
            };
        let (cols, rows) = self.size.unwrap_or((0, 0));
        let mut data = Vec::with_capacity(SEED_RESET.len() + seed.len());
        data.extend_from_slice(SEED_RESET);
        data.extend_from_slice(&seed);
        let render = PaneStreamRender {
            pane_id: self.pane,
            data,
            seed: Some(PaneGrid { cols, rows }),
        };
        match self.tx.try_send(PaneStreamItem::Render(render)) {
            Ok(()) => {
                self.need_seed = false;
                self.last_seed = Some(Instant::now());
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                // Over budget: the next window's end tries again.
                self.over = true;
                Ok(())
            }
            Err(TrySendError::Closed(_)) => Err(MirrorEnd::Stopped),
        }
    }

    /// The data connection closed: resume, reopen, or end (see the module
    /// docs). `None` to go on.
    fn on_closed(&mut self, reason: CloseReason) -> Option<MirrorEnd> {
        if self.stopped() {
            return Some(MirrorEnd::Stopped);
        }
        log::debug!(
            "rex pane stream [{}]: pane {} data connection closed: {reason:?}",
            self.ctx.label,
            self.pane
        );
        match reason {
            CloseReason::BlockClosed
            | CloseReason::Ended
            | CloseReason::ProviderUnavailable(_)
            | CloseReason::ProviderFailed(_) => Some(MirrorEnd::Gone(format!("{reason:?}"))),
            CloseReason::KeepaliveTimeout | CloseReason::Dropped(_) => {
                match self.conn.resume(&self.ctx.socket, HANDSHAKE_TIMEOUT) {
                    Ok(()) => None,
                    Err(e) => {
                        log::debug!(
                            "rex pane stream [{}]: resume failed ({e}); taking a new ticket",
                            self.ctx.label
                        );
                        self.reopen()
                    }
                }
            }
            CloseReason::ReconnectRequired
            | CloseReason::ProviderCanceled(_)
            | CloseReason::Other { .. } => self.reopen(),
        }
    }

    /// A new stream with a new ticket, then a seed.
    fn reopen(&mut self) -> Option<MirrorEnd> {
        match open_data(&self.ctx, &self.block) {
            Ok(conn) => {
                self.conn = conn;
                if let Err(end) = self.wait_live() {
                    return Some(end);
                }
                self.need_seed = true;
                self.reseed_due = true;
                None
            }
            Err(e) => Some(MirrorEnd::Gone(format!("reopen failed: {e}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashSet;
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc;
    use std::sync::{Mutex, MutexGuard, PoisonError};

    use tungstenite::handshake::server::{ErrorResponse, Request, Response};
    use tungstenite::protocol::CloseFrame;
    use tungstenite::protocol::frame::coding::CloseCode;
    use tungstenite::{Message, WebSocket};

    use super::super::control::tests::welcome_json;
    use super::super::ws::tests::Scratch;
    use crate::multiplexer::types::ExcludedAttach;

    type Ws = WebSocket<UnixStream>;

    const BARE: &str = "0000000a-0000-4000-8000-000000000001";
    const S: &str = "session:0000000a-0000-4000-8000-000000000001";
    const OTHER: &str = "session:0000000b-0000-4000-8000-000000000002";
    const NONCE: u64 = 4_242_424_242;
    const T: Duration = Duration::from_secs(5);
    /// Every method a pane stream may call: reads, and a ticket.
    const READS: [&str; 7] = [
        "session.attach",
        "session.view",
        "data.connect",
        "com.superlogical.terminal.format",
        "com.superlogical.terminal.blob_read",
        "com.superlogical.terminal.size",
        "com.superlogical.terminal.title",
    ];

    fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // ─── Pure parts ──────────────────────────────────────────────────────

    fn term(id: &str) -> Value {
        json!({"block_id": id, "creator_name": "com.superlogical.terminal"})
    }

    /// Window w1: a1 | (a2 over a3), a1 focused. Window w2: b1 alone.
    fn view_json(revision: u64, active: &str, focused: &str, with_a3: bool) -> Value {
        let right = if with_a3 {
            json!({"rect": [0.5, 0, 0.5, 1], "split": {"split_id": "split:2",
                "direction": "vertical", "ratio": 0.5,
                "before": {"rect": [0.5, 0, 0.5, 0.5], "block_id": "block:a2"},
                "after": {"rect": [0.5, 0.5, 0.5, 0.5], "block_id": "block:a3"}}})
        } else {
            json!({"rect": [0.5, 0, 0.5, 1], "block_id": "block:a2"})
        };
        let mut blocks = vec![term("block:a1"), term("block:a2")];
        if with_a3 {
            blocks.push(term("block:a3"));
        }
        json!({"revision": revision, "session_id": S, "active_window_id": active,
        "windows": [
            {"window_id": "window:w1", "label": "main", "focused_block_id": focused,
             "layers": [{"layer_id": "layer:1", "kind": "tiled", "bounds": [0, 0, 1, 1],
                "layout": {"rect": [0, 0, 1, 1], "split": {"split_id": "split:1",
                    "direction": "horizontal", "ratio": 0.5,
                    "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:a1"},
                    "after": right}},
                "blocks": blocks}]},
            {"window_id": "window:w2", "label": "tools", "focused_block_id": "block:b1",
             "layers": [{"layer_id": "layer:2", "kind": "tiled", "bounds": [0, 0, 1, 1],
                "layout": {"rect": [0, 0, 1, 1], "block_id": "block:b1"},
                "blocks": [term("block:b1")]}]}
        ]})
    }

    fn standard_view() -> Value {
        view_json(2, "window:w1", "block:a1", true)
    }

    fn window_of(view: &Value, id: &str) -> Window {
        let view: SessionView = serde_json::from_value(view.clone()).unwrap();
        layout::find_window(&view, id).unwrap().clone()
    }

    #[test]
    fn the_grid_is_a_terminal_size_over_its_share_of_the_window() {
        let w1 = window_of(&standard_view(), "window:w1");
        assert_eq!(reference_terminal(&w1), Some("block:a1"));
        // a1 is half the width and the full height.
        assert_eq!(
            window_grid(&w1, "block:a1", 80, 24),
            Grid {
                cols: 160,
                rows: 24
            }
        );
        // a2 is half of both.
        assert_eq!(
            window_grid(&w1, "block:a2", 79, 11),
            Grid {
                cols: 158,
                rows: 22
            }
        );
        // No size: the default; a zoomed block fills the window.
        assert_eq!(window_grid(&w1, "block:a1", 0, 24), DEFAULT_GRID);
        let mut zoomed = w1.clone();
        zoomed.tiled_zoomed_block_id = Some("block:a2".to_owned());
        assert_eq!(
            window_grid(&zoomed, "block:a2", 120, 40),
            Grid {
                cols: 120,
                rows: 40
            }
        );
        // A block outside the tiled layout is taken as the window's size.
        assert_eq!(
            window_grid(&w1, "block:zz", 90, 30),
            Grid { cols: 90, rows: 30 }
        );
        assert_eq!(scale_up(10, 0.0), 10);
        assert_eq!(scale_up(10, f64::NAN), 10);
        assert_eq!(scale_up(60_000, 0.25), u32::from(u16::MAX));
    }

    #[test]
    fn the_layout_hint_filter_keeps_hints_and_endings_only() {
        let session = |event: Value| {
            api::parse_event(json!({"type": "session_event",
                "payload": {"session_id": S, "event": event}}))
            .unwrap()
        };
        let block_event = |name: &str| {
            session(json!({"type": "block_event", "payload": {
                "block_id": "block:a1", "name": name, "payload": {}}}))
        };
        assert!(layout_hints(&session(
            json!({"type": "session_view_changed", "payload": {"revision": 3}})
        )));
        assert!(layout_hints(&session(
            json!({"type": "active_window_changed", "payload": {"window_id": "window:w2"}})
        )));
        assert!(layout_hints(&block_event("size_changed")));
        assert!(layout_hints(&block_event(
            "com.superlogical.terminal.size_changed"
        )));
        assert!(!layout_hints(&block_event("program_status_changed")));
        assert!(!layout_hints(&session(
            json!({"type": "block_owner_changed",
            "payload": {"block_id": "block:a1", "owner": "client:x"}})
        )));
        assert!(layout_hints(
            &api::parse_event(json!({"type": "session_destroyed", "payload": {"session_id": S}}))
                .unwrap()
        ));
    }

    // ─── A fake Rex server ───────────────────────────────────────────────

    #[derive(Debug, Clone)]
    struct Call {
        conn: usize,
        method: String,
        payload: Value,
    }

    enum DataAct {
        Send(Vec<u8>, mpsc::SyncSender<()>),
        Close(u16, &'static str),
    }

    struct DataConn {
        block: String,
        tx: mpsc::Sender<DataAct>,
    }

    type EventPush = (Value, mpsc::SyncSender<()>);

    #[derive(Default)]
    struct State {
        calls: Vec<Call>,
        controls: usize,
        events: Vec<mpsc::Sender<EventPush>>,
        /// Ticket to block, so each data connection knows its block.
        tickets: HashMap<[u8; 16], String>,
        next_ticket: u128,
        data: Vec<DataConn>,
        view: Value,
        sizes: HashMap<String, (u32, u32)>,
        formats: HashMap<String, usize>,
        /// HELLOs to refuse as `already connected`, per block.
        reject: HashMap<String, usize>,
        /// Methods that fail with this code and status.
        fail: HashMap<String, (&'static str, u16)>,
    }

    type Shared = Arc<Mutex<State>>;

    fn record(shared: &Shared, conn: usize, method: &str, payload: Value) {
        lock(shared).calls.push(Call {
            conn,
            method: method.to_owned(),
            payload,
        });
    }

    fn base64url(bytes: &[u8; 16]) -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let (mut out, mut acc, mut bits) = (String::new(), 0u32, 0);
        for &b in bytes {
            acc = (acc << 8) | u32::from(b);
            bits += 8;
            while bits >= 6 {
                bits -= 6;
                out.push(ALPHABET[((acc >> bits) & 63) as usize] as char);
            }
            acc &= (1 << bits) - 1;
        }
        if bits > 0 {
            out.push(ALPHABET[((acc << (6 - bits)) & 63) as usize] as char);
        }
        out
    }

    fn marker_apc(json: &Value) -> Vec<u8> {
        let mut v = format!("\x1b_rex1;{NONCE};").into_bytes();
        v.extend_from_slice(json.to_string().as_bytes());
        v.extend_from_slice(b"\x1b\\");
        v
    }

    fn resize_apc(cols: u32, rows: u32) -> Vec<u8> {
        marker_apc(&json!({"type": "resize", "cols": cols, "rows": rows, "owner": "client:desk"}))
    }

    fn welcome() -> Vec<u8> {
        let mut w = vec![0x81];
        w.extend_from_slice(&[7; 16]);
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
        fn start() -> Self {
            let scratch = Scratch::new("panes");
            let path = scratch.sock();
            let listener = scratch.listen();
            let shared: Shared = Arc::default();
            lock(&shared).view = standard_view();
            let stop = Arc::new(AtomicBool::new(false));
            let (s, st) = (Arc::clone(&shared), Arc::clone(&stop));
            let acceptor = thread::spawn(move || {
                for stream in listener.incoming() {
                    if st.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    let s = Arc::clone(&s);
                    thread::spawn(move || serve(stream, &s));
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

        fn count(&self, method: &str) -> usize {
            self.calls().iter().filter(|c| c.method == method).count()
        }

        /// The blocks `data.connect` was called for, in order.
        fn connected(&self) -> Vec<String> {
            self.calls()
                .iter()
                .filter(|c| c.method == "data.connect")
                .map(|c| c.payload["block_id"].as_str().unwrap().to_owned())
                .collect()
        }

        fn set_view(&self, view: Value) {
            lock(&self.shared).view = view;
        }

        fn formats(&self, block: &str) -> usize {
            lock(&self.shared)
                .formats
                .get(block)
                .copied()
                .unwrap_or_default()
        }

        /// Send `bytes` on `block`'s latest data connection and wait until
        /// they are written.
        fn push_data(&self, block: &str, bytes: &[u8]) {
            let tx = self.data_of(block);
            let (ack, acked) = mpsc::sync_channel(1);
            tx.send(DataAct::Send(bytes.to_vec(), ack)).unwrap();
            acked.recv_timeout(T).expect("the fake wrote the bytes");
        }

        fn close_data(&self, block: &str, code: u16, reason: &'static str) {
            let _ = self.data_of(block).send(DataAct::Close(code, reason));
        }

        fn data_of(&self, block: &str) -> mpsc::Sender<DataAct> {
            let end = Instant::now() + T;
            loop {
                if let Some(conn) = lock(&self.shared)
                    .data
                    .iter()
                    .rev()
                    .find(|d| d.block == block)
                {
                    return conn.tx.clone();
                }
                assert!(Instant::now() < end, "no data connection to {block}");
                thread::sleep(Duration::from_millis(5));
            }
        }

        fn push_event(&self, conn: usize, payload: Value) {
            let tx = lock(&self.shared).events[conn].clone();
            let (ack, acked) = mpsc::sync_channel(1);
            tx.send((payload, ack)).unwrap();
            acked.recv_timeout(T).unwrap();
        }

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
    fn serve(stream: UnixStream, shared: &Shared) {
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
            serve_control(ws, shared);
        }
    }

    fn answer(
        shared: &Shared,
        method: &str,
        payload: &Value,
    ) -> Result<Value, (&'static str, u16)> {
        let mut st = lock(shared);
        if let Some(fail) = st.fail.get(method) {
            return Err(*fail);
        }
        let block = payload["block_id"].as_str().unwrap_or_default().to_owned();
        Ok(match method {
            "session.attach" => json!({"client_id": "client:mirror", "view": st.view}),
            "session.view" => st.view.clone(),
            "data.connect" => {
                st.next_ticket += 1;
                let ticket = st.next_ticket.to_le_bytes();
                st.tickets.insert(ticket, block);
                json!({"ticket": base64url(&ticket), "expires_in_ms": 60000})
            }
            "com.superlogical.terminal.format" => {
                let n = st.formats.entry(block.clone()).or_default();
                *n += 1;
                let content = format!("SEED<{block}>#{n}");
                json!({"content": content, "total": content.len(), "eof": true})
            }
            "com.superlogical.terminal.size" => {
                let (cols, rows) = st.sizes.get(&block).copied().unwrap_or((80, 24));
                json!({"columns": cols, "rows": rows})
            }
            "com.superlogical.terminal.title" => json!({"title": ""}),
            _ => json!({}),
        })
    }

    fn serve_control(mut ws: Ws, shared: &Shared) {
        let (events_tx, events) = mpsc::channel::<EventPush>();
        let conn = {
            let mut st = lock(shared);
            st.controls += 1;
            st.events.push(events_tx);
            st.controls - 1
        };
        loop {
            match ws.read() {
                Ok(Message::Text(_)) => break,
                Ok(_) => {}
                Err(_) => return,
            }
        }
        let greeting = welcome_json(1 << 22, 31);
        ws.send(Message::text(greeting)).unwrap();
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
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
            let reply = match answer(shared, &method, &payload) {
                Ok(p) => json!({"type": "response", "id": req["id"], "seq": seq, "payload": p}),
                Err((code, status)) => json!({"type": "response", "id": req["id"],
                    "seq": seq, "error": {"code": code, "message": "fake", "status": status}}),
            };
            if ws.send(Message::text(reply.to_string())).is_err() {
                return;
            }
        }
    }

    fn serve_data(mut ws: Ws, shared: &Shared) {
        let first = loop {
            match ws.read() {
                Ok(Message::Binary(b)) => break b.to_vec(),
                Ok(_) => {}
                Err(_) => return,
            }
        };
        assert_eq!(first[0], 0x01, "a pane stream never resumes in these tests");
        let mut ticket = [0u8; 16];
        ticket.copy_from_slice(&first[1..17]);
        let (block, refuse, size) = {
            let mut st = lock(shared);
            let block = st.tickets.get(&ticket).cloned().expect("a known ticket");
            let refuse = match st.reject.get_mut(&block) {
                Some(n) if *n > 0 => {
                    *n -= 1;
                    true
                }
                _ => false,
            };
            let size = st.sizes.get(&block).copied().unwrap_or((80, 24));
            (block, refuse, size)
        };
        record(
            shared,
            0,
            "data.hello",
            json!({"block": block, "refused": refuse}),
        );
        if refuse {
            let _ = ws.send(Message::binary(vec![0x82, 0x02]));
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::Protocol,
                reason: "data handshake rejected".into(),
            }));
            let _ = ws.flush();
            return;
        }
        let (tx, rx) = mpsc::channel();
        lock(shared).data.push(DataConn {
            block: block.clone(),
            tx,
        });
        ws.send(Message::binary(welcome())).unwrap();
        let mut opening = b"GHOSTSNP\x01\x00\x00\x00snapshot bytes".to_vec();
        opening.extend(resize_apc(size.0, size.1));
        ws.send(Message::binary(opening)).unwrap();
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        loop {
            match rx.try_recv() {
                Ok(DataAct::Send(bytes, ack)) => {
                    if ws.send(Message::binary(bytes)).is_err() {
                        return;
                    }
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
                        0,
                        "data.close",
                        json!({"block": block, "code": code}),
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
                    record(shared, 0, "data.gone", json!({"block": block}));
                    return;
                }
            }
        }
    }

    // ─── Opening a stream against the fake ───────────────────────────────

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
            for b in ["block:a1", "block:a2", "block:a3", "block:b1"] {
                regs.blocks.assign(b, S);
            }
            regs.blocks.assign("block:x", OTHER);
            for w in ["window:w1", "window:w2"] {
                regs.windows.assign(w, S);
            }
            regs
        }

        fn pane(&self, block: &str) -> u32 {
            self.blocks.pane_of(block).unwrap()
        }

        fn tab(&self, window: &str) -> u64 {
            self.windows.tab_of(window).unwrap()
        }
    }

    fn tuning() -> StreamTuning {
        StreamTuning {
            call_timeout: Duration::from_secs(2),
            live_timeout: Duration::from_secs(2),
            coalesce: Duration::from_millis(5),
            flush_delay: Duration::from_millis(5),
            reseed_gap: Duration::ZERO,
            ..StreamTuning::default()
        }
    }

    fn params(fake: &Fake, regs: &Regs, tuning: StreamTuning) -> PaneStreamParams {
        PaneStreamParams {
            socket: fake.path.clone(),
            bare: BARE.to_owned(),
            session_id: S.to_owned(),
            blocks: Arc::clone(&regs.blocks),
            windows: Arc::clone(&regs.windows),
            agents: Arc::clone(&regs.agents),
            tuning,
        }
    }

    fn request(
        tab: PaneStreamTab,
        exclude: Option<watch::Receiver<Option<PaneRef>>>,
        max_panes: usize,
    ) -> PaneStreamRequest {
        PaneStreamRequest {
            session: BARE.to_owned(),
            tab,
            max_panes,
            exclude: exclude.map(|pane| ExcludedAttach { pane }),
            read_only: true,
        }
    }

    /// A stream excluding an attach that shows `block`; the watch sender
    /// moves the attach.
    fn following(
        fake: &Fake,
        regs: &Regs,
        block: &str,
        tuning: StreamTuning,
    ) -> (Reader, JoinHandle<()>, watch::Sender<Option<PaneRef>>) {
        let (moves, pane) = watch::channel(Some(PaneRef::terminal(regs.pane(block))));
        let (stream, thread) = open(
            params(fake, regs, tuning),
            request(PaneStreamTab::FollowAttach, Some(pane), 8),
        )
        .expect("the stream opens");
        (Reader::new(stream), thread, moves)
    }

    enum Next {
        Item(PaneStreamItem),
        Ended,
        Timeout,
    }

    /// The gRPC side of a stream, on a runtime of its own.
    struct Reader {
        rt: tokio::runtime::Runtime,
        stream: PaneStream,
    }

    impl Reader {
        fn new(stream: PaneStream) -> Self {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            Self { rt, stream }
        }

        fn next(&mut self, within: Duration) -> Next {
            let stream = &mut self.stream;
            match self
                .rt
                .block_on(async { tokio::time::timeout(within, stream.recv()).await })
            {
                Ok(Some(item)) => Next::Item(item),
                Ok(None) => Next::Ended,
                Err(_) => Next::Timeout,
            }
        }

        fn item(&mut self) -> PaneStreamItem {
            match self.next(T) {
                Next::Item(item) => item,
                Next::Ended => panic!("the stream ended"),
                Next::Timeout => panic!("no item within {T:?}"),
            }
        }

        fn layout(&mut self) -> PaneStreamLayout {
            match self.item() {
                PaneStreamItem::Layout(l) => l,
                other => panic!("expected a layout, got {other:?}"),
            }
        }

        /// Items until `done` accepts one (included).
        fn until(&mut self, mut done: impl FnMut(&PaneStreamItem) -> bool) -> Vec<PaneStreamItem> {
            let mut seen = Vec::new();
            loop {
                let item = self.item();
                let stop = done(&item);
                seen.push(item);
                if stop {
                    return seen;
                }
            }
        }

        /// Items until every pane of `panes` has had a seed; returns them.
        fn seeds(&mut self, panes: &[u32]) -> HashMap<u32, PaneStreamRender> {
            let mut seeds = HashMap::new();
            while seeds.len() < panes.len() {
                if let PaneStreamItem::Render(r) = self.item()
                    && r.seed.is_some()
                    && panes.contains(&r.pane_id)
                {
                    seeds.insert(r.pane_id, r);
                }
            }
            seeds
        }

        /// Everything that arrives for `within`.
        fn drain(&mut self, within: Duration) -> Vec<PaneStreamItem> {
            let end = Instant::now() + within;
            let mut seen = Vec::new();
            while let Some(left) = end.checked_duration_since(Instant::now()) {
                match self.next(left) {
                    Next::Item(item) => seen.push(item),
                    Next::Ended | Next::Timeout => break,
                }
            }
            seen
        }
    }

    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }

    fn pane_ids(layout: &PaneStreamLayout) -> Vec<u32> {
        layout.panes.iter().map(|p| p.id).collect()
    }

    fn is_render_of(item: &PaneStreamItem, pane: u32, seed: bool) -> bool {
        matches!(item, PaneStreamItem::Render(r) if r.pane_id == pane && r.seed.is_some() == seed)
    }

    /// A pane stream called nothing but reads and tickets.
    fn assert_read_only(fake: &Fake) {
        for c in fake.calls() {
            let pseudo = c.method.starts_with("data.") && c.method != "data.connect"
                || c.method.starts_with("control.");
            assert!(
                pseudo || READS.contains(&c.method.as_str()),
                "a pane stream called {}",
                c.method
            );
        }
    }

    /// Whether `thread` ends within `within`.
    fn ends_within(thread: JoinHandle<()>, within: Duration) -> bool {
        let end = Instant::now() + within;
        while !thread.is_finished() {
            if Instant::now() >= end {
                return false;
            }
            thread::sleep(Duration::from_millis(5));
        }
        thread.join().is_ok()
    }

    // ─── Against the fake ────────────────────────────────────────────────

    #[test]
    fn every_block_but_the_excluded_one_gets_a_read_only_data_connection_on_one_client() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        let layout = reader.layout();
        assert_eq!(layout.tab_id, regs.tab("window:w1"));
        assert_eq!(pane_ids(&layout), [a1, a2, a3]);
        assert_eq!(layout.focused_pane_id, Some(a1));
        assert_eq!(
            layout.area,
            Some(PaneGrid {
                cols: 160,
                rows: 24
            })
        );
        assert!(layout.unmirrored_pane_ids.is_empty());
        // The panes tile the area.
        let right = layout.panes.iter().find(|p| p.id == a3).unwrap();
        assert_eq!((right.x, right.y, right.cols, right.rows), (80, 12, 80, 12));

        let seeds = reader.seeds(&[a2, a3]);
        for (pane, block) in [(a2, "block:a2"), (a3, "block:a3")] {
            let seed = &seeds[&pane];
            assert_eq!(seed.seed, Some(PaneGrid { cols: 80, rows: 24 }));
            assert!(seed.data.starts_with(SEED_RESET));
            assert!(contains(&seed.data, format!("SEED<{block}>").as_bytes()));
        }
        fake.push_data("block:a2", b"OUT-A2");
        reader.until(|i| {
            matches!(i, PaneStreamItem::Render(r)
                if r.pane_id == a2 && r.seed.is_none() && contains(&r.data, b"OUT-A2"))
        });

        let mut connected = fake.connected();
        connected.sort();
        assert_eq!(connected, ["block:a2", "block:a3"]);
        assert_eq!(lock(&fake.shared).controls, 1, "one client for the stream");
        assert_eq!(fake.count("session.attach"), 1);
        assert!(
            fake.calls()
                .iter()
                .filter(|c| c.method == "data.connect")
                .all(|c| c.conn == 0),
            "every ticket on the stream's own control connection"
        );
        assert_read_only(&fake);
    }

    #[test]
    fn no_own_resize_write_or_focus_call_is_ever_sent() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        reader.layout();
        reader.seeds(&[a2, a3]);
        // Output, a remote resize, a focus change, a hand-over, a window
        // switch and a closed block: every path a stream takes.
        fake.push_data("block:a2", b"\x1b[?1000hMOUSE");
        fake.push_data("block:a3", &resize_apc(90, 30));
        reader.seeds(&[a3]);
        fake.set_view(view_json(3, "window:w1", "block:a2", true));
        fake.push_event(
            0,
            json!({"type": "session_event", "payload": {"session_id": S, "event":
                {"type": "session_view_changed", "payload": {"revision": 3}}}}),
        );
        reader.until(|i| matches!(i, PaneStreamItem::Layout(l) if l.focused_pane_id == Some(a2)));
        moves.send(Some(PaneRef::terminal(a2))).unwrap();
        reader.seeds(&[a1]);
        moves
            .send(Some(PaneRef::terminal(regs.pane("block:b1"))))
            .unwrap();
        reader
            .until(|i| matches!(i, PaneStreamItem::Layout(l) if l.tab_id == regs.tab("window:w2")));
        fake.close_data("block:a1", 4000, "block closed");
        thread::sleep(Duration::from_millis(200));
        drop(reader);
        thread::sleep(Duration::from_millis(100));
        assert!(fake.count("data.connect") >= 3);
        assert_read_only(&fake);
    }

    #[test]
    fn a_hand_over_swaps_the_mirror_inside_one_layout() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        reader.layout();
        reader.seeds(&[a2, a3]);
        let before = fake.calls().len();

        // The attach moved to a2: a2's mirror goes, a1's comes.
        moves.send(Some(PaneRef::terminal(a2))).unwrap();
        let items = reader.until(|i| is_render_of(i, a1, true));
        let gone = items
            .iter()
            .position(|i| matches!(i, PaneStreamItem::Gone { pane_id } if *pane_id == a2))
            .expect("a2 left the mirror set");
        let layout = items
            .iter()
            .position(|i| matches!(i, PaneStreamItem::Layout(_)))
            .expect("one layout announces the swap");
        assert!(gone < layout, "{items:?}");
        assert_eq!(
            items
                .iter()
                .filter(|i| matches!(i, PaneStreamItem::Layout(_)))
                .count(),
            1
        );
        assert!(
            !items[gone..]
                .iter()
                .any(|i| matches!(i, PaneStreamItem::Render(r) if r.pane_id == a2)),
            "nothing of a2's mirror after its Gone: {items:?}"
        );
        let PaneStreamItem::Layout(l) = &items[layout] else {
            unreachable!()
        };
        assert_eq!(pane_ids(l), [a1, a2, a3], "every pane still listed");

        // On Rex: a2's data connection closed with 1000, then a1 connected.
        let after = &fake.calls()[before..];
        let closed = after
            .iter()
            .position(|c| c.method == "data.close" && c.payload["block"] == "block:a2")
            .expect("a2's data connection closed");
        assert_eq!(after[closed].payload["code"], 1000);
        let connect = after
            .iter()
            .position(|c| c.method == "data.connect" && c.payload["block_id"] == "block:a1")
            .expect("a1 connected");
        assert!(closed < connect);
        // a3's stream was left alone.
        assert!(!after.iter().any(|c| c.method.starts_with("data.")
            && (c.payload["block"] == "block:a3" || c.payload["block_id"] == "block:a3")));

        // And straight back: a2 is mirrored again on the same client.
        lock(&fake.shared).reject.insert("block:a2".to_owned(), 1);
        moves.send(Some(PaneRef::terminal(a1))).unwrap();
        let items = reader.until(|i| is_render_of(i, a2, true));
        assert!(
            items
                .iter()
                .any(|i| matches!(i, PaneStreamItem::Gone { pane_id } if *pane_id == a1))
        );
        // The `already connected` reject was retried with a new ticket.
        let hellos: Vec<Value> = fake
            .calls()
            .into_iter()
            .filter(|c| c.method == "data.hello" && c.payload["block"] == "block:a2")
            .map(|c| c.payload)
            .collect();
        assert_eq!(hellos.len(), 3, "{hellos:?}");
        assert_eq!(hellos[1]["refused"], true);
        assert_read_only(&fake);
    }

    /// The attach moves to a2 and back faster than the stream looks, while
    /// the gRPC layer drops a render of a2 and asks for its reseed. Whatever
    /// the stream saw of the move, a2 ends with a fresh seed (a new `format`
    /// read) and its output follows that seed as increments.
    #[test]
    fn a_there_and_back_move_ends_with_a_fresh_seed_for_the_briefly_excluded_pane() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        reader.layout();
        reader.seeds(&[a2, a3]);

        moves.send(Some(PaneRef::terminal(a2))).unwrap();
        moves.send(Some(PaneRef::terminal(a1))).unwrap();
        // Let a hand-over the stream did see settle, then count a2's seeds.
        reader.drain(Duration::from_millis(200));
        let formats = fake.formats("block:a2");
        reader.stream.request_reseed(a2);
        let items = reader.until(|i| is_render_of(i, a2, true));
        assert!(
            fake.formats("block:a2") > formats,
            "a fresh seed was read for a2: {items:?}"
        );
        let Some(PaneStreamItem::Render(seed)) = items.last() else {
            unreachable!()
        };
        assert!(seed.data.starts_with(SEED_RESET));

        fake.push_data("block:a2", b"AFTER-RESEED");
        reader.until(|i| {
            matches!(i, PaneStreamItem::Render(r) if r.pane_id == a2 && r.seed.is_none()
                && contains(&r.data, b"AFTER-RESEED"))
        });
        // a3 was not asked for and is left alone.
        assert_eq!(fake.formats("block:a3"), 1);
        assert_read_only(&fake);
    }

    /// A reseed request for a pane that is not mirrored reads nothing.
    #[test]
    fn a_reseed_request_for_an_unmirrored_pane_reads_nothing() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        reader.layout();
        reader.seeds(&[a2, a3]);
        reader.stream.request_reseed(a1);
        reader.stream.request_reseed(4242);
        assert!(reader.drain(Duration::from_millis(200)).is_empty());
        assert_eq!(fake.formats("block:a1"), 0);
        assert_eq!(fake.formats("block:a2"), 1);
        assert_eq!(fake.formats("block:a3"), 1);
    }

    #[test]
    fn a_remote_resize_reseeds_the_pane_at_its_new_size() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        let (a2, a3) = (regs.pane("block:a2"), regs.pane("block:a3"));
        reader.layout();
        reader.seeds(&[a2, a3]);
        assert_eq!(fake.formats("block:a2"), 1);

        let mut resized = resize_apc(100, 30);
        resized.extend_from_slice(b"REDRAWN-FOR-100");
        fake.push_data("block:a2", &resized);
        let items = reader.until(|i| is_render_of(i, a2, true));
        let Some(PaneStreamItem::Render(seed)) = items.last() else {
            unreachable!()
        };
        assert_eq!(
            seed.seed,
            Some(PaneGrid {
                cols: 100,
                rows: 30
            })
        );
        assert!(seed.data.starts_with(SEED_RESET));
        assert!(contains(&seed.data, b"SEED<block:a2>#2"));
        assert_eq!(fake.formats("block:a2"), 2);
        // No increment of a2 slipped in before the new seed.
        assert!(
            !items[..items.len() - 1]
                .iter()
                .any(|i| is_render_of(i, a2, false)),
            "{items:?}"
        );
        // The same size again is no resize.
        fake.push_data("block:a2", &resize_apc(100, 30));
        fake.push_data("block:a2", b"STILL-100");
        reader.until(|i| {
            matches!(i, PaneStreamItem::Render(r) if r.pane_id == a2 && r.seed.is_none()
                && contains(&r.data, b"STILL-100"))
        });
        assert_eq!(fake.formats("block:a2"), 2);
    }

    #[test]
    fn a_flood_is_held_to_the_budget_with_one_seed_per_window_and_drained() {
        let fake = Fake::start();
        let regs = Regs::new();
        let budget = 16 * 1024;
        let window = Duration::from_millis(300);
        let tuning = StreamTuning {
            byte_budget: budget,
            budget_window: window,
            flush_bytes: 2 * 1024,
            ..tuning()
        };
        let (stream, _thread) = open(
            params(&fake, &regs, tuning),
            request(PaneStreamTab::Fixed(regs.tab("window:w1")), None, 1),
        )
        .unwrap();
        let mut reader = Reader::new(stream);
        let a1 = regs.pane("block:a1");
        let layout = reader.layout();
        assert_eq!(
            layout.unmirrored_pane_ids,
            [regs.pane("block:a2"), regs.pane("block:a3")]
        );
        reader.seeds(&[a1]);

        // 2 MiB as fast as the mirror takes it, while the client reads.
        let flood = {
            let tx = fake.data_of("block:a1");
            thread::spawn(move || {
                let chunk = vec![b'y'; 4 * 1024];
                let started = Instant::now();
                for _ in 0..512 {
                    let (ack, acked) = mpsc::sync_channel(1);
                    tx.send(DataAct::Send(chunk.clone(), ack)).unwrap();
                    acked.recv_timeout(T).expect("the mirror keeps draining");
                }
                started.elapsed()
            })
        };
        let started = Instant::now();
        let mut items = Vec::new();
        while !flood.is_finished() {
            items.extend(reader.drain(Duration::from_millis(50)));
        }
        let pushed_in = flood.join().unwrap();
        // Let the last window close and its seed arrive.
        items.extend(reader.drain(window * 3));
        let elapsed = started.elapsed();

        let increments: usize = items
            .iter()
            .filter_map(|i| match i {
                PaneStreamItem::Render(r) if r.seed.is_none() => Some(r.data.len()),
                _ => None,
            })
            .sum();
        let seeds = items.iter().filter(|i| is_render_of(i, a1, true)).count();
        // Windows that overlap the measurement: the mirror's own started
        // before it.
        let windows = (elapsed.as_millis() / window.as_millis()) as usize + 2;
        println!(
            "flood: 2 MiB pushed in {pushed_in:?}; {increments} increment bytes and {seeds} \
             seed(s) delivered over {elapsed:?} ({windows} windows of {window:?})"
        );
        assert!(
            increments <= budget * windows,
            "{increments} bytes passed a budget of {budget} per window over {windows} windows"
        );
        assert!(increments > 0, "increments flow up to the budget");
        assert!(seeds >= 1, "an over-budget pane is reseeded");
        assert!(seeds <= windows, "at most one seed per window: {seeds}");

        // Quiet again: the next output is an increment on the last seed.
        thread::sleep(window);
        reader.drain(window);
        fake.push_data("block:a1", b"TAIL");
        reader.until(|i| {
            matches!(i, PaneStreamItem::Render(r) if r.seed.is_none() && contains(&r.data, b"TAIL"))
        });
    }

    #[test]
    fn a_closed_block_is_gone_then_a_new_layout() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        let (a1, a2, a3) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
        );
        reader.layout();
        reader.seeds(&[a2, a3]);
        fake.set_view(view_json(3, "window:w1", "block:a1", false));
        fake.close_data("block:a3", 4000, "block closed");
        fake.push_event(
            0,
            json!({"type": "session_event", "payload": {"session_id": S, "event":
                {"type": "block_closed", "payload": {"block_id": "block:a3"}}}}),
        );
        let items = reader.until(|i| matches!(i, PaneStreamItem::Layout(_)));
        assert!(
            matches!(items[..], [.., PaneStreamItem::Gone { pane_id }, PaneStreamItem::Layout(_)]
                if pane_id == a3),
            "{items:?}"
        );
        let Some(PaneStreamItem::Layout(l)) = items.last() else {
            unreachable!()
        };
        assert_eq!(pane_ids(l), [a1, a2]);
        // The others stream on.
        fake.push_data("block:a2", b"STILL-HERE");
        reader.until(|i| {
            matches!(i, PaneStreamItem::Render(r) if r.pane_id == a2 && contains(&r.data, b"STILL-HERE"))
        });
    }

    #[test]
    fn dropping_the_stream_closes_every_connection_and_ends_its_threads() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        let (a2, a3) = (regs.pane("block:a2"), regs.pane("block:a3"));
        reader.layout();
        reader.seeds(&[a2, a3]);
        drop(reader);
        assert!(
            ends_within(thread, Duration::from_secs(2)),
            "the stream's thread (which joins every mirror) ended"
        );
        for block in ["block:a2", "block:a3"] {
            let closed = fake
                .wait_call(T, |c| {
                    c.method == "data.close" && c.payload["block"] == block
                })
                .unwrap_or_else(|| panic!("{block}'s data connection was not closed"));
            assert_eq!(closed.payload["code"], 1000);
        }
        assert!(
            fake.wait_call(T, |c| c.method == "control.closed")
                .is_some(),
            "the control connection was closed"
        );
        assert_eq!(fake.count("data.gone"), 0);
    }

    #[test]
    fn max_panes_mirrors_in_layout_order_and_lists_the_rest() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (stream, _thread) = open(
            params(&fake, &regs, tuning()),
            request(PaneStreamTab::Fixed(regs.tab("window:w1")), None, 2),
        )
        .unwrap();
        let mut reader = Reader::new(stream);
        let layout = reader.layout();
        assert_eq!(layout.unmirrored_pane_ids, [regs.pane("block:a3")]);
        reader.seeds(&[regs.pane("block:a1"), regs.pane("block:a2")]);
        let mut connected = fake.connected();
        connected.sort();
        assert_eq!(connected, ["block:a1", "block:a2"]);
    }

    #[test]
    fn the_active_window_is_followed() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (stream, _thread) = open(
            params(&fake, &regs, tuning()),
            request(PaneStreamTab::Active, None, 8),
        )
        .unwrap();
        let mut reader = Reader::new(stream);
        let (a1, a2, a3, b1) = (
            regs.pane("block:a1"),
            regs.pane("block:a2"),
            regs.pane("block:a3"),
            regs.pane("block:b1"),
        );
        assert_eq!(reader.layout().tab_id, regs.tab("window:w1"));
        reader.seeds(&[a1, a2, a3]);
        fake.set_view(view_json(3, "window:w2", "block:a1", true));
        fake.push_event(
            0,
            json!({"type": "session_event", "payload": {"session_id": S, "event":
                {"type": "active_window_changed", "payload": {"window_id": "window:w2"}}}}),
        );
        let items = reader.until(|i| is_render_of(i, b1, true));
        let gone: HashSet<u32> = items
            .iter()
            .filter_map(|i| match i {
                PaneStreamItem::Gone { pane_id } => Some(*pane_id),
                _ => None,
            })
            .collect();
        assert_eq!(gone, HashSet::from([a1, a2, a3]));
        assert!(items.iter().any(
            |i| matches!(i, PaneStreamItem::Layout(l) if l.tab_id == regs.tab("window:w2")
                && pane_ids(l) == [b1])
        ));
    }

    #[test]
    fn a_focus_change_re_sends_the_layout_and_a_stale_hint_reads_nothing() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, _thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        reader.layout();
        reader.seeds(&[regs.pane("block:a2"), regs.pane("block:a3")]);
        let view_hint = |revision: u64| {
            json!({"type": "session_event", "payload": {"session_id": S, "event":
                {"type": "session_view_changed", "payload": {"revision": revision}}}})
        };
        // A revision already read is skipped.
        fake.push_event(0, view_hint(2));
        thread::sleep(Duration::from_millis(100));
        assert_eq!(fake.count("session.view"), 0);
        // Hints read together are one read.
        fake.set_view(view_json(4, "window:w1", "block:a3", true));
        fake.push_event(0, view_hint(3));
        fake.push_event(0, view_hint(4));
        let l = reader.layout();
        assert_eq!(l.focused_pane_id, Some(regs.pane("block:a3")));
        thread::sleep(Duration::from_millis(100));
        assert_eq!(fake.count("session.view"), 1);
    }

    #[test]
    fn a_destroyed_session_ends_the_stream_as_unknown() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (mut reader, thread, _moves) = following(&fake, &regs, "block:a1", tuning());
        reader.layout();
        fake.push_event(
            0,
            json!({"type": "session_destroyed", "payload": {"session_id": S}}),
        );
        let items = reader.until(|i| matches!(i, PaneStreamItem::Failed(_)));
        let Some(PaneStreamItem::Failed(PaneStreamError::Failed(e))) = items.last() else {
            panic!("{items:?}")
        };
        assert!(UnknownSession::in_chain(e), "{e:#}");
        assert!(matches!(reader.next(T), Next::Ended));
        assert!(ends_within(thread, T));
    }

    #[test]
    fn a_closed_fixed_window_ends_the_stream_without_an_error() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (stream, thread) = open(
            params(&fake, &regs, tuning()),
            request(PaneStreamTab::Fixed(regs.tab("window:w2")), None, 8),
        )
        .unwrap();
        let mut reader = Reader::new(stream);
        reader.layout();
        reader.seeds(&[regs.pane("block:b1")]);
        let mut view = standard_view();
        view["windows"].as_array_mut().unwrap().truncate(1);
        fake.set_view(view);
        fake.push_event(
            0,
            json!({"type": "session_event", "payload": {"session_id": S, "event":
                {"type": "window_closed", "payload": {"window_id": "window:w2"}}}}),
        );
        loop {
            match reader.next(T) {
                Next::Item(PaneStreamItem::Failed(e)) => panic!("ended with {e}"),
                Next::Item(_) => {}
                Next::Ended => break,
                Next::Timeout => panic!("the stream did not end"),
            }
        }
        assert!(ends_within(thread, T));
    }

    #[test]
    fn opening_refuses_what_the_stream_cannot_serve() {
        let fake = Fake::start();
        let regs = Regs::new();
        let open_with = |tab: PaneStreamTab| {
            open(params(&fake, &regs, tuning()), request(tab, None, 8)).map(|(s, _)| s)
        };
        // A tab that is not one of this session's: an unknown tab, named.
        assert!(matches!(
            open_with(PaneStreamTab::Fixed(9999)),
            Err(PaneStreamError::UnknownTab(9999))
        ));
        // A window of this session that has closed: the same.
        let w2 = regs.tab("window:w2");
        let mut view = standard_view();
        view["windows"].as_array_mut().unwrap().truncate(1);
        fake.set_view(view);
        match open_with(PaneStreamTab::Fixed(w2)) {
            Err(PaneStreamError::UnknownTab(tab)) => assert_eq!(tab, w2),
            other => panic!("expected UnknownTab({w2}), got {other:?}"),
        }
        fake.set_view(standard_view());
        assert_eq!(fake.count("data.connect"), 0, "nothing was mirrored");
        // A server without data connections for a joined client.
        lock(&fake.shared)
            .fail
            .insert("data.connect".to_owned(), ("method_not_found", 404));
        assert!(matches!(
            open_with(PaneStreamTab::Active),
            Err(PaneStreamError::Unavailable(_))
        ));
        // A server without `session.attach`.
        lock(&fake.shared)
            .fail
            .insert("session.attach".to_owned(), ("method_not_found", 404));
        assert!(matches!(
            open_with(PaneStreamTab::Active),
            Err(PaneStreamError::Unavailable(_))
        ));
        // A session Rex does not know.
        lock(&fake.shared)
            .fail
            .insert("session.attach".to_owned(), ("session_not_found", 404));
        match open_with(PaneStreamTab::Active) {
            Err(PaneStreamError::Failed(e)) => assert!(UnknownSession::in_chain(&e)),
            other => panic!("{other:?}"),
        }
        assert_read_only(&fake);
    }

    #[test]
    fn an_unknown_attach_pane_shows_nothing_until_it_is_known() {
        let fake = Fake::start();
        let regs = Regs::new();
        let (moves, pane) = watch::channel(None);
        let (stream, _thread) = open(
            params(&fake, &regs, tuning()),
            request(PaneStreamTab::FollowAttach, Some(pane), 8),
        )
        .unwrap();
        let mut reader = Reader::new(stream);
        assert_eq!(reader.layout(), PaneStreamLayout::default());
        assert_eq!(fake.count("data.connect"), 0);
        moves
            .send(Some(PaneRef::terminal(regs.pane("block:b1"))))
            .unwrap();
        let l = reader.layout();
        assert_eq!(l.tab_id, regs.tab("window:w2"));
        // b1 is the attach's: listed, not mirrored.
        assert_eq!(pane_ids(&l), [regs.pane("block:b1")]);
        assert!(reader.drain(Duration::from_millis(200)).is_empty());
        assert_eq!(fake.count("data.connect"), 0);
    }
}
