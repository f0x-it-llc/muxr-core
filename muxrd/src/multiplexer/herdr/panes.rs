//! herdr pane streams (`WatchPanes`): read-only mirrors of the panes of one tab,
//! one `ObserveTerminal` wire connection per mirrored pane, beside the caller's
//! own attach. The neutral contract is `MuxBackend::watch_panes` and the types
//! beside `PaneStreamItem`; the wire contract is `proto/README.md#pane-streams`.
//!
//! ## Shape
//!
//! [`open`] runs on the blocking pool. It gates the peer (wire protocol 22,
//! `pane.layout`, the `layout.updated` subscription), resolves the tab, reads
//! the first layout and queues it as the stream's first item, then hands
//! everything to one **coordinator** thread and returns the [`PaneStream`].
//!
//! - The coordinator is a dedicated `std::thread`: every herdr call it makes is
//!   blocking (connection-per-request JSON, wire handshakes), so it never runs on
//!   a runtime worker. It waits on one `std::sync::mpsc` inbox with a
//!   [`TICK`] timeout.
//! - Each observer has one reader thread (blocking `recv` on its wire
//!   connection) that posts frames and its ending to the inbox. One terminal per
//!   wire connection, as herdr requires.
//! - One subscription reader thread holds an `events.subscribe` connection for
//!   the layout and focus events and posts a bare hint per pushed line.
//! - One small tokio task (the bridge) turns the two async signals into inbox
//!   messages: the [`PaneStream`] being dropped (`Sender::closed`) and the
//!   excluded attach moving (`watch::Receiver::changed`).
//!
//! **Shutdown contract.** The coordinator ends on the cancel message, on a
//! closed channel (checked every [`TICK`] as a backstop) or when the stream
//! ends. It then closes every observer — `Detach`, a socket shutdown that wakes
//! the parked reader, and a join — and the subscription the same way, and stops
//! the bridge by dropping its stop handle. No thread outlives the coordinator,
//! and the coordinator outlives the [`PaneStream`] by at most one [`TICK`].
//!
//! ## Layout
//!
//! Every pushed event (`layout_updated` on split, close, resize and zoom; the
//! `pane.focused` / `tab.focused` / `workspace.focused` focus events; pane and
//! tab lifecycle) is only a hint: [`EVENT_SETTLE`] after it the coordinator
//! re-reads `pane.layout` for the shown tab plus one unscoped `pane.list` (titles,
//! terminals and `scroll.viewport_rows`), so a burst of events is one read. A
//! [`SAFETY_POLL`] re-read catches what herdr does not push — a pty resized by a
//! direct attach emits nothing. A layout item is emitted only when the pane set,
//! a rect, the focus, the tab, the area, the mirror split or the excluded pane
//! changed; the excluded pane compared is the one the read was made with.
//!
//! A fixed tab the registry does not know, or one with no panes left at the
//! first read, is refused with `PaneStreamError::UnknownTab`.
//!
//! ## Observer size
//!
//! herdr renders an observer at the size the observer asks for, as a top-left
//! crop or padding of the pane, and sends it nothing when the pane is resized. So
//! every observer is opened at the pane's own terminal grid ([`pane_grid`]): the
//! rows are herdr's `scroll.viewport_rows` (the pty's), the columns come from the
//! layout rect and herdr's border rule (see [`BORDERED_INSET`]). When a re-read
//! finds a different grid, the coordinator sends the observer its own `Resize`;
//! herdr answers with a full frame at that size, which becomes the new seed. An
//! observer's `Resize` never resizes the pane.
//!
//! ## Budget and backpressure
//!
//! Each mirrored pane is held to [`PANE_STREAM_BYTE_BUDGET`] increment bytes per
//! [`PANE_STREAM_BUDGET_WINDOW`]: over it, or when the channel is full, the pane's
//! increments are dropped for the rest of the window, and when the window ends
//! the coordinator asks herdr for one fresh full frame (a same-size `Resize`,
//! which herdr answers with one) and sends it as the pane's seed. A seed that
//! cannot be sent yet is held, and the increments behind it are appended to it
//! (bounded by [`HELD_SEED_CAP`]), so a slow consumer gets one coalesced seed.
//! Layout and gone items are never dropped: they wait in an outbox, and no
//! render overtakes a queued layout.
//!
//! ## Reseed requests
//!
//! The gRPC layer drops a render of a pane that is the excluded attach's when it
//! takes it, and then asks for a fresh seed of that pane
//! (`PaneStream::request_reseed`): a move of the attach there and back before
//! the next layout read leaves the layout unchanged, so only the gRPC layer
//! knows. The coordinator takes the requests on every wake-up and asks herdr
//! for a full frame of each pane it still observes, exactly as after a budget
//! window; increments of the pane are dropped until that seed is out.

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{oneshot, watch};

use crate::multiplexer::types::{
    PANE_STREAM_BUDGET_WINDOW, PANE_STREAM_BYTE_BUDGET, PaneGrid, PaneRef, PaneSnapshot,
    PaneStream, PaneStreamError, PaneStreamItem, PaneStreamLayout, PaneStreamRender,
    PaneStreamRequest, PaneStreamTab, ReseedRequests, UnknownSession, pane_stream_channel,
    select_mirrored_panes,
};

use super::api::{PaneInfo, PaneLayoutPane, PaneLayoutRect, PaneLayoutSnapshot};
use super::backend::HERDR_SESSION;
use super::control::{HerdrApiError, HerdrControl};
use super::registry::{HerdrPaneRegistry, HerdrTabRegistry};
use super::relay::{
    AttachMode, CELL_PX_DISABLED, PIXEL_MOUSE_DISABLED, WIRE_TIMEOUT, connect_and_attach,
    split_wire,
};
use super::wire::{
    ClientMessage, HERDR_MIN_PROTOCOL, ServerMessage, WireFrame, read_server_message, write_message,
};

// ─── Tunables ─────────────────────────────────────────────────────────────────

/// The coordinator's wake-up period: the backstop cancel check, held-item
/// retries and budget windows run at this cadence.
const TICK: Duration = Duration::from_millis(100);

/// How long after a pushed event the layout is re-read, so the three focus
/// events of one move (pane, tab, workspace) cost one read.
const EVENT_SETTLE: Duration = Duration::from_millis(30);

/// The safety re-read of the shown tab. herdr pushes no event for a pty resize
/// by a direct attach, so this bounds how long a mirror can render at a stale
/// size. One read is a `pane.layout` (about 0.16 ms) plus one `pane.list`.
const SAFETY_POLL: Duration = Duration::from_secs(3);

/// The re-read delay after a failed read.
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(1);

/// Consecutive failed reads that end the stream: herdr is gone.
const MAX_READ_FAILURES: u32 = 3;

/// How long a requested full frame may take before it is asked for again.
const RESEED_RETRY: Duration = Duration::from_secs(2);

/// A pane whose observer just ended is not re-observed for this long, so a
/// layout read that still lists a closing pane cannot loop open/shutdown.
const REOPEN_COOLDOWN: Duration = Duration::from_secs(2);

/// Ceiling on a held seed plus the increments appended to it; past it the held
/// seed is dropped and a fresh one requested once there is room.
const HELD_SEED_CAP: usize = PANE_STREAM_BYTE_BUDGET;

/// Bound on the subscription acknowledgement.
const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Ceiling on one pushed event line, as the event kernel bounds its own.
const MAX_EVENT_LINE_BYTES: u64 = 1024 * 1024;

/// How long the coordinator tries to deliver its final failure item into a full
/// channel before giving up (the stream then ends without it).
const FINAL_DELIVERY: Duration = Duration::from_secs(2);

/// The events whose arrival means the shown layout may have changed. All are
/// bare (no pane id), herdr 0.9.5 names. A herdr that does not know one rejects
/// the whole request, and the stream answers `Unavailable` with its message.
const SUBSCRIPTION_TYPES: [&str; 8] = [
    "layout.updated",
    "pane.focused",
    "tab.focused",
    "workspace.focused",
    "pane.created",
    "pane.closed",
    "pane.exited",
    "tab.closed",
];

/// Request id of the pane-stream subscription, echoed on its ack.
const SUBSCRIPTION_REQUEST_ID: &str = "muxrd-pane-stream";

// ─── Grid derivation ──────────────────────────────────────────────────────────

/// What herdr takes off a pane's rect, as `(cols, rows)`, when the tab holds
/// more than one pane: a one-cell border on every side plus one scrollbar
/// column. Measured on herdr 0.9.5 (`stty size` inside each pane against
/// `pane.layout` rects, with a desktop client rendering the tab): a 47x39 rect
/// is a 44x37 pty, a 47x20 rect 44x18, and a zoomed pane fills the tab area
/// with the same inset.
pub(super) const BORDERED_INSET: (u16, u16) = (3, 2);

/// What herdr takes off the rect of a tab's only pane: the scrollbar column,
/// no border (a 94x39 rect is a 93x39 pty; with no client, 120x40 is 119x40).
pub(super) const SOLE_INSET: (u16, u16) = (1, 0);

/// The terminal grid a pane renders at: what its observer must be sized to so
/// herdr's frame shows the whole pane, neither cropped nor padded.
///
/// - **rows** are `viewport_rows` when herdr reports it (`pane.list`
///   `scroll.viewport_rows`, herdr's own report of the pty's rows);
/// - **cols** come from the rect: the pane's own, or the tab area for the zoomed
///   (focused) pane of a zoomed tab, minus [`BORDERED_INSET`] when the tab has
///   more than one pane, else [`SOLE_INSET`]. herdr reports no column count.
///
/// The column count is exact while the pane's pty follows its rect, which is
/// what herdr does for every pane of a tab a desktop client renders. It is
/// wrong where the pty does not follow the rect: a tab no client has rendered
/// since its layout changed (a pane keeps the size it was created with), a pane
/// a direct attach (another muxr client, or a released one) last sized, and any
/// herdr whose border or scrollbar rule differs. The rows stay right in all of
/// those, from `viewport_rows`.
pub(super) fn pane_grid(
    layout: &PaneLayoutSnapshot,
    pane: &PaneLayoutPane,
    viewport_rows: Option<u64>,
) -> PaneGrid {
    let bordered = layout.panes.len() > 1;
    let rect = if layout.zoomed && pane.pane_id == layout.focused_pane_id {
        layout.area
    } else {
        pane.rect
    };
    let (col_inset, row_inset) = if bordered { BORDERED_INSET } else { SOLE_INSET };
    let cols = rect.width.saturating_sub(col_inset).max(1);
    let derived_rows = rect.height.saturating_sub(row_inset).max(1);
    let rows = viewport_rows
        .filter(|&r| r > 0)
        .map(|r| r.min(u64::from(u16::MAX)) as u16)
        .unwrap_or(derived_rows);
    PaneGrid {
        cols: u32::from(cols),
        rows: u32::from(rows),
    }
}

/// A grid as the `u16` pair a wire `TerminalHello` / `Resize` carries.
fn wire_size(grid: PaneGrid) -> (u16, u16) {
    let clamp = |v: u32| v.clamp(1, u32::from(u16::MAX)) as u16;
    (clamp(grid.cols), clamp(grid.rows))
}

// ─── Views ────────────────────────────────────────────────────────────────────

/// One mirrored pane as a view wants it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mirror {
    pane: u32,
    terminal_id: String,
    grid: PaneGrid,
}

/// The shown tab, read once: the layout item to send and the panes to mirror.
#[derive(Debug, Clone, PartialEq)]
struct View {
    layout: PaneStreamLayout,
    mirrors: Vec<Mirror>,
    /// The excluded attach's pane the view was built with. The layout key
    /// holds this one, never a later read of the watch: a move published
    /// between the read and its apply must still re-send the layout.
    excluded: Option<PaneRef>,
}

/// Build the [`View`] of one `pane.layout` snapshot. `infos` is an unscoped
/// `pane.list` (terminal ids, titles, viewport rows). Pure beyond the shared
/// registries, so the mapping is fixture-testable.
fn build_view(
    layout: &PaneLayoutSnapshot,
    infos: &[PaneInfo],
    pane_reg: &HerdrPaneRegistry,
    tab_reg: &HerdrTabRegistry,
    excluded: Option<PaneRef>,
    cap: usize,
) -> View {
    let info: HashMap<&str, &PaneInfo> = infos.iter().map(|i| (i.pane_id.as_str(), i)).collect();
    let mut panes = Vec::with_capacity(layout.panes.len());
    let mut grids: HashMap<u32, (String, PaneGrid)> = HashMap::new();
    for lp in &layout.panes {
        let i = info.get(lp.pane_id.as_str()).copied();
        let terminal_id = i.map(|i| i.terminal_id.as_str()).unwrap_or("");
        let id = pane_reg.assign_or_get_keep_terminal(&lp.pane_id, terminal_id);
        let rows = i.and_then(|i| i.scroll).map(|s| s.viewport_rows);
        grids.insert(id, (terminal_id.to_owned(), pane_grid(layout, lp, rows)));
        panes.push(PaneSnapshot {
            id,
            title: i
                .and_then(|i| i.title.clone().or_else(|| i.label.clone()))
                .unwrap_or_default(),
            is_focused: lp.focused,
            cwd: i.and_then(|i| i.cwd.clone()).unwrap_or_default(),
            x: u32::from(lp.rect.x),
            y: u32::from(lp.rect.y),
            rows: u32::from(lp.rect.height),
            cols: u32::from(lp.rect.width),
            is_fullscreen: layout.zoomed,
            ..PaneSnapshot::default()
        });
    }
    let selection = select_mirrored_panes(&panes, excluded, cap);
    let mirrors = selection
        .mirrored
        .iter()
        .filter_map(|id| {
            let (terminal_id, grid) = grids.get(id)?;
            (!terminal_id.is_empty()).then(|| Mirror {
                pane: *id,
                terminal_id: terminal_id.clone(),
                grid: *grid,
            })
        })
        .collect();
    View {
        layout: PaneStreamLayout {
            tab_id: tab_reg.assign_or_get(&layout.tab_id),
            area: Some(area_grid(layout.area)),
            panes,
            focused_pane_id: pane_reg.id_for_herdr_pane(&layout.focused_pane_id),
            unmirrored_pane_ids: selection.unmirrored,
        },
        mirrors,
        excluded,
    }
}

fn area_grid(area: PaneLayoutRect) -> PaneGrid {
    PaneGrid {
        cols: u32::from(area.width),
        rows: u32::from(area.height),
    }
}

/// What decides whether a layout is re-sent: everything but the presentation
/// fields (title, cwd), which change with every shell prompt on some setups.
fn layout_key(layout: &PaneStreamLayout) -> PaneStreamLayout {
    let mut key = layout.clone();
    for pane in &mut key.panes {
        pane.title.clear();
        pane.cwd.clear();
        pane.agent = None;
    }
    key
}

// ─── Budget ───────────────────────────────────────────────────────────────────

/// One pane's increment budget: [`PANE_STREAM_BYTE_BUDGET`] bytes per
/// [`PANE_STREAM_BUDGET_WINDOW`].
#[derive(Debug, Clone, Copy)]
struct Budget {
    window_start: Instant,
    used: usize,
}

impl Budget {
    fn new(now: Instant) -> Self {
        Self {
            window_start: now,
            used: 0,
        }
    }

    /// When the current window ends.
    fn window_end(&self) -> Instant {
        self.window_start + PANE_STREAM_BUDGET_WINDOW
    }

    /// Count `len` increment bytes at `now`: `true` to forward them, `false`
    /// when they would pass the budget (they are then not counted).
    fn admit(&mut self, now: Instant, len: usize) -> bool {
        if now >= self.window_end() {
            self.window_start = now;
            self.used = 0;
        }
        if self.used.saturating_add(len) > PANE_STREAM_BYTE_BUDGET {
            return false;
        }
        self.used += len;
        true
    }
}

// ─── Stats (tests and logs) ───────────────────────────────────────────────────

/// Live counters of one stream: its threads and its open wire connections.
#[derive(Debug, Default)]
pub(super) struct StreamStats {
    threads: AtomicUsize,
    connections: AtomicUsize,
    observers_opened: AtomicUsize,
}

impl StreamStats {
    /// Threads of this stream still running (coordinator, readers).
    #[cfg(test)]
    pub(super) fn threads(&self) -> usize {
        self.threads.load(Ordering::SeqCst)
    }

    /// Observer and subscription connections still open.
    #[cfg(test)]
    pub(super) fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Observer connections opened over the stream's life.
    #[cfg(test)]
    pub(super) fn observers_opened(&self) -> usize {
        self.observers_opened.load(Ordering::SeqCst)
    }
}

/// Counts one running thread for its lifetime.
struct ThreadGuard(Arc<StreamStats>);

impl ThreadGuard {
    fn new(stats: &Arc<StreamStats>) -> Self {
        stats.threads.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(stats))
    }
}

impl Drop for ThreadGuard {
    fn drop(&mut self) {
        self.0.threads.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Spawn a named thread counted in `stats` (the guard is taken before the
/// thread starts, so a count of zero means every thread has finished).
fn spawn_counted<F>(name: &str, stats: &Arc<StreamStats>, f: F) -> Result<JoinHandle<()>>
where
    F: FnOnce() + Send + 'static,
{
    let guard = ThreadGuard::new(stats);
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            let _guard = guard;
            f();
        })
        .with_context(|| format!("spawn the {name} thread"))
}

// ─── Inbox ────────────────────────────────────────────────────────────────────

/// What the coordinator wakes up for.
#[derive(Debug)]
enum Input {
    /// A terminal frame from the observer of generation `generation`.
    Frame {
        generation: u64,
        full: bool,
        width: u16,
        height: u16,
        bytes: Vec<u8>,
    },
    /// That observer's connection ended (`reason`: herdr's `ServerShutdown`).
    ObserverEnded {
        generation: u64,
        reason: Option<String>,
    },
    /// A pushed herdr event: re-read the layout soon.
    Event,
    /// The subscription of generation `generation` ended.
    SubscriptionEnded { generation: u64 },
    /// The excluded attach moved.
    Exclusion,
    /// The [`PaneStream`] was dropped.
    Cancel,
}

// ─── Wire connections ─────────────────────────────────────────────────────────

/// An open wire or subscription connection and its reader thread. Closing it
/// shuts the socket down (which wakes the parked reader) and joins the thread.
struct Conn {
    stream: UnixStream,
    reader: Option<JoinHandle<()>>,
    stats: Arc<StreamStats>,
    /// Send `Detach` before the shutdown (a wire observer; never the
    /// subscription, whose socket must not be written after its request).
    detach: bool,
}

impl Conn {
    fn new(
        stream: UnixStream,
        reader: JoinHandle<()>,
        stats: &Arc<StreamStats>,
        detach: bool,
    ) -> Self {
        stats.connections.fetch_add(1, Ordering::SeqCst);
        Self {
            stream,
            reader: Some(reader),
            stats: Arc::clone(stats),
            detach,
        }
    }

    fn write(&mut self, msg: &ClientMessage) -> Result<()> {
        write_message(&mut self.stream, msg).map_err(|e| anyhow!("herdr wire write failed: {e}"))
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        if self.detach {
            let _ = write_message(&mut self.stream, &ClientMessage::Detach);
        }
        let _ = self.stream.shutdown(Shutdown::Both);
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        self.stats.connections.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Open one observer at `grid` for `terminal_id` and start its reader. The
/// handshake is the relay's own (`TerminalHello`, `Welcome`, `ObserveTerminal`).
fn open_observer(
    wire: &Path,
    protocol: u32,
    terminal_id: &str,
    grid: PaneGrid,
    generation: u64,
    inbox: mpsc::Sender<Input>,
    stats: &Arc<StreamStats>,
) -> Result<Conn> {
    let (cols, rows) = wire_size(grid);
    let started = Instant::now();
    let stream = connect_and_attach(wire, rows, cols, terminal_id, protocol, AttachMode::Observe)?;
    let (read, write) = split_wire(stream)?;
    log::debug!(
        "herdr pane stream: observer {generation} on {terminal_id} at {cols}x{rows} handshaken in \
         {:?}",
        started.elapsed()
    );
    stats.observers_opened.fetch_add(1, Ordering::SeqCst);
    let reader = spawn_counted("muxrd-herdr-observer", stats, move || {
        read_observer(read, generation, &inbox);
    })?;
    Ok(Conn::new(write, reader, stats, true))
}

/// An observer's reader: every terminal frame to the inbox, then its ending.
/// Exits on EOF, a framing error, herdr's `ServerShutdown` (herdr leaves the
/// socket open after it) or a gone coordinator.
fn read_observer(mut read: UnixStream, generation: u64, inbox: &mpsc::Sender<Input>) {
    loop {
        match read_server_message(&mut read) {
            Ok(WireFrame::Message(msg)) => match *msg {
                ServerMessage::Terminal(frame) => {
                    let input = Input::Frame {
                        generation,
                        full: frame.full,
                        width: frame.width,
                        height: frame.height,
                        bytes: frame.bytes,
                    };
                    if inbox.send(input).is_err() {
                        return;
                    }
                }
                ServerMessage::ServerShutdown { reason } => {
                    let _ = inbox.send(Input::ObserverEnded { generation, reason });
                    return;
                }
                _ => {}
            },
            Ok(WireFrame::Unknown { .. }) => {}
            Err(_) => {
                let _ = inbox.send(Input::ObserverEnded {
                    generation,
                    reason: None,
                });
                return;
            }
        }
    }
}

/// Why a subscription could not be opened.
#[derive(Debug)]
enum SubscribeError {
    /// herdr answered the request with an error envelope (an unknown type).
    Refused(String),
    /// Transport or protocol failure.
    Failed(anyhow::Error),
}

/// The `events.subscribe` request line for [`SUBSCRIPTION_TYPES`].
fn subscription_request() -> Result<String> {
    let subscriptions: Vec<serde_json::Value> = SUBSCRIPTION_TYPES
        .iter()
        .map(|t| serde_json::json!({ "type": t }))
        .collect();
    let req = super::api::ApiRequest::new(
        SUBSCRIPTION_REQUEST_ID,
        "events.subscribe",
        serde_json::json!({ "subscriptions": subscriptions }),
    );
    let mut line = serde_json::to_string(&req).context("serialize events.subscribe")?;
    line.push('\n');
    Ok(line)
}

/// Read one `\n`-terminated line of at most [`MAX_EVENT_LINE_BYTES`]; `None` at
/// EOF.
fn read_event_line<R: BufRead>(reader: &mut R, buf: &mut Vec<u8>) -> std::io::Result<Option<()>> {
    buf.clear();
    let n = reader
        .by_ref()
        .take(MAX_EVENT_LINE_BYTES)
        .read_until(b'\n', buf)?;
    if n == 0 {
        return Ok(None);
    }
    if buf.last() != Some(&b'\n') && n as u64 >= MAX_EVENT_LINE_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "herdr event line exceeded its size cap",
        ));
    }
    Ok(Some(()))
}

/// Connect, subscribe and wait for `subscription_started`. Returns the socket
/// (never written again) and a reader positioned after the ack.
fn subscribe(api: &Path) -> Result<(UnixStream, BufReader<UnixStream>), SubscribeError> {
    let stream = UnixStream::connect(api)
        .with_context(|| format!("connect herdr JSON-API socket {}", api.display()))
        .map_err(SubscribeError::Failed)?;
    let request = subscription_request().map_err(SubscribeError::Failed)?;
    stream
        .set_read_timeout(Some(SUBSCRIBE_ACK_TIMEOUT))
        .and_then(|()| stream.set_write_timeout(Some(WIRE_TIMEOUT)))
        .and_then(|()| (&stream).write_all(request.as_bytes()))
        .context("send events.subscribe")
        .map_err(SubscribeError::Failed)?;
    let read = stream
        .try_clone()
        .context("clone the subscription socket")
        .map_err(SubscribeError::Failed)?;
    let mut reader = BufReader::new(read);
    let mut line = Vec::new();
    loop {
        match read_event_line(&mut reader, &mut line) {
            Ok(Some(())) => {}
            Ok(None) => {
                return Err(SubscribeError::Failed(anyhow!(
                    "herdr closed the subscription before acknowledging it"
                )));
            }
            Err(e) => {
                return Err(SubscribeError::Failed(
                    anyhow::Error::new(e).context("read the subscription ack"),
                ));
            }
        }
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&line) else {
            continue;
        };
        if value["result"]["type"] == "subscription_started" {
            break;
        }
        if let Some(error) = value.get("error") {
            let message = error["message"].as_str().unwrap_or("no message");
            let code = error["code"].as_str().unwrap_or("unknown");
            return Err(SubscribeError::Refused(format!("{code}: {message}")));
        }
    }
    reader
        .get_ref()
        .set_read_timeout(None)
        .context("clear the subscription read timeout")
        .map_err(SubscribeError::Failed)?;
    Ok((stream, reader))
}

/// Start the subscription reader: one [`Input::Event`] per pushed line, then
/// [`Input::SubscriptionEnded`].
fn start_subscription(
    stream: UnixStream,
    mut reader: BufReader<UnixStream>,
    generation: u64,
    inbox: mpsc::Sender<Input>,
    stats: &Arc<StreamStats>,
) -> Result<Conn> {
    let handle = spawn_counted("muxrd-herdr-pane-events", stats, move || {
        let mut line = Vec::new();
        while let Ok(Some(())) = read_event_line(&mut reader, &mut line) {
            if line.windows(8).any(|w| w == b"\"event\":") && inbox.send(Input::Event).is_err() {
                return;
            }
        }
        let _ = inbox.send(Input::SubscriptionEnded { generation });
    })?;
    Ok(Conn::new(stream, handle, stats, false))
}

// ─── Open ─────────────────────────────────────────────────────────────────────

/// Which tab the coordinator reads.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    /// The tab the excluded attach's pane is in.
    FollowAttach,
    /// The daemon's focused tab (`pane.layout` without a pane).
    Active,
    /// This herdr tab.
    Fixed(String),
}

/// `true` when `err` is herdr's `pane_not_found`.
fn is_pane_not_found(err: &anyhow::Error) -> bool {
    err.downcast_ref::<HerdrApiError>()
        .is_some_and(|e| e.code == "pane_not_found")
}

/// Open a pane stream against the herdr at `control` / `wire`: the
/// `MuxBackend::watch_panes` entry. Blocking.
pub(super) fn open(
    control: Arc<HerdrControl>,
    wire: PathBuf,
    req: PaneStreamRequest,
) -> Result<PaneStream, PaneStreamError> {
    open_with_stats(control, wire, req, Arc::default())
}

/// [`open`] reporting into `stats` (tests watch the threads and connections).
pub(super) fn open_with_stats(
    control: Arc<HerdrControl>,
    wire: PathBuf,
    req: PaneStreamRequest,
    stats: Arc<StreamStats>,
) -> Result<PaneStream, PaneStreamError> {
    if req.session != HERDR_SESSION {
        return Err(PaneStreamError::Failed(
            anyhow::Error::new(UnknownSession::new(&req.session)).context(format!(
                "herdr: no session '{}' — the daemon is the single '{HERDR_SESSION}' session",
                req.session
            )),
        ));
    }
    let runtime = tokio::runtime::Handle::try_current().map_err(|e| {
        PaneStreamError::Failed(anyhow!("herdr pane stream opened outside a runtime: {e}"))
    })?;

    // Run-time gating: the peer's capabilities, asked of the peer. No version
    // number is compared.
    let info = control.ping().map_err(PaneStreamError::Failed)?;
    if info.protocol < HERDR_MIN_PROTOCOL {
        return Err(PaneStreamError::Unavailable(format!(
            "herdr {} speaks wire protocol {}; pane streams need {HERDR_MIN_PROTOCOL} or newer",
            info.version, info.protocol
        )));
    }
    match control.pane_layout(None) {
        Ok(_) => {}
        Err(e)
            if e.downcast_ref::<HerdrApiError>()
                .is_some_and(HerdrApiError::is_unknown_method) =>
        {
            return Err(PaneStreamError::Unavailable(format!(
                "herdr {} has no pane.layout method ({e:#})",
                info.version
            )));
        }
        // herdr knows the method; any other refusal (no panes at all) is fine.
        Err(e) if e.downcast_ref::<HerdrApiError>().is_some() => {}
        Err(e) => return Err(PaneStreamError::Failed(e)),
    }
    let (sub_stream, sub_reader) = match subscribe(control.api_socket()) {
        Ok(sub) => sub,
        Err(SubscribeError::Refused(why)) => {
            return Err(PaneStreamError::Unavailable(format!(
                "herdr {} refused the layout subscription ({why})",
                info.version
            )));
        }
        Err(SubscribeError::Failed(e)) => return Err(PaneStreamError::Failed(e)),
    };

    let target = match req.tab {
        PaneStreamTab::FollowAttach => Target::FollowAttach,
        PaneStreamTab::Active => Target::Active,
        PaneStreamTab::Fixed(tab_id) => {
            let herdr_tab = control
                .tab_registry()
                .herdr_tab_id(tab_id)
                .ok_or(PaneStreamError::UnknownTab(tab_id))?;
            Target::Fixed(herdr_tab)
        }
    };

    let (inbox_tx, inbox) = mpsc::channel();
    let (tx, stream, reseeds) = pane_stream_channel();
    let excluded = req.exclude.as_ref().map(|e| e.pane.clone());
    let mut coordinator = Coordinator::new(Parts {
        control,
        wire,
        protocol: info.protocol,
        target,
        cap: req.max_panes,
        excluded: excluded.clone(),
        tx: tx.clone(),
        reseeds,
        inbox_tx: inbox_tx.clone(),
        stats: Arc::clone(&stats),
    });
    let generation = coordinator.next_generation();
    let subscription =
        start_subscription(sub_stream, sub_reader, generation, inbox_tx.clone(), &stats)
            .map_err(PaneStreamError::Failed)?;
    coordinator.subscription = Some((generation, subscription));

    // The first read happens here, so a tab that is not there, or a herdr that
    // fails, is refused before the stream opens; its layout is the first item.
    let first = match coordinator.read() {
        // Only a fixed tab is ever gone: it closed since the registry saw it.
        Ok(Shown::TabGone) => {
            return Err(match req.tab {
                PaneStreamTab::Fixed(tab_id) => {
                    log::info!("herdr pane stream: tab {tab_id} has no panes (closed?) at open");
                    PaneStreamError::UnknownTab(tab_id)
                }
                _ => PaneStreamError::Failed(anyhow!("herdr: the shown tab has no panes")),
            });
        }
        Ok(read) => read,
        Err(e) => return Err(PaneStreamError::Failed(e)),
    };

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    runtime.spawn(bridge(tx, excluded, inbox_tx, stop_rx));
    spawn_counted("muxrd-herdr-pane-stream", &stats, move || {
        coordinator.run(first, inbox);
        drop(stop_tx);
    })
    .map_err(PaneStreamError::Failed)?;
    Ok(stream)
}

/// The async side: tells the coordinator when the [`PaneStream`] is dropped and
/// when the excluded attach moves. Ends when the coordinator drops `stop`, so
/// its sender clone never keeps an ended stream open.
async fn bridge(
    tx: tokio::sync::mpsc::Sender<PaneStreamItem>,
    mut excluded: Option<watch::Receiver<Option<PaneRef>>>,
    inbox: mpsc::Sender<Input>,
    mut stop: oneshot::Receiver<()>,
) {
    loop {
        let changed = async {
            match excluded.as_mut() {
                Some(rx) => rx.changed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = tx.closed() => {
                let _ = inbox.send(Input::Cancel);
                return;
            }
            _ = &mut stop => return,
            changed = changed => match changed {
                Ok(()) => {
                    if inbox.send(Input::Exclusion).is_err() {
                        return;
                    }
                }
                // The attach ended; the gRPC layer ends the stream with it.
                Err(_) => excluded = None,
            },
        }
    }
}

// ─── Coordinator ──────────────────────────────────────────────────────────────

/// One mirrored pane's observer and its render state.
struct Observer {
    generation: u64,
    terminal_id: String,
    /// The grid the observer is sized to (and the last seed was rendered for).
    grid: PaneGrid,
    conn: Conn,
    /// A full frame was requested (open, resize, reseed) and has not arrived:
    /// increments are dropped meanwhile. Holds when it was asked for.
    awaiting_since: Option<Instant>,
    /// A seed not yet sent (a queued layout, or a full channel), with the
    /// increments that arrived after it appended.
    held_seed: Option<(PaneGrid, Vec<u8>)>,
    budget: Budget,
    /// Over budget (or the channel was full): increments are dropped until the
    /// window ends, then one fresh seed is requested.
    suppressed: bool,
    /// Request a fresh seed as soon as no layout is queued.
    needs_reseed: bool,
}

/// What one read found.
#[derive(Debug)]
enum Shown {
    View(View),
    /// Nothing to show (the excluded attach's pane, as read then, is unknown
    /// or gone).
    Nothing {
        excluded: Option<PaneRef>,
    },
    /// The fixed tab has no panes left: the stream ends.
    TabGone,
}

/// Whether the loop goes on.
#[derive(Debug, PartialEq, Eq)]
enum Flow {
    Continue,
    End,
}

/// What a [`Coordinator`] is built from.
struct Parts {
    control: Arc<HerdrControl>,
    wire: PathBuf,
    protocol: u32,
    target: Target,
    cap: usize,
    excluded: Option<watch::Receiver<Option<PaneRef>>>,
    tx: tokio::sync::mpsc::Sender<PaneStreamItem>,
    reseeds: ReseedRequests,
    inbox_tx: mpsc::Sender<Input>,
    stats: Arc<StreamStats>,
}

struct Coordinator {
    control: Arc<HerdrControl>,
    wire: PathBuf,
    protocol: u32,
    target: Target,
    cap: usize,
    excluded: Option<watch::Receiver<Option<PaneRef>>>,
    tx: tokio::sync::mpsc::Sender<PaneStreamItem>,
    /// Panes the gRPC layer dropped a render of: each still observed gets a
    /// fresh seed before any further increment.
    reseeds: ReseedRequests,
    inbox_tx: mpsc::Sender<Input>,
    observers: HashMap<u32, Observer>,
    /// Items that must not be dropped (layout, gone, failure), in order.
    outbox: VecDeque<PaneStreamItem>,
    /// [`layout_key`] of the last layout queued, with the excluded pane its
    /// view was built with ([`View::excluded`]).
    last_key: Option<(PaneStreamLayout, Option<PaneRef>)>,
    subscription: Option<(u64, Conn)>,
    resubscribe_at: Option<Instant>,
    next_generation: u64,
    /// Terminals whose observer just ended, and when.
    cooldown: HashMap<String, Instant>,
    /// When to re-read after a pushed event or an exclusion move.
    dirty_at: Option<Instant>,
    next_read: Instant,
    read_failures: u32,
    stats: Arc<StreamStats>,
}

impl Coordinator {
    fn new(p: Parts) -> Self {
        Self {
            control: p.control,
            wire: p.wire,
            protocol: p.protocol,
            target: p.target,
            cap: p.cap,
            excluded: p.excluded,
            tx: p.tx,
            reseeds: p.reseeds,
            inbox_tx: p.inbox_tx,
            observers: HashMap::new(),
            outbox: VecDeque::new(),
            last_key: None,
            subscription: None,
            resubscribe_at: None,
            next_generation: 1,
            cooldown: HashMap::new(),
            dirty_at: None,
            next_read: Instant::now() + SAFETY_POLL,
            read_failures: 0,
            stats: p.stats,
        }
    }

    fn next_generation(&mut self) -> u64 {
        let generation = self.next_generation;
        self.next_generation += 1;
        generation
    }

    fn excluded_pane(&self) -> Option<PaneRef> {
        self.excluded.as_ref().and_then(|rx| *rx.borrow())
    }

    // ── Reading ──────────────────────────────────────────────────────────────

    /// Read the shown tab: two JSON calls (`pane.layout`, unscoped `pane.list`).
    /// The excluded pane is read once, here, and travels with the result.
    fn read(&self) -> Result<Shown> {
        let excluded = self.excluded_pane();
        let (layout, infos) = match &self.target {
            Target::FollowAttach => {
                let Some(herdr_pane) = excluded
                    .filter(|p| !p.is_plugin)
                    .and_then(|p| self.control.pane_registry().herdr_pane_id(p.id))
                else {
                    return Ok(Shown::Nothing { excluded });
                };
                let layout = match self.control.pane_layout(Some(&herdr_pane)) {
                    Ok(layout) => layout,
                    Err(e) if is_pane_not_found(&e) => return Ok(Shown::Nothing { excluded }),
                    Err(e) => return Err(e),
                };
                (layout, self.control.list_all_panes()?)
            }
            Target::Active => {
                let layout = self.control.pane_layout(None)?;
                (layout, self.control.list_all_panes()?)
            }
            Target::Fixed(tab) => {
                let infos = self.control.list_all_panes()?;
                let Some(handle) = infos.iter().find(|p| &p.tab_id == tab) else {
                    return Ok(Shown::TabGone);
                };
                let layout = self.control.pane_layout(Some(&handle.pane_id))?;
                (layout, infos)
            }
        };
        Ok(Shown::View(build_view(
            &layout,
            &infos,
            self.control.pane_registry(),
            self.control.tab_registry(),
            excluded,
            self.cap,
        )))
    }

    /// Re-read and apply. `End` when the fixed tab is gone or herdr failed
    /// [`MAX_READ_FAILURES`] times in a row.
    fn refresh(&mut self, now: Instant) -> Flow {
        self.dirty_at = None;
        self.next_read = now + SAFETY_POLL;
        if self.subscription.is_none() && self.resubscribe_at.is_some_and(|at| now >= at) {
            self.resubscribe(now);
        }
        match self.read() {
            Ok(read) => {
                self.read_failures = 0;
                self.apply(read, now)
            }
            Err(e) => {
                self.read_failures += 1;
                self.next_read = now + RETRY_AFTER_FAILURE;
                if self.read_failures >= MAX_READ_FAILURES {
                    log::warn!(
                        "herdr pane stream: {} layout reads failed in a row, ending: {e:#}",
                        self.read_failures
                    );
                    self.outbox
                        .push_back(PaneStreamItem::Failed(PaneStreamError::Failed(
                            e.context("herdr pane stream: herdr stopped answering"),
                        )));
                    return Flow::End;
                }
                log::debug!("herdr pane stream: layout read failed (will retry): {e:#}");
                Flow::Continue
            }
        }
    }

    fn resubscribe(&mut self, now: Instant) {
        match subscribe(self.control.api_socket()) {
            Ok((stream, reader)) => {
                let generation = self.next_generation();
                match start_subscription(
                    stream,
                    reader,
                    generation,
                    self.inbox_tx.clone(),
                    &self.stats,
                ) {
                    Ok(conn) => {
                        log::debug!("herdr pane stream: layout subscription re-established");
                        self.subscription = Some((generation, conn));
                        self.resubscribe_at = None;
                        return;
                    }
                    Err(e) => log::debug!("herdr pane stream: resubscribe failed: {e:#}"),
                }
            }
            Err(e) => log::debug!("herdr pane stream: resubscribe failed: {e:?}"),
        }
        self.resubscribe_at = Some(now + SAFETY_POLL);
    }

    // ── Applying a view ──────────────────────────────────────────────────────

    /// Make the observers match a read: close the ones that left (a gone item
    /// each), queue the layout if it changed, resize the ones whose grid
    /// changed, open the new ones (concurrently).
    fn apply(&mut self, read: Shown, now: Instant) -> Flow {
        let view = match read {
            Shown::View(view) => view,
            Shown::Nothing { excluded } => View {
                layout: PaneStreamLayout::default(),
                mirrors: Vec::new(),
                excluded,
            },
            Shown::TabGone => {
                log::info!("herdr pane stream: the watched tab closed, ending the stream");
                return Flow::End;
            }
        };
        let wanted: HashMap<u32, Mirror> =
            view.mirrors.iter().map(|m| (m.pane, m.clone())).collect();

        let leaving: Vec<u32> = self
            .observers
            .iter()
            .filter(|(id, o)| {
                wanted
                    .get(id)
                    .is_none_or(|m| m.terminal_id != o.terminal_id)
            })
            .map(|(id, _)| *id)
            .collect();
        for pane in &leaving {
            self.observers.remove(pane);
            self.outbox
                .push_back(PaneStreamItem::Gone { pane_id: *pane });
        }

        // The excluded pane is part of the key: a move of it re-sends the layout
        // even when the tab itself did not change. It is the pane the view was
        // built with: a move published since the read is not in this layout,
        // and the refresh that move triggers must find the key different.
        let key = (layout_key(&view.layout), view.excluded);
        if self.last_key.as_ref() != Some(&key) {
            self.queue_layout(view.layout);
            self.last_key = Some(key);
        }

        for (pane, mirror) in &wanted {
            if let Some(observer) = self.observers.get_mut(pane)
                && observer.grid != mirror.grid
            {
                log::debug!(
                    "herdr pane stream: pane {pane} grid {:?} -> {:?}, resizing its observer",
                    observer.grid,
                    mirror.grid
                );
                observer.grid = mirror.grid;
                request_seed(observer, now);
            }
        }

        self.cooldown
            .retain(|_, at| now.duration_since(*at) < REOPEN_COOLDOWN);
        let new_mirrors: Vec<Mirror> = view
            .mirrors
            .iter()
            .filter(|m| !self.observers.contains_key(&m.pane))
            .filter(|m| !self.cooldown.contains_key(&m.terminal_id))
            .cloned()
            .collect();
        let mut joining = Vec::with_capacity(new_mirrors.len());
        for mirror in new_mirrors {
            let generation = self.next_generation();
            joining.push((mirror, generation));
        }
        if !joining.is_empty() {
            self.open_observers(joining, now);
        }
        Flow::Continue
    }

    /// Queue a layout, replacing one still queued last (only the newest
    /// matters; a gone item queued before it stays ahead of it).
    fn queue_layout(&mut self, layout: PaneStreamLayout) {
        if let Some(PaneStreamItem::Layout(queued)) = self.outbox.back_mut() {
            *queued = layout;
        } else {
            self.outbox.push_back(PaneStreamItem::Layout(layout));
        }
    }

    /// Open observers for `joining` concurrently: a herdr idle in its event loop
    /// answers a handshake only on its next wake-up (up to about 250 ms), so a
    /// serial open of N panes would cost N of those.
    fn open_observers(&mut self, joining: Vec<(Mirror, u64)>, now: Instant) {
        let started = Instant::now();
        let results: Vec<(Mirror, u64, Result<Conn>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = joining
                .into_iter()
                .map(|(mirror, generation)| {
                    let wire = &self.wire;
                    let protocol = self.protocol;
                    let inbox = self.inbox_tx.clone();
                    let stats = &self.stats;
                    scope.spawn(move || {
                        let conn = open_observer(
                            wire,
                            protocol,
                            &mirror.terminal_id,
                            mirror.grid,
                            generation,
                            inbox,
                            stats,
                        );
                        (mirror, generation, conn)
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        let count = results.len();
        for (mirror, generation, conn) in results {
            match conn {
                Ok(conn) => {
                    self.observers.insert(
                        mirror.pane,
                        Observer {
                            generation,
                            terminal_id: mirror.terminal_id,
                            grid: mirror.grid,
                            conn,
                            awaiting_since: Some(now),
                            held_seed: None,
                            budget: Budget::new(now),
                            suppressed: false,
                            needs_reseed: false,
                        },
                    );
                }
                Err(e) => {
                    log::warn!(
                        "herdr pane stream: could not observe pane {} ({}): {e:#}",
                        mirror.pane,
                        mirror.terminal_id
                    );
                    self.cooldown.insert(mirror.terminal_id, now);
                    self.outbox.push_back(PaneStreamItem::Gone {
                        pane_id: mirror.pane,
                    });
                }
            }
        }
        log::debug!(
            "herdr pane stream: opened {count} observer(s) concurrently in {:?}",
            started.elapsed()
        );
    }

    // ── Inputs ───────────────────────────────────────────────────────────────

    fn handle(&mut self, input: Input, now: Instant) {
        match input {
            Input::Frame {
                generation,
                full,
                width,
                height,
                bytes,
            } => self.on_frame(generation, full, width, height, bytes, now),
            Input::ObserverEnded { generation, reason } => {
                let Some(pane) = self
                    .observers
                    .iter()
                    .find(|(_, o)| o.generation == generation)
                    .map(|(id, _)| *id)
                else {
                    return;
                };
                log::debug!(
                    "herdr pane stream: observer of pane {pane} ended ({})",
                    reason.as_deref().unwrap_or("EOF")
                );
                if let Some(observer) = self.observers.remove(&pane) {
                    self.cooldown.insert(observer.terminal_id.clone(), now);
                }
                self.outbox
                    .push_back(PaneStreamItem::Gone { pane_id: pane });
                self.mark_dirty(now);
            }
            Input::Event => self.mark_dirty(now + EVENT_SETTLE),
            Input::SubscriptionEnded { generation } => {
                if self
                    .subscription
                    .as_ref()
                    .is_some_and(|(g, _)| *g == generation)
                {
                    log::debug!("herdr pane stream: layout subscription ended; polling");
                    self.subscription = None;
                    self.resubscribe_at = Some(now + RETRY_AFTER_FAILURE);
                    self.mark_dirty(now);
                }
            }
            Input::Exclusion => self.mark_dirty(now),
            Input::Cancel => {}
        }
    }

    fn mark_dirty(&mut self, at: Instant) {
        self.dirty_at = Some(self.dirty_at.map_or(at, |d| d.min(at)));
    }

    fn on_frame(
        &mut self,
        generation: u64,
        full: bool,
        width: u16,
        height: u16,
        bytes: Vec<u8>,
        now: Instant,
    ) {
        let outbox_empty = self.outbox.is_empty();
        let Some((&pane, observer)) = self
            .observers
            .iter_mut()
            .find(|(_, o)| o.generation == generation)
        else {
            return;
        };
        if full {
            // herdr renders a full frame at the observer's size: that is the
            // grid these bytes are for.
            observer.awaiting_since = None;
            observer.needs_reseed = false;
            observer.held_seed = Some((
                PaneGrid {
                    cols: u32::from(width),
                    rows: u32::from(height),
                },
                bytes,
            ));
            if outbox_empty {
                send_held_seed(&self.tx, pane, observer);
            }
            return;
        }
        if observer.awaiting_since.is_some() {
            return;
        }
        if let Some((_, held)) = observer.held_seed.as_mut() {
            // Coalesce behind the seed that is still waiting to go.
            if held.len() + bytes.len() > HELD_SEED_CAP {
                observer.held_seed = None;
                observer.needs_reseed = true;
            } else {
                held.extend_from_slice(&bytes);
            }
            return;
        }
        if observer.suppressed || observer.needs_reseed {
            // A seed is due: an increment now would build on a state the
            // client may not have.
            return;
        }
        if !observer.budget.admit(now, bytes.len()) {
            log::debug!("herdr pane stream: pane {pane} is over its byte budget this window");
            observer.suppressed = true;
            return;
        }
        if !outbox_empty {
            // A queued layout must go first; this pane gets a fresh seed after it.
            observer.needs_reseed = true;
            return;
        }
        let render = PaneStreamItem::Render(PaneStreamRender {
            pane_id: pane,
            data: bytes,
            seed: None,
        });
        if let Err(TrySendError::Full(_)) = self.tx.try_send(render) {
            log::debug!("herdr pane stream: channel full; pane {pane} reseeds after this window");
            observer.suppressed = true;
        }
    }

    // ── Upkeep ───────────────────────────────────────────────────────────────

    /// Deliver what is queued, in order: the outbox first, then held seeds;
    /// request the seeds that are due. `End` once the stream is closed.
    fn upkeep(&mut self, now: Instant) -> Flow {
        self.take_reseeds();
        while let Some(item) = self.outbox.pop_front() {
            match self.tx.try_send(item) {
                Ok(()) => {}
                Err(TrySendError::Full(item)) => {
                    self.outbox.push_front(item);
                    break;
                }
                Err(TrySendError::Closed(_)) => return Flow::End,
            }
        }
        let outbox_empty = self.outbox.is_empty();
        for (&pane, observer) in &mut self.observers {
            if outbox_empty && observer.held_seed.is_some() {
                send_held_seed(&self.tx, pane, observer);
            }
            if observer.suppressed && now >= observer.budget.window_end() {
                observer.suppressed = false;
                observer.needs_reseed = true;
            }
            if let Some(since) = observer.awaiting_since
                && now.duration_since(since) >= RESEED_RETRY
            {
                request_seed(observer, now);
            }
            if outbox_empty
                && observer.needs_reseed
                && observer.awaiting_since.is_none()
                && observer.held_seed.is_none()
            {
                observer.needs_reseed = false;
                request_seed(observer, now);
            }
        }
        Flow::Continue
    }

    /// Take the gRPC layer's reseed requests: an observed pane whose next
    /// render is not already a seed (one held, or a full frame asked for) gets
    /// one, and no increment of it goes out before. A pane no longer observed
    /// needs nothing: a new observer starts with a seed.
    fn take_reseeds(&mut self) {
        for pane in self.reseeds.take() {
            let Some(observer) = self.observers.get_mut(&pane) else {
                continue;
            };
            if observer.awaiting_since.is_none() && observer.held_seed.is_none() {
                log::debug!("herdr pane stream: pane {pane} reseeds (a render of it was dropped)");
                observer.needs_reseed = true;
            }
        }
    }

    /// Hand the last item over even into a full channel, for a bounded time.
    fn deliver_final(&mut self) {
        let deadline = Instant::now() + FINAL_DELIVERY;
        while let Some(item) = self.outbox.pop_front() {
            let mut item = item;
            loop {
                match self.tx.try_send(item) {
                    Ok(()) => break,
                    Err(TrySendError::Closed(_)) => return,
                    Err(TrySendError::Full(back)) => {
                        if Instant::now() >= deadline {
                            return;
                        }
                        item = back;
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }
            }
        }
    }

    // ── Loop ─────────────────────────────────────────────────────────────────

    fn run(mut self, first: Shown, inbox: mpsc::Receiver<Input>) {
        let now = Instant::now();
        let mut flow = self.apply(first, now);
        if flow == Flow::Continue {
            flow = self.upkeep(now);
        }
        while flow == Flow::Continue {
            if self.tx.is_closed() {
                break;
            }
            let now = Instant::now();
            let wait = self
                .dirty_at
                .map_or(TICK, |at| at.saturating_duration_since(now).min(TICK));
            match inbox.recv_timeout(wait) {
                Ok(Input::Cancel) => break,
                Ok(input) => self.handle(input, Instant::now()),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            let now = Instant::now();
            if self.dirty_at.is_some_and(|at| now >= at) || now >= self.next_read {
                flow = self.refresh(now);
            }
            if flow == Flow::Continue {
                flow = self.upkeep(now);
            }
        }
        self.deliver_final();
        let observers = self.observers.len();
        // Dropping each `Conn` detaches, shuts the socket and joins its reader.
        self.observers.clear();
        self.subscription = None;
        log::debug!("herdr pane stream: ended, {observers} observer(s) closed");
    }
}

/// Ask herdr for a full frame at the observer's grid: its own `Resize`, which
/// herdr answers with a full frame even when the size is unchanged. Never
/// resizes the pane.
fn request_seed(observer: &mut Observer, now: Instant) {
    let (cols, rows) = wire_size(observer.grid);
    observer.held_seed = None;
    observer.awaiting_since = Some(now);
    let resize = ClientMessage::Resize {
        cols,
        rows,
        cell_width_px: CELL_PX_DISABLED,
        cell_height_px: CELL_PX_DISABLED,
        pixel_mouse: PIXEL_MOUSE_DISABLED,
    };
    if let Err(e) = observer.conn.write(&resize) {
        log::debug!("herdr pane stream: reseed request failed: {e:#}");
    }
}

/// Try to send an observer's held seed; on a full channel it stays held.
fn send_held_seed(
    tx: &tokio::sync::mpsc::Sender<PaneStreamItem>,
    pane: u32,
    observer: &mut Observer,
) {
    let Some((grid, bytes)) = observer.held_seed.take() else {
        return;
    };
    let render = PaneStreamItem::Render(PaneStreamRender {
        pane_id: pane,
        data: bytes,
        seed: Some(grid),
    });
    match tx.try_send(render) {
        Ok(()) => {
            observer.suppressed = false;
        }
        Err(TrySendError::Full(PaneStreamItem::Render(r))) => {
            observer.held_seed = Some((grid, r.data));
        }
        Err(_) => {}
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
