//! The rex **event kernel**: one dedicated control connection that keeps the
//! agent rows of every terminal block current and republishes what changes
//! onto the internal [`EventBus`].
//!
//! ## The connection
//! The kernel connects with an idle bound ([`KernelTuning::idle_timeout`],
//! 200 s: the server pings every 120 s, so a connection that sends no frame
//! at all for that long is dead) and calls `session.attach_all` with
//! `event_scope: "all"`. That scope delivers every session's events, the
//! `block_event`s a terminal's program status arrives in included, for every
//! session on the server, those created later too, so there is no
//! per-session attach and no window in which a new session's events are
//! missed. `session.bootstrap` with every live session in
//! `attach_session_ids`, or `session.attach` per session, would deliver the
//! same events but would also make muxrd a client of every session
//! (`client_connected`, `session.list_clients`, visible to every other
//! client) while gaining nothing: the kernel never opens a data connection
//! and never owns a block, the two things only an attachment allows. The
//! kernel calls no method that changes anything: `session.attach_all`,
//! `session.view` and terminal `program_status` only.
//!
//! ## Inventory
//! After `attach_all`, and after every reconnect, the kernel reads each
//! session's view and the `program_status` of every placed terminal block,
//! [`KernelTuning::inventory_workers`] calls at a time, each under its own
//! deadline, and holds no lock across any of them. A block's **root** record
//! (no `id`) is its agent; child records are ignored, as the tmux watcher
//! ignores sub-records, and a block with no root record has no row. The
//! status mapping is the tmux watcher's own ([`PaneStatus`] fed one
//! [`Report`]), so both backends agree: `working`, `done` and `idle` map
//! through, `blocked` keeps its `kind` in the summary (`permission: …`),
//! `error` is shown as blocked with an `error: …` summary, and an unknown
//! state is idle. The agent kind is `effective_app`, else `app`, else the
//! reporting process's name, else [`FALLBACK_KIND`].
//!
//! Events are applied in `seq` order after the inventory, and only those
//! above the `attach_all` response's `seq` (the spec's combining rule). An
//! event that arrived while the inventory was being read may already be in
//! it; applying it again changes nothing, because a row is written only when
//! its content changes and an event is published only when its status or
//! kind does.
//!
//! The first inventory is the baseline and publishes no status events; a
//! later one (after a reconnect) publishes a synthetic `AgentStatusChanged`
//! per row whose status or kind changed and a `PaneClosed` per row that is
//! gone. Every inventory ends with [`MuxEvent::Resynced`].
//!
//! ## Events
//! - `program_status_changed` for a root record writes the row from the
//!   event's record and publishes `AgentStatusChanged`, scoped to
//!   `(rex, <session uuid>)`, when the status or kind changed. An event that
//!   carries no decodable record, `program_status_removed` that may name the
//!   root, and an `event_dropped` about a block re-read that block's
//!   `program_status` instead.
//! - A row that goes away (its root record was removed, its block closed, its
//!   session destroyed) publishes `PaneClosed` once, for a pane consumers
//!   could hold. `child_exited` changes nothing by itself: the block's
//!   `block_closed` follows when the terminal closes.
//! - `session_view_changed` publishes the advisory [`LayoutChanged`] hint
//!   with the session's uuid as `workspace_id` (the hint carries no scope)
//!   and its active tab as last read (0 when unknown), at most one per
//!   [`KernelTuning::layout_coalesce`] per session: the first of a burst at
//!   once, the rest folded into one at the end of the window.
//! - Unknown events and block events, and other creators' blocks, are
//!   ignored.
//!
//! ## Memory
//! Rows are bounded by live blocks: they leave with their record, block or
//! session, and an inventory replaces them whole. The control client's event
//! channel is bounded in count and bytes and closes the connection on
//! overflow instead of dropping events; the kernel then reconnects and
//! re-reads.
//!
//! ## Reconnecting
//! A lost connection (closed, overflowed, idle past the bound, or a call that
//! reports it gone) clears [`RexAgents::is_live`], so `list_agents` reads
//! `program_status` directly, and the kernel reconnects with capped
//! exponential backoff ([`KernelTuning::backoff_min`] to
//! [`KernelTuning::backoff_max`]), reset once an inventory completes. While
//! the socket file is missing it waits the cap between checks. It never
//! spins, and it stops at the next wake (at most 250 ms) after shutdown.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::cli::BackendKind;
use crate::multiplexer::events::{
    AgentStatusChanged, EventBus, EventScope, LayoutChanged, MuxEvent, PaneClosed,
};
use crate::multiplexer::tmux::agent_state::{AgentRow, AgentState};
use crate::multiplexer::tmux::status::{BlockKind, PaneStatus, Report, ReportState};
use crate::multiplexer::types::{AgentStatus, LayoutSnapshot};

use super::api::{
    self, BlockEvent, BlockedKind, ErrorCode, Event, EventDropped, EventEnvelope, ProgramState,
    ProgramStatus, ProgramStatusChanged, ProgramStatusRemoved, SessionEvent, SessionEventEnvelope,
    SessionList, SessionSummary, SessionView, StatusRecord, method, terminal_event,
};
use super::backend::{RexBackend, bare_of};
use super::control::{ControlClient, EventReceiver, RexError};
use super::layout::{self, TERMINAL_CREATOR};
use super::registry::{BlockRegistry, WindowRegistry};

/// The agent kind of a root record that names no program at all.
pub const FALLBACK_KIND: &str = "agent";
/// The longest the kernel waits before looking at shutdown and the layout
/// hints again.
const TICK: Duration = Duration::from_millis(250);
/// One step of a backoff sleep.
const SLEEP_STEP: Duration = Duration::from_millis(50);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

// ─── Rows ────────────────────────────────────────────────────────────────────

/// How long the last inventory took and what it covered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InventoryStats {
    pub took: Duration,
    pub sessions: usize,
    pub terminals: usize,
    pub agents: usize,
}

/// The rex agent rows the kernel writes and the backend and every attach
/// read, plus whether the kernel is connected and has read them.
#[derive(Debug, Default)]
pub struct RexAgents {
    rows: AgentState,
    live: AtomicBool,
    /// Kept for the live smoke test to report.
    #[cfg(test)]
    last_inventory: Mutex<Option<InventoryStats>>,
}

impl RexAgents {
    pub fn new() -> Self {
        Self::default()
    }

    /// True while the kernel is connected and its rows are current.
    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    fn set_live(&self, live: bool) {
        self.live.store(live, Ordering::Release);
    }

    /// The rows of the session with this bare name, by pane.
    pub fn rows_for_session(&self, bare: &str) -> Vec<(u32, AgentRow)> {
        self.rows.rows_for_session(bare)
    }

    /// Mark each pane of `snapshot` that has a row with its agent. Nothing is
    /// marked while the kernel is not live.
    pub fn stamp(&self, snapshot: &mut LayoutSnapshot) {
        if self.is_live() {
            layout::stamp_agents(snapshot, |pane| self.rows.mark(pane));
        }
    }

    /// What the last completed inventory covered.
    #[cfg(test)]
    pub fn last_inventory(&self) -> Option<InventoryStats> {
        *lock(&self.last_inventory)
    }

    /// Write a row as the kernel would, and go live (tests of the readers).
    #[cfg(test)]
    pub(crate) fn set_row_for_test(&self, pane: u32, row: AgentRow) {
        self.rows.set_pane(pane, row);
        self.set_live(true);
    }
}

/// A terminal's agent as its root status record describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootStatus {
    pub status: AgentStatus,
    pub kind: String,
    pub title: Option<String>,
    pub summary: Option<String>,
}

/// The root record of `records` as an agent, if there is one.
pub fn root_status(records: &[StatusRecord]) -> Option<RootStatus> {
    records.iter().find(|r| r.is_root()).map(status_of)
}

/// One record as an agent, mapped exactly as the tmux watcher maps an OSC
/// 7501 root report (see the module docs).
pub fn status_of(record: &StatusRecord) -> RootStatus {
    let kind = [
        record.effective_app.as_deref(),
        record.app.as_deref(),
        record.owner.as_ref().map(|o| o.name.as_str()),
    ]
    .into_iter()
    .flatten()
    .find(|s| !s.is_empty())
    .unwrap_or(FALLBACK_KIND)
    .to_owned();
    let state = match record.state.effective() {
        ProgramState::Working => ReportState::Working,
        ProgramState::Done => ReportState::Done,
        ProgramState::Blocked => ReportState::Blocked,
        ProgramState::Error => ReportState::Error,
        ProgramState::Idle | ProgramState::Unknown(_) => ReportState::Idle,
    };
    let blocked_kind = record
        .kind
        .as_ref()
        .and_then(BlockedKind::known)
        .map(|k| match k {
            BlockedKind::Permission => BlockKind::Permission,
            BlockedKind::Question => BlockKind::Question,
            // `known` leaves no other arm.
            BlockedKind::Auth | BlockedKind::Unknown(_) => BlockKind::Auth,
        });
    let report = Report::Status {
        state,
        kind: blocked_kind.filter(|_| state == ReportState::Blocked),
        progress: record
            .progress
            .and_then(|p| u8::try_from(p).ok())
            .filter(|p| *p <= 100),
        app: Some(kind.clone()),
        title: record.title.clone().filter(|t| !t.is_empty()),
        msg: record.msg.clone().filter(|m| !m.is_empty()),
        id: None,
    };
    let mut pane = PaneStatus::new();
    pane.apply(&report, Instant::now());
    RootStatus {
        status: pane.status(),
        kind,
        title: pane.title().map(str::to_owned),
        summary: pane.summary().map(str::to_owned),
    }
}

/// The row for `root` in tab `tab_id` (`tab_name`) of session `bare`;
/// `title` falls back to `label` (the block's label).
pub fn agent_row(
    root: &RootStatus,
    bare: &str,
    tab_id: u64,
    tab_name: &str,
    label: Option<&str>,
) -> AgentRow {
    AgentRow {
        status: root.status,
        kind: root.kind.clone(),
        display_kind: Some(root.kind.clone()),
        title: root.title.clone().or_else(|| label.map(str::to_owned)),
        summary: root.summary.clone(),
        tab_id,
        tab_name: tab_name.to_owned(),
        change_seq: 0,
        completion_seq: None,
        last_output: None,
        session: bare.to_owned(),
    }
}

/// The scope of every event the kernel publishes about session `bare`.
fn rex_scope(bare: &str) -> EventScope {
    EventScope::new(BackendKind::Rex, bare)
}

// ─── Spawning ────────────────────────────────────────────────────────────────

/// The kernel's bounds and deadlines; tests shrink them.
#[derive(Debug, Clone, Copy)]
pub struct KernelTuning {
    pub connect_timeout: Duration,
    /// The deadline of each `session.view` and `program_status` call.
    pub call_timeout: Duration,
    /// No frame for this long and the connection is dead.
    pub idle_timeout: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// At most one layout hint per session per this window.
    pub layout_coalesce: Duration,
    /// `program_status` calls in flight at once during an inventory.
    pub inventory_workers: usize,
}

impl Default for KernelTuning {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            call_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(200),
            backoff_min: Duration::from_millis(250),
            backoff_max: Duration::from_secs(10),
            layout_coalesce: Duration::from_millis(100),
            inventory_workers: 4,
        }
    }
}

/// What the kernel shares with the backend.
pub(super) struct KernelParts {
    pub socket: PathBuf,
    pub blocks: Arc<BlockRegistry>,
    pub windows: Arc<WindowRegistry>,
    pub agents: Arc<RexAgents>,
}

/// Start the kernel for `backend` on a thread of its own. It shares the
/// backend's id registries and agent rows, publishes on `bus`, and stops
/// once `shutdown` turns true or its sender is dropped.
pub fn spawn_rex_event_kernel(
    backend: &RexBackend,
    bus: EventBus,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    spawn_with(
        backend.kernel_parts(),
        bus,
        shutdown,
        KernelTuning::default(),
    )
}

fn spawn_with(
    parts: KernelParts,
    bus: EventBus,
    shutdown: watch::Receiver<bool>,
    tuning: KernelTuning,
) -> std::io::Result<JoinHandle<()>> {
    let kernel = Kernel {
        socket: parts.socket,
        blocks: parts.blocks,
        windows: parts.windows,
        agents: parts.agents,
        bus,
        tuning,
        known: HashMap::new(),
        inventories: 0,
    };
    thread::Builder::new()
        .name("rex-event-kernel".into())
        .spawn(move || kernel.run(&shutdown))
}

fn stopped(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

/// Sleep `total`, waking early (and answering false) on shutdown.
fn sleep(total: Duration, shutdown: &watch::Receiver<bool>) -> bool {
    let deadline = Instant::now() + total;
    loop {
        if stopped(shutdown) {
            return false;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return true;
        }
        thread::sleep(left.min(SLEEP_STEP));
    }
}

// ─── The kernel ──────────────────────────────────────────────────────────────

/// What consumers may hold for a pane: the content of the row the kernel
/// wrote for it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Known {
    session: String,
    status: AgentStatus,
    kind: String,
    title: Option<String>,
    summary: Option<String>,
    tab_id: u64,
    tab_name: String,
}

impl Known {
    fn row(&self) -> AgentRow {
        AgentRow {
            status: self.status,
            kind: self.kind.clone(),
            display_kind: Some(self.kind.clone()),
            title: self.title.clone(),
            summary: self.summary.clone(),
            tab_id: self.tab_id,
            tab_name: self.tab_name.clone(),
            change_seq: 0,
            completion_seq: None,
            last_output: None,
            session: self.session.clone(),
        }
    }
}

/// Where a block sits: its tab and label.
#[derive(Debug, Clone)]
struct Place {
    tab_id: u64,
    tab_name: String,
    label: Option<String>,
}

impl Known {
    fn new(bare: &str, root: &RootStatus, place: &Place) -> Self {
        let row = agent_row(
            root,
            bare,
            place.tab_id,
            &place.tab_name,
            place.label.as_deref(),
        );
        Self {
            session: row.session,
            status: row.status,
            kind: row.kind,
            title: row.title,
            summary: row.summary,
            tab_id: row.tab_id,
            tab_name: row.tab_name,
        }
    }
}

/// Whether a stored row is announced on the bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Announce {
    /// The baseline inventory: consumers read it through `list_agents`.
    Never,
    /// A re-observation after a reconnect.
    Synthetic,
    /// A live change.
    Live,
}

/// Why a call did not answer.
enum Fail {
    /// The connection is gone.
    Lost(String),
    /// This call failed; the connection is fine.
    Skip(String),
}

fn fail_of(e: RexError) -> Fail {
    match e {
        RexError::Disconnected(_) | RexError::Connect(_) => Fail::Lost(e.to_string()),
        other => Fail::Skip(other.to_string()),
    }
}

/// A session the connection knows about.
struct Tracked {
    bare: String,
    label: String,
    /// The last view read; `None` once a change made it stale.
    view: Option<SessionView>,
    /// The active tab as of the last view read.
    active_tab: Option<u64>,
}

/// Leading-edge, trailing-edge coalescing of layout hints per session.
#[derive(Debug, Default)]
struct Coalescer {
    last: HashMap<String, Instant>,
    pending: HashMap<String, Instant>,
}

impl Coalescer {
    /// True when a hint for `bare` goes out now; otherwise one is queued for
    /// the end of the window.
    fn hit(&mut self, bare: &str, now: Instant, gap: Duration) -> bool {
        match self.last.get(bare) {
            Some(last) if now.duration_since(*last) < gap => {
                self.pending.entry(bare.to_owned()).or_insert(*last + gap);
                false
            }
            _ => {
                self.last.insert(bare.to_owned(), now);
                true
            }
        }
    }

    /// The queued hints whose window has passed.
    fn due(&mut self, now: Instant) -> Vec<String> {
        let due: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(bare, _)| bare.clone())
            .collect();
        for bare in &due {
            self.pending.remove(bare);
            self.last.insert(bare.clone(), now);
        }
        due
    }

    fn next_due(&self) -> Option<Instant> {
        self.pending.values().min().copied()
    }

    fn forget(&mut self, bare: &str) {
        self.last.remove(bare);
        self.pending.remove(bare);
    }
}

/// One control connection and what the kernel knows through it.
struct Link {
    client: ControlClient,
    events: EventReceiver,
    /// Events up to this `seq` are already in the inventory.
    floor: u64,
    /// By Rex session id.
    sessions: HashMap<String, Tracked>,
    layout: Coalescer,
}

impl Link {
    fn label(&self, session_id: &str) -> Option<String> {
        self.sessions
            .get(session_id)
            .map(|t| t.label.clone())
            .filter(|l| !l.is_empty())
    }

    /// Track `session_id` if it is a session muxr can address.
    fn track(&mut self, session_id: &str, label: &str) -> Option<&mut Tracked> {
        let bare = bare_of(session_id)?.to_owned();
        let tracked = self
            .sessions
            .entry(session_id.to_owned())
            .or_insert_with(|| Tracked {
                bare,
                label: String::new(),
                view: None,
                active_tab: None,
            });
        if !label.is_empty() {
            tracked.label = label.to_owned();
        }
        Some(tracked)
    }
}

/// A terminal block whose status an inventory reads.
struct Job {
    session_id: String,
    bare: String,
    block: String,
    pane: u32,
    place: Place,
}

/// How a connection ended.
enum End {
    Stopped,
    Lost { why: String, inventoried: bool },
}

struct Kernel {
    socket: PathBuf,
    blocks: Arc<BlockRegistry>,
    windows: Arc<WindowRegistry>,
    agents: Arc<RexAgents>,
    bus: EventBus,
    tuning: KernelTuning,
    /// Every row the kernel holds, by pane: what consumers may hold.
    known: HashMap<u32, Known>,
    /// Inventories completed; the first publishes no status events.
    inventories: u64,
}

impl Kernel {
    fn run(mut self, shutdown: &watch::Receiver<bool>) {
        log::info!("rex event kernel: started on {}", self.socket.display());
        let mut backoff = self.tuning.backoff_min;
        let mut missing_logged = false;
        while !stopped(shutdown) {
            if !self.socket.exists() {
                if !missing_logged {
                    log::info!(
                        "rex event kernel: {} is missing; waiting for the server",
                        self.socket.display()
                    );
                    missing_logged = true;
                }
                if !sleep(self.tuning.backoff_max, shutdown) {
                    break;
                }
                continue;
            }
            missing_logged = false;
            match self.connection(shutdown) {
                End::Stopped => break,
                End::Lost { why, inventoried } => {
                    self.agents.set_live(false);
                    if inventoried {
                        backoff = self.tuning.backoff_min;
                    }
                    log::info!("rex event kernel: {why}; reconnecting in {backoff:?}");
                    if !sleep(backoff, shutdown) {
                        break;
                    }
                    backoff = (backoff * 2).min(self.tuning.backoff_max);
                }
            }
        }
        self.agents.set_live(false);
        log::info!("rex event kernel: stopped");
    }

    /// One connection, from connect to its end.
    fn connection(&mut self, shutdown: &watch::Receiver<bool>) -> End {
        let lost = |why: String, inventoried: bool| End::Lost { why, inventoried };
        let (client, events) = match ControlClient::connect_with_events_idle(
            &self.socket,
            self.tuning.connect_timeout,
            self.tuning.idle_timeout,
        ) {
            Ok(pair) => pair,
            Err(e) => return lost(e.to_string(), false),
        };
        let reply = match client.call_reply(
            method::SESSION_ATTACH_ALL,
            json!({ "event_scope": "all" }),
            Instant::now() + self.tuning.call_timeout,
        ) {
            Ok(reply) => reply,
            Err(e) => return lost(format!("session.attach_all: {e}"), false),
        };
        let list: SessionList = match serde_json::from_value(reply.payload) {
            Ok(list) => list,
            Err(e) => return lost(format!("undecodable session.attach_all result: {e}"), false),
        };
        let mut link = Link {
            client,
            events,
            floor: reply.seq,
            sessions: HashMap::new(),
            layout: Coalescer::default(),
        };
        for s in &list.sessions {
            link.track(&s.session_id, &s.label);
        }
        let stats = match self.inventory(&mut link) {
            Ok(stats) => stats,
            Err(why) => return lost(why, false),
        };
        #[cfg(test)]
        {
            *lock(&self.agents.last_inventory) = Some(stats);
        }
        self.agents.set_live(true);
        log::info!(
            "rex event kernel: inventory of {} sessions, {} terminals, {} agents in {:?}",
            stats.sessions,
            stats.terminals,
            stats.agents,
            stats.took
        );

        loop {
            if stopped(shutdown) {
                return End::Stopped;
            }
            let now = Instant::now();
            for bare in link.layout.due(now) {
                self.publish_layout(&link, &bare);
            }
            let wait = link
                .layout
                .next_due()
                .map_or(TICK, |due| due.saturating_duration_since(now).min(TICK));
            match link.events.recv_timeout(wait) {
                Ok(envelope) => {
                    if envelope.seq <= link.floor {
                        continue;
                    }
                    if let Err(why) = self.apply(&mut link, envelope) {
                        return lost(why, true);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    let why = link
                        .client
                        .disconnect_reason()
                        .unwrap_or_else(|| "the event stream ended".to_owned());
                    return lost(format!("connection lost: {why}"), true);
                }
            }
        }
    }

    fn publish(&self, event: MuxEvent) {
        // No receiver is fine: the bus is lossy and consumers re-read.
        let _ = self.bus.send(event);
    }

    fn publish_status(&self, pane: u32, known: &Known, label: Option<String>, synthetic: bool) {
        log::debug!(
            "rex event kernel: pane {pane} of {} is {:?} ({})",
            known.session,
            known.status,
            known.kind
        );
        self.publish(MuxEvent::AgentStatusChanged(AgentStatusChanged {
            scope: rex_scope(&known.session),
            pane,
            // Rex has no spaces; `WatchAgents` matches this against the row's
            // (empty) space id.
            workspace_id: String::new(),
            workspace_name: label,
            status: known.status,
            title: known.title.clone(),
            kind: Some(known.kind.clone()),
            name: None,
            tab: Some(known.tab_id),
            synthetic,
        }));
    }

    fn publish_closed(&self, bare: &str, pane: u32) {
        self.publish(MuxEvent::PaneClosed(PaneClosed {
            scope: rex_scope(bare),
            pane,
        }));
    }

    fn publish_layout(&self, link: &Link, bare: &str) {
        let tab = link
            .sessions
            .values()
            .find(|t| t.bare == bare)
            .and_then(|t| t.active_tab)
            .unwrap_or(0);
        self.publish(MuxEvent::LayoutChanged(LayoutChanged {
            workspace_id: bare.to_owned(),
            tab,
        }));
    }

    /// Write `new` as `pane`'s row when it differs from what is held, and
    /// announce it when its status or kind changed.
    fn store(&mut self, pane: u32, new: Known, announce: Announce, label: Option<String>) {
        let previous = self.known.get(&pane);
        if previous == Some(&new) {
            return;
        }
        let moved = previous.filter(|p| p.session != new.session).cloned();
        let changed = previous.is_none_or(|p| {
            p.session != new.session || p.status != new.status || p.kind != new.kind
        });
        self.agents.rows.set_pane(pane, new.row());
        if announce != Announce::Never {
            if let Some(old) = moved {
                self.publish_closed(&old.session, pane);
            }
            if changed {
                self.publish_status(pane, &new, label, announce == Announce::Synthetic);
            }
        }
        self.known.insert(pane, new);
    }

    /// Drop `pane`'s row, announcing it when consumers could hold it.
    fn forget(&mut self, pane: u32, announce: bool) {
        if let Some(old) = self.known.remove(&pane) {
            self.agents.rows.remove_pane(pane);
            if announce {
                self.publish_closed(&old.session, pane);
            }
        }
    }

    // ── Reads ───────────────────────────────────────────────────────────────

    /// `session.view`; `Ok(None)` when the session is gone.
    fn read_view(&self, link: &Link, session_id: &str) -> Result<Option<SessionView>, Fail> {
        let result = link.client.call_timeout(
            method::SESSION_VIEW,
            api::session_payload(session_id),
            self.tuning.call_timeout,
        );
        match result {
            Ok(value) => serde_json::from_value(value)
                .map(Some)
                .map_err(|e| Fail::Skip(format!("undecodable session.view result: {e}"))),
            Err(e)
                if matches!(
                    e.code(),
                    Some(ErrorCode::SessionNotFound | ErrorCode::NotFound)
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(fail_of(e)),
        }
    }

    /// Read `session_id`'s view into `link` and list its terminal blocks.
    fn refresh_view(&self, link: &mut Link, session_id: &str) -> Result<Option<Vec<Job>>, Fail> {
        let Some(view) = self.read_view(link, session_id)? else {
            return Ok(None);
        };
        let Some(tracked) = link.track(session_id, "") else {
            return Ok(None);
        };
        let bare = tracked.bare.clone();
        let jobs = layout::terminal_places(&view)
            .into_iter()
            .map(|p| Job {
                session_id: session_id.to_owned(),
                bare: bare.clone(),
                block: p.block.to_owned(),
                pane: self.blocks.assign(p.block, session_id),
                place: Place {
                    tab_id: self.windows.assign(p.window, session_id),
                    tab_name: p.window_label.to_owned(),
                    label: p.label.map(str::to_owned),
                },
            })
            .collect();
        tracked.active_tab = view
            .active_window_id
            .as_deref()
            .map(|w| self.windows.assign(w, session_id));
        tracked.view = Some(view);
        Ok(Some(jobs))
    }

    /// Where `block` sits in `session_id`, re-reading a stale view once.
    fn place(
        &self,
        link: &mut Link,
        session_id: &str,
        block: &str,
    ) -> Result<Option<Place>, String> {
        let cached = link
            .sessions
            .get(session_id)
            .and_then(|t| t.view.as_ref())
            .and_then(|view| {
                layout::terminal_places(view)
                    .into_iter()
                    .find(|p| p.block == block)
                    .map(|p| Place {
                        tab_id: self.windows.assign(p.window, session_id),
                        tab_name: p.window_label.to_owned(),
                        label: p.label.map(str::to_owned),
                    })
            });
        if cached.is_some() {
            return Ok(cached);
        }
        match self.refresh_view(link, session_id) {
            Ok(Some(jobs)) => Ok(jobs.into_iter().find(|j| j.block == block).map(|j| j.place)),
            Ok(None) => Ok(None),
            Err(Fail::Lost(why)) => Err(why),
            Err(Fail::Skip(why)) => {
                log::warn!("rex event kernel: reading the view of a session failed: {why}");
                Ok(None)
            }
        }
    }

    // ── Inventory ───────────────────────────────────────────────────────────

    /// Read every session's terminals and replace the rows with what they
    /// report. `Err` means the connection is gone.
    fn inventory(&mut self, link: &mut Link) -> Result<InventoryStats, String> {
        let started = Instant::now();
        let ids: Vec<String> = link.sessions.keys().cloned().collect();
        let mut jobs = Vec::new();
        // Sessions whose view could not be read keep their rows untouched.
        let mut unread: HashSet<String> = HashSet::new();
        for id in ids {
            match self.refresh_view(link, &id) {
                Ok(Some(found)) => jobs.extend(found),
                Ok(None) => {
                    link.sessions.remove(&id);
                }
                Err(Fail::Lost(why)) => return Err(why),
                Err(Fail::Skip(why)) => {
                    log::warn!("rex event kernel: inventory skipped a session: {why}");
                    if let Some(t) = link.sessions.get(&id) {
                        unread.insert(t.bare.clone());
                    }
                }
            }
        }
        let results = read_statuses(
            &link.client,
            &jobs,
            self.tuning.inventory_workers,
            self.tuning.call_timeout,
        );
        let mut desired: HashMap<u32, Known> = HashMap::new();
        let mut kept: HashSet<u32> = HashSet::new();
        for (job, result) in jobs.iter().zip(results) {
            match result {
                Ok(Some(root)) => {
                    desired.insert(job.pane, Known::new(&job.bare, &root, &job.place));
                }
                Ok(None) => {}
                Err(Fail::Lost(why)) => return Err(why),
                Err(Fail::Skip(why)) => {
                    log::warn!("rex event kernel: inventory kept a block's last status: {why}");
                    kept.insert(job.pane);
                }
            }
        }
        for (pane, known) in &self.known {
            if kept.contains(pane) || unread.contains(&known.session) {
                desired.entry(*pane).or_insert_with(|| known.clone());
            }
        }

        let announce = if self.inventories == 0 {
            Announce::Never
        } else {
            Announce::Synthetic
        };
        let gone: Vec<u32> = self
            .known
            .keys()
            .filter(|pane| !desired.contains_key(pane))
            .copied()
            .collect();
        for pane in gone {
            self.forget(pane, announce != Announce::Never);
        }
        let agents = desired.len();
        let mut desired: Vec<(u32, Known)> = desired.into_iter().collect();
        desired.sort_by_key(|(pane, _)| *pane);
        for (pane, known) in desired {
            let label = link
                .sessions
                .values()
                .find(|t| t.bare == known.session)
                .map(|t| t.label.clone())
                .filter(|l| !l.is_empty());
            self.store(pane, known, announce, label);
        }
        self.inventories += 1;
        self.publish(MuxEvent::Resynced);
        Ok(InventoryStats {
            took: started.elapsed(),
            sessions: link.sessions.len(),
            terminals: jobs.len(),
            agents,
        })
    }

    // ── Events ──────────────────────────────────────────────────────────────

    /// Apply one event. `Err` means the connection is gone.
    fn apply(&mut self, link: &mut Link, envelope: EventEnvelope) -> Result<(), String> {
        match envelope.event {
            Event::SessionCreated(created) => self.session_created(link, &created.session),
            Event::SessionDestroyed(gone) => {
                self.session_destroyed(link, &gone.session_id);
                Ok(())
            }
            Event::EventDropped(dropped) => self.event_dropped(link, dropped),
            Event::Session(event) => self.session_event(link, event),
            Event::SessionMoved(_) | Event::Unknown(_) => Ok(()),
        }
    }

    fn session_created(&mut self, link: &mut Link, session: &SessionSummary) -> Result<(), String> {
        if link.track(&session.session_id, &session.label).is_none() {
            return Ok(());
        }
        let jobs = match self.refresh_view(link, &session.session_id) {
            Ok(Some(jobs)) => jobs,
            Ok(None) => return Ok(()),
            Err(Fail::Lost(why)) => return Err(why),
            Err(Fail::Skip(why)) => {
                log::warn!("rex event kernel: reading a new session failed: {why}");
                return Ok(());
            }
        };
        log::debug!(
            "rex event kernel: following new session {} ({} terminals)",
            session.session_id,
            jobs.len()
        );
        let results = read_statuses(
            &link.client,
            &jobs,
            self.tuning.inventory_workers,
            self.tuning.call_timeout,
        );
        let label = link.label(&session.session_id);
        for (job, result) in jobs.iter().zip(results) {
            match result {
                Ok(Some(root)) => {
                    let known = Known::new(&job.bare, &root, &job.place);
                    self.store(job.pane, known, Announce::Live, label.clone());
                }
                Ok(None) => {}
                Err(Fail::Lost(why)) => return Err(why),
                Err(Fail::Skip(why)) => log::warn!("rex event kernel: {why}"),
            }
        }
        Ok(())
    }

    fn session_destroyed(&mut self, link: &mut Link, session_id: &str) {
        let Some(tracked) = link.sessions.remove(session_id) else {
            return;
        };
        link.layout.forget(&tracked.bare);
        let mut panes: Vec<u32> = self
            .known
            .iter()
            .filter(|(_, k)| k.session == tracked.bare)
            .map(|(pane, _)| *pane)
            .collect();
        panes.sort_unstable();
        for pane in panes {
            self.forget(pane, true);
        }
    }

    fn event_dropped(&mut self, link: &mut Link, dropped: EventDropped) -> Result<(), String> {
        let Some(session_id) = dropped.session_id else {
            return Ok(());
        };
        log::debug!(
            "rex event kernel: a {} event was too large and dropped; re-reading",
            dropped.event_type
        );
        match dropped.block_id {
            Some(block) => self.refresh_block(link, &session_id, &block),
            None => {
                self.view_changed(link, &session_id);
                Ok(())
            }
        }
    }

    fn session_event(
        &mut self,
        link: &mut Link,
        event: SessionEventEnvelope,
    ) -> Result<(), String> {
        let session_id = event.session_id;
        if link.track(&session_id, "").is_none() {
            return Ok(());
        }
        match event.event {
            SessionEvent::BlockClosed(block) => {
                if let Some(pane) = self.blocks.pane_of(&block.block_id) {
                    self.forget(pane, true);
                }
                Ok(())
            }
            SessionEvent::BlockEvent(block_event) => {
                self.block_event(link, &session_id, block_event)
            }
            SessionEvent::SessionViewChanged(_) => {
                self.view_changed(link, &session_id);
                Ok(())
            }
            SessionEvent::ActiveWindowChanged(_)
            | SessionEvent::WindowCreated(_)
            | SessionEvent::WindowClosed(_)
            | SessionEvent::WindowLabelChanged(_) => {
                if let Some(t) = link.sessions.get_mut(&session_id) {
                    t.view = None;
                }
                Ok(())
            }
            SessionEvent::SessionLabelChanged(changed) => {
                if let Some(t) = link.sessions.get_mut(&session_id) {
                    t.label = changed.label;
                }
                Ok(())
            }
            SessionEvent::BlockCreated(_)
            | SessionEvent::BlockOwnerChanged(_)
            | SessionEvent::Unknown(_) => Ok(()),
        }
    }

    /// The view went stale: forget it and hint consumers to re-query.
    fn view_changed(&mut self, link: &mut Link, session_id: &str) {
        let Some(tracked) = link.sessions.get_mut(session_id) else {
            return;
        };
        tracked.view = None;
        let bare = tracked.bare.clone();
        if link
            .layout
            .hit(&bare, Instant::now(), self.tuning.layout_coalesce)
        {
            self.publish_layout(link, &bare);
        }
    }

    fn block_event(
        &mut self,
        link: &mut Link,
        session_id: &str,
        event: BlockEvent,
    ) -> Result<(), String> {
        if event
            .creator_name
            .as_deref()
            .is_some_and(|c| c != TERMINAL_CREATOR)
        {
            return Ok(());
        }
        match api::terminal_event_name(&event.name) {
            terminal_event::PROGRAM_STATUS_CHANGED => {
                let changed: Option<ProgramStatusChanged> = decode_payload(event.payload);
                match changed {
                    // A sub-record: one pane shows its root only.
                    Some(changed) if !changed.is_root() => Ok(()),
                    Some(ProgramStatusChanged {
                        record: Some(record),
                        ..
                    }) => {
                        let root = Some(status_of(&record));
                        self.apply_root(link, session_id, &event.block_id, root)
                    }
                    // No record to go by: ask the terminal.
                    _ => self.refresh_block(link, session_id, &event.block_id),
                }
            }
            terminal_event::PROGRAM_STATUS_REMOVED => {
                let removed: Option<ProgramStatusRemoved> = decode_payload(event.payload);
                if removed.is_none_or(|r| r.may_include_root()) {
                    self.refresh_block(link, session_id, &event.block_id)
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }
    }

    /// Re-read `block`'s `program_status` and apply its root.
    fn refresh_block(
        &mut self,
        link: &mut Link,
        session_id: &str,
        block: &str,
    ) -> Result<(), String> {
        match read_status(&link.client, session_id, block, self.tuning.call_timeout) {
            Ok(root) => self.apply_root(link, session_id, block, root),
            Err(Fail::Lost(why)) => Err(why),
            Err(Fail::Skip(why)) => {
                log::warn!("rex event kernel: re-reading a block's status failed: {why}");
                Ok(())
            }
        }
    }

    /// Make `block`'s row match `root` (`None`: no agent).
    fn apply_root(
        &mut self,
        link: &mut Link,
        session_id: &str,
        block: &str,
        root: Option<RootStatus>,
    ) -> Result<(), String> {
        let Some(bare) = bare_of(session_id).map(str::to_owned) else {
            return Ok(());
        };
        let pane = self.blocks.assign(block, session_id);
        let Some(root) = root else {
            self.forget(pane, true);
            return Ok(());
        };
        let Some(place) = self.place(link, session_id, block)? else {
            log::debug!("rex event kernel: a status for a block that is not placed; no row");
            return Ok(());
        };
        let known = Known::new(&bare, &root, &place);
        let label = link.label(session_id);
        self.store(pane, known, Announce::Live, label);
        Ok(())
    }
}

/// A block event's payload as `T`; `None` when absent or undecodable.
fn decode_payload<T: serde::de::DeserializeOwned>(payload: Option<Value>) -> Option<T> {
    payload.and_then(|p| serde_json::from_value(p).ok())
}

/// `program_status` of one block, as its root agent. A refusal (the block is
/// gone, or is not a terminal) is no agent.
fn read_status(
    client: &ControlClient,
    session_id: &str,
    block: &str,
    timeout: Duration,
) -> StatusRead {
    let payload = api::block_call_payload(session_id, block, json!({}));
    match client.call_timeout(method::TERMINAL_PROGRAM_STATUS, payload, timeout) {
        Ok(value) => serde_json::from_value::<ProgramStatus>(value)
            .map(|s| root_status(&s.records))
            .map_err(|e| Fail::Skip(format!("undecodable program_status result: {e}"))),
        Err(RexError::Server {
            code:
                ErrorCode::NotFound
                | ErrorCode::SessionNotFound
                | ErrorCode::MethodNotFound
                | ErrorCode::NotSupported,
            ..
        }) => Ok(None),
        Err(e) => Err(fail_of(e)),
    }
}

/// What one block's status read answered.
type StatusRead = Result<Option<RootStatus>, Fail>;

/// [`read_status`] for every job, `workers` calls at a time, in job order.
fn read_statuses(
    client: &ControlClient,
    jobs: &[Job],
    workers: usize,
    timeout: Duration,
) -> Vec<StatusRead> {
    let next = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<StatusRead>>> = jobs.iter().map(|_| Mutex::new(None)).collect();
    let workers = workers.clamp(1, jobs.len().max(1));
    thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(job) = jobs.get(i) else { break };
                    let result = read_status(client, &job.session_id, &job.block, timeout);
                    let lost = matches!(result, Err(Fail::Lost(_)));
                    *lock(&slots[i]) = Some(result);
                    if lost {
                        break;
                    }
                }
            });
        }
    });
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .unwrap_or_else(PoisonError::into_inner)
                .unwrap_or_else(|| Err(Fail::Lost("the connection was lost".to_owned())))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::mpsc;

    use tokio::sync::broadcast;
    use tungstenite::Message;

    use crate::multiplexer::events::EVENT_BUS_CAPACITY;
    use crate::multiplexer::types::{ActionAck, PaneRef, SplitDirection};
    use crate::multiplexer::{BackendSet, MuxBackend};

    use super::super::backend::REX_ID_PREFIX;
    use super::super::control::tests::{next_json, welcome_json};
    use super::super::ws::tests::{Scratch, accept_ws_stream};

    const A: &str = "0000000a-0000-4000-8000-000000000001";
    const B: &str = "0000000b-0000-4000-8000-000000000002";
    const T: Duration = Duration::from_secs(5);
    /// How long "nothing more is published" is watched for.
    const QUIET: Duration = Duration::from_millis(300);

    fn sid(bare: &str) -> String {
        format!("session:{bare}")
    }

    // ── The fake server ─────────────────────────────────────────────────────

    enum Cmd {
        Event(Value),
        Drop,
    }

    /// What the fake answers with; tests change it while the kernel runs.
    #[derive(Default)]
    struct World {
        /// `(session id, label)`.
        sessions: Vec<(String, String)>,
        views: HashMap<String, Value>,
        /// Block id to its `records`.
        statuses: HashMap<String, Value>,
        /// `(connection, method, payload)`.
        calls: Vec<(usize, String, Value)>,
        /// The connections that called `session.attach_all`.
        subscribers: Vec<mpsc::Sender<Cmd>>,
    }

    impl World {
        fn answer(&self, method: &str, payload: &Value) -> Result<Value, (&'static str, u16)> {
            let session = payload["session_id"].as_str().unwrap_or_default();
            let sessions: Vec<Value> = self
                .sessions
                .iter()
                .map(|(id, label)| json!({"session_id": id, "label": label}))
                .collect();
            let view = || {
                self.views
                    .get(session)
                    .cloned()
                    .ok_or(("session_not_found", 404))
            };
            match method {
                "session.attach_all" | "session.list" => Ok(json!({ "sessions": sessions })),
                "session.view" => view(),
                "session.attach" => Ok(json!({"client_id": "client:c", "view": view()?})),
                "com.superlogical.terminal.program_status" => {
                    let block = payload["block_id"].as_str().unwrap_or_default();
                    Ok(json!({"records": self.statuses.get(block).cloned().unwrap_or(json!([]))}))
                }
                "com.superlogical.terminal.title" => Ok(json!({"title": ""})),
                "com.superlogical.terminal.size" => Ok(json!({"columns": 100, "rows": 30})),
                _ => Ok(json!({})),
            }
        }
    }

    /// A fake rex server: any number of concurrent control connections, each
    /// answering from the shared [`World`]; the connections that called
    /// `session.attach_all` also take [`Cmd`]s.
    struct FakeRex {
        _scratch: Scratch,
        path: PathBuf,
        world: Arc<Mutex<World>>,
        stop: Arc<AtomicBool>,
        handle: Option<JoinHandle<()>>,
    }

    impl FakeRex {
        fn start(world: World) -> Self {
            let scratch = Scratch::new("kernel");
            let path = scratch.sock();
            let listener = UnixListener::bind(&path).unwrap();
            listener.set_nonblocking(true).unwrap();
            let world = Arc::new(Mutex::new(world));
            let stop = Arc::new(AtomicBool::new(false));
            let (w, s) = (Arc::clone(&world), Arc::clone(&stop));
            let handle = thread::spawn(move || {
                let mut conns = Vec::new();
                while !s.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream.set_nonblocking(false).unwrap();
                            let (w, s) = (Arc::clone(&w), Arc::clone(&s));
                            let n = conns.len();
                            conns.push(thread::spawn(move || serve(stream, n, &w, &s)));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(e) => panic!("accept: {e}"),
                    }
                }
                for c in conns {
                    c.join().expect("a fake connection panicked");
                }
            });
            Self {
                _scratch: scratch,
                path,
                world,
                stop,
                handle: Some(handle),
            }
        }

        fn world(&self) -> MutexGuard<'_, World> {
            lock(&self.world)
        }

        /// Send `cmd` to every connection that called `session.attach_all`.
        fn to_kernel(&self, cmd: impl Fn() -> Cmd) {
            self.world().subscribers.retain(|tx| tx.send(cmd()).is_ok());
        }

        fn event(&self, payload: Value) {
            self.to_kernel(|| Cmd::Event(payload.clone()));
        }

        fn methods(&self) -> Vec<String> {
            self.world()
                .calls
                .iter()
                .map(|(_, m, _)| m.clone())
                .collect()
        }

        fn count(&self, method: &str) -> usize {
            self.methods().iter().filter(|m| *m == method).count()
        }
    }

    impl Drop for FakeRex {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take()
                && let Err(e) = h.join()
                && !thread::panicking()
            {
                std::panic::resume_unwind(e);
            }
        }
    }

    fn serve(stream: UnixStream, conn: usize, world: &Mutex<World>, stop: &AtomicBool) {
        let mut ws = accept_ws_stream(stream, "/api/control", "rex.control.v1");
        let hello = next_json(&mut ws);
        assert_eq!(hello["type"], "hello");
        ws.send(Message::text(welcome_json(1 << 20, 31))).unwrap();
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        let mut seq = 0u64;
        let mut cmds: Option<mpsc::Receiver<Cmd>> = None;
        while !stop.load(Ordering::Relaxed) {
            if let Some(rx) = &cmds {
                while let Ok(cmd) = rx.try_recv() {
                    match cmd {
                        Cmd::Event(payload) => {
                            seq += 1;
                            let msg = json!({"type": "event", "seq": seq, "payload": payload});
                            if ws.send(Message::text(msg.to_string())).is_err() {
                                return;
                            }
                        }
                        // Drop the socket without a close frame.
                        Cmd::Drop => return,
                    }
                }
            }
            let text = match ws.read() {
                Ok(Message::Text(t)) => t.to_string(),
                Ok(_) => continue,
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => return,
            };
            let req: Value = serde_json::from_str(&text).unwrap();
            let method = req["method"].as_str().unwrap().to_owned();
            let payload = req.get("payload").cloned().unwrap_or(Value::Null);
            let answer = {
                let mut w = lock(world);
                w.calls.push((conn, method.clone(), payload.clone()));
                if method == "session.attach_all" {
                    let (tx, rx) = mpsc::channel();
                    w.subscribers.push(tx);
                    cmds = Some(rx);
                }
                w.answer(&method, &payload)
            };
            let response = match answer {
                Ok(p) => json!({"type": "response", "id": req["id"], "seq": seq, "payload": p}),
                Err((code, status)) => json!({"type": "response", "id": req["id"], "seq": seq,
                    "error": {"code": code, "message": format!("fake {code}"), "status": status}}),
            };
            if ws.send(Message::text(response.to_string())).is_err() {
                return;
            }
        }
        let _ = ws.close(None);
    }

    // ── Fixtures ────────────────────────────────────────────────────────────

    fn term(block: &str) -> Value {
        json!({"block_id": block, "creator_name": "com.superlogical.terminal",
               "flavor": "com.superlogical.terminal.shell"})
    }

    /// Session A: window w1 ("main", active) holds terminals a1 (focused), a2
    /// and a3 side by side, and an fs block; window w2 holds terminal a4.
    fn view_a() -> Value {
        let leaf = |x: f64, block: &str| json!({"rect": [x, 0, 0.25, 1], "block_id": block});
        let split = |id: &str, x: f64, before: Value, after: Value| {
            json!({"rect": [x, 0, 1.0 - x, 1], "split": {"split_id": id,
                "direction": "horizontal", "ratio": 0.5, "before": before, "after": after}})
        };
        let inner = split(
            "split:3",
            0.5,
            leaf(0.5, "block:a3"),
            leaf(0.75, "block:fs"),
        );
        let middle = split("split:2", 0.25, leaf(0.25, "block:a2"), inner);
        let root = split("split:1", 0.0, leaf(0.0, "block:a1"), middle);
        let fs = json!({"block_id": "block:fs", "label": "files",
                        "creator_name": "com.superlogical.fs"});
        let w1 = json!({"window_id": "window:w1", "label": "main",
            "focused_block_id": "block:a1",
            "layers": [{"layer_id": "layer:t", "kind": "tiled", "bounds": [0, 0, 1, 1],
                "layout": root,
                "blocks": [term("block:a1"), term("block:a2"), term("block:a3"), fs]}]});
        let w2 = json!({"window_id": "window:w2", "label": "logs",
            "focused_block_id": "block:a4",
            "layers": [{"layer_id": "layer:u", "kind": "tiled", "bounds": [0, 0, 1, 1],
                "layout": {"rect": [0, 0, 1, 1], "block_id": "block:a4"},
                "blocks": [term("block:a4")]}]});
        json!({"revision": 3, "session_id": sid(A), "label": "work",
            "active_window_id": "window:w1", "windows": [w1, w2]})
    }

    /// Session B: window wb ("only") holds terminal b1.
    fn view_b() -> Value {
        json!({"revision": 1, "session_id": sid(B), "label": "play",
            "active_window_id": "window:wb",
            "windows": [{"window_id": "window:wb", "label": "only", "focused_block_id": "block:b1",
                "layers": [{"layer_id": "layer:b", "kind": "tiled", "bounds": [0, 0, 1, 1],
                    "layout": {"rect": [0, 0, 1, 1], "block_id": "block:b1"},
                    "blocks": [term("block:b1")]}]}]})
    }

    fn root(state: &str, app: &str) -> Value {
        json!({"state": state, "app": app, "effective_app": app, "updated_at": "t"})
    }

    fn child(id: &str, state: &str) -> Value {
        json!({"id": id, "state": state, "updated_at": "t"})
    }

    /// Session A only; a1 runs claude (working, with a sub-record), a2 has
    /// only a sub-record, a3 and a4 report nothing.
    fn world_a() -> World {
        World {
            sessions: vec![(sid(A), "work".to_owned())],
            views: HashMap::from([(sid(A), view_a())]),
            statuses: HashMap::from([
                (
                    "block:a1".to_owned(),
                    json!([root("working", "claude"), child("build", "blocked")]),
                ),
                ("block:a2".to_owned(), json!([child("lint", "working")])),
            ]),
            ..World::default()
        }
    }

    fn block_event(session: &str, block: &str, creator: &str, name: &str, payload: Value) -> Value {
        json!({"type": "session_event", "payload": {"session_id": sid(session),
            "event": {"type": "block_event", "payload": {"block_id": block,
                "creator_name": creator, "name": name, "payload": payload}}}})
    }

    fn status_changed(session: &str, block: &str, record: Value) -> Value {
        block_event(
            session,
            block,
            TERMINAL_CREATOR,
            "program_status_changed",
            json!({"record": record, "reason": "report"}),
        )
    }

    fn session_event(session: &str, kind: &str, payload: Value) -> Value {
        json!({"type": "session_event", "payload": {"session_id": sid(session),
            "event": {"type": kind, "payload": payload}}})
    }

    // ── The harness ─────────────────────────────────────────────────────────

    fn quick() -> KernelTuning {
        KernelTuning {
            connect_timeout: T,
            call_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(60),
            backoff_min: Duration::from_millis(20),
            backoff_max: Duration::from_millis(200),
            layout_coalesce: Duration::from_millis(100),
            inventory_workers: 3,
        }
    }

    /// A fake, a backend on it, and a running kernel publishing on a bus the
    /// test subscribed to first.
    struct Harness {
        fake: FakeRex,
        backend: RexBackend,
        agents: Arc<RexAgents>,
        rx: broadcast::Receiver<MuxEvent>,
        stop: watch::Sender<bool>,
        kernel: Option<JoinHandle<()>>,
    }

    impl Harness {
        fn start(world: World, tuning: KernelTuning) -> Self {
            let fake = FakeRex::start(world);
            let backend = RexBackend::new(fake.path.clone());
            let parts = backend.kernel_parts();
            let agents = Arc::clone(&parts.agents);
            let (bus, rx) = broadcast::channel(EVENT_BUS_CAPACITY);
            let (stop, stop_rx) = watch::channel(false);
            let kernel = spawn_with(parts, bus, stop_rx, tuning).unwrap();
            let mut h = Self {
                fake,
                backend,
                agents,
                rx,
                stop,
                kernel: Some(kernel),
            };
            wait_until("the kernel goes live", || h.agents.is_live());
            // The baseline inventory publishes its marker and nothing else.
            assert_eq!(h.next(T), Some(MuxEvent::Resynced));
            h
        }

        /// The next event within `within`.
        fn next(&mut self, within: Duration) -> Option<MuxEvent> {
            let deadline = Instant::now() + within;
            loop {
                match self.rx.try_recv() {
                    Ok(event) => return Some(event),
                    Err(broadcast::error::TryRecvError::Empty) => {}
                    Err(e) => panic!("bus: {e}"),
                }
                if Instant::now() >= deadline {
                    return None;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }

        /// Every event published within `within`.
        fn all(&mut self, within: Duration) -> Vec<MuxEvent> {
            let deadline = Instant::now() + within;
            let mut out = Vec::new();
            while let Some(event) = self.next(deadline.saturating_duration_since(Instant::now())) {
                out.push(event);
            }
            out
        }

        fn pane(&self, block: &str) -> u32 {
            self.backend
                .kernel_parts()
                .blocks
                .pane_of(block)
                .expect("block not registered")
        }

        fn tab(&self, window: &str) -> u64 {
            self.backend
                .kernel_parts()
                .windows
                .tab_of(window)
                .expect("window not registered")
        }

        fn rows(&self, bare: &str) -> Vec<(u32, AgentRow)> {
            self.agents.rows_for_session(bare)
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = self.stop.send(true);
            if let Some(k) = self.kernel.take() {
                k.join().expect("kernel panicked");
            }
        }
    }

    fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + T;
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting until {what}");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn status(event: &MuxEvent) -> &AgentStatusChanged {
        match event {
            MuxEvent::AgentStatusChanged(ev) => ev,
            other => panic!("not a status event: {other:?}"),
        }
    }

    // ── Mapping ─────────────────────────────────────────────────────────────

    #[test]
    fn root_records_map_like_the_tmux_watcher() {
        let record = |v: Value| -> StatusRecord { serde_json::from_value(v).unwrap() };
        let r = status_of(&record(json!({"state": "blocked", "kind": "permission",
            "app": "claude", "msg": "Allow edit?"})));
        assert_eq!(r.status, AgentStatus::Blocked);
        assert_eq!(r.kind, "claude");
        assert_eq!(r.summary.as_deref(), Some("permission: Allow edit?"));
        let r = status_of(&record(json!({"state": "error", "msg": "boom",
            "owner": {"pid": 3, "name": "cargo"}})));
        assert_eq!(
            (r.status, r.kind.as_str(), r.summary.as_deref()),
            (AgentStatus::Blocked, "cargo", Some("error: boom"))
        );
        let r = status_of(&record(json!({"state": "working", "app": "a",
            "effective_app": "deploy", "progress": 40, "title": "US East"})));
        assert_eq!(
            (r.status, r.kind.as_str(), r.summary.as_deref()),
            (AgentStatus::Working, "deploy", Some("working 40%"))
        );
        assert_eq!(r.title.as_deref(), Some("US East"));
        let r = status_of(&record(json!({"state": "dreaming"})));
        assert_eq!(
            (r.status, r.kind.as_str()),
            (AgentStatus::Idle, FALLBACK_KIND)
        );
        let r = status_of(&record(
            json!({"state": "done", "app": "x", "kind": "permission"}),
        ));
        assert_eq!((r.status, r.summary), (AgentStatus::Done, None));
        // The kind of a blocked report that is not known is left out.
        let r = status_of(&record(
            json!({"state": "blocked", "kind": "telepathy", "app": "x"}),
        ));
        assert_eq!((r.status, r.summary), (AgentStatus::Blocked, None));
        // Only the root counts.
        assert!(root_status(&[record(child("build", "working"))]).is_none());
        assert!(root_status(&[]).is_none());
    }

    #[test]
    fn layout_hints_coalesce_on_both_edges() {
        let mut c = Coalescer::default();
        let gap = Duration::from_millis(100);
        let t0 = Instant::now();
        assert!(c.hit("a", t0, gap), "the first goes out at once");
        assert!(!c.hit("a", t0 + Duration::from_millis(10), gap));
        assert!(!c.hit("a", t0 + Duration::from_millis(20), gap));
        assert!(c.hit("b", t0, gap), "sessions are independent");
        assert_eq!(c.next_due(), Some(t0 + gap));
        assert!(c.due(t0 + Duration::from_millis(50)).is_empty());
        assert_eq!(c.due(t0 + gap), ["a"]);
        assert!(c.due(t0 + gap * 5).is_empty(), "folded into one");
        c.forget("a");
        assert!(c.hit("a", t0 + gap, gap));
    }

    // ── The kernel against a fake server ───────────────────────────────────

    #[test]
    fn the_inventory_reads_every_terminal_and_publishes_only_its_marker() {
        let mut h = Harness::start(world_a(), quick());
        let rows = h.rows(A);
        assert_eq!(rows.len(), 1, "{rows:?}");
        let (pane, row) = &rows[0];
        assert_eq!(*pane, h.pane("block:a1"));
        assert_eq!(
            (
                row.status,
                row.kind.as_str(),
                row.tab_id,
                row.tab_name.as_str()
            ),
            (AgentStatus::Working, "claude", h.tab("window:w1"), "main")
        );
        assert!(h.all(QUIET).is_empty(), "the baseline publishes no status");

        let calls = h.fake.world().calls.clone();
        let attach = calls
            .iter()
            .find(|(_, m, _)| m == "session.attach_all")
            .unwrap();
        assert_eq!(attach.2, json!({"event_scope": "all"}));
        let read: HashSet<String> = calls
            .iter()
            .filter(|(_, m, _)| m == method::TERMINAL_PROGRAM_STATUS)
            .map(|(_, _, p)| p["block_id"].as_str().unwrap().to_owned())
            .collect();
        let expect: HashSet<String> = ["block:a1", "block:a2", "block:a3", "block:a4"]
            .map(str::to_owned)
            .into();
        assert_eq!(read, expect, "every terminal, and only terminals");
        for (_, m, _) in &calls {
            assert!(
                [
                    "session.attach_all",
                    "session.view",
                    method::TERMINAL_PROGRAM_STATUS
                ]
                .contains(&m.as_str()),
                "the kernel only reads: {m}"
            );
        }
        let stats = h.agents.last_inventory().unwrap();
        assert_eq!((stats.sessions, stats.terminals, stats.agents), (1, 4, 1));
    }

    #[test]
    fn a_blocked_permission_report_publishes_one_scoped_event_and_a_repeat_none() {
        let mut h = Harness::start(world_a(), quick());
        let blocked = json!({"state": "blocked", "kind": "permission", "app": "claude",
                             "msg": "Allow edit?"});
        h.fake.event(status_changed(A, "block:a1", blocked.clone()));
        let event = h.next(T).expect("a status event");
        let ev = status(&event);
        assert_eq!(ev.scope, EventScope::new(BackendKind::Rex, A));
        assert_eq!(ev.pane, h.pane("block:a1"));
        assert_eq!(ev.tab, Some(h.tab("window:w1")));
        assert_eq!(ev.status, AgentStatus::Blocked);
        assert_eq!(ev.kind.as_deref(), Some("claude"));
        assert_eq!(ev.workspace_id, "");
        assert_eq!(ev.workspace_name.as_deref(), Some("work"));
        assert!(!ev.synthetic);
        assert!(h.all(QUIET).is_empty(), "exactly one event");
        assert_eq!(
            h.rows(A)[0].1.summary.as_deref(),
            Some("permission: Allow edit?")
        );

        // The identical report, and one whose status and kind stay the same,
        // publish nothing; the row still takes the new message.
        h.fake.event(status_changed(A, "block:a1", blocked));
        h.fake.event(status_changed(
            A,
            "block:a1",
            json!({"state": "blocked", "kind": "permission", "app": "claude", "msg": "Allow rm?"}),
        ));
        assert!(h.all(QUIET).is_empty(), "no status or kind change");
        assert_eq!(
            h.rows(A)[0].1.summary.as_deref(),
            Some("permission: Allow rm?")
        );

        // A report for a pane with no row yet is a new agent in its own tab.
        h.fake
            .event(status_changed(A, "block:a4", root("working", "codex")));
        let event = h.next(T).expect("a status event");
        let ev = status(&event);
        assert_eq!(
            (ev.pane, ev.tab, ev.status),
            (
                h.pane("block:a4"),
                Some(h.tab("window:w2")),
                AgentStatus::Working
            )
        );
    }

    #[test]
    fn block_closed_publishes_pane_closed_only_for_a_published_pane() {
        let mut h = Harness::start(world_a(), quick());
        h.fake.event(session_event(
            A,
            "block_closed",
            json!({"block_id": "block:a2"}),
        ));
        h.fake.event(session_event(
            A,
            "block_closed",
            json!({"block_id": "block:never-seen"}),
        ));
        assert!(h.all(QUIET).is_empty(), "a2 had no row");
        h.fake.event(session_event(
            A,
            "block_closed",
            json!({"block_id": "block:a1"}),
        ));
        assert_eq!(
            h.next(T),
            Some(MuxEvent::PaneClosed(PaneClosed {
                scope: EventScope::new(BackendKind::Rex, A),
                pane: h.pane("block:a1"),
            }))
        );
        assert!(h.rows(A).is_empty());
        h.fake.event(session_event(
            A,
            "block_closed",
            json!({"block_id": "block:a1"}),
        ));
        // `child_exited` alone closes nothing.
        h.fake.event(block_event(
            A,
            "block:a3",
            TERMINAL_CREATOR,
            "child_exited",
            json!({"exit_code": 0}),
        ));
        assert!(h.all(QUIET).is_empty(), "announced once");
    }

    #[test]
    fn a_removed_root_record_publishes_the_removal() {
        let mut h = Harness::start(world_a(), quick());
        let reads = h.fake.count(method::TERMINAL_PROGRAM_STATUS);
        // A removal of sub-records only is not the agent's.
        h.fake.event(block_event(
            A,
            "block:a1",
            TERMINAL_CREATOR,
            "program_status_removed",
            json!({"ids": ["build"], "reason": "clear"}),
        ));
        assert!(h.all(QUIET).is_empty());
        assert_eq!(h.fake.count(method::TERMINAL_PROGRAM_STATUS), reads);

        h.fake
            .world()
            .statuses
            .insert("block:a1".into(), json!([child("build", "blocked")]));
        h.fake.event(block_event(
            A,
            "block:a1",
            TERMINAL_CREATOR,
            "program_status_removed",
            json!({"ids": [null, "build/x"], "reason": "clear"}),
        ));
        assert_eq!(
            h.next(T),
            Some(MuxEvent::PaneClosed(PaneClosed {
                scope: EventScope::new(BackendKind::Rex, A),
                pane: h.pane("block:a1"),
            }))
        );
        assert!(h.rows(A).is_empty());
        assert_eq!(h.fake.count(method::TERMINAL_PROGRAM_STATUS), reads + 1);
    }

    #[test]
    fn a_status_event_without_a_record_re_reads_the_terminal() {
        let mut h = Harness::start(world_a(), quick());
        h.fake
            .world()
            .statuses
            .insert("block:a3".into(), json!([root("done", "aider")]));
        h.fake.event(block_event(
            A,
            "block:a3",
            TERMINAL_CREATOR,
            "terminal.program_status_changed",
            json!({"reason": "report"}),
        ));
        let event = h.next(T).expect("a status event");
        let ev = status(&event);
        assert_eq!(
            (ev.pane, ev.status, ev.kind.as_deref()),
            (h.pane("block:a3"), AgentStatus::Done, Some("aider"))
        );
    }

    #[test]
    fn view_change_bursts_coalesce() {
        let mut h = Harness::start(world_a(), quick());
        for revision in 4..14 {
            h.fake.event(session_event(
                A,
                "session_view_changed",
                json!({ "revision": revision }),
            ));
        }
        let events = h.all(Duration::from_millis(600));
        let hints: Vec<&MuxEvent> = events
            .iter()
            .filter(|e| matches!(e, MuxEvent::LayoutChanged(l) if l.workspace_id == A))
            .collect();
        assert!(
            (1..=2).contains(&hints.len()),
            "a burst coalesces to at most two hints: {events:?}"
        );
        assert_eq!(hints.len(), events.len(), "nothing else: {events:?}");

        // A later change, past the window, is hinted again.
        h.fake.event(session_event(
            A,
            "session_view_changed",
            json!({"revision": 20}),
        ));
        assert!(matches!(h.next(T), Some(MuxEvent::LayoutChanged(l)) if l.workspace_id == A));
    }

    #[test]
    fn a_reconnect_rereads_publishes_what_changed_and_ends_with_resynced() {
        let mut world = world_a();
        world
            .statuses
            .insert("block:a2".into(), json!([root("working", "codex")]));
        world
            .statuses
            .insert("block:a3".into(), json!([root("idle", "aider")]));
        let mut h = Harness::start(world, quick());
        assert_eq!(h.rows(A).len(), 3);
        {
            let mut w = h.fake.world();
            w.statuses
                .insert("block:a1".into(), json!([root("blocked", "claude")]));
            w.statuses.remove("block:a3");
        }
        h.fake.to_kernel(|| Cmd::Drop);
        let mut events = Vec::new();
        while let Some(event) = h.next(T) {
            let last = event == MuxEvent::Resynced;
            events.push(event);
            if last {
                break;
            }
        }
        assert_eq!(h.fake.count("session.attach_all"), 2);
        assert_eq!(events.last(), Some(&MuxEvent::Resynced), "{events:?}");
        assert_eq!(
            events.len(),
            3,
            "a1 changed, a3 gone, a2 unchanged: {events:?}"
        );
        assert!(events.contains(&MuxEvent::PaneClosed(PaneClosed {
            scope: EventScope::new(BackendKind::Rex, A),
            pane: h.pane("block:a3"),
        })));
        let changed = events
            .iter()
            .find_map(|e| match e {
                MuxEvent::AgentStatusChanged(ev) => Some(ev),
                _ => None,
            })
            .expect("a1's change");
        assert_eq!(
            (changed.pane, changed.status, changed.synthetic),
            (h.pane("block:a1"), AgentStatus::Blocked, true)
        );
        assert!(h.agents.is_live());
        assert_eq!(h.rows(A).len(), 2);
    }

    #[test]
    fn a_silent_connection_is_replaced_after_the_idle_bound() {
        let tuning = KernelTuning {
            idle_timeout: Duration::from_millis(300),
            ..quick()
        };
        let mut h = Harness::start(world_a(), tuning);
        // The fake never pings: the kernel gives up on it and re-reads.
        assert_eq!(h.next(T), Some(MuxEvent::Resynced));
        assert!(h.fake.count("session.attach_all") >= 2);
    }

    #[test]
    fn a_new_session_is_followed_and_its_events_flow() {
        let mut h = Harness::start(world_a(), quick());
        {
            let mut w = h.fake.world();
            w.sessions.push((sid(B), "play".into()));
            w.views.insert(sid(B), view_b());
        }
        h.fake.event(json!({"type": "session_created", "payload":
            {"session": {"session_id": sid(B), "label": "play"}}}));
        h.fake
            .event(status_changed(B, "block:b1", root("working", "codex")));
        let event = h.next(T).expect("a status event");
        let ev = status(&event);
        assert_eq!(ev.scope, EventScope::new(BackendKind::Rex, B));
        assert_eq!(
            (ev.pane, ev.tab, ev.workspace_name.as_deref()),
            (h.pane("block:b1"), Some(h.tab("window:wb")), Some("play"))
        );
        assert_eq!(h.rows(B).len(), 1);
        assert_eq!(
            h.fake.count("session.attach"),
            0,
            "the kernel never attaches"
        );

        // Destroying the session closes its agents.
        h.fake
            .event(json!({"type": "session_destroyed", "payload": {"session_id": sid(B)}}));
        assert_eq!(
            h.next(T),
            Some(MuxEvent::PaneClosed(PaneClosed {
                scope: EventScope::new(BackendKind::Rex, B),
                pane: h.pane("block:b1"),
            }))
        );
        assert!(h.rows(B).is_empty());
    }

    #[test]
    fn unknown_events_and_foreign_blocks_are_ignored() {
        let mut h = Harness::start(world_a(), quick());
        let reads = h.fake.count(method::TERMINAL_PROGRAM_STATUS);
        h.fake
            .event(json!({"type": "from_the_future", "payload": {"x": 1}}));
        h.fake
            .event(session_event(A, "brand_new_session_event", json!({"y": 2})));
        h.fake.event(block_event(
            A,
            "block:a1",
            TERMINAL_CREATOR,
            "bell",
            json!(null),
        ));
        h.fake.event(block_event(
            A,
            "block:fs",
            "com.superlogical.fs",
            "program_status_changed",
            json!({"record": root("blocked", "fs")}),
        ));
        h.fake.event(block_event(
            A,
            "block:a1",
            TERMINAL_CREATOR,
            "program_status_changed",
            json!({"id": "build", "record": child("build", "error")}),
        ));
        h.fake
            .event(json!({"type": "session_moved", "payload": {"session_id": sid(A)}}));
        assert!(h.all(QUIET).is_empty());
        assert_eq!(h.fake.count(method::TERMINAL_PROGRAM_STATUS), reads);
        assert!(h.agents.is_live());
        // The kernel is still reading.
        h.fake
            .event(status_changed(A, "block:a1", root("done", "claude")));
        assert_eq!(status(&h.next(T).unwrap()).status, AgentStatus::Done);
    }

    #[test]
    fn list_agents_matches_the_rows_and_query_layout_marks_the_pane() {
        let h = Harness::start(world_a(), quick());
        let a1 = h.pane("block:a1");
        let agents = h.backend.list_agents(A).unwrap();
        assert_eq!(agents.len(), 1, "{agents:?}");
        let agent = &agents[0];
        let (_, row) = &h.rows(A)[0];
        assert_eq!(agent.pane, a1);
        assert_eq!(agent.tab_id, h.tab("window:w1"));
        assert_eq!(agent.tab_name, "main");
        assert_eq!(
            (agent.kind.as_str(), agent.status),
            ("claude", AgentStatus::Working)
        );
        assert_eq!(agent.display_kind.as_deref(), Some("claude"));
        assert!(agent.focused);
        assert_eq!(agent.change_seq, row.change_seq);
        assert!(agent.space_id.is_empty() && agent.space_name.is_empty());

        let snap = h.backend.query_layout(A).unwrap();
        let panes: Vec<_> = snap.tabs.iter().flat_map(|t| &t.panes).collect();
        for pane in panes {
            if pane.id == a1 {
                let mark = pane.agent.as_ref().expect("a1 is marked");
                assert_eq!(
                    (mark.kind.as_str(), mark.status),
                    ("claude", AgentStatus::Working)
                );
            } else {
                assert!(pane.agent.is_none(), "{pane:?}");
            }
        }
        assert!(h.backend.supports_agents());
    }

    #[test]
    fn without_the_kernel_list_agents_reads_program_status_directly() {
        let fake = FakeRex::start(world_a());
        let backend = RexBackend::new(fake.path.clone());
        let agents = backend.list_agents(A).unwrap();
        assert_eq!(agents.len(), 1, "{agents:?}");
        assert_eq!(
            (
                agents[0].kind.as_str(),
                agents[0].status,
                agents[0].tab_name.as_str()
            ),
            ("claude", AgentStatus::Working, "main")
        );
        assert_eq!(fake.count(method::TERMINAL_PROGRAM_STATUS), 4);
        let snap = backend.query_layout(A).unwrap();
        assert!(
            snap.tabs
                .iter()
                .flat_map(|t| &t.panes)
                .all(|p| p.agent.is_none()),
            "marks come from the kernel's rows only"
        );
        assert!(
            backend.list_agents("work").is_err(),
            "a label is no session"
        );
    }

    #[tokio::test]
    async fn with_rex_served_the_capabilities_include_agents_and_the_stream() {
        use crate::proto::muxr_server::Muxr as _;
        let scratch = Scratch::new("caps");
        let backend: Arc<dyn MuxBackend> = Arc::new(RexBackend::new(scratch.sock()));
        let (bus, _rx) = broadcast::channel(EVENT_BUS_CAPACITY);
        let service =
            crate::grpc::MuxrService::with_backends(BackendSet::single(BackendKind::Rex, backend))
                .with_event_bus(Some(bus));
        let caps = service
            .get_version(tonic::Request::new(crate::proto::Empty {}))
            .await
            .unwrap()
            .into_inner()
            .capabilities;
        for capability in ["agents", "agents-stream"] {
            assert!(
                caps.iter().any(|c| c == capability),
                "{capability}: {caps:?}"
            );
        }
    }

    #[test]
    fn the_kernel_stops_on_shutdown_while_the_socket_is_missing() {
        let scratch = Scratch::new("absent");
        let backend = RexBackend::new(scratch.sock());
        let (bus, _rx) = broadcast::channel(EVENT_BUS_CAPACITY);
        let (stop, stop_rx) = watch::channel(false);
        let kernel = spawn_with(backend.kernel_parts(), bus, stop_rx, quick()).unwrap();
        thread::sleep(Duration::from_millis(100));
        let started = Instant::now();
        stop.send(true).unwrap();
        kernel.join().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!backend.kernel_parts().agents.is_live());
    }

    // ─── Live smoke ──────────────────────────────────────────────────────────

    /// Kills the smoke session when dropped, so a failed assertion leaks
    /// nothing.
    struct KillOnDrop<'a> {
        backend: &'a RexBackend,
        bare: Option<String>,
    }

    impl Drop for KillOnDrop<'_> {
        fn drop(&mut self) {
            if let Some(bare) = self.bare.take() {
                println!(
                    "cleanup kill_session: {:?}",
                    self.backend.kill_session(&bare)
                );
            }
        }
    }

    /// A shell command line printing one OSC 7501 report with `pairs`.
    fn osc7501(pairs: &str) -> Vec<u8> {
        format!("printf '\\033]7501;{pairs}\\033\\\\'\n").into_bytes()
    }

    /// Run against a live Rex server:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_events_smoke -- --ignored --nocapture`
    ///
    /// Creates its own session (label `muxr-smoke`) after the kernel started,
    /// touches no other session, and destroys it at the end, also when an
    /// assertion fails.
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_events_smoke() {
        let backend = RexBackend::from_env()
            .expect("MUXRD_REX_SOCKET must name a reachable rex socket that passes the check");
        let (bus, mut rx) = broadcast::channel(EVENT_BUS_CAPACITY);
        let (stop, stop_rx) = watch::channel(false);
        let started = Instant::now();
        let kernel = backend.spawn_event_kernel(bus, stop_rx).unwrap();
        let agents = backend.kernel_parts().agents;
        let deadline = Instant::now() + Duration::from_secs(60);
        while !agents.is_live() {
            assert!(Instant::now() < deadline, "the kernel never went live");
            thread::sleep(Duration::from_millis(10));
        }
        let stats = agents.last_inventory().unwrap();
        println!(
            "(f) initial inventory: {:?} (kernel live after {:?}), {} sessions, {} terminal blocks, {} agents",
            stats.took,
            started.elapsed(),
            stats.sessions,
            stats.terminals,
            stats.agents
        );

        // Events of this session only; the rig's others are left alone.
        let mut wait_for = |what: &str, within: Duration, pred: &dyn Fn(&MuxEvent) -> bool| {
            let deadline = Instant::now() + within;
            loop {
                match rx.try_recv() {
                    Ok(event) if pred(&event) => return Some(event),
                    Ok(_) => continue,
                    Err(broadcast::error::TryRecvError::Empty) => {}
                    Err(e) => panic!("bus: {e}"),
                }
                if Instant::now() >= deadline {
                    println!("{what}: nothing within {within:?}");
                    return None;
                }
                thread::sleep(Duration::from_millis(10));
            }
        };
        let step = |name: &str, ack: anyhow::Result<ActionAck>| -> ActionAck {
            let ack = ack.unwrap_or_else(|e| panic!("{name}: {e:#}"));
            println!("{name}: {ack:?}");
            assert!(ack.ok, "{name} failed: {:?}", ack.error);
            ack
        };

        let created = step("create_session", backend.create_session("muxr-smoke", None));
        let bare = created
            .info
            .as_deref()
            .and_then(|id| id.strip_prefix(REX_ID_PREFIX))
            .expect("info is rex:<uuid>")
            .to_owned();
        let _guard = KillOnDrop {
            backend: &backend,
            bare: Some(bare.clone()),
        };
        let scope = EventScope::new(BackendKind::Rex, bare.clone());
        let snap = backend.query_layout(&bare).unwrap();
        let first = PaneRef::terminal(snap.tabs[0].panes[0].id);
        // Give the new shell a moment to start reading its input.
        thread::sleep(Duration::from_millis(500));

        let ours = |pane: u32, status: AgentStatus| {
            let scope = scope.clone();
            move |e: &MuxEvent| {
                matches!(e, MuxEvent::AgentStatusChanged(ev)
                    if ev.scope == scope && ev.pane == pane && ev.status == status)
            }
        };
        let any_status_here = {
            let scope = scope.clone();
            move |e: &MuxEvent| matches!(e, MuxEvent::AgentStatusChanged(ev) if ev.scope == scope)
        };

        // (a) working
        step(
            "(a) report working",
            backend.write_to_pane(&bare, first, osc7501("state=working:app=muxr-smoke-agent")),
        );
        let event = wait_for(
            "(a)",
            Duration::from_secs(10),
            &ours(first.id, AgentStatus::Working),
        )
        .expect("(a) a working event for the pane");
        println!("(a) event: {event:?}");
        assert_eq!(status(&event).kind.as_deref(), Some("muxr-smoke-agent"));
        let listed = backend.list_agents(&bare).unwrap();
        println!("(a) list_agents: {listed:?}");
        assert_eq!(listed.len(), 1);
        assert_eq!(
            (listed[0].pane, listed[0].status, listed[0].kind.as_str()),
            (first.id, AgentStatus::Working, "muxr-smoke-agent")
        );
        let snap = backend.query_layout(&bare).unwrap();
        let mark = snap
            .tabs
            .iter()
            .flat_map(|t| &t.panes)
            .find(|p| p.id == first.id)
            .and_then(|p| p.agent.clone());
        println!("(a) query_layout mark: {mark:?}");
        assert_eq!(mark.map(|m| m.status), Some(AgentStatus::Working));

        // (b) blocked/permission, then the identical report again
        let blocked = osc7501("state=blocked:kind=permission:app=muxr-smoke-agent");
        step(
            "(b) report blocked",
            backend.write_to_pane(&bare, first, blocked.clone()),
        );
        let event = wait_for(
            "(b)",
            Duration::from_secs(10),
            &ours(first.id, AgentStatus::Blocked),
        )
        .expect("(b) a blocked event");
        println!("(b) event: {event:?}");
        step(
            "(b) repeat blocked",
            backend.write_to_pane(&bare, first, blocked),
        );
        let repeat = wait_for("(b) repeat", Duration::from_secs(1), &any_status_here);
        println!("(b) after the repeat: {repeat:?}");
        assert!(repeat.is_none(), "an identical report publishes nothing");
        let listed = backend.list_agents(&bare).unwrap();
        println!("(b) list_agents: {listed:?}");
        assert_eq!(listed[0].summary.as_deref(), Some("permission"));

        // (c) clear
        step(
            "(c) report clear",
            backend.write_to_pane(&bare, first, osc7501("state=clear")),
        );
        let closed = {
            let scope = scope.clone();
            move |pane: u32| {
                let scope = scope.clone();
                move |e: &MuxEvent| matches!(e, MuxEvent::PaneClosed(c) if c.scope == scope && c.pane == pane)
            }
        };
        let event =
            wait_for("(c)", Duration::from_secs(10), &closed(first.id)).expect("(c) the removal");
        println!("(c) event: {event:?}");
        let listed = backend.list_agents(&bare).unwrap();
        println!("(c) list_agents: {listed:?}");
        assert!(listed.is_empty());

        // (d) a new pane hints a layout change for this session
        let ack = step(
            "(d) new_pane",
            backend.new_pane(&bare, false, None, Some(SplitDirection::Right)),
        );
        let hint = {
            let bare = bare.clone();
            move |e: &MuxEvent| matches!(e, MuxEvent::LayoutChanged(l) if l.workspace_id == bare)
        };
        let event = wait_for("(d)", Duration::from_secs(10), &hint).expect("(d) a layout hint");
        println!("(d) event: {event:?}");
        let second: u32 = ack
            .info
            .as_deref()
            .and_then(|i| i.strip_prefix("terminal_"))
            .and_then(|i| i.parse().ok())
            .expect("new_pane info is terminal_<id>");
        let second = PaneRef::terminal(second);
        thread::sleep(Duration::from_millis(500));

        // (e) a status in the new pane, then close it
        step(
            "(e) report working in the new pane",
            backend.write_to_pane(&bare, second, osc7501("state=working:app=muxr-smoke-agent")),
        );
        let event = wait_for(
            "(e)",
            Duration::from_secs(10),
            &ours(second.id, AgentStatus::Working),
        )
        .expect("(e) a working event for the new pane");
        println!("(e) event: {event:?}");
        step("(e) close_pane", backend.close_pane(&bare, second));
        let event = wait_for("(e) close", Duration::from_secs(10), &closed(second.id))
            .expect("(e) PaneClosed for the closed pane");
        println!("(e) event: {event:?}");

        drop(_guard);
        stop.send(true).unwrap();
        kernel.join().unwrap();
        println!("live_events_smoke: every step passed");
    }
}
