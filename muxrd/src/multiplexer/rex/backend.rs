//! [`RexBackend`]: the [`MuxBackend`] control surface over one shared Rex
//! control connection. It lists, creates and mutates sessions, windows and
//! blocks, answers layout and the agent inventory, and opens attaches through
//! [`relay`](super::relay), each on a control connection of its own. The
//! agent rows are the event kernel's ([`super::subscribe`]), which the backend
//! starts with [`RexBackend::spawn_event_kernel`].
//!
//! ## Sessions
//! A muxr session is a Rex session. Its bare name is the session's uuid (the
//! id without `session:`), so the canonical muxr id is `rex:<uuid>`; the
//! label is display-only and may repeat (Rex allows duplicate labels). A
//! bare name must be the uuid of a live session: a label or a malformed uuid
//! is refused with [`UNKNOWN_SESSION_MSG`] (an [`UnknownSession`] in the
//! error chain) before any call, and an unknown uuid when Rex answers the
//! call naming it with `session_not_found`, which it does without changing
//! anything. Each `session.list`, and the session list `session.attach_all`
//! answers, refreshes a label cache that [`RexBackend::display_name`] reads.
//!
//! ## The connection
//! One [`ControlClient`] serves every call, connected on construction and
//! re-established lazily by the next call after it drops. A connection must
//! be attached before it may name a session, and this one never joins any:
//! right after the welcome, and again on every new connection, it calls
//! `session.attach_all` once, which lets it call methods on every session,
//! those created later included, without becoming one of their clients (it
//! raises no `client_joined` and is not in `session.list_clients`). Its
//! `event_scope` is `session`, the narrower of the two: no `block_event` and
//! no client events. The connection has no event sink, so whatever it does
//! receive is parsed and dropped. Only an attach's own connection
//! ([`super::relay`]) joins a session, because `data.connect` and block
//! ownership need that.
//!
//! ## Ids
//! Panes and tabs are numbered by the [`BlockRegistry`] and
//! [`WindowRegistry`], which also record the session each block and window
//! was seen in. Rex ids are server-wide, so a pane or tab id is checked
//! against the session the request names before Rex is called; an id from
//! another session is refused without a call.
//!
//! ## Agents
//! `list_agents` joins the kernel's rows with the session's current view: the
//! pane and tab ids, the tab name, the focus and the titles come from the
//! view, the status, kind and summary from the row; a row whose block is no
//! longer placed is left out. While the kernel is not live (not started, or
//! reconnecting) it reads every placed terminal's `program_status` itself.
//! `query_layout` marks a pane's `agent` from the kernel's rows only.
//!
//! ## Errors
//! A Rex refusal (any server error code, such as `conflict` or `not_found`)
//! and a request over the message limit are a failed [`ActionAck`]; `Err` is
//! for a lost connection, a timeout, an undecodable answer, and an unknown
//! session (`session_not_found` included). Client-supplied labels and text
//! travel as JSON strings, never interpolated.
//!
//! | method | rex call |
//! |---|---|
//! | (every new connection) | `session.attach_all`, `event_scope: "session"` |
//! | `list_sessions` | `session.list` |
//! | `create_session` | `session.create` (one shell window; ack `info` = `rex:<uuid>`) |
//! | `kill_session` / `rename_session` | `session.destroy` / `session.set_label` |
//! | `focus_pane` / `close_pane` / `rename_pane` | `session.focus_block` / `block.close` / `session.set_block_label` |
//! | `new_pane` | `session.new_split` (tiled) / `session.new_layer` (floating); `info` = `terminal_<id>` |
//! | `toggle_pane_floating` | `session.float_block` / `session.move_block` |
//! | `toggle_pane_fullscreen` | `session.zoom_block` |
//! | `resize_pane` | `session.resize_pane`, ratio moved by 0.05 |
//! | `write_to_pane` | `com.superlogical.terminal.write` (UTF-8 only) |
//! | `pane_text` | `com.superlogical.terminal.format` (`text`) + `blob_read` from the tail, `terminal.size` |
//! | `scroll_pane` | failed ack: scrollback is the client's |
//! | `new_tab` / `close_tab` / `go_to_tab` / `rename_tab` | `session.new_window` / `close_window` / `focus_window` / `set_window_label` |
//! | `query_layout` | `session.view`, at the focused terminal's size |
//! | `list_agents` | kernel rows + `session.view` (fallback: terminal `program_status` per block) |
//! | `backend_version` | `server.version` |
//! | `open_attach` / `open_attach_with_resume` | one block per attach: [`super::relay`] |
//! | `watch_panes` | one control connection per stream, a read-only data connection per mirrored block: [`super::panes`] |

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{Result, anyhow};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::multiplexer::events::EventBus;
use crate::multiplexer::types::{
    ActionAck, AgentSnapshot, LayoutSnapshot, PaneFullscreenContext, PaneRef, PaneStream,
    PaneStreamError, PaneStreamRequest, PaneTextRead, PaneTextSnapshot, ResizeDir, ResizeKind,
    ResumeTarget, ScrollDir, SplitDirection, UnknownSession, sort_agents,
};
use crate::multiplexer::{DualHandle, MuxBackend};

use super::api::{
    self, BlobReadResult, CreateSessionResult, CreatedWindow, ErrorCode, FormatResult,
    NewLayerResult, NewSplitResult, ProgramStatus, SHELL_FLAVOR, ServerVersion, SessionList,
    SessionView, TerminalSize, TerminalTitle, method,
};
use super::control::{ControlClient, DEFAULT_CALL_TIMEOUT, DEFAULT_CONNECT_TIMEOUT, RexError};
use super::layout::{self, DEFAULT_GRID, Grid};
use super::panes::{self, PaneStreamParams, StreamTuning};
use super::paths::RexSocket;
use super::registry::{BlockRegistry, WindowRegistry};
use super::relay::{self, AttachParams, Tuning};
use super::subscribe::{self, KernelParts, RexAgents, RootStatus};

/// The prefix of a canonical muxr id for a Rex session: `rex:<uuid>`.
pub const REX_ID_PREFIX: &str = "rex:";
/// The prefix of a Rex session id.
const SESSION_PREFIX: &str = "session:";
/// The error for a session name that is not the uuid of a live session.
pub const UNKNOWN_SESSION_MSG: &str = "unknown rex session, re-list";
/// Where a new or floated floating layer sits: centred, 80% of the window.
pub const FLOAT_BOUNDS: [f64; 4] = [0.1, 0.1, 0.8, 0.8];
/// The `event_scope` the shared connection's `session.attach_all` asks for:
/// `session` leaves out every `block_event` and client event, which `all`
/// adds (see the module docs).
const SHARED_EVENT_SCOPE: &str = "session";
/// The end of a terminal's text output a pane-text read keeps: room for the
/// wire's 200 lines of 512 bytes.
const PANE_TEXT_TAIL_BYTES: usize = 128 * 1024;
/// The most `blob_read` pages one pane-text read makes.
const PANE_TEXT_MAX_PAGES: usize = 16;

// ─── Failures ────────────────────────────────────────────────────────────────

/// Why an operation stopped: a refusal becomes a failed ack, anything else an
/// `Err`.
enum Fail {
    Refused(String),
    Fatal(anyhow::Error),
}

type Op<T> = std::result::Result<T, Fail>;

fn refused(msg: impl Into<String>) -> Fail {
    Fail::Refused(msg.into())
}

fn unknown_session(bare: &str) -> anyhow::Error {
    anyhow::Error::new(UnknownSession::new(bare)).context(UNKNOWN_SESSION_MSG)
}

/// Classify a call's error. `bare` names the session the call was about.
fn classify(e: RexError, bare: Option<&str>) -> Fail {
    if let (Some(bare), Some(ErrorCode::SessionNotFound)) = (bare, e.code()) {
        return Fail::Fatal(unknown_session(bare));
    }
    match e {
        RexError::Server { .. } | RexError::TooLarge { .. } => Fail::Refused(e.to_string()),
        other => Fail::Fatal(anyhow::Error::new(other)),
    }
}

fn decode<T: DeserializeOwned>(value: Value, what: &str) -> Op<T> {
    serde_json::from_value(value).map_err(|e| {
        Fail::Fatal(anyhow::Error::new(RexError::Protocol(format!(
            "undecodable {what} result: {e}"
        ))))
    })
}

fn ok_ack(info: Option<String>) -> ActionAck {
    ActionAck {
        ok: true,
        error: None,
        info,
    }
}

fn failed_ack(error: String) -> ActionAck {
    ActionAck {
        ok: false,
        error: Some(error),
        info: None,
    }
}

/// An operation's result as the trait answers it.
fn into_ack(op: &str, result: Op<ActionAck>) -> Result<ActionAck> {
    match result {
        Ok(ack) => Ok(ack),
        Err(Fail::Refused(why)) => Ok(failed_ack(format!("{op}: {why}"))),
        Err(Fail::Fatal(e)) => Err(e),
    }
}

/// A read's result: a refusal is an error too.
fn into_result<T>(result: Op<T>) -> Result<T> {
    match result {
        Ok(v) => Ok(v),
        Err(Fail::Refused(why)) => Err(anyhow!(why)),
        Err(Fail::Fatal(e)) => Err(e),
    }
}

/// The uuid a bare session name must be: 8-4-4-4-12 hex digits.
fn is_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// The bare name of a Rex session id, if muxr can address it.
pub(super) fn bare_of(session_id: &str) -> Option<&str> {
    session_id
        .strip_prefix(SESSION_PREFIX)
        .filter(|bare| is_uuid(bare))
}

/// The Rex session id for a bare name, if it is a uuid.
fn session_id_of(bare: &str) -> Op<String> {
    if is_uuid(bare) {
        Ok(format!("{SESSION_PREFIX}{bare}"))
    } else {
        Err(Fail::Fatal(unknown_session(bare)))
    }
}

fn shell_block(label: Option<String>) -> Value {
    let mut block = json!({ "flavor": SHELL_FLAVOR });
    if let Some(label) = label.filter(|l| !l.is_empty()) {
        block["label"] = Value::String(label);
    }
    json!({ "block": block })
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The last `cap` bytes of `output` as text. When anything before them was
/// left out (`output` is longer than `cap`, or the caller already `clipped`
/// it), the text starts after the first newline, so no partial line leads,
/// and the second value is `true`.
fn tail_text(output: &[u8], cap: usize, clipped: bool) -> (String, bool) {
    let clipped = clipped || output.len() > cap;
    let mut tail = &output[output.len().saturating_sub(cap)..];
    if clipped && let Some(pos) = tail.iter().position(|b| *b == b'\n') {
        tail = &tail[pos + 1..];
    }
    (String::from_utf8_lossy(tail).into_owned(), clipped)
}

// ─── The connection ──────────────────────────────────────────────────────────

/// A session named on the live shared connection.
struct Session {
    conn: Arc<ControlClient>,
    bare: String,
    id: String,
}

// ─── The backend ─────────────────────────────────────────────────────────────

/// The Rex-backed [`MuxBackend`].
pub struct RexBackend {
    socket: PathBuf,
    /// The shared connection, once `session.attach_all` succeeded on it.
    conn: Mutex<Option<Arc<ControlClient>>>,
    /// The process that opened [`Self::conn`]. A connection's reader and
    /// writer threads exist only in the process that made it, so one
    /// inherited across a `fork` is never used (see [`Self::conn`]).
    conn_pid: AtomicU32,
    /// Shared with every attach, so a pane or tab id means the same block or
    /// window on the control surface and in a relay.
    blocks: Arc<BlockRegistry>,
    windows: Arc<WindowRegistry>,
    /// Session uuid to label, as of the last `session.list`.
    labels: Mutex<HashMap<String, String>>,
    /// The event kernel's agent rows, shared with every attach.
    agents: Arc<RexAgents>,
    call_timeout: Duration,
    /// The bounds and deadlines each attach gets.
    attach_tuning: Tuning,
}

impl fmt::Debug for RexBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RexBackend")
            .field("socket", &self.socket)
            .finish_non_exhaustive()
    }
}

impl RexBackend {
    /// Resolve the socket from the environment (refusing one another user
    /// could reach). It does not connect: `muxrd start --daemonize` builds
    /// its backends in a launcher that only checks and exits, and the daemon
    /// it launches builds its own. The first call connects, in the process
    /// that serves.
    pub fn from_env() -> Result<Self> {
        Ok(Self::new(RexSocket::resolve_checked()?.path))
    }

    /// A backend for the server at `socket`, connected now.
    #[cfg(test)]
    pub fn connect(socket: PathBuf) -> Result<Self> {
        let backend = Self::new(socket);
        into_result(backend.conn().map(drop))?;
        Ok(backend)
    }

    /// A backend for the server at `socket` that connects on its first call.
    pub fn new(socket: PathBuf) -> Self {
        Self {
            socket,
            conn: Mutex::new(None),
            conn_pid: AtomicU32::new(0),
            blocks: Arc::new(BlockRegistry::new()),
            windows: Arc::new(WindowRegistry::new()),
            labels: Mutex::new(HashMap::new()),
            agents: Arc::new(RexAgents::new()),
            call_timeout: DEFAULT_CALL_TIMEOUT,
            attach_tuning: Tuning::default(),
        }
    }

    /// Replace the attach bounds (tests shrink the seed cap).
    #[cfg(test)]
    pub(crate) fn set_attach_tuning(&mut self, tuning: Tuning) {
        self.attach_tuning = tuning;
    }

    /// The socket this backend talks to.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Start the event kernel ([`super::subscribe`]) on a thread of its own:
    /// it writes this backend's agent rows and publishes on `bus` until
    /// `shutdown` turns true.
    pub fn spawn_event_kernel(
        &self,
        bus: EventBus,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::io::Result<JoinHandle<()>> {
        subscribe::spawn_rex_event_kernel(self, bus, shutdown)
    }

    /// What the event kernel shares with this backend.
    pub(super) fn kernel_parts(&self) -> KernelParts {
        KernelParts {
            socket: self.socket.clone(),
            blocks: Arc::clone(&self.blocks),
            windows: Arc::clone(&self.windows),
            agents: Arc::clone(&self.agents),
        }
    }

    /// The label of the session with this bare name, as of the last list.
    fn display_name(&self, bare: &str) -> Option<String> {
        lock(&self.labels).get(bare).cloned()
    }

    /// The live connection, reconnecting when the last one dropped. A new
    /// connection is not handed out before its `session.attach_all` succeeds
    /// (see the module docs).
    ///
    /// A connection opened by another process, which is what a `fork` leaves
    /// behind, is replaced too: its threads are not in this process, so it
    /// would look alive and never answer. It is forgotten, not dropped,
    /// because dropping it would join threads that do not exist here.
    fn conn(&self) -> Op<Arc<ControlClient>> {
        let mut slot = lock(&self.conn);
        let pid = std::process::id();
        if slot.is_some() && self.conn_pid.load(Ordering::Relaxed) != pid {
            std::mem::forget(slot.take());
        }
        if let Some(conn) = slot.as_ref()
            && conn.is_alive()
        {
            return Ok(Arc::clone(conn));
        }
        *slot = None;
        let client = ControlClient::connect(&self.socket, DEFAULT_CONNECT_TIMEOUT)
            .map_err(|e| Fail::Fatal(anyhow::Error::new(e)))?;
        let value = client
            .call_timeout(
                method::SESSION_ATTACH_ALL,
                json!({ "event_scope": SHARED_EVENT_SCOPE }),
                self.call_timeout,
            )
            .map_err(|e| {
                Fail::Fatal(
                    anyhow::Error::new(e).context("rex: session.attach_all on a new connection"),
                )
            })?;
        let list: SessionList = decode(value, method::SESSION_ATTACH_ALL)?;
        self.store_labels(&list.sessions);
        let conn = Arc::new(client);
        *slot = Some(Arc::clone(&conn));
        self.conn_pid.store(pid, Ordering::Relaxed);
        Ok(conn)
    }

    fn call_on(
        &self,
        conn: &ControlClient,
        method: &str,
        payload: Value,
        bare: Option<&str>,
    ) -> Op<Value> {
        conn.call_timeout(method, payload, self.call_timeout)
            .map_err(|e| classify(e, bare))
    }

    /// Replace the label cache with `sessions`' labels.
    fn store_labels(&self, sessions: &[api::SessionSummary]) {
        let labels = sessions
            .iter()
            .filter_map(|s| {
                s.session_id
                    .strip_prefix(SESSION_PREFIX)
                    .map(|bare| (bare.to_owned(), s.label.clone()))
            })
            .collect();
        *lock(&self.labels) = labels;
    }

    /// `session.list` on `conn`, refreshing the label cache.
    fn list_on(&self, conn: &ControlClient) -> Op<Vec<api::SessionSummary>> {
        let value = self.call_on(conn, method::SESSION_LIST, Value::Null, None)?;
        let list: SessionList = decode(value, method::SESSION_LIST)?;
        self.store_labels(&list.sessions);
        Ok(list.sessions)
    }

    /// Name the session `bare` on the shared connection. Its existence is
    /// Rex's to check: a call about an unknown session fails with
    /// `session_not_found` and changes nothing.
    fn session(&self, bare: &str) -> Op<Session> {
        let id = session_id_of(bare)?;
        Ok(Session {
            conn: self.conn()?,
            bare: bare.to_owned(),
            id,
        })
    }

    /// Call `method` about session `s`. A `session_not_found` forgets its
    /// label.
    fn call(&self, s: &Session, method: &str, payload: Value) -> Op<Value> {
        let result = self.call_on(&s.conn, method, payload, Some(&s.bare));
        if let Err(Fail::Fatal(e)) = &result
            && UnknownSession::in_chain(e)
        {
            lock(&self.labels).remove(&s.bare);
        }
        result
    }

    fn view(&self, s: &Session) -> Op<SessionView> {
        let value = self.call(s, method::SESSION_VIEW, api::session_payload(&s.id))?;
        decode(value, method::SESSION_VIEW)
    }

    /// The block a pane id names, if it is one of `bare`'s. Local only: an
    /// id of another session is refused before Rex is called.
    fn block_in(&self, bare: &str, pane: PaneRef) -> Op<String> {
        let expected = session_id_of(bare)?;
        match self.blocks.lookup(pane.id) {
            None => Err(refused(format!(
                "unknown pane {}; re-read the layout",
                pane.id
            ))),
            Some((_, session)) if session != expected => {
                Err(refused(format!("pane {} is not in this session", pane.id)))
            }
            Some((block, _)) => Ok(block),
        }
    }

    /// The window a tab id names, if it is one of `bare`'s.
    fn window_in(&self, bare: &str, tab: u64) -> Op<String> {
        let expected = session_id_of(bare)?;
        match self.windows.lookup(tab) {
            None => Err(refused(format!("unknown tab {tab}; re-read the layout"))),
            Some((_, session)) if session != expected => {
                Err(refused(format!("tab {tab} is not in this session")))
            }
            Some((window, _)) => Ok(window),
        }
    }

    /// Run a pane operation: check the pane, resolve the session, then `f`.
    fn pane_op(
        &self,
        op: &str,
        bare: &str,
        pane: PaneRef,
        f: impl FnOnce(&Session, &str) -> Op<ActionAck>,
    ) -> Result<ActionAck> {
        let result = self
            .block_in(bare, pane)
            .and_then(|block| f(&self.session(bare)?, &block));
        into_ack(op, result)
    }

    /// Run a tab operation: check the tab, resolve the session, then `f`.
    fn tab_op(
        &self,
        op: &str,
        bare: &str,
        tab: u64,
        f: impl FnOnce(&Session, &str) -> Op<ActionAck>,
    ) -> Result<ActionAck> {
        let result = self
            .window_in(bare, tab)
            .and_then(|window| f(&self.session(bare)?, &window));
        into_ack(op, result)
    }

    /// Run a session operation.
    fn session_op(
        &self,
        op: &str,
        bare: &str,
        f: impl FnOnce(&Session) -> Op<ActionAck>,
    ) -> Result<ActionAck> {
        into_ack(op, self.session(bare).and_then(|s| f(&s)))
    }

    /// A block call about `block` that answers a plain success.
    fn simple(&self, s: &Session, method: &str, payload: Value) -> Op<ActionAck> {
        self.call(s, method, payload)?;
        Ok(ok_ack(None))
    }

    /// The grid a layout is drawn on: the size of the active window's focused
    /// terminal, else [`DEFAULT_GRID`].
    fn grid(&self, s: &Session, view: &SessionView) -> Op<Grid> {
        let Some(block) = layout::focused_block(view) else {
            return Ok(DEFAULT_GRID);
        };
        let payload = api::block_call_payload(&s.id, block, json!({}));
        let size: TerminalSize = match self.call(s, method::TERMINAL_SIZE, payload) {
            Ok(value) => decode(value, method::TERMINAL_SIZE)?,
            // Not a terminal, or gone since the view: draw at the default.
            Err(Fail::Refused(_)) => return Ok(DEFAULT_GRID),
            Err(fatal) => return Err(fatal),
        };
        if size.columns == 0 || size.rows == 0 {
            return Ok(DEFAULT_GRID);
        }
        Ok(Grid {
            cols: size.columns,
            rows: size.rows,
        })
    }

    /// Titles of the terminal blocks that have no label.
    fn fallback_titles(&self, s: &Session, view: &SessionView) -> Op<HashMap<String, String>> {
        let mut titles = HashMap::new();
        for block in layout::unlabelled_terminals(view) {
            let payload = api::block_call_payload(&s.id, block, json!({}));
            match self.call(s, method::TERMINAL_TITLE, payload) {
                Ok(value) => {
                    let title: TerminalTitle = decode(value, method::TERMINAL_TITLE)?;
                    if !title.title.is_empty() {
                        titles.insert(block.to_owned(), title.title);
                    }
                }
                Err(Fail::Refused(_)) => {}
                Err(fatal) => return Err(fatal),
            }
        }
        Ok(titles)
    }

    fn layout(&self, bare: &str) -> Op<LayoutSnapshot> {
        let s = self.session(bare)?;
        let view = self.view(&s)?;
        let grid = self.grid(&s, &view)?;
        let titles = self.fallback_titles(&s, &view)?;
        let mut snapshot =
            layout::transcode(&view, &s.id, grid, &titles, &self.blocks, &self.windows);
        self.agents.stamp(&mut snapshot);
        Ok(snapshot)
    }

    /// `block`'s root status record as an agent; a refusal is none.
    fn read_root(&self, s: &Session, block: &str) -> Op<Option<RootStatus>> {
        let payload = api::block_call_payload(&s.id, block, json!({}));
        match self.call(s, method::TERMINAL_PROGRAM_STATUS, payload) {
            Ok(value) => {
                let status: ProgramStatus = decode(value, method::TERMINAL_PROGRAM_STATUS)?;
                Ok(subscribe::root_status(&status.records))
            }
            Err(Fail::Refused(_)) => Ok(None),
            Err(fatal) => Err(fatal),
        }
    }

    /// `block`'s terminal title, when it has one.
    fn terminal_title(&self, s: &Session, block: &str) -> Op<Option<String>> {
        let payload = api::block_call_payload(&s.id, block, json!({}));
        match self.call(s, method::TERMINAL_TITLE, payload) {
            Ok(value) => {
                let title: TerminalTitle = decode(value, method::TERMINAL_TITLE)?;
                Ok(Some(title.title).filter(|t| !t.is_empty()))
            }
            Err(Fail::Refused(_)) => Ok(None),
            Err(fatal) => Err(fatal),
        }
    }

    /// The end of `block`'s output as plain text, at most
    /// [`PANE_TEXT_TAIL_BYTES`], and whether older text was left out. One
    /// `format` (`text`), then `blob_read` pages from the tail, as the attach
    /// seed reads its output (`relay::build_seed`); on the shared connection,
    /// so no client joins the session.
    fn text_tail(&self, s: &Session, block: &str) -> Op<(String, bool)> {
        let cap = PANE_TEXT_TAIL_BYTES;
        let payload = api::block_call_payload(&s.id, block, api::text_format_args(cap as u64));
        let first: FormatResult = decode(
            self.call(s, method::TERMINAL_FORMAT, payload)?,
            method::TERMINAL_FORMAT,
        )?;
        let content = first.content.into_bytes();
        let Some(id) = first.id else {
            return Ok(tail_text(&content, cap, false));
        };
        let total = first
            .total
            .and_then(|t| usize::try_from(t).ok())
            .unwrap_or(content.len());
        let start = total.saturating_sub(cap);
        let mut tail = content.get(start..).map(<[u8]>::to_vec).unwrap_or_default();
        let mut offset = start.max(content.len());
        for _ in 0..PANE_TEXT_MAX_PAGES {
            let args = json!({ "id": id, "offset": offset, "max_bytes": cap });
            let payload = api::block_call_payload(&s.id, block, args);
            let page: BlobReadResult = decode(
                self.call(s, method::TERMINAL_BLOB_READ, payload)?,
                method::TERMINAL_BLOB_READ,
            )?;
            offset += page.data.len();
            tail.extend_from_slice(page.data.as_bytes());
            if page.eof || page.data.is_empty() {
                break;
            }
        }
        Ok(tail_text(&tail, cap, start > 0))
    }

    /// `block`'s terminal size as `(cols, rows)`; `(0, 0)` when Rex refuses.
    fn terminal_size(&self, s: &Session, block: &str) -> Op<(u32, u32)> {
        let payload = api::block_call_payload(&s.id, block, json!({}));
        match self.call(s, method::TERMINAL_SIZE, payload) {
            Ok(value) => {
                let size: TerminalSize = decode(value, method::TERMINAL_SIZE)?;
                Ok((size.columns, size.rows))
            }
            Err(Fail::Refused(_)) => Ok((0, 0)),
            Err(fatal) => Err(fatal),
        }
    }

    /// The agent inventory of `bare` (see the module docs).
    fn agents_of(&self, bare: &str) -> Op<Vec<AgentSnapshot>> {
        let s = self.session(bare)?;
        let view = self.view(&s)?;
        let live = self.agents.is_live();
        let rows: HashMap<u32, _> = if live {
            self.agents.rows_for_session(bare).into_iter().collect()
        } else {
            HashMap::new()
        };
        let mut agents = Vec::new();
        for place in layout::terminal_places(&view) {
            let pane = self.blocks.assign(place.block, &s.id);
            let tab_id = self.windows.assign(place.window, &s.id);
            let row = if live {
                match rows.get(&pane) {
                    Some(row) => row.clone(),
                    None => continue,
                }
            } else {
                match self.read_root(&s, place.block)? {
                    Some(root) => {
                        subscribe::agent_row(&root, bare, tab_id, place.window_label, place.label)
                    }
                    None => continue,
                }
            };
            let title = match row.title.clone().or(place.label.map(str::to_owned)) {
                Some(title) => Some(title),
                None => self.terminal_title(&s, place.block)?,
            };
            agents.push(AgentSnapshot {
                pane,
                tab_id,
                space_id: String::new(),
                space_name: String::new(),
                tab_name: place.window_label.to_owned(),
                kind: row.kind,
                name: None,
                display_kind: row.display_kind,
                status: row.status,
                title,
                summary: row.summary,
                cwd: None,
                focused: place.focused,
                change_seq: row.change_seq,
                completion_seq: row.completion_seq,
                state_since_unix_s: 0,
            });
        }
        sort_agents(&mut agents);
        Ok(agents)
    }

    /// Register a created block and answer with its pane id as
    /// `terminal_<id>`, the form the app parses.
    fn created_pane_ack(&self, s: &Session, block_ids: &[Option<String>]) -> ActionAck {
        match block_ids.iter().flatten().next() {
            Some(block) => {
                let pane = self.blocks.assign(block, &s.id);
                ok_ack(Some(format!("terminal_{pane}")))
            }
            None => {
                log::warn!("rex: a new pane was created but its block id was not reported");
                ok_ack(None)
            }
        }
    }
}

impl MuxBackend for RexBackend {
    fn list_sessions(&self) -> Result<Vec<(String, Duration)>> {
        Ok(self
            .list_sessions_with_resurrectables()?
            .into_iter()
            .map(|(name, _, _)| (name, Duration::ZERO))
            .collect())
    }

    fn list_sessions_with_resurrectables(&self) -> Result<Vec<(String, u64, bool)>> {
        let sessions = into_result(self.conn().and_then(|c| self.list_on(&c)))?;
        Ok(sessions
            .iter()
            .filter_map(|s| match s.session_id.strip_prefix(SESSION_PREFIX) {
                Some(bare) if is_uuid(bare) => Some((bare.to_owned(), 0, false)),
                _ => {
                    log::debug!("rex: skipping a session id muxr cannot address");
                    None
                }
            })
            .collect())
    }

    fn validate_session_name(&self, name: &str) -> std::result::Result<(), String> {
        crate::ipc::validate_session_name(name)
    }

    fn create_session(&self, name: &str, layout: Option<String>) -> Result<ActionAck> {
        if layout.is_some() {
            log::debug!("rex: create_session ignores a layout argument");
        }
        let result = self.conn().and_then(|conn| {
            let payload = json!({
                "label": name,
                "initial_windows": [{ "layout": shell_block(None) }],
            });
            let value = self.call_on(&conn, method::SESSION_CREATE, payload, None)?;
            let created: CreateSessionResult = decode(value, method::SESSION_CREATE)?;
            let bare = created
                .session_id
                .strip_prefix(SESSION_PREFIX)
                .filter(|b| is_uuid(b))
                .ok_or_else(|| {
                    Fail::Fatal(anyhow::Error::new(RexError::Protocol(format!(
                        "session.create answered an unexpected session id {:?}",
                        created.session_id
                    ))))
                })?
                .to_owned();
            lock(&self.labels).insert(bare.clone(), name.to_owned());
            Ok(ok_ack(Some(format!("{REX_ID_PREFIX}{bare}"))))
        });
        into_ack("create_session", result)
    }

    fn kill_session(&self, session: &str) -> Result<ActionAck> {
        self.session_op("kill_session", session, |s| {
            self.call(s, method::SESSION_DESTROY, api::session_payload(&s.id))?;
            lock(&self.labels).remove(&s.bare);
            Ok(ok_ack(None))
        })
    }

    fn rename_session(&self, session: &str, new_name: String) -> Result<ActionAck> {
        self.session_op("rename_session", session, |s| {
            let payload = json!({ "session_id": s.id, "label": new_name });
            self.call(s, method::SESSION_SET_LABEL, payload)?;
            lock(&self.labels).insert(s.bare.clone(), new_name.clone());
            Ok(ok_ack(None))
        })
    }

    fn write_to_pane(&self, session: &str, pane: PaneRef, bytes: Vec<u8>) -> Result<ActionAck> {
        self.pane_op("write_to_pane", session, pane, |s, block| {
            let text = String::from_utf8(bytes).map_err(|_| {
                refused("rex accepts UTF-8 text only; the input is not valid UTF-8")
            })?;
            let payload = api::block_call_payload(&s.id, block, json!({ "data": text }));
            self.simple(s, method::TERMINAL_WRITE, payload)
        })
    }

    fn supports_pane_text(&self) -> bool {
        true
    }

    fn pane_text(&self, session: &str, pane: PaneRef) -> Result<PaneTextRead> {
        let read = self.block_in(session, pane).and_then(|block| {
            let s = self.session(session)?;
            let (text, clipped) = self.text_tail(&s, &block)?;
            let (cols, rows) = self.terminal_size(&s, &block)?;
            Ok(PaneTextSnapshot {
                text,
                cols,
                rows,
                clipped,
            })
        });
        match read {
            Ok(snapshot) => Ok(PaneTextRead::Text(snapshot)),
            Err(Fail::Refused(why)) => Ok(PaneTextRead::Refused(format!("pane_text: {why}"))),
            Err(Fail::Fatal(e)) => Err(e),
        }
    }

    fn focus_pane(&self, session: &str, pane: PaneRef) -> Result<ActionAck> {
        self.pane_op("focus_pane", session, pane, |s, block| {
            let payload = json!({ "session_id": s.id, "block_id": block });
            self.simple(s, method::SESSION_FOCUS_BLOCK, payload)
        })
    }

    fn close_pane(&self, session: &str, pane: PaneRef) -> Result<ActionAck> {
        self.pane_op("close_pane", session, pane, |s, block| {
            let payload = json!({ "session_id": s.id, "block_id": block });
            self.simple(s, method::BLOCK_CLOSE, payload)
        })
    }

    fn new_pane(
        &self,
        session: &str,
        floating: bool,
        name: Option<String>,
        direction: Option<SplitDirection>,
    ) -> Result<ActionAck> {
        self.session_op("new_pane", session, |s| {
            let layout = shell_block(name);
            let block_ids = if floating {
                let payload = json!({
                    "session_id": s.id,
                    "bounds": FLOAT_BOUNDS,
                    "layout": layout,
                    "focus": true,
                });
                let value = self.call(s, method::SESSION_NEW_LAYER, payload)?;
                decode::<NewLayerResult>(value, method::SESSION_NEW_LAYER)?.block_ids
            } else {
                // Rex splits the active window's focused block when no
                // anchor is named.
                let split = match direction {
                    Some(SplitDirection::Down) => "vertical",
                    Some(SplitDirection::Right) | None => "horizontal",
                };
                let payload = json!({
                    "session_id": s.id,
                    "direction": split,
                    "side": "after",
                    "layout": layout,
                    "focus": true,
                });
                let value = self.call(s, method::SESSION_NEW_SPLIT, payload)?;
                decode::<NewSplitResult>(value, method::SESSION_NEW_SPLIT)?.block_ids
            };
            Ok(self.created_pane_ack(s, &block_ids))
        })
    }

    fn rename_pane(&self, session: &str, pane: PaneRef, name: String) -> Result<ActionAck> {
        self.pane_op("rename_pane", session, pane, |s, block| {
            let payload = json!({ "session_id": s.id, "block_id": block, "label": name });
            self.simple(s, method::SESSION_SET_BLOCK_LABEL, payload)
        })
    }

    fn resize_pane(
        &self,
        session: &str,
        pane: PaneRef,
        kind: ResizeKind,
        dir: Option<ResizeDir>,
    ) -> Result<ActionAck> {
        self.pane_op("resize_pane", session, pane, |s, block| {
            let view = self.view(s)?;
            let place = layout::locate(&view, block)
                .ok_or_else(|| refused("the pane is not placed in a window"))?;
            let plan = layout::plan_resize(place.layer, block, kind, dir)
                .ok_or_else(|| refused("no split to resize in that direction"))?;
            let payload = json!({
                "session_id": s.id,
                "direction": if plan.vertical { "vertical" } else { "horizontal" },
                "before_block_id": plan.before_block_id,
                "after_block_id": plan.after_block_id,
                "ratio": plan.ratio,
            });
            self.simple(s, method::SESSION_RESIZE_PANE, payload)
        })
    }

    fn toggle_pane_floating(&self, session: &str, pane: PaneRef) -> Result<ActionAck> {
        self.pane_op("toggle_pane_floating", session, pane, |s, block| {
            let view = self.view(s)?;
            let place = layout::locate(&view, block)
                .ok_or_else(|| refused("the pane is not placed in a window"))?;
            if place.layer.kind.is_tiled() {
                let payload = json!({
                    "session_id": s.id,
                    "block_id": block,
                    "bounds": FLOAT_BOUNDS,
                });
                return self.simple(s, method::SESSION_FLOAT_BLOCK, payload);
            }
            let anchor = layout::tiled_anchor(place.window).ok_or_else(|| {
                refused("the window's layout is empty; there is no block to dock beside")
            })?;
            let payload = json!({
                "session_id": s.id,
                "block_id": block,
                "anchor_block_id": anchor,
                "direction": "horizontal",
                "side": "after",
            });
            self.simple(s, method::SESSION_MOVE_BLOCK, payload)
        })
    }

    fn toggle_pane_fullscreen(&self, session: &str, pane: PaneRef) -> Result<ActionAck> {
        self.pane_op("toggle_pane_fullscreen", session, pane, |s, block| {
            let payload = json!({ "session_id": s.id, "block_id": block });
            self.simple(s, method::SESSION_ZOOM_BLOCK, payload)
        })
    }

    fn scroll_pane(&self, _session: &str, _pane: PaneRef, _dir: ScrollDir) -> Result<ActionAck> {
        Ok(failed_ack(
            "scroll_pane: unsupported on rex (scrollback is the client's)".to_owned(),
        ))
    }

    fn new_tab(&self, session: &str, name: Option<String>) -> Result<ActionAck> {
        self.session_op("new_tab", session, |s| {
            let mut payload = json!({
                "session_id": s.id,
                "layout": shell_block(None),
                "focus": true,
            });
            if let Some(label) = name.filter(|l| !l.is_empty()) {
                payload["window_label"] = Value::String(label);
            }
            let value = self.call(s, method::SESSION_NEW_WINDOW, payload)?;
            let created: CreatedWindow = decode(value, method::SESSION_NEW_WINDOW)?;
            for block in created.block_ids.iter().flatten() {
                self.blocks.assign(block, &s.id);
            }
            Ok(match created.window_id {
                Some(window) => ok_ack(Some(self.windows.assign(&window, &s.id).to_string())),
                None => {
                    log::warn!("rex: a new window was created but its id was not reported");
                    ok_ack(None)
                }
            })
        })
    }

    fn close_tab(&self, session: &str, tab_id: u64) -> Result<ActionAck> {
        self.tab_op("close_tab", session, tab_id, |s, window| {
            let payload = json!({ "session_id": s.id, "window_id": window });
            self.simple(s, method::SESSION_CLOSE_WINDOW, payload)
        })
    }

    fn go_to_tab(&self, session: &str, tab_id: u64) -> Result<ActionAck> {
        self.tab_op("go_to_tab", session, tab_id, |s, window| {
            let payload = json!({ "session_id": s.id, "window_id": window });
            self.simple(s, method::SESSION_FOCUS_WINDOW, payload)
        })
    }

    fn rename_tab(&self, session: &str, tab_id: u64, name: String) -> Result<ActionAck> {
        self.tab_op("rename_tab", session, tab_id, |s, window| {
            let payload = json!({ "session_id": s.id, "window_id": window, "label": name });
            self.simple(s, method::SESSION_SET_WINDOW_LABEL, payload)
        })
    }

    fn supports_split_direction(&self) -> bool {
        true
    }

    fn supports_agents(&self) -> bool {
        true
    }

    fn list_agents(&self, session: &str) -> Result<Vec<AgentSnapshot>> {
        into_result(self.agents_of(session))
    }

    fn query_layout(&self, session: &str) -> Result<LayoutSnapshot> {
        into_result(self.layout(session))
    }

    fn query_session_size(&self, session: &str) -> Result<(u16, u16)> {
        let grid = into_result(self.session(session).and_then(|s| {
            let view = self.view(&s)?;
            self.grid(&s, &view)
        }))?;
        let clamp = |n: u32| u16::try_from(n).unwrap_or(u16::MAX);
        Ok((clamp(grid.rows), clamp(grid.cols)))
    }

    fn pane_is_floating_with_visibility(
        &self,
        session: &str,
        pane: PaneRef,
    ) -> Result<(bool, bool, Option<PaneRef>)> {
        let snapshot = self.query_layout(session)?;
        let ctx = PaneFullscreenContext::from_snapshot(&snapshot, pane, None);
        Ok((ctx.is_floating, ctx.floating_visible, ctx.focused_floating))
    }

    fn open_attach(
        &self,
        session: &str,
        rows: u16,
        cols: u16,
        read_only: bool,
    ) -> Result<DualHandle> {
        self.open_attach_with_resume(session, rows, cols, read_only, &ResumeTarget::default())
    }

    fn open_attach_with_resume(
        &self,
        session: &str,
        rows: u16,
        cols: u16,
        read_only: bool,
        resume: &ResumeTarget,
    ) -> Result<DualHandle> {
        let session_id = into_result(session_id_of(session))?;
        relay::open_attach(AttachParams {
            socket: &self.socket,
            bare: session,
            session_id,
            rows,
            cols,
            read_only,
            resume,
            blocks: Arc::clone(&self.blocks),
            windows: Arc::clone(&self.windows),
            agents: Arc::clone(&self.agents),
            tuning: self.attach_tuning,
        })
    }

    fn supports_pane_streams(&self) -> bool {
        true
    }

    /// One control connection per stream and one data connection per
    /// mirrored block ([`panes`]); whether the server can serve it is checked
    /// as it opens, by the methods it answers.
    fn watch_panes(&self, req: PaneStreamRequest) -> Result<PaneStream, PaneStreamError> {
        let session_id =
            into_result(session_id_of(&req.session)).map_err(PaneStreamError::Failed)?;
        panes::open_pane_stream(
            PaneStreamParams {
                socket: self.socket.clone(),
                bare: req.session.clone(),
                session_id,
                blocks: Arc::clone(&self.blocks),
                windows: Arc::clone(&self.windows),
                agents: Arc::clone(&self.agents),
                tuning: StreamTuning::default(),
            },
            req,
        )
    }

    fn session_display_name(&self, bare: &str) -> Option<String> {
        self.display_name(bare)
    }

    fn backend_version(&self) -> String {
        let version = self.conn().and_then(|conn| {
            let value = self.call_on(&conn, method::SERVER_VERSION, Value::Null, None)?;
            decode::<ServerVersion>(value, method::SERVER_VERSION)
        });
        match version {
            Ok(v) if !v.rex_version.is_empty() => v.rex_version,
            Ok(_) => "unknown".to_owned(),
            Err(Fail::Refused(why)) => {
                log::debug!("rex backend_version: {why}");
                "unknown".to_owned()
            }
            Err(Fail::Fatal(e)) => {
                log::debug!("rex backend_version: {e:#}");
                "unknown".to_owned()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread::{self, JoinHandle};

    use tungstenite::Message;

    use super::super::control::tests::{ServerWs, next_json, send, welcome_json};
    use super::super::ws::tests::{Scratch, accept_ws};

    const A: &str = "0000000a-0000-4000-8000-000000000001";
    const B: &str = "0000000b-0000-4000-8000-000000000002";
    const GONE: &str = "0000000c-0000-4000-8000-000000000003";

    /// What the fake answers one request with.
    enum Answer {
        Ok(Value),
        Fail(&'static str, u16),
        /// Drop the connection without answering.
        Drop,
    }

    #[derive(Debug, Clone)]
    struct Call {
        conn: usize,
        method: String,
        payload: Value,
    }

    type Log = Arc<Mutex<Vec<Call>>>;

    /// A fake rex server: it serves `connections` control connections one
    /// after another, answering each request with `handler`, and records
    /// every request.
    struct FakeRex {
        _scratch: Scratch,
        path: PathBuf,
        log: Log,
        handle: Option<JoinHandle<()>>,
    }

    impl FakeRex {
        fn start(
            connections: usize,
            mut handler: impl FnMut(usize, &str, &Value) -> Answer + Send + 'static,
        ) -> Self {
            let scratch = Scratch::new("backend");
            let path = scratch.sock();
            let listener = scratch.listen();
            let log: Log = Arc::default();
            let server_log = Arc::clone(&log);
            let handle = thread::spawn(move || {
                for conn in 0..connections {
                    let mut ws = accept_ws(&listener, "/api/control", "rex.control.v1");
                    let hello = next_json(&mut ws);
                    assert_eq!(hello["type"], "hello");
                    ws.send(Message::text(welcome_json(1 << 20, 31))).unwrap();
                    serve(&mut ws, conn, &server_log, &mut handler);
                }
            });
            Self {
                _scratch: scratch,
                path,
                log,
                handle: Some(handle),
            }
        }

        fn backend(&self) -> RexBackend {
            RexBackend::new(self.path.clone())
        }

        fn calls(&self) -> Vec<Call> {
            lock(&self.log).clone()
        }

        fn methods(&self) -> Vec<String> {
            self.calls().into_iter().map(|c| c.method).collect()
        }

        fn last(&self) -> Call {
            self.calls().pop().expect("no call")
        }

        fn join(mut self) {
            if let Some(h) = self.handle.take() {
                h.join().expect("fake server panicked");
            }
        }
    }

    fn serve(
        ws: &mut ServerWs,
        conn: usize,
        log: &Log,
        handler: &mut impl FnMut(usize, &str, &Value) -> Answer,
    ) {
        loop {
            let text = match ws.read() {
                Ok(Message::Text(t)) => t.to_string(),
                Ok(_) => continue,
                Err(_) => return,
            };
            let req: Value = serde_json::from_str(&text).unwrap();
            let method = req["method"].as_str().unwrap().to_owned();
            let payload = req.get("payload").cloned().unwrap_or(Value::Null);
            lock(log).push(Call {
                conn,
                method: method.clone(),
                payload: payload.clone(),
            });
            match handler(conn, &method, &payload) {
                Answer::Ok(p) => send(
                    ws,
                    json!({"type": "response", "id": req["id"], "seq": 0, "payload": p}),
                ),
                Answer::Fail(code, status) => send(
                    ws,
                    json!({"type": "response", "id": req["id"], "seq": 0,
                           "error": {"code": code, "message": format!("fake {code}"),
                                     "status": status}}),
                ),
                Answer::Drop => return,
            }
        }
    }

    fn sid(bare: &str) -> String {
        format!("session:{bare}")
    }

    fn term(id: &str) -> Value {
        json!({"block_id": id, "label": "shell", "creator_name": "com.superlogical.terminal"})
    }

    /// Session A: a tiled split a1|a2 and a floating layer holding a3
    /// (focused). Session B: one window, one block.
    fn view_of(session: &str) -> Value {
        if session == sid(A) {
            json!({"revision": 3, "session_id": session, "label": "work",
            "active_window_id": "window:a1",
            "windows": [{"window_id": "window:a1", "label": "main",
                "focused_block_id": "block:a3",
                "layers": [
                    {"layer_id": "layer:t", "kind": "tiled", "bounds": [0, 0, 1, 1],
                     "layout": {"rect": [0, 0, 1, 1], "split": {
                        "split_id": "split:s", "direction": "horizontal", "ratio": 0.5,
                        "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:a1"},
                        "after": {"rect": [0.5, 0, 0.5, 1], "block_id": "block:a2"}}},
                     "blocks": [term("block:a1"), term("block:a2")]},
                    {"layer_id": "layer:f", "kind": "floating",
                     "bounds": [0.1, 0.1, 0.8, 0.8],
                     "layout": {"rect": [0.1, 0.1, 0.8, 0.8], "block_id": "block:a3"},
                     "blocks": [term("block:a3")]}
                ]}]})
        } else {
            json!({"revision": 1, "session_id": session, "label": "play",
                "active_window_id": "window:b1",
                "windows": [{"window_id": "window:b1", "label": "only",
                    "focused_block_id": "block:b1",
                    "layers": [{"layer_id": "layer:b", "kind": "tiled", "bounds": [0, 0, 1, 1],
                        "layout": {"rect": [0, 0, 1, 1], "block_id": "block:b1"},
                        "blocks": [term("block:b1")]}]}]})
        }
    }

    /// The fake's default answers: sessions A ("work") and B ("play"); a call
    /// naming any other session fails with `session_not_found`, as Rex's do.
    fn standard(method: &str, payload: &Value) -> Answer {
        let session = payload["session_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if !session.is_empty() && session != sid(A) && session != sid(B) {
            return Answer::Fail("session_not_found", 404);
        }
        match method {
            "session.list" | "session.attach_all" => Answer::Ok(json!({"sessions": [
                {"session_id": sid(A), "label": "work"},
                {"session_id": sid(B), "label": "play"}]})),
            // The backend never joins a session: make a join visible.
            "session.attach" => Answer::Fail("bad_request", 400),
            "session.view" => Answer::Ok(view_of(&session)),
            "com.superlogical.terminal.size" => Answer::Ok(json!({"columns": 100, "rows": 30,
                "cell_width_px": 0, "cell_height_px": 0, "owner": null, "desired": []})),
            "server.version" => {
                Answer::Ok(json!({"rex_version": "1.0.1", "platform": "linux_amd64",
                "dirty": false}))
            }
            "session.new_split" => Answer::Ok(json!({"anchor_id": "block:a3",
                "block_ids": ["block:new-split"], "split_ids": ["split:n"], "revision": 4})),
            "session.new_layer" => Answer::Ok(json!({"layer_id": "layer:n",
                "block_ids": ["block:new-layer"], "revision": 4})),
            "session.new_window" => Answer::Ok(json!({"window_id": "window:new",
                "block_ids": ["block:new-window"], "revision": 4})),
            "session.destroy" => Answer::Ok(json!({})),
            _ => Answer::Ok(json!({"revision": 4})),
        }
    }

    fn pane_of(backend: &RexBackend, block: &str) -> PaneRef {
        PaneRef::terminal(backend.blocks.pane_of(block).expect("block not registered"))
    }

    #[test]
    fn list_maps_uuid_and_label() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        assert_eq!(
            backend.list_sessions().unwrap(),
            [
                (A.to_owned(), Duration::ZERO),
                (B.to_owned(), Duration::ZERO)
            ]
        );
        assert_eq!(backend.display_name(A).as_deref(), Some("work"));
        assert_eq!(backend.display_name(B).as_deref(), Some("play"));
        assert_eq!(backend.display_name(GONE), None);
        assert_eq!(
            backend.list_sessions_with_resurrectables().unwrap(),
            [(A.to_owned(), 0, false), (B.to_owned(), 0, false)]
        );
        assert!(backend.validate_session_name(A).is_ok());
        assert!(backend.validate_session_name("../x").is_err());
        drop(backend);
        fake.join();
    }

    #[test]
    fn a_label_or_malformed_name_is_not_a_session() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        backend.list_sessions().unwrap();
        for name in [
            "work",
            "session:0000000a-0000-4000-8000-000000000001",
            "",
            "rex:x",
        ] {
            let err = backend.query_layout(name).unwrap_err();
            assert_eq!(err.to_string(), UNKNOWN_SESSION_MSG);
            assert!(UnknownSession::in_chain(&err));
            let err = backend.kill_session(name).unwrap_err();
            assert!(UnknownSession::in_chain(&err));
        }
        assert_eq!(
            fake.methods(),
            ["session.attach_all", "session.list"],
            "nothing but the connection's attach_all and the list"
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn an_unknown_uuid_is_the_unknown_session_rex_answers() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        let err = backend.kill_session(GONE).unwrap_err();
        assert!(UnknownSession::in_chain(&err), "{err:#}");
        assert_eq!(err.to_string(), UNKNOWN_SESSION_MSG);
        let err = backend.rename_session(GONE, "x".into()).unwrap_err();
        assert!(UnknownSession::in_chain(&err));
        assert_eq!(
            fake.methods(),
            ["session.attach_all", "session.destroy", "session.set_label"]
        );
        assert!(
            fake.calls()[1..]
                .iter()
                .all(|c| c.payload["session_id"] == sid(GONE))
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn the_shared_connection_uses_every_session_without_joining_one() {
        const NEW: &str = "0000000d-0000-4000-8000-000000000004";
        let fake = FakeRex::start(1, |_, m, p| {
            if m == "session.create" {
                return Answer::Ok(json!({"session_id": sid(NEW)}));
            }
            // The session created after `attach_all` answers like B.
            if p["session_id"] == sid(NEW) {
                let mut p = p.clone();
                p["session_id"] = Value::String(sid(B));
                return standard(m, &p);
            }
            standard(m, p)
        });
        let backend = fake.backend();
        backend.list_sessions().unwrap();
        backend.list_agents(A).unwrap();
        backend.query_layout(A).unwrap();
        backend.query_layout(B).unwrap();
        let ack = backend.create_session("later", None).unwrap();
        assert_eq!(ack.info, Some(format!("{REX_ID_PREFIX}{NEW}")));
        backend.query_layout(NEW).unwrap();
        assert!(backend.new_tab(NEW, None).unwrap().ok);

        let calls = fake.calls();
        assert_eq!(calls[0].method, "session.attach_all");
        assert_eq!(calls[0].payload, json!({"event_scope": "session"}));
        let methods = fake.methods();
        assert_eq!(
            methods
                .iter()
                .filter(|m| *m == "session.attach_all")
                .count(),
            1,
            "one attach_all per connection: {methods:?}"
        );
        assert!(
            !methods.iter().any(|m| m == "session.attach"),
            "the shared connection never joins a session: {methods:?}"
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn create_acks_the_canonical_id_and_duplicate_labels_are_allowed() {
        let created = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&created);
        let fake = FakeRex::start(1, move |_, m, p| {
            if m == "session.create" {
                let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
                return Answer::Ok(json!({
                    "session_id": format!("session:00000000-0000-4000-8000-{n:012}"),
                    "initial_windows": [{"window_id": "window:w", "block_ids": ["block:b"],
                                         "revision": 1}]}));
            }
            standard(m, p)
        });
        let backend = fake.backend();
        let first = backend.create_session("work", None).unwrap();
        assert!(first.ok && first.error.is_none());
        assert_eq!(
            first.info.as_deref(),
            Some("rex:00000000-0000-4000-8000-000000000001")
        );
        let call = fake.last();
        assert_eq!(call.method, "session.create");
        assert_eq!(
            call.payload,
            json!({"label": "work", "initial_windows": [
                {"layout": {"block": {"flavor": "com.superlogical.terminal.shell"}}}]})
        );
        let second = backend
            .create_session("work", Some("/some/layout.kdl".into()))
            .unwrap();
        assert!(second.ok);
        assert_eq!(
            second.info.as_deref(),
            Some("rex:00000000-0000-4000-8000-000000000002")
        );
        assert_ne!(first.info, second.info);
        assert_eq!(
            backend
                .display_name("00000000-0000-4000-8000-000000000002")
                .as_deref(),
            Some("work")
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn a_label_travels_as_a_json_string() {
        let fake = FakeRex::start(1, |_, m, p| {
            if m == "session.create" {
                return Answer::Ok(json!({"session_id": format!("session:{A}")}));
            }
            standard(m, p)
        });
        let backend = fake.backend();
        let label = r#"x", "initial_windows": null, "y": "\"#;
        backend.create_session(label, None).unwrap();
        assert_eq!(fake.last().payload["label"], label);
        drop(backend);
        fake.join();
    }

    #[test]
    fn query_layout_draws_at_the_focused_terminal_size() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        let snap = backend.query_layout(A).unwrap();
        assert_eq!(snap.tabs.len(), 1);
        let panes = &snap.tabs[0].panes;
        assert_eq!(panes.len(), 3);
        assert_eq!((panes[0].cols, panes[0].rows), (50, 30));
        assert!(panes[2].is_floating && panes[2].is_focused);
        assert!(snap.tabs[0].floating_panes_visible);
        assert_eq!(backend.query_session_size(A).unwrap(), (30, 100));
        let again = backend.query_layout(A).unwrap();
        assert_eq!(snap, again, "ids are stable across reads");
        let (floating, visible, focused) = backend
            .pane_is_floating_with_visibility(A, PaneRef::terminal(panes[2].id))
            .unwrap();
        assert!(floating && visible);
        assert_eq!(focused, Some(PaneRef::terminal(panes[2].id)));
        let methods = fake.methods();
        assert_eq!(methods[..2], ["session.attach_all", "session.view"]);
        assert!(!methods.iter().any(|m| m == "session.attach"));
        let size = fake
            .calls()
            .into_iter()
            .find(|c| c.method == "com.superlogical.terminal.size")
            .unwrap();
        assert_eq!(
            size.payload,
            json!({"session_id": sid(A), "block_id": "block:a3", "args": {}})
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn a_failed_size_read_draws_at_80x24() {
        let fake = FakeRex::start(1, |_, m, p| {
            if m == "com.superlogical.terminal.size" {
                return Answer::Fail("method_not_found", 404);
            }
            standard(m, p)
        });
        let backend = fake.backend();
        assert_eq!(backend.query_session_size(B).unwrap(), (24, 80));
        let snap = backend.query_layout(B).unwrap();
        assert_eq!(
            (snap.tabs[0].panes[0].cols, snap.tabs[0].panes[0].rows),
            (80, 24)
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn each_mutation_sends_the_expected_method_and_payload() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        let a1 = pane_of(&backend, "block:a1");
        let a3 = pane_of(&backend, "block:a3");
        let tab = backend.windows.tab_of("window:a1").unwrap();
        let s = sid(A);
        let expect = |ack: ActionAck, method: &str, payload: Value| {
            assert!(ack.ok, "{method}: {:?}", ack.error);
            let call = fake.last();
            assert_eq!(call.method, method);
            assert_eq!(call.payload, payload, "{method}");
        };

        expect(
            backend.focus_pane(A, a1).unwrap(),
            "session.focus_block",
            json!({"session_id": s, "block_id": "block:a1"}),
        );
        expect(
            backend.close_pane(A, a1).unwrap(),
            "block.close",
            json!({"session_id": s, "block_id": "block:a1"}),
        );
        expect(
            backend.rename_pane(A, a1, "logs".into()).unwrap(),
            "session.set_block_label",
            json!({"session_id": s, "block_id": "block:a1", "label": "logs"}),
        );
        expect(
            backend.toggle_pane_fullscreen(A, a3).unwrap(),
            "session.zoom_block",
            json!({"session_id": s, "block_id": "block:a3"}),
        );
        expect(
            backend.write_to_pane(A, a1, b"echo hi\n".to_vec()).unwrap(),
            "com.superlogical.terminal.write",
            json!({"session_id": s, "block_id": "block:a1", "args": {"data": "echo hi\n"}}),
        );
        expect(
            backend.toggle_pane_floating(A, a1).unwrap(),
            "session.float_block",
            json!({"session_id": s, "block_id": "block:a1", "bounds": [0.1, 0.1, 0.8, 0.8]}),
        );
        // a3 floats; focus is on it, so it docks beside the tiled layer's first.
        expect(
            backend.toggle_pane_floating(A, a3).unwrap(),
            "session.move_block",
            json!({"session_id": s, "block_id": "block:a3", "anchor_block_id": "block:a1",
                   "direction": "horizontal", "side": "after"}),
        );
        expect(
            backend
                .resize_pane(A, a1, ResizeKind::Increase, Some(ResizeDir::Right))
                .unwrap(),
            "session.resize_pane",
            json!({"session_id": s, "direction": "horizontal", "before_block_id": "block:a1",
                   "after_block_id": "block:a2", "ratio": 0.55}),
        );
        expect(
            backend.rename_tab(A, tab, "edit".into()).unwrap(),
            "session.set_window_label",
            json!({"session_id": s, "window_id": "window:a1", "label": "edit"}),
        );
        expect(
            backend.go_to_tab(A, tab).unwrap(),
            "session.focus_window",
            json!({"session_id": s, "window_id": "window:a1"}),
        );
        expect(
            backend.close_tab(A, tab).unwrap(),
            "session.close_window",
            json!({"session_id": s, "window_id": "window:a1"}),
        );
        expect(
            backend.rename_session(A, "renamed".into()).unwrap(),
            "session.set_label",
            json!({"session_id": s, "label": "renamed"}),
        );
        assert_eq!(backend.display_name(A).as_deref(), Some("renamed"));

        let layout = json!({"block": {"flavor": "com.superlogical.terminal.shell"}});
        let ack = backend
            .new_pane(A, false, None, Some(SplitDirection::Right))
            .unwrap();
        let split_pane = pane_of(&backend, "block:new-split");
        assert_eq!(ack.info, Some(format!("terminal_{}", split_pane.id)));
        assert_eq!(
            fake.last().payload,
            json!({"session_id": s, "direction": "horizontal", "side": "after",
                   "layout": layout, "focus": true})
        );
        backend
            .new_pane(A, false, Some("logs".into()), Some(SplitDirection::Down))
            .unwrap();
        assert_eq!(
            fake.last().payload,
            json!({"session_id": s, "direction": "vertical", "side": "after",
                   "layout": {"block": {"flavor": "com.superlogical.terminal.shell",
                                        "label": "logs"}}, "focus": true})
        );
        backend.new_pane(A, false, None, None).unwrap();
        assert_eq!(fake.last().payload["direction"], "horizontal");
        let ack = backend.new_pane(A, true, None, None).unwrap();
        assert_eq!(
            ack.info,
            Some(format!(
                "terminal_{}",
                pane_of(&backend, "block:new-layer").id
            ))
        );
        expect(
            ack,
            "session.new_layer",
            json!({"session_id": s, "bounds": [0.1, 0.1, 0.8, 0.8], "layout": layout,
                   "focus": true}),
        );

        let ack = backend.new_tab(A, Some("build".into())).unwrap();
        let new_tab = backend.windows.tab_of("window:new").unwrap();
        assert_eq!(ack.info, Some(new_tab.to_string()));
        expect(
            ack,
            "session.new_window",
            json!({"session_id": s, "window_label": "build", "layout": layout, "focus": true}),
        );
        assert!(backend.blocks.pane_of("block:new-window").is_some());

        expect(
            backend.kill_session(A).unwrap(),
            "session.destroy",
            json!({"session_id": s}),
        );
        assert_eq!(backend.display_name(A), None);
        // One attach_all for the whole run on this connection, and no join.
        let methods = fake.methods();
        let count = |name: &str| methods.iter().filter(|m| *m == name).count();
        assert_eq!(count("session.attach_all"), 1);
        assert_eq!(count("session.attach"), 0);
        drop(backend);
        fake.join();
    }

    #[test]
    fn a_cross_session_pane_or_tab_is_refused_without_a_rex_call() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        backend.query_layout(B).unwrap();
        let b1 = pane_of(&backend, "block:b1");
        let b_tab = backend.windows.tab_of("window:b1").unwrap();
        let before = fake.calls().len();
        for ack in [
            backend.focus_pane(A, b1).unwrap(),
            backend.close_pane(A, b1).unwrap(),
            backend.write_to_pane(A, b1, b"x".to_vec()).unwrap(),
            backend.toggle_pane_floating(A, b1).unwrap(),
            backend.close_tab(A, b_tab).unwrap(),
            backend.focus_pane(A, PaneRef::terminal(9999)).unwrap(),
            backend.go_to_tab(A, 9999).unwrap(),
        ] {
            assert!(!ack.ok);
            assert!(ack.error.is_some());
        }
        assert_eq!(fake.calls().len(), before, "no call reached rex");
        drop(backend);
        fake.join();
    }

    #[test]
    fn pane_text_reads_the_block_text_and_size_without_joining() {
        let fake = FakeRex::start(1, |_, m, p| match m {
            "com.superlogical.terminal.format" => {
                Answer::Ok(json!({"content": "$ echo hi\nhi\n\n"}))
            }
            _ => standard(m, p),
        });
        let backend = fake.backend();
        assert!(backend.supports_pane_text());
        backend.query_layout(A).unwrap();
        backend.query_layout(B).unwrap();
        let a1 = pane_of(&backend, "block:a1");
        let b1 = pane_of(&backend, "block:b1");
        let before = fake.calls().len();

        let read = backend.pane_text(A, a1).unwrap();
        assert_eq!(
            read,
            PaneTextRead::Text(PaneTextSnapshot {
                text: "$ echo hi\nhi\n\n".to_owned(),
                cols: 100,
                rows: 30,
                clipped: false,
            })
        );
        let calls = &fake.calls()[before..];
        assert_eq!(calls[0].method, "com.superlogical.terminal.format");
        assert_eq!(
            calls[0].payload,
            json!({"session_id": sid(A), "block_id": "block:a1",
                   "args": {"format": "text", "max_bytes": PANE_TEXT_TAIL_BYTES}})
        );
        assert_eq!(calls[1].method, "com.superlogical.terminal.size");
        assert_eq!(calls.len(), 2, "{calls:?}");

        // A pane of another session is refused without a call.
        let before = fake.calls().len();
        let read = backend.pane_text(A, b1).unwrap();
        assert!(
            matches!(&read, PaneTextRead::Refused(why) if why.contains("not in this session")),
            "{read:?}"
        );
        assert_eq!(fake.calls().len(), before);
        let methods = fake.methods();
        assert!(
            !methods
                .iter()
                .any(|m| m == "session.attach" || m == "data.connect"),
            "no client joins: {methods:?}"
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn pane_text_reads_a_long_output_from_its_tail() {
        let total = PANE_TEXT_TAIL_BYTES + 1000;
        let fake = FakeRex::start(1, move |_, m, p| match m {
            "com.superlogical.terminal.format" => {
                Answer::Ok(json!({"content": "old\n", "id": 7, "total": total, "eof": false}))
            }
            "com.superlogical.terminal.blob_read" => {
                assert_eq!(p["args"]["offset"], 1000);
                Answer::Ok(json!({"id": 7, "data": "partial\nnewest line\n",
                                  "total": total, "eof": true}))
            }
            _ => standard(m, p),
        });
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        let a1 = pane_of(&backend, "block:a1");
        let read = backend.pane_text(A, a1).unwrap();
        let PaneTextRead::Text(snapshot) = read else {
            panic!("expected text, got {read:?}");
        };
        assert_eq!(
            snapshot.text, "newest line\n",
            "the partial first line is dropped"
        );
        assert!(snapshot.clipped);
        drop(backend);
        fake.join();
    }

    #[test]
    fn tail_text_cuts_to_a_line_start_only_when_clipped() {
        assert_eq!(
            tail_text(b"a\nb\n", 10, false),
            ("a\nb\n".to_owned(), false)
        );
        assert_eq!(tail_text(b"xa\nb\n", 4, false), ("b\n".to_owned(), true));
        assert_eq!(tail_text(b"a\nb\n", 10, true), ("b\n".to_owned(), true));
        assert_eq!(tail_text(b"abc", 10, true), ("abc".to_owned(), true));
    }

    #[test]
    fn a_conflict_becomes_a_failed_ack() {
        let fake = FakeRex::start(1, |_, m, p| match m {
            "session.focus_block" | "session.new_split" => Answer::Fail("conflict", 409),
            "block.close" => Answer::Fail("brand_new", 422),
            _ => standard(m, p),
        });
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        let a1 = pane_of(&backend, "block:a1");
        let ack = backend.focus_pane(A, a1).unwrap();
        assert!(!ack.ok);
        let error = ack.error.unwrap();
        assert!(
            error.starts_with("focus_pane:") && error.contains("conflict"),
            "{error}"
        );
        let ack = backend.new_pane(A, false, None, None).unwrap();
        assert!(!ack.ok && ack.info.is_none());
        assert!(!backend.close_pane(A, a1).unwrap().ok);
        drop(backend);
        fake.join();
    }

    #[test]
    fn a_dropped_connection_is_an_error_and_the_next_call_reconnects() {
        let fake = FakeRex::start(2, |conn, m, p| {
            if conn == 0 && m == "session.focus_block" {
                return Answer::Drop;
            }
            standard(m, p)
        });
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        let a1 = pane_of(&backend, "block:a1");
        let err = backend.focus_pane(A, a1).unwrap_err();
        assert!(
            err.downcast_ref::<RexError>()
                .is_some_and(RexError::is_disconnected),
            "{err:#}"
        );
        let ack = backend.focus_pane(A, a1).unwrap();
        assert!(ack.ok, "{:?}", ack.error);
        let second: Vec<_> = fake
            .calls()
            .into_iter()
            .filter(|c| c.conn == 1)
            .map(|c| c.method)
            .collect();
        assert_eq!(
            second,
            ["session.attach_all", "session.focus_block"],
            "the new connection calls attach_all again before naming a session"
        );
        let first: Vec<_> = fake
            .calls()
            .into_iter()
            .filter(|c| c.conn == 0)
            .map(|c| c.method)
            .collect();
        assert_eq!(
            first.first().map(String::as_str),
            Some("session.attach_all")
        );
        drop(backend);
        fake.join();
    }

    #[test]
    fn building_a_backend_opens_no_connection() {
        // `muxrd start --daemonize` builds its backends in a launcher that
        // only checks and exits: a backend that dialled here would open a
        // connection, and its threads, in a process that never serves.
        let scratch = Scratch::new("lazy");
        let listener = scratch.listen();
        listener.set_nonblocking(true).unwrap();
        let backend = RexBackend::new(scratch.sock());
        assert_eq!(backend.socket(), scratch.sock());
        let pending = listener.accept();
        assert!(
            matches!(&pending, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "no connection may be waiting: {pending:?}"
        );
        assert!(lock(&backend.conn).is_none());
    }

    #[test]
    fn a_connection_inherited_from_another_process_is_replaced_not_used() {
        // Both connections stay open at once (the inherited one is never
        // closed), so each is served on a thread of its own.
        let scratch = Scratch::new("forked");
        let listener = scratch.listen();
        let log: Log = Arc::default();
        let server_log = Arc::clone(&log);
        let server = thread::spawn(move || {
            let mut serving = Vec::new();
            for conn in 0..2 {
                let mut ws = accept_ws(&listener, "/api/control", "rex.control.v1");
                let log = Arc::clone(&server_log);
                serving.push(thread::spawn(move || {
                    let hello = next_json(&mut ws);
                    assert_eq!(hello["type"], "hello");
                    ws.send(Message::text(welcome_json(1 << 20, 31))).unwrap();
                    serve(&mut ws, conn, &log, &mut |_, m, p| standard(m, p));
                }));
            }
            serving
        });
        let backend = RexBackend::new(scratch.sock());
        backend.list_sessions().unwrap();
        // What a fork leaves in the child: the slot is filled, but by a
        // process that is not this one.
        backend
            .conn_pid
            .store(std::process::id().wrapping_add(1), Ordering::Relaxed);
        backend.list_sessions().unwrap();
        let second: Vec<_> = lock(&log)
            .iter()
            .filter(|c| c.conn == 1)
            .map(|c| c.method.clone())
            .collect();
        assert_eq!(
            second,
            ["session.attach_all", "session.list"],
            "the call went to a connection this process opened"
        );
        assert_eq!(backend.conn_pid.load(Ordering::Relaxed), std::process::id());
        // The inherited connection was forgotten, never closed, so its
        // serving thread is left to end with the test process.
        drop(backend);
        drop(server.join().expect("accept thread"));
    }

    #[test]
    fn refusals_that_need_no_call() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        backend.query_layout(B).unwrap();
        let b1 = pane_of(&backend, "block:b1");
        let before = fake.calls().len();
        let ack = backend.write_to_pane(B, b1, vec![0xff, 0xfe]).unwrap();
        assert!(!ack.ok);
        assert!(ack.error.unwrap().contains("UTF-8"));
        let ack = backend.scroll_pane(B, b1, ScrollDir::HalfPageUp).unwrap();
        assert!(!ack.ok);
        assert!(ack.error.unwrap().contains("unsupported on rex"));
        assert!(
            !fake.methods()[before..]
                .iter()
                .any(|m| m.starts_with("com.superlogical"))
        );
        // A lone block has no split to resize: refused after one view read.
        let ack = backend
            .resize_pane(B, b1, ResizeKind::Increase, None)
            .unwrap();
        assert!(!ack.ok);
        assert!(!fake.methods().contains(&"session.resize_pane".to_owned()));
        // A name that is not a session uuid is refused before any call.
        let before = fake.calls().len();
        let Err(err) = backend.open_attach("work", 24, 80, false) else {
            panic!("an attach to a label must not open");
        };
        assert!(UnknownSession::in_chain(&err), "{err:#}");
        assert_eq!(fake.calls().len(), before);
        assert!(backend.supports_split_direction());
        drop(backend);
        fake.join();
    }

    #[test]
    fn docking_a_floating_pane_into_an_empty_layout_is_refused() {
        let fake = FakeRex::start(1, |_, m, p| {
            let session = p["session_id"].as_str().unwrap_or_default();
            if m == "session.view" {
                let mut v = view_of(session);
                let tiled = &mut v["windows"][0]["layers"][0];
                tiled["layout"] = Value::Null;
                tiled["blocks"] = json!([]);
                return Answer::Ok(v);
            }
            standard(m, p)
        });
        let backend = fake.backend();
        backend.query_layout(A).unwrap();
        let a3 = pane_of(&backend, "block:a3");
        let ack = backend.toggle_pane_floating(A, a3).unwrap();
        assert!(!ack.ok);
        assert!(!fake.methods().contains(&"session.move_block".to_owned()));
        drop(backend);
        fake.join();
    }

    #[test]
    fn session_not_found_from_rex_is_an_unknown_session() {
        let fake = FakeRex::start(1, |_, m, p| {
            if m == "session.view" {
                return Answer::Fail("session_not_found", 404);
            }
            standard(m, p)
        });
        let backend = fake.backend();
        backend.list_sessions().unwrap();
        let err = backend.query_layout(A).unwrap_err();
        assert!(UnknownSession::in_chain(&err), "{err:#}");
        assert_eq!(backend.display_name(A), None);
        drop(backend);
        fake.join();
    }

    #[test]
    fn backend_version_reads_the_server_and_degrades() {
        let fake = FakeRex::start(1, |_, m, p| standard(m, p));
        let backend = fake.backend();
        assert_eq!(backend.backend_version(), "1.0.1");
        drop(backend);
        fake.join();
        let scratch = Scratch::new("backend");
        assert_eq!(RexBackend::new(scratch.sock()).backend_version(), "unknown");
        assert!(RexBackend::connect(scratch.sock()).is_err());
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

    fn tiled_panes_tile(snap: &LayoutSnapshot) -> bool {
        let tab = snap.tabs.iter().find(|t| t.active).unwrap();
        let tiled: Vec<_> = tab.panes.iter().filter(|p| !p.is_floating).collect();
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

    /// Run against a live Rex server:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_backend_smoke -- --ignored --nocapture`
    ///
    /// Touches only the session it creates (label `muxr-smoke`) and destroys
    /// it at the end, also when an assertion fails.
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_backend_smoke() {
        let backend = RexBackend::from_env()
            .expect("MUXRD_REX_SOCKET must name a reachable rex socket that passes the check");
        let step = |name: &str, ack: Result<ActionAck>| -> ActionAck {
            let ack = ack.unwrap_or_else(|e| panic!("{name}: {e:#}"));
            println!("{name}: {ack:?}");
            assert!(ack.ok, "{name} failed: {:?}", ack.error);
            ack
        };

        let created = step("create_session", backend.create_session("muxr-smoke", None));
        let id = created.info.clone().unwrap();
        let bare = id
            .strip_prefix(REX_ID_PREFIX)
            .expect("info is rex:<uuid>")
            .to_owned();
        assert!(is_uuid(&bare), "{id}");
        let mut guard = KillOnDrop {
            backend: &backend,
            bare: Some(bare.clone()),
        };

        let listed = backend.list_sessions().unwrap();
        println!("list_sessions: {listed:?}");
        assert!(listed.iter().any(|(name, _)| *name == bare));
        assert_eq!(backend.display_name(&bare).as_deref(), Some("muxr-smoke"));

        let snap = backend.query_layout(&bare).unwrap();
        println!("query_layout: {snap:?}");
        assert_eq!(snap.tabs.len(), 1);
        assert_eq!(snap.tabs[0].panes.len(), 1);
        let first = PaneRef::terminal(snap.tabs[0].panes[0].id);

        step(
            "new_pane right",
            backend.new_pane(&bare, false, None, Some(SplitDirection::Right)),
        );
        step(
            "new_pane down",
            backend.new_pane(
                &bare,
                false,
                Some("smoke-down".into()),
                Some(SplitDirection::Down),
            ),
        );
        let snap = backend.query_layout(&bare).unwrap();
        println!("query_layout after splits: {snap:?}");
        let tiled = snap.tabs[0].panes.iter().filter(|p| !p.is_floating).count();
        assert_eq!(tiled, 3);
        assert!(
            tiled_panes_tile(&snap),
            "tiled panes leave a gap or overlap"
        );

        step(
            "fullscreen on",
            backend.toggle_pane_fullscreen(&bare, first),
        );
        let snap = backend.query_layout(&bare).unwrap();
        assert!(snap.tabs[0].fullscreen_active);
        step(
            "fullscreen off",
            backend.toggle_pane_fullscreen(&bare, first),
        );
        let snap = backend.query_layout(&bare).unwrap();
        assert!(!snap.tabs[0].fullscreen_active);

        step("float out", backend.toggle_pane_floating(&bare, first));
        let (floating, visible, _) = backend
            .pane_is_floating_with_visibility(&bare, first)
            .unwrap();
        assert!(floating && visible);
        step("float back", backend.toggle_pane_floating(&bare, first));
        let (floating, _, _) = backend
            .pane_is_floating_with_visibility(&bare, first)
            .unwrap();
        assert!(!floating);

        step(
            "resize_pane",
            backend.resize_pane(&bare, first, ResizeKind::Increase, None),
        );
        step(
            "rename_pane",
            backend.rename_pane(&bare, first, "smoke-pane".into()),
        );

        let tab = step("new_tab", backend.new_tab(&bare, None));
        let tab: u64 = tab.info.unwrap().parse().unwrap();
        step(
            "rename_tab",
            backend.rename_tab(&bare, tab, "smoke-tab".into()),
        );
        step("go_to_tab", backend.go_to_tab(&bare, tab));
        let snap = backend.query_layout(&bare).unwrap();
        let t = snap.tabs.iter().find(|t| t.tab_id == tab).unwrap();
        assert!(t.active && t.name == "smoke-tab");
        step("close_tab", backend.close_tab(&bare, tab));

        step(
            "write_to_pane",
            backend.write_to_pane(&bare, first, b"echo muxr-smoke\n".to_vec()),
        );
        step(
            "rename_session",
            backend.rename_session(&bare, "muxr-smoke-renamed".into()),
        );
        println!("backend_version: {}", backend.backend_version());

        guard.bare = None;
        step("kill_session", backend.kill_session(&bare));
        let listed = backend.list_sessions().unwrap();
        println!("list_sessions after kill: {listed:?}");
        assert!(!listed.iter().any(|(name, _)| *name == bare));
    }

    /// The client ids `session.list_clients` reports for `session_id`, read
    /// on `probe` (a connection that called `session.attach_all`).
    fn client_ids(probe: &ControlClient, session_id: &str) -> Vec<String> {
        let value = probe
            .call_timeout(
                "session.list_clients",
                api::session_payload(session_id),
                DEFAULT_CALL_TIMEOUT,
            )
            .expect("session.list_clients");
        println!("session.list_clients: {value}");
        value["clients"]
            .as_array()
            .map(|clients| {
                clients
                    .iter()
                    .filter_map(|c| c["client_id"].as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Run against a live Rex server:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_shared_connection -- --ignored --nocapture`
    ///
    /// The backend's shared connection joins no session: after
    /// `list_sessions`, `list_agents` and `query_layout` on a session it
    /// created, `session.list_clients` (read on a separate connection) does
    /// not list it, while a connection that does `session.attach` is listed.
    /// Also counts what an `attach_all` connection receives under each
    /// `event_scope` while the session works, to show `session` is the
    /// narrower. Touches only the session it creates (label `muxr-smoke`).
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_shared_connection_joins_no_session() {
        let backend = RexBackend::from_env()
            .expect("MUXRD_REX_SOCKET must name a reachable rex socket that passes the check");
        // The constructor does not connect: a first call opens the shared
        // connection the client id is read from.
        backend
            .list_sessions()
            .expect("list_sessions opens the shared connection");
        let shared_id = lock(&backend.conn)
            .as_ref()
            .and_then(|c| c.info().client_id.clone())
            .expect("the welcome names the shared connection's client");

        // Two probes, one per scope, ready before the session exists. A
        // response's `seq` is the last event the server queued for that
        // connection, unknown event types included, so it counts them all.
        let scoped = |scope: &str| {
            let client = ControlClient::connect(backend.socket(), DEFAULT_CONNECT_TIMEOUT)
                .expect("probe connect");
            client
                .call_timeout(
                    method::SESSION_ATTACH_ALL,
                    json!({ "event_scope": scope }),
                    DEFAULT_CALL_TIMEOUT,
                )
                .expect("probe attach_all");
            client
        };
        let events_so_far = |probe: &ControlClient| {
            probe
                .call_reply(
                    method::SERVER_VERSION,
                    Value::Null,
                    std::time::Instant::now() + DEFAULT_CALL_TIMEOUT,
                )
                .expect("server.version")
                .seq
        };
        let session_probe = scoped("session");
        let all_probe = scoped("all");
        let base = (events_so_far(&session_probe), events_so_far(&all_probe));

        let created = backend.create_session("muxr-smoke", None).unwrap();
        assert!(created.ok, "{created:?}");
        let bare = created
            .info
            .unwrap()
            .strip_prefix(REX_ID_PREFIX)
            .expect("info is rex:<uuid>")
            .to_owned();
        let _guard = KillOnDrop {
            backend: &backend,
            bare: Some(bare.clone()),
        };
        let session_id = format!("{SESSION_PREFIX}{bare}");

        // Named after the connection's one attach_all, never joined.
        assert!(
            backend
                .list_sessions()
                .unwrap()
                .iter()
                .any(|(n, _)| *n == bare)
        );
        println!("list_agents: {:?}", backend.list_agents(&bare).unwrap());
        let snap = backend.query_layout(&bare).unwrap();
        let pane = PaneRef::terminal(snap.tabs[0].panes[0].id);
        let ack = backend
            .write_to_pane(
                &bare,
                pane,
                b"printf '\\033]0;muxr-smoke-title\\007'; echo hi\n".to_vec(),
            )
            .unwrap();
        assert!(ack.ok, "{ack:?}");
        assert!(
            backend
                .new_pane(&bare, false, None, Some(SplitDirection::Right))
                .unwrap()
                .ok
        );
        assert!(backend.query_layout(&bare).unwrap().tabs[0].panes.len() == 2);

        let listed = client_ids(&session_probe, &session_id);
        println!("shared connection client {shared_id}; session clients {listed:?}");
        assert!(
            !listed.contains(&shared_id),
            "the shared connection joined the session: {listed:?}"
        );

        // Control: a connection that joins is listed under the same id form.
        let joiner = ControlClient::connect(backend.socket(), DEFAULT_CONNECT_TIMEOUT).unwrap();
        joiner
            .call_timeout(
                method::SESSION_ATTACH,
                api::session_payload(&session_id),
                DEFAULT_CALL_TIMEOUT,
            )
            .expect("session.attach");
        let joiner_id = joiner.info().client_id.clone().expect("joiner id");
        let listed = client_ids(&session_probe, &session_id);
        assert!(listed.contains(&joiner_id), "{joiner_id} in {listed:?}");
        assert!(!listed.contains(&shared_id), "{listed:?}");
        drop(joiner);

        // What each scope delivered while the session worked. The joiner's
        // `client_joined` alone reaches scope `all` and never `session`.
        std::thread::sleep(Duration::from_millis(500));
        let in_session = events_so_far(&session_probe) - base.0;
        let in_all = events_so_far(&all_probe) - base.1;
        println!("events while the session worked: scope session {in_session}, scope all {in_all}");
        assert!(
            in_session < in_all,
            "scope session ({in_session}) must deliver fewer events than scope all ({in_all})"
        );
        drop((session_probe, all_probe));
    }
}
