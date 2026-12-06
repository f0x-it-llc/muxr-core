//! [`ControlClient`]: one control connection to a Rex server.
//!
//! ## Opening
//! [`ControlClient::connect`] upgrades `/api/control` with the subprotocol
//! `rex.control.v1`, sends muxrd's hello (revision 31 only, under 512 bytes,
//! no reconnect token) and requires a welcome for `rex.control.v1` at API
//! revision 31 before anything else is sent. A server that closes instead
//! (status 1008 when no revision is shared) fails the connect with its
//! reason. The welcome's `limits.max_message_bytes`, capped at muxrd's own
//! [`CLIENT_MAX_MESSAGE_BYTES`], bounds both directions: a larger incoming
//! message breaks the connection, a larger request fails alone with
//! [`RexError::TooLarge`] before it is sent, as the spec asks.
//!
//! ## Calls
//! [`ControlClient::call`] sends a request with a fresh string id and blocks
//! until its response or the caller's deadline, whichever is first. Responses
//! may arrive in any order with events between them: a reader thread routes
//! each response to its waiting caller by id and drops one whose caller has
//! given up. Sends go through the WebSocket writer's outbox (see
//! [`super::ws`]), so no call blocks on the socket past its deadline.
//!
//! ## Events
//! [`ControlClient::connect_with_events`] also returns an [`EventReceiver`].
//! The reader delivers every event of a known type, in `seq` order, to a
//! channel bounded in count and in bytes. Nothing is ever dropped to make
//! room: on overflow the client closes the connection and reports
//! [`RexError::Disconnected`], matching the server's own rule that a client
//! more than 8 MiB of events behind is cut off. Unknown message and event
//! types, and unknown fields, are skipped.
//!
//! [`ControlClient::connect_with_event_filter`] queues only the events a
//! caller-supplied [`EventFilter`] accepts, decided on each event as it is
//! read: the rest are dropped at the reader exactly as [`ControlClient::connect`]
//! drops every event, and never count against the queue's bounds. An owner
//! that drains its queue only now and then names just what it needs, so a
//! busy session cannot overflow it.
//!
//! ## Liveness
//! There is no reconnect logic. When the connection ends — a close frame, the
//! socket closing, a failed write or an event overflow — every pending call
//! and every later one fails at once with [`RexError::Disconnected`] and the
//! event channel disconnects; the owner may call `connect` again. Dropping
//! the client sends a close frame, shuts the socket down and joins both
//! threads. Frames are never logged (they carry terminal content), and the
//! welcome's reconnect token is never even decoded.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::api::{
    self, API_REVISION, CONTROL_PROTOCOL, ErrorCode, Event, EventEnvelope, Hello, Request,
    ServerMessage, Welcome,
};
use super::ws::{self, CONTROL_ENDPOINT, WsError, WsMessage, WsReader, WsWriter};

/// Deadline for a call when the caller has no better one.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// Deadline for opening a connection through to its welcome.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// muxrd's own bound on one message, whatever the server allows.
pub const CLIENT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
/// Events queued for the owner before the connection is closed.
pub const EVENT_QUEUE_CAP: usize = 16 * 1024;
/// Event bytes queued for the owner before the connection is closed: the
/// server's own backlog limit.
pub const EVENT_QUEUE_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Bytes of requests waiting for the socket before a send waits.
const MAX_OUTBOX_BYTES: usize = 2 * 1024 * 1024;
/// How long one frame write may stall before the connection is declared dead.
const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(10);

// ─── Errors ──────────────────────────────────────────────────────────────────

/// Why a call or connect failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RexError {
    /// The server answered with an error. Branch on `code`; for
    /// [`ErrorCode::Other`] go by `status`.
    Server {
        code: ErrorCode,
        message: String,
        status: u16,
    },
    /// The connection is gone (or was never usable): transport loss, a close
    /// frame, a failed write or an event overflow. Connect again.
    Disconnected(String),
    /// No response before the caller's deadline. The connection stays up; the
    /// server may still run the request.
    DeadlineExceeded { method: String },
    /// The request is larger than the connection's message limit; it was not
    /// sent and the connection stays up.
    TooLarge { bytes: usize, limit: usize },
    /// Opening the connection failed: socket, upgrade, hello or welcome.
    Connect(String),
    /// The server's answer could not be decoded.
    Protocol(String),
}

impl RexError {
    /// The server's error code, for a server error.
    pub fn code(&self) -> Option<&ErrorCode> {
        match self {
            Self::Server { code, .. } => Some(code),
            _ => None,
        }
    }

    /// True for a lost connection, as opposed to a refused or slow request.
    #[cfg(test)]
    pub fn is_disconnected(&self) -> bool {
        matches!(self, Self::Disconnected(_))
    }

    /// True when the server says the thing named does not exist: one of the
    /// three not-found codes, or an unknown code with status 404.
    #[cfg(test)]
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::Server { code, status, .. } => match code {
                ErrorCode::NotFound | ErrorCode::SessionNotFound | ErrorCode::MethodNotFound => {
                    true
                }
                ErrorCode::Other(_) => *status == 404,
                _ => false,
            },
            _ => false,
        }
    }
}

impl fmt::Display for RexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server {
                code,
                message,
                status,
            } => write!(f, "rex error {} ({status}): {message}", code.as_str()),
            Self::Disconnected(why) => write!(f, "rex connection lost: {why}"),
            Self::DeadlineExceeded { method } => write!(f, "rex call {method} timed out"),
            Self::TooLarge { bytes, limit } => write!(
                f,
                "rex request of {bytes} bytes exceeds the {limit}-byte message limit"
            ),
            Self::Connect(why) => write!(f, "rex connect failed: {why}"),
            Self::Protocol(why) => write!(f, "rex protocol error: {why}"),
        }
    }
}

impl std::error::Error for RexError {}

// ─── Events ──────────────────────────────────────────────────────────────────

struct Queued {
    event: EventEnvelope,
    bytes: usize,
}

/// The receiving end of a client's event channel. It disconnects when the
/// connection ends.
pub struct EventReceiver {
    rx: Receiver<Queued>,
    queued_bytes: Arc<AtomicUsize>,
}

impl fmt::Debug for EventReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventReceiver").finish_non_exhaustive()
    }
}

impl EventReceiver {
    fn take(&self, queued: Queued) -> EventEnvelope {
        self.queued_bytes.fetch_sub(queued.bytes, Ordering::AcqRel);
        queued.event
    }

    /// The next event, waiting up to `timeout`.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<EventEnvelope, RecvTimeoutError> {
        self.rx.recv_timeout(timeout).map(|q| self.take(q))
    }

    /// The next event if one is queued.
    pub fn try_recv(&self) -> Result<EventEnvelope, mpsc::TryRecvError> {
        self.rx.try_recv().map(|q| self.take(q))
    }

    /// Bytes of events queued and not yet taken.
    #[cfg(test)]
    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes.load(Ordering::Acquire)
    }
}

/// Which events a connection queues: `true` keeps one, `false` drops it at
/// the reader, as a connection without events drops them all.
pub type EventFilter = fn(&Event) -> bool;

/// The reader's side of the event channel.
struct EventSink {
    tx: SyncSender<Queued>,
    queued_bytes: Arc<AtomicUsize>,
    max_bytes: usize,
    /// Only the events it accepts are queued; `None` queues every one.
    accept: Option<EventFilter>,
}

impl EventSink {
    fn accepts(&self, event: &Event) -> bool {
        self.accept.is_none_or(|accept| accept(event))
    }
}

/// Bounds of the event channel; tests shrink them.
#[derive(Debug, Clone, Copy)]
struct EventBounds {
    cap: usize,
    max_bytes: usize,
}

const DEFAULT_EVENT_BOUNDS: EventBounds = EventBounds {
    cap: EVENT_QUEUE_CAP,
    max_bytes: EVENT_QUEUE_MAX_BYTES,
};

fn event_channel(bounds: EventBounds, accept: Option<EventFilter>) -> (EventSink, EventReceiver) {
    let (tx, rx) = mpsc::sync_channel(bounds.cap);
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    (
        EventSink {
            tx,
            queued_bytes: Arc::clone(&queued_bytes),
            max_bytes: bounds.max_bytes,
            accept,
        },
        EventReceiver { rx, queued_bytes },
    )
}

// ─── The client ──────────────────────────────────────────────────────────────

/// A response: its payload (`Null` when the server sent none) and the `seq`
/// of the last event queued before the request started.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub seq: u64,
    pub payload: Value,
}

type Slot = SyncSender<Result<Reply, RexError>>;

/// Calls waiting for a response, and why the connection died once it has.
#[derive(Default)]
struct CallTable {
    pending: HashMap<String, Slot>,
    dead: Option<String>,
}

struct Inner {
    calls: Mutex<CallTable>,
    next_id: AtomicU64,
}

impl Inner {
    fn calls(&self) -> MutexGuard<'_, CallTable> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Mark the connection dead and fail every pending call. The first
    /// reason wins.
    fn kill(&self, why: &str) {
        let pending = {
            let mut calls = self.calls();
            if calls.dead.is_none() {
                calls.dead = Some(why.to_owned());
            }
            std::mem::take(&mut calls.pending)
        };
        let reason = self.dead_reason().unwrap_or_else(|| why.to_owned());
        for (_, slot) in pending {
            let _ = slot.try_send(Err(RexError::Disconnected(reason.clone())));
        }
    }

    fn dead_reason(&self) -> Option<String> {
        self.calls().dead.clone()
    }
}

/// What the welcome told this connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionInfo {
    /// The server-side client id; `None` from a server that cannot resume
    /// clients.
    pub client_id: Option<String>,
    /// The largest message either side may send on this connection.
    pub max_message_bytes: usize,
    /// The optional behaviours the server supports.
    pub features: Vec<String>,
}

/// One control connection. Cheap calls take `&self`, so it can be shared
/// behind an `Arc` by threads that call concurrently.
pub struct ControlClient {
    inner: Arc<Inner>,
    writer: Option<WsWriter>,
    reader: Option<JoinHandle<()>>,
    info: ConnectionInfo,
}

impl fmt::Debug for ControlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlClient")
            .field("client_id", &self.info.client_id)
            .finish_non_exhaustive()
    }
}

impl ControlClient {
    /// Open a control connection on `socket`, through to the welcome, within
    /// `timeout`. Events are not delivered: whatever the server sends is
    /// read and dropped.
    pub fn connect(socket: &Path, timeout: Duration) -> Result<Self, RexError> {
        Self::open(socket, timeout, None, None)
    }

    /// [`Self::connect`], with every event of a known type delivered to the
    /// returned receiver.
    #[cfg(test)]
    pub fn connect_with_events(
        socket: &Path,
        timeout: Duration,
    ) -> Result<(Self, EventReceiver), RexError> {
        Self::connect_with_bounds(socket, timeout, DEFAULT_EVENT_BOUNDS, None)
    }

    /// [`Self::connect`], with only the events of a known type that `accept`
    /// keeps delivered to the returned receiver. Every other event is dropped
    /// by the reader and never counts against the queue's bounds.
    pub fn connect_with_event_filter(
        socket: &Path,
        timeout: Duration,
        accept: EventFilter,
    ) -> Result<(Self, EventReceiver), RexError> {
        let (sink, receiver) = event_channel(DEFAULT_EVENT_BOUNDS, Some(accept));
        Ok((Self::open(socket, timeout, Some(sink), None)?, receiver))
    }

    /// [`Self::connect`], with every event of a known type delivered to the
    /// returned receiver, and the connection declared dead once `idle` passes
    /// without a single frame from the server (a ping counts). The server pings
    /// every 120 s, so an idle bound above that only fires on a silent peer.
    pub fn connect_with_events_idle(
        socket: &Path,
        timeout: Duration,
        idle: Duration,
    ) -> Result<(Self, EventReceiver), RexError> {
        Self::connect_with_bounds(socket, timeout, DEFAULT_EVENT_BOUNDS, Some(idle))
    }

    fn connect_with_bounds(
        socket: &Path,
        timeout: Duration,
        bounds: EventBounds,
        idle: Option<Duration>,
    ) -> Result<(Self, EventReceiver), RexError> {
        let (sink, receiver) = event_channel(bounds, None);
        Ok((Self::open(socket, timeout, Some(sink), idle)?, receiver))
    }

    fn open(
        socket: &Path,
        timeout: Duration,
        events: Option<EventSink>,
        idle: Option<Duration>,
    ) -> Result<Self, RexError> {
        let deadline = Instant::now() + timeout;
        let shown = socket.display();
        let connect_err =
            |what: &str, e: WsError| RexError::Connect(format!("{shown}: {what}: {e}"));
        let timed_out = || RexError::Connect(format!("{shown}: no welcome within {timeout:?}"));
        let left = || {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_else(timed_out)
        };

        let mut conn = ws::connect(socket, CONTROL_ENDPOINT, CONTROL_PROTOCOL, timeout)
            .map_err(|e| connect_err("open", e))?;
        let hello = Hello::muxrd()
            .to_json()
            .map_err(|e| RexError::Connect(format!("{shown}: {e}")))?;
        conn.set_write_timeout(Some(left()?))
            .map_err(|e| connect_err("hello", e))?;
        conn.send_text(&hello)
            .map_err(|e| connect_err("hello", e))?;

        let welcome = loop {
            conn.set_read_timeout(Some(left()?))
                .map_err(|e| connect_err("welcome", e))?;
            match conn.recv() {
                Ok(WsMessage::Text(text)) => break read_welcome(&text, &shown.to_string())?,
                Ok(WsMessage::Binary(_)) => continue,
                Err(WsError::Timeout) => return Err(timed_out()),
                Err(WsError::Closed { code, reason }) => {
                    return Err(RexError::Connect(format!(
                        "{shown}: the server closed the connection instead of welcoming it \
                         (status {}{}{})",
                        code.map_or_else(|| "none".to_owned(), |c| c.to_string()),
                        if reason.is_empty() { "" } else { ": " },
                        reason
                    )));
                }
                Err(e) => return Err(connect_err("welcome", e)),
            }
        };
        let max_message_bytes = usize::try_from(welcome.limits.max_message_bytes)
            .unwrap_or(usize::MAX)
            .min(CLIENT_MAX_MESSAGE_BYTES);
        conn.set_max_message_size(max_message_bytes);
        conn.set_read_timeout(None)
            .and_then(|()| conn.set_write_timeout(None))
            .map_err(|e| connect_err("configure", e))?;
        let (reader, writer) = conn
            .split(WRITE_STALL_TIMEOUT, MAX_OUTBOX_BYTES.max(max_message_bytes))
            .map_err(|e| connect_err("split", e))?;
        if idle.is_some() {
            // Every frame, pings included, is a socket read: a read that
            // times out means the server has sent nothing for `idle`.
            reader
                .set_read_timeout(idle)
                .map_err(|e| connect_err("configure", e))?;
        }

        let inner = Arc::new(Inner {
            calls: Mutex::new(CallTable::default()),
            next_id: AtomicU64::new(1),
        });
        let reader_inner = Arc::clone(&inner);
        let reader = thread::Builder::new()
            .name("rex-control-reader".into())
            .spawn(move || reader_loop(reader, &reader_inner, events, idle))
            .map_err(|e| RexError::Connect(format!("{shown}: spawn reader thread: {e}")))?;
        let info = ConnectionInfo {
            client_id: welcome.client.map(|c| c.id),
            max_message_bytes,
            features: welcome.features,
        };
        log::debug!(
            "rex: control connection open on {shown} (message limit {max_message_bytes} bytes)"
        );
        Ok(Self {
            inner,
            writer: Some(writer),
            reader: Some(reader),
            info,
        })
    }

    /// What the welcome said.
    #[cfg(test)]
    pub fn info(&self) -> &ConnectionInfo {
        &self.info
    }

    /// The server-side client id the welcome gave this connection.
    pub fn client_id(&self) -> Option<&str> {
        self.info.client_id.as_deref()
    }

    /// False once the connection has ended.
    pub fn is_alive(&self) -> bool {
        self.inner.dead_reason().is_none()
    }

    /// Why the connection ended, once it has.
    pub fn disconnect_reason(&self) -> Option<String> {
        self.inner.dead_reason()
    }

    /// Call `method` with `payload` (`Null` for none) and wait until
    /// `deadline` for its result.
    pub fn call(&self, method: &str, payload: Value, deadline: Instant) -> Result<Value, RexError> {
        self.call_reply(method, payload, deadline)
            .map(|r| r.payload)
    }

    /// [`Self::call`] with a timeout instead of a deadline.
    pub fn call_timeout(
        &self,
        method: &str,
        payload: Value,
        timeout: Duration,
    ) -> Result<Value, RexError> {
        self.call(method, payload, Instant::now() + timeout)
    }

    /// [`Self::call`], keeping the response's `seq` for combining the result
    /// with events.
    pub fn call_reply(
        &self,
        method: &str,
        payload: Value,
        deadline: Instant,
    ) -> Result<Reply, RexError> {
        let id = format!("m{}", self.inner.next_id.fetch_add(1, Ordering::Relaxed));
        let text = serde_json::to_string(&Request::new(&id, method, &payload))
            .map_err(|e| RexError::Protocol(format!("encode {method}: {e}")))?;
        if text.len() > self.info.max_message_bytes {
            return Err(RexError::TooLarge {
                bytes: text.len(),
                limit: self.info.max_message_bytes,
            });
        }
        let (slot, answer) = mpsc::sync_channel(1);
        {
            let mut calls = self.inner.calls();
            if let Some(why) = &calls.dead {
                return Err(RexError::Disconnected(why.clone()));
            }
            calls.pending.insert(id.clone(), slot);
        }
        let deadline_exceeded = || RexError::DeadlineExceeded {
            method: method.to_owned(),
        };

        let Some(writer) = self.writer.as_ref() else {
            self.forget(&id);
            return Err(RexError::Disconnected("client is shutting down".into()));
        };
        match writer.send_text(&text, deadline) {
            Ok(()) => {}
            Err(WsError::Timeout) => {
                self.forget(&id);
                return Err(deadline_exceeded());
            }
            Err(e) => {
                self.forget(&id);
                let why = self.inner.dead_reason().unwrap_or_else(|| e.to_string());
                return Err(RexError::Disconnected(why));
            }
        }

        let wait = deadline.saturating_duration_since(Instant::now());
        match answer.recv_timeout(wait) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => {
                self.forget(&id);
                // The reader may have answered between the timeout and the
                // removal: take that answer rather than lose it.
                answer
                    .try_recv()
                    .unwrap_or_else(|_| Err(deadline_exceeded()))
            }
            Err(RecvTimeoutError::Disconnected) => Err(RexError::Disconnected(
                self.inner
                    .dead_reason()
                    .unwrap_or_else(|| "connection closed".into()),
            )),
        }
    }

    /// Drop a call's slot; a response arriving later is discarded.
    fn forget(&self, id: &str) {
        self.inner.calls().pending.remove(id);
    }
}

impl Drop for ControlClient {
    fn drop(&mut self) {
        self.inner.kill("client closed");
        // Dropping the writer sends a close frame, shuts the socket down and
        // joins the writer thread; the reader then sees the end and exits.
        drop(self.writer.take());
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

/// Decode and check the welcome.
fn read_welcome(text: &str, shown: &str) -> Result<Welcome, RexError> {
    let welcome = match api::parse_server_message(text) {
        Ok(ServerMessage::Welcome(w)) => w,
        Ok(_) => {
            return Err(RexError::Connect(format!(
                "{shown}: the server's first message is not a welcome"
            )));
        }
        // The welcome carries the reconnect token: never echo the frame.
        Err(e) => {
            return Err(RexError::Connect(format!(
                "{shown}: undecodable welcome ({})",
                e.classify_name()
            )));
        }
    };
    if welcome.protocol != CONTROL_PROTOCOL {
        return Err(RexError::Connect(format!(
            "{shown}: welcome is for protocol {:?}, not {CONTROL_PROTOCOL}",
            welcome.protocol
        )));
    }
    if welcome.api_revision != API_REVISION {
        return Err(RexError::Connect(format!(
            "{shown}: the server chose API revision {}, muxrd speaks only {API_REVISION}",
            welcome.api_revision
        )));
    }
    Ok(welcome)
}

/// A short name for a JSON error's class, never its input.
trait ClassifyName {
    fn classify_name(&self) -> &'static str;
}

impl ClassifyName for serde_json::Error {
    fn classify_name(&self) -> &'static str {
        match self.classify() {
            serde_json::error::Category::Io => "io",
            serde_json::error::Category::Syntax => "syntax",
            serde_json::error::Category::Data => "data",
            serde_json::error::Category::Eof => "eof",
        }
    }
}

// ─── The reader thread ───────────────────────────────────────────────────────

fn reader_loop(
    mut reader: WsReader,
    inner: &Inner,
    events: Option<EventSink>,
    idle: Option<Duration>,
) {
    let why = loop {
        let text = match reader.recv() {
            Ok(WsMessage::Text(text)) => text,
            Ok(WsMessage::Binary(_)) => {
                log::debug!("rex: skipping a binary message on the control connection");
                continue;
            }
            Err(WsError::Timeout) => match idle {
                // The idle bound passed without a frame: the server is gone.
                Some(idle) => {
                    let why = format!("no frame from the server for {}s", idle.as_secs_f32());
                    reader.abort(&why);
                    break why;
                }
                // No read timeout is set; treat one as a spurious wake-up.
                None => continue,
            },
            Err(e) => break e.to_string(),
        };
        match api::parse_server_message(&text) {
            Ok(ServerMessage::Response(response)) => deliver_response(inner, response),
            Ok(ServerMessage::Event(event)) => {
                if event.is_unknown() {
                    log::debug!("rex: skipping event seq {} of an unknown type", event.seq);
                    continue;
                }
                let Some(sink) = events.as_ref().filter(|sink| sink.accepts(&event.event)) else {
                    continue;
                };
                if let Err(why) = deliver_event(sink, event, text.len()) {
                    log::warn!("rex: {why}; closing the control connection");
                    reader.abort(&why);
                    break why;
                }
            }
            Ok(ServerMessage::Welcome(_)) => {
                log::debug!("rex: skipping a second welcome");
            }
            Ok(ServerMessage::Unknown(kind)) => {
                log::debug!("rex: skipping a message of unknown type {kind:?}");
            }
            Err(e) => {
                log::warn!(
                    "rex: skipping an undecodable control message ({} bytes, {})",
                    text.len(),
                    e.classify_name()
                );
            }
        }
    };
    log::info!("rex: control connection ended: {why}");
    inner.kill(&why);
    // `events` drops here, disconnecting the owner's receiver.
}

fn deliver_response(inner: &Inner, response: api::Response) {
    let slot = inner.calls().pending.remove(&response.id);
    let Some(slot) = slot else {
        log::debug!("rex: dropping a response to no waiting call");
        return;
    };
    let result = match response.error {
        Some(error) => Err(RexError::Server {
            code: error.code,
            message: error.message,
            status: error.status,
        }),
        None => Ok(Reply {
            seq: response.seq,
            payload: response.payload.unwrap_or(Value::Null),
        }),
    };
    let _ = slot.try_send(result);
}

/// Queue an event for the owner; `Err` means the queue overflowed.
fn deliver_event(sink: &EventSink, event: EventEnvelope, bytes: usize) -> Result<(), String> {
    let queued = sink.queued_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
    if queued > sink.max_bytes {
        sink.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
        return Err(format!(
            "event backlog passed {} bytes unread",
            sink.max_bytes
        ));
    }
    match sink.tx.try_send(Queued { event, bytes }) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(_)) => {
            sink.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            Err("event backlog passed its count limit unread".to_owned())
        }
        // The owner dropped its receiver: it no longer wants events.
        Err(TrySendError::Disconnected(_)) => {
            sink.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            Ok(())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::sync::mpsc::TryRecvError;

    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;

    use serde_json::json;
    use tungstenite::protocol::CloseFrame;
    use tungstenite::protocol::frame::coding::CloseCode;
    use tungstenite::{Message, WebSocket};

    use super::super::api::{Event, SessionEvent};
    use super::super::ws::tests::{Scratch, accept_ws};

    pub(crate) type ServerWs = WebSocket<UnixStream>;

    const T: Duration = Duration::from_secs(5);

    pub(crate) fn welcome_json(limit: u64, revision: u32) -> String {
        json!({
            "type": "welcome", "protocol": "rex.control.v1",
            "limits": {"max_message_bytes": limit},
            "client": {"id": "client:test", "reconnect_token": "tok-SECRET"},
            "api_revision": revision, "api_server_revision": 31, "api_min_revision": 0
        })
        .to_string()
    }

    /// Read the next text message as JSON, skipping control frames.
    pub(crate) fn next_json(ws: &mut ServerWs) -> Value {
        loop {
            match ws.read().expect("server read") {
                Message::Text(t) => return serde_json::from_str(t.as_str()).unwrap(),
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                Message::Binary(_) => panic!("client sent binary"),
                Message::Close(_) => panic!("client closed early"),
            }
        }
    }

    pub(crate) fn send(ws: &mut ServerWs, value: Value) {
        ws.send(Message::text(value.to_string())).unwrap();
    }

    /// A fake rex server on a temp socket: it accepts one connection, checks
    /// the upgrade and the hello, sends the welcome, then runs `script`.
    pub(crate) struct Fake {
        _scratch: Scratch,
        pub(crate) path: PathBuf,
        handle: Option<JoinHandle<()>>,
    }

    impl Fake {
        pub(crate) fn start(script: impl FnOnce(&mut ServerWs) + Send + 'static) -> Self {
            Self::start_with_welcome(welcome_json(1 << 20, 31), script)
        }

        pub(crate) fn start_with_welcome(
            welcome: String,
            script: impl FnOnce(&mut ServerWs) + Send + 'static,
        ) -> Self {
            let scratch = Scratch::new("ctl");
            let path = scratch.sock();
            let listener = scratch.listen();
            let handle = thread::spawn(move || {
                let mut ws = accept_ws(&listener, "/api/control", "rex.control.v1");
                let hello = next_json(&mut ws);
                assert_eq!(hello["type"], "hello");
                assert_eq!(hello["api_revision"], 31);
                assert_eq!(hello["api_min_revision"], 31);
                assert_eq!(hello["client"]["name"], "muxrd");
                ws.send(Message::text(welcome)).unwrap();
                script(&mut ws);
            });
            Self {
                _scratch: scratch,
                path,
                handle: Some(handle),
            }
        }

        /// Join the server thread, surfacing its assertion failures.
        pub(crate) fn join(mut self) {
            if let Some(h) = self.handle.take() {
                h.join().expect("fake server panicked");
            }
        }
    }

    pub(crate) fn response(id: &Value, payload: Value) -> Value {
        json!({"type": "response", "id": id, "seq": 0, "payload": payload})
    }

    pub(crate) fn event(seq: u64, payload: Value) -> Value {
        json!({"type": "event", "seq": seq, "payload": payload})
    }

    fn session_event(seq: u64, kind: &str, payload: Value) -> Value {
        event(
            seq,
            json!({"type": "session_event", "payload": {
                "session_id": "session:s", "event": {"type": kind, "payload": payload}}}),
        )
    }

    /// Hold the server end open until the client hangs up.
    pub(crate) fn drain(ws: &mut ServerWs) {
        while ws.read().is_ok() {}
    }

    #[test]
    fn a_call_gets_its_own_response_with_events_and_strangers_interleaved() {
        let fake = Fake::start(|ws| {
            let req = next_json(ws);
            assert_eq!(req["type"], "request");
            assert_eq!(req["method"], "session.list");
            assert!(req["id"].is_string());
            assert!(req.get("payload").is_none(), "a null payload is left out");
            send(
                ws,
                session_event(1, "block_created", json!({"block_id": "block:b"})),
            );
            send(
                ws,
                response(&json!("not-a-pending-id"), json!({"wrong": true})),
            );
            send(
                ws,
                json!({"type": "response", "id": req["id"], "seq": 1,
                            "payload": {"sessions": []}, "unknown_field": 1}),
            );
            drain(ws);
        });
        let (client, events) = ControlClient::connect_with_events(&fake.path, T).unwrap();
        assert_eq!(client.info().client_id.as_deref(), Some("client:test"));
        assert_eq!(client.info().max_message_bytes, 1 << 20);
        let reply = client
            .call_reply("session.list", Value::Null, Instant::now() + T)
            .unwrap();
        assert_eq!(reply.payload, json!({"sessions": []}));
        assert_eq!(reply.seq, 1);
        let ev = events.recv_timeout(T).unwrap();
        assert_eq!(ev.seq, 1);
        assert!(matches!(
            ev.event,
            Event::Session(ref s) if matches!(s.event, SessionEvent::BlockCreated(ref b) if b.block_id == "block:b")
        ));
        drop(client);
        fake.join();
    }

    #[test]
    fn concurrent_calls_are_matched_by_id_when_answered_out_of_order() {
        let fake = Fake::start(|ws| {
            let a = next_json(ws);
            let b = next_json(ws);
            // Answer the second first, with an event between.
            send(ws, response(&b["id"], json!({"echo": b["method"]})));
            send(
                ws,
                session_event(1, "session_view_changed", json!({"revision": 3})),
            );
            send(ws, response(&a["id"], json!({"echo": a["method"]})));
            drain(ws);
        });
        let client = Arc::new(ControlClient::connect(&fake.path, T).unwrap());
        let calls: Vec<_> = ["first.method", "second.method"]
            .into_iter()
            .map(|m| {
                let c = Arc::clone(&client);
                thread::spawn(move || (m, c.call_timeout(m, json!({"k": 1}), T)))
            })
            .collect();
        for call in calls {
            let (method, result) = call.join().unwrap();
            assert_eq!(result.unwrap(), json!({"echo": method}));
        }
        drop(Arc::try_unwrap(client).unwrap());
        fake.join();
    }

    #[test]
    fn every_documented_error_code_reaches_the_caller() {
        let codes = [
            ("bad_request", 400, ErrorCode::BadRequest),
            ("not_found", 404, ErrorCode::NotFound),
            ("method_not_found", 404, ErrorCode::MethodNotFound),
            ("session_not_found", 404, ErrorCode::SessionNotFound),
            ("conflict", 409, ErrorCode::Conflict),
            ("not_supported", 400, ErrorCode::NotSupported),
            ("refused", 403, ErrorCode::Refused),
            ("client_unavailable", 409, ErrorCode::ClientUnavailable),
            ("too_large", 413, ErrorCode::TooLarge),
            ("revision_too_low", 400, ErrorCode::RevisionTooLow),
            ("timeout", 504, ErrorCode::Timeout),
            ("internal", 500, ErrorCode::Internal),
            (
                "brand_new_code",
                404,
                ErrorCode::Other("brand_new_code".into()),
            ),
        ];
        let script: Vec<(&'static str, u16)> = codes.iter().map(|(w, s, _)| (*w, *s)).collect();
        let fake = Fake::start(move |ws| {
            for (wire, status) in script {
                let req = next_json(ws);
                send(
                    ws,
                    json!({"type": "response", "id": req["id"], "seq": 0,
                    "error": {"code": wire, "message": format!("msg {wire}"), "status": status}}),
                );
            }
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        for (wire, status, code) in codes {
            let err = client.call_timeout("x.y", Value::Null, T).unwrap_err();
            assert_eq!(
                err,
                RexError::Server {
                    code: code.clone(),
                    message: format!("msg {wire}"),
                    status,
                }
            );
            assert!(!err.is_disconnected());
            let expect_not_found = matches!(
                code,
                ErrorCode::NotFound | ErrorCode::SessionNotFound | ErrorCode::MethodNotFound
            ) || wire == "brand_new_code";
            assert_eq!(err.is_not_found(), expect_not_found, "{wire}");
        }
        assert!(client.is_alive());
        drop(client);
        fake.join();
    }

    #[test]
    fn unknown_types_and_fields_are_skipped() {
        let fake = Fake::start(|ws| {
            let req = next_json(ws);
            send(ws, json!({"type": "gossip", "payload": {"x": 1}}));
            send(
                ws,
                event(1, json!({"type": "from_the_future", "payload": {"x": 1}})),
            );
            send(
                ws,
                session_event(2, "brand_new_session_event", json!({"y": 2})),
            );
            ws.send(Message::binary(vec![0u8, 1, 2])).unwrap();
            send(ws, json!({"type": "event", "seq": "not-a-number"}));
            send(
                ws,
                json!({"type": "event", "seq": 3, "extra": [1, 2],
                "payload": {"type": "session_destroyed", "payload":
                    {"session_id": "session:gone", "why": "later field"}}}),
            );
            send(ws, response(&req["id"], json!({})));
            drain(ws);
        });
        let (client, events) = ControlClient::connect_with_events(&fake.path, T).unwrap();
        client.call_timeout("sync", Value::Null, T).unwrap();
        let ev = events.recv_timeout(T).unwrap();
        assert_eq!(ev.seq, 3);
        assert!(
            matches!(ev.event, Event::SessionDestroyed(ref s) if s.session_id == "session:gone")
        );
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
        assert!(client.is_alive());
        drop(client);
        fake.join();
    }

    #[test]
    fn a_server_that_closes_mid_call_yields_disconnected_within_the_deadline() {
        let fake = Fake::start(|ws| {
            let _req = next_json(ws);
            // Drop the socket without a close frame.
        });
        let (client, events) = ControlClient::connect_with_events(&fake.path, T).unwrap();
        let started = Instant::now();
        let err = client
            .call(
                "session.view",
                json!({"session_id": "s"}),
                Instant::now() + T,
            )
            .unwrap_err();
        assert!(err.is_disconnected(), "{err}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
        // Later calls fail fast too, and the event channel disconnects.
        let started = Instant::now();
        assert!(
            client
                .call_timeout("x", Value::Null, T)
                .unwrap_err()
                .is_disconnected()
        );
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(
            events.recv_timeout(T).unwrap_err(),
            RecvTimeoutError::Disconnected
        );
        assert!(!client.is_alive());
        drop(client);
        fake.join();
    }

    #[test]
    fn a_close_frame_mid_call_reports_its_reason() {
        let fake = Fake::start(|ws| {
            let _req = next_json(ws);
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::Policy,
                reason: "event backlog exceeded".into(),
            }));
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        let err = client.call_timeout("x", Value::Null, T).unwrap_err();
        let RexError::Disconnected(why) = err else {
            panic!("{err}")
        };
        assert!(
            why.contains("1008") && why.contains("event backlog exceeded"),
            "{why}"
        );
        drop(client);
        fake.join();
    }

    #[test]
    fn a_silent_server_times_the_call_out_and_the_late_answer_is_dropped() {
        let fake = Fake::start(|ws| {
            let slow = next_json(ws);
            let fast = next_json(ws);
            // The late answer to the timed-out call must not reach the next one.
            send(ws, response(&slow["id"], json!({"late": true})));
            send(ws, response(&fast["id"], json!({"fast": true})));
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        let started = Instant::now();
        let err = client
            .call_timeout("slow", Value::Null, Duration::from_millis(200))
            .unwrap_err();
        assert_eq!(
            err,
            RexError::DeadlineExceeded {
                method: "slow".into()
            }
        );
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(200) && took < Duration::from_secs(2),
            "{took:?}"
        );
        assert!(client.is_alive());
        assert_eq!(
            client.call_timeout("fast", Value::Null, T).unwrap(),
            json!({"fast": true})
        );
        drop(client);
        fake.join();
    }

    #[test]
    fn an_oversized_request_fails_alone() {
        let fake = Fake::start_with_welcome(welcome_json(65_536, 31), |ws| {
            let req = next_json(ws);
            assert_eq!(req["method"], "small");
            send(ws, response(&req["id"], json!({"ok": true})));
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        assert_eq!(client.info().max_message_bytes, 65_536);
        let big = json!({"data": "x".repeat(70_000)});
        let err = client.call_timeout("big", big, T).unwrap_err();
        assert!(
            matches!(err, RexError::TooLarge { limit: 65_536, .. }),
            "{err}"
        );
        assert_eq!(
            client.call_timeout("small", Value::Null, T).unwrap(),
            json!({"ok": true})
        );
        drop(client);
        fake.join();
    }

    #[test]
    fn an_event_overflow_closes_the_connection_without_dropping_events() {
        let fake = Fake::start(|ws| {
            // The events go out while the owner is blocked in a call, so
            // nothing reads them before the fourth overflows the queue.
            let _req = next_json(ws);
            for seq in 1..=4 {
                send(
                    ws,
                    session_event(seq, "block_closed", json!({"block_id": "block:b"})),
                );
            }
            drain(ws);
        });
        let bounds = EventBounds {
            cap: 3,
            max_bytes: 1 << 20,
        };
        let (client, events) =
            ControlClient::connect_with_bounds(&fake.path, T, bounds, None).unwrap();
        let err = client.call_timeout("go", Value::Null, T).unwrap_err();
        assert!(err.is_disconnected(), "{err}");
        // The three queued events stay readable, in order, then the channel ends.
        for seq in 1..=3 {
            assert_eq!(events.recv_timeout(T).unwrap().seq, seq);
        }
        assert_eq!(
            events.recv_timeout(T).unwrap_err(),
            RecvTimeoutError::Disconnected
        );
        assert!(
            client
                .call_timeout("x", Value::Null, T)
                .unwrap_err()
                .is_disconnected()
        );
        assert!(
            client
                .disconnect_reason()
                .unwrap()
                .contains("event backlog")
        );
        drop(client);
        fake.join();
    }

    #[test]
    fn an_event_byte_overflow_closes_the_connection() {
        let fake = Fake::start(|ws| {
            send(
                ws,
                session_event(
                    1,
                    "block_event",
                    json!({
                "block_id": "block:b", "name": "big", "payload": {"x": "y".repeat(2048)}}),
                ),
            );
            drain(ws);
        });
        let bounds = EventBounds {
            cap: 100,
            max_bytes: 1024,
        };
        let (client, events) =
            ControlClient::connect_with_bounds(&fake.path, T, bounds, None).unwrap();
        assert_eq!(
            events.recv_timeout(T).unwrap_err(),
            RecvTimeoutError::Disconnected
        );
        assert!(!client.is_alive());
        drop(client);
        fake.join();
    }

    #[test]
    fn a_filtered_connection_queues_only_accepted_events_and_never_overflows() {
        // More rejected events than the queue holds, sent while the owner
        // drains nothing, between two accepted ones.
        let rejected = u64::try_from(EVENT_QUEUE_CAP).unwrap() + 3_616;
        assert!(rejected >= 20_000);
        let fake = Fake::start(move |ws| {
            let owner = json!({"block_id": "block:b", "owner": "client:x"});
            send(ws, session_event(1, "block_owner_changed", owner.clone()));
            for n in 0..rejected {
                send(
                    ws,
                    session_event(2 + n, "session_view_changed", json!({"revision": n})),
                );
            }
            send(
                ws,
                session_event(2 + rejected, "block_owner_changed", owner),
            );
            let req = next_json(ws);
            send(ws, response(&req["id"], json!({})));
            drain(ws);
        });
        let owner_changes: EventFilter = |event| matches!(event, Event::Session(s) if matches!(s.event, SessionEvent::BlockOwnerChanged(_)));
        let (client, events) =
            ControlClient::connect_with_event_filter(&fake.path, T, owner_changes).unwrap();
        // The reply comes after every event, so all of them have been read.
        client.call_timeout("sync", Value::Null, T).unwrap();
        assert!(client.is_alive(), "{:?}", client.disconnect_reason());
        let first = events.try_recv().unwrap();
        assert_eq!(first.seq, 1);
        assert!(matches!(
            first.event,
            Event::Session(ref s) if matches!(s.event, SessionEvent::BlockOwnerChanged(ref c) if c.block_id == "block:b")
        ));
        assert_eq!(events.try_recv().unwrap().seq, 2 + rejected);
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(events.queued_bytes(), 0);
        drop(client);
        fake.join();
    }

    #[test]
    fn a_client_without_an_event_receiver_ignores_events() {
        let fake = Fake::start(|ws| {
            for seq in 1..=50 {
                send(
                    ws,
                    session_event(seq, "block_closed", json!({"block_id": "b"})),
                );
            }
            let req = next_json(ws);
            send(ws, response(&req["id"], json!(1)));
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        assert_eq!(client.call_timeout("x", Value::Null, T).unwrap(), json!(1));
        assert!(client.is_alive());
        drop(client);
        fake.join();
    }

    #[test]
    fn a_wrong_welcome_revision_fails_the_connect() {
        let fake = Fake::start_with_welcome(welcome_json(1 << 20, 30), drain);
        let err = ControlClient::connect(&fake.path, T).unwrap_err();
        let RexError::Connect(why) = err else {
            panic!("{err}")
        };
        assert!(why.contains("revision 30"), "{why}");
        assert!(!why.contains("SECRET"));
        fake.join();
    }

    #[test]
    fn a_server_that_refuses_the_hello_fails_the_connect_with_its_reason() {
        let scratch = Scratch::new("ctl");
        let path = scratch.sock();
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, "/api/control", "rex.control.v1");
            let _hello = next_json(&mut ws);
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::Policy,
                reason: "no common API revision: update the server".into(),
            }));
            drain(&mut ws);
        });
        let err = ControlClient::connect(&path, T).unwrap_err();
        let RexError::Connect(why) = err else {
            panic!("{err}")
        };
        assert!(
            why.contains("1008") && why.contains("no common API revision"),
            "{why}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn a_server_that_never_welcomes_times_the_connect_out() {
        let fake = Fake::start_with_welcome(String::new(), drain);
        // An empty "welcome" text is undecodable: the connect fails at once.
        let err = ControlClient::connect(&fake.path, T).unwrap_err();
        assert!(
            matches!(err, RexError::Connect(ref w) if w.contains("undecodable")),
            "{err}"
        );
        fake.join();

        let scratch = Scratch::new("ctl");
        let path = scratch.sock();
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, "/api/control", "rex.control.v1");
            drain(&mut ws);
        });
        let started = Instant::now();
        let err = ControlClient::connect(&path, Duration::from_millis(300)).unwrap_err();
        assert!(
            matches!(err, RexError::Connect(ref w) if w.contains("no welcome")),
            "{err}"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        handle.join().unwrap();
    }

    #[test]
    fn a_silent_server_is_declared_dead_after_the_idle_bound() {
        let fake = Fake::start(drain);
        let idle = Duration::from_millis(300);
        let (client, events) =
            ControlClient::connect_with_events_idle(&fake.path, T, idle).unwrap();
        let started = Instant::now();
        assert_eq!(
            events.recv_timeout(T).unwrap_err(),
            RecvTimeoutError::Disconnected
        );
        assert!(started.elapsed() >= idle, "{:?}", started.elapsed());
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(!client.is_alive());
        assert!(
            client.disconnect_reason().unwrap().contains("no frame"),
            "{:?}",
            client.disconnect_reason()
        );
        drop(client);
        fake.join();
    }

    #[test]
    fn pings_keep_an_idle_bounded_connection_alive() {
        let (stop_tx, stop_rx) = mpsc::channel::<()>();
        let fake = Fake::start(move |ws| {
            while stop_rx.recv_timeout(Duration::from_millis(100)).is_err() {
                if ws.send(Message::Ping(vec![1].into())).is_err() {
                    return;
                }
            }
            drain(ws);
        });
        let idle = Duration::from_millis(400);
        let (client, events) =
            ControlClient::connect_with_events_idle(&fake.path, T, idle).unwrap();
        assert_eq!(
            events
                .recv_timeout(Duration::from_millis(1200))
                .unwrap_err(),
            RecvTimeoutError::Timeout
        );
        assert!(client.is_alive());
        stop_tx.send(()).unwrap();
        drop(client);
        fake.join();
    }

    #[test]
    fn a_missing_socket_fails_the_connect() {
        let scratch = Scratch::new("ctl");
        let err = ControlClient::connect(&scratch.sock(), T).unwrap_err();
        assert!(matches!(err, RexError::Connect(_)), "{err}");
    }

    /// Run against a live Rex server on devbox:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_control_smoke -- --ignored --nocapture`
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_control_smoke() {
        let socket = super::super::paths::RexSocket::resolve_checked()
            .expect("MUXRD_REX_SOCKET must name a rex socket that passes the ownership check");
        let client = ControlClient::connect(&socket.path, DEFAULT_CONNECT_TIMEOUT)
            .expect("connect and welcome");
        println!("welcome: {:?}", client.info());
        let version = client
            .call_timeout(
                api::method::SERVER_VERSION,
                Value::Null,
                DEFAULT_CALL_TIMEOUT,
            )
            .expect("server.version");
        let parsed: api::ServerVersion = serde_json::from_value(version.clone()).unwrap();
        println!("server.version: {version}");
        assert!(!parsed.rex_version.is_empty());
        let sessions = client
            .call_timeout(api::method::SESSION_LIST, Value::Null, DEFAULT_CALL_TIMEOUT)
            .expect("session.list");
        let parsed: api::SessionList = serde_json::from_value(sessions.clone()).unwrap();
        println!(
            "session.list: {sessions} ({} sessions)",
            parsed.sessions.len()
        );
    }
}
