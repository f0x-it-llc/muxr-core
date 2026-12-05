//! A blocking WebSocket over a Unix socket, for Rex's `/api/control` and
//! `/api/data` endpoints.
//!
//! ## The socket check
//! [`connect`] is the one place a rex connection is dialled: every control
//! connection (the backend's, each attach's, the event kernel's, the
//! detection probe's) and every data connection, reconnects and resumes
//! included, goes through it. It runs [`check_socket`] on the path first and
//! refuses with [`WsError::Refused`], naming the path, before a byte is sent
//! to a socket another user owns or can reach.
//!
//! ## The upgrade
//! [`connect`] writes the HTTP/1.1 upgrade itself: `Host: localhost` (any host
//! name works over a Unix socket), the one `Sec-WebSocket-Protocol` the caller
//! names, and no `Sec-WebSocket-Extensions`, so no compression is offered and
//! none can be accepted. The answer must be `101` with a matching
//! `Sec-WebSocket-Accept`, the same subprotocol back, and no extension; bytes
//! the server sent after the response head (a welcome can follow at once) are
//! handed to the frame codec, never dropped. Framing is tungstenite's
//! [`WebSocketContext`], driven over the socket directly; tungstenite's own
//! client handshake is not used because it hides those trailing bytes.
//!
//! ## One owner: [`WsConn`]
//! Read and write timeouts are the socket's own and settable; a timed-out read
//! is [`WsError::Timeout`] and leaves the connection usable. Pings are answered
//! inside [`WsConn::recv`]: tungstenite queues the pong and it is flushed
//! before `recv` returns to waiting.
//!
//! ## Split: [`WsReader`] and [`WsWriter`]
//! The control connection reads and writes at the same time, from different
//! threads, so [`WsConn::split`] divides it. Both halves share the one frame
//! codec behind a mutex that is never held across socket I/O: the reader reads
//! raw bytes outside the lock and feeds them to the codec through an in-memory
//! stream; a sender encodes its frame into memory under the lock. Encoded
//! frames (and the pongs and close replies the reader produces) go to a
//! bounded outbox that one writer thread drains, so no caller ever blocks on
//! the socket: a send waits for outbox room only until its own deadline. A
//! write that stalls for the writer's stall timeout, or fails, shuts the
//! socket down, which the reader then sees as the end of the connection.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tungstenite::Message;
use tungstenite::handshake::client::generate_key;
use tungstenite::handshake::derive_accept_key;
use tungstenite::protocol::frame::coding::CloseCode;
use tungstenite::protocol::{CloseFrame, Role, WebSocketConfig, WebSocketContext};

use super::paths::check_socket;

/// Rex's control endpoint.
pub const CONTROL_ENDPOINT: &str = "/api/control";
/// Rex's data endpoint.
pub const DATA_ENDPOINT: &str = "/api/data";

/// Longest upgrade response head accepted.
const MAX_RESPONSE_HEAD_BYTES: usize = 16 * 1024;
/// Largest incoming message before a limit is set with
/// [`WsConn::set_max_message_size`]: every Rex server accepts 64 KiB and this
/// one sends up to 1 MiB.
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 1024 * 1024;
/// Bytes read from the socket per read on the split reader.
const READ_CHUNK: usize = 16 * 1024;
/// How long dropping a [`WsWriter`] waits for its queued frames to go out.
const SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

// ─── Errors and messages ─────────────────────────────────────────────────────

/// A WebSocket failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsError {
    /// The operation did not finish within its timeout; the connection is
    /// still usable.
    Timeout,
    /// The connection ended: a close frame (with its code and reason) or the
    /// socket closing under it (`code: None`).
    Closed { code: Option<u16>, reason: String },
    /// The upgrade failed: refused, malformed, or not finished in time.
    Handshake(String),
    /// The socket failed muxrd's ownership check (the reason names its
    /// path); nothing was dialled.
    Refused(String),
    /// Any other I/O or protocol failure; the connection is unusable.
    Broken(String),
}

impl fmt::Display for WsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("timed out"),
            Self::Closed {
                code: Some(code),
                reason,
            } if reason.is_empty() => {
                write!(f, "closed with status {code}")
            }
            Self::Closed {
                code: Some(code),
                reason,
            } => write!(f, "closed with status {code}: {reason}"),
            Self::Closed { code: None, reason } => write!(f, "closed: {reason}"),
            Self::Handshake(why) => write!(f, "websocket upgrade failed: {why}"),
            Self::Refused(why) => write!(f, "refused to connect: {why}"),
            Self::Broken(why) => write!(f, "websocket failed: {why}"),
        }
    }
}

impl std::error::Error for WsError {}

/// A data message. Pings, pongs and close frames are handled internally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    Text(String),
    Binary(Vec<u8>),
}

fn is_timeout(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}

fn closed_by(frame: Option<CloseFrame>) -> WsError {
    match frame {
        Some(frame) => WsError::Closed {
            code: Some(u16::from(frame.code)),
            reason: frame.reason.as_str().to_owned(),
        },
        None => WsError::Closed {
            code: None,
            reason: "close frame without a status".to_owned(),
        },
    }
}

fn map_err(e: tungstenite::Error) -> WsError {
    use tungstenite::error::ProtocolError;
    match e {
        tungstenite::Error::Io(e) if is_timeout(&e) => WsError::Timeout,
        tungstenite::Error::ConnectionClosed | tungstenite::Error::AlreadyClosed => {
            WsError::Closed {
                code: None,
                reason: "connection closed".to_owned(),
            }
        }
        tungstenite::Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            WsError::Closed {
                code: None,
                reason: "connection closed without a close frame".to_owned(),
            }
        }
        tungstenite::Error::Protocol(ProtocolError::SendAfterClosing) => WsError::Closed {
            code: None,
            reason: "connection is closing".to_owned(),
        },
        other => WsError::Broken(other.to_string()),
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn remaining(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
}

/// `EINVAL`, as a raw OS error.
const EINVAL: i32 = 22;

/// A socket-timeout change that failed only because the peer is gone.
///
/// macOS answers `setsockopt(SO_RCVTIMEO / SO_SNDTIMEO)` with `EINVAL` on a
/// socket whose peer has already closed. What the peer sent before closing
/// (the last output, the close frame and its code) is still there to read,
/// and the next read or write reports the end by itself, so the failed
/// timeout change is not an error. Linux never refuses the call this way.
fn peer_gone_is_ok(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.raw_os_error() == Some(EINVAL) => Ok(()),
        other => other,
    }
}

/// A socket timeout: `None` blocks; zero (which the socket refuses) becomes
/// one millisecond.
fn socket_timeout(timeout: Option<Duration>) -> Option<Duration> {
    timeout.map(|d| d.max(Duration::from_millis(1)))
}

// ─── The upgrade ─────────────────────────────────────────────────────────────

/// Connect to `socket` and upgrade `endpoint` (`/api/control` or `/api/data`)
/// to a WebSocket speaking `subprotocol`, all within `timeout`. A socket that
/// fails [`check_socket`] is refused before it is dialled (see the module
/// docs).
///
/// The returned connection has no read or write timeout set.
pub fn connect(
    socket: &Path,
    endpoint: &str,
    subprotocol: &str,
    timeout: Duration,
) -> Result<WsConn, WsError> {
    validate_request_parts(endpoint, subprotocol)?;
    check_socket(socket).map_err(|e| WsError::Refused(format!("{e:#}")))?;
    let deadline = Instant::now() + timeout;
    let mut sock = UnixStream::connect(socket)
        .map_err(|e| WsError::Broken(format!("connect {}: {e}", socket.display())))?;
    let leftover = upgrade(&mut sock, endpoint, subprotocol, deadline)?;
    peer_gone_is_ok(sock.set_read_timeout(None))
        .and_then(|()| peer_gone_is_ok(sock.set_write_timeout(None)))
        .map_err(|e| WsError::Broken(format!("clear socket timeouts: {e}")))?;
    let config = WebSocketConfig::default()
        .write_buffer_size(0)
        .max_message_size(Some(DEFAULT_MAX_MESSAGE_BYTES))
        .max_frame_size(Some(DEFAULT_MAX_MESSAGE_BYTES));
    Ok(WsConn {
        sock,
        ctx: WebSocketContext::from_partially_read(leftover, Role::Client, Some(config)),
    })
}

/// An endpoint is an absolute path and a subprotocol a token: neither may
/// carry anything that would break the request line or a header.
fn validate_request_parts(endpoint: &str, subprotocol: &str) -> Result<(), WsError> {
    let printable = |s: &str| s.bytes().all(|b| b.is_ascii_graphic());
    if !endpoint.starts_with('/') || !printable(endpoint) {
        return Err(WsError::Handshake(format!("invalid endpoint {endpoint:?}")));
    }
    if subprotocol.is_empty() || !printable(subprotocol) || subprotocol.contains(',') {
        return Err(WsError::Handshake(format!(
            "invalid subprotocol {subprotocol:?}"
        )));
    }
    Ok(())
}

/// Send the upgrade request and read the response head; returns the bytes
/// that followed the head.
fn upgrade(
    sock: &mut UnixStream,
    endpoint: &str,
    subprotocol: &str,
    deadline: Instant,
) -> Result<Vec<u8>, WsError> {
    let timed_out = || WsError::Handshake("timed out".to_owned());
    let key = generate_key();
    let request = format!(
        "GET {endpoint} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: {subprotocol}\r\n\
         \r\n"
    );
    peer_gone_is_ok(sock.set_write_timeout(Some(remaining(deadline).ok_or_else(timed_out)?)))
        .map_err(|e| WsError::Handshake(format!("set write timeout: {e}")))?;
    sock.write_all(request.as_bytes()).map_err(|e| {
        if is_timeout(&e) {
            timed_out()
        } else {
            WsError::Handshake(format!("send upgrade request: {e}"))
        }
    })?;

    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = find_head_end(&buf) {
            break pos;
        }
        if buf.len() > MAX_RESPONSE_HEAD_BYTES {
            return Err(WsError::Handshake(format!(
                "response head longer than {MAX_RESPONSE_HEAD_BYTES} bytes"
            )));
        }
        peer_gone_is_ok(sock.set_read_timeout(Some(remaining(deadline).ok_or_else(timed_out)?)))
            .map_err(|e| WsError::Handshake(format!("set read timeout: {e}")))?;
        match sock.read(&mut chunk) {
            Ok(0) => {
                return Err(WsError::Handshake(
                    "server closed the connection before answering the upgrade".to_owned(),
                ));
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) if is_timeout(&e) => return Err(timed_out()),
            Err(e) => return Err(WsError::Handshake(format!("read upgrade response: {e}"))),
        }
    };
    let head = std::str::from_utf8(&buf[..head_end])
        .map_err(|_| WsError::Handshake("response head is not UTF-8".to_owned()))?;
    check_upgrade_response(head, &key, subprotocol)?;
    Ok(buf.split_off(head_end + 4))
}

/// Index of the `\r\n\r\n` that ends the response head.
fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Check an upgrade response head (without its closing blank line).
fn check_upgrade_response(head: &str, key: &str, subprotocol: &str) -> Result<(), WsError> {
    let fail = |why: String| Err(WsError::Handshake(why));
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or_default();
    let status = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") {
        return fail(format!("not an HTTP response: {}", shown(status_line)));
    }
    if status != "101" {
        return fail(format!("server answered {}", shown(status_line)));
    }

    let mut upgrade = None;
    let mut connection = None;
    let mut accept = None;
    let mut protocol = None;
    let mut extensions = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return fail(format!("malformed header line {}", shown(line)));
        };
        let value = value.trim();
        let name = name.trim();
        let slot = if name.eq_ignore_ascii_case("upgrade") {
            &mut upgrade
        } else if name.eq_ignore_ascii_case("connection") {
            &mut connection
        } else if name.eq_ignore_ascii_case("sec-websocket-accept") {
            &mut accept
        } else if name.eq_ignore_ascii_case("sec-websocket-protocol") {
            &mut protocol
        } else if name.eq_ignore_ascii_case("sec-websocket-extensions") {
            &mut extensions
        } else {
            continue;
        };
        *slot = Some(value);
    }

    if !upgrade.is_some_and(|v| v.eq_ignore_ascii_case("websocket")) {
        return fail("response lacks 'Upgrade: websocket'".to_owned());
    }
    if !connection.is_some_and(|v| {
        v.split(',')
            .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
    }) {
        return fail("response lacks 'Connection: Upgrade'".to_owned());
    }
    if accept != Some(derive_accept_key(key.as_bytes()).as_str()) {
        return fail("Sec-WebSocket-Accept does not match the request key".to_owned());
    }
    match protocol {
        Some(p) if p == subprotocol => {}
        Some(p) => {
            return fail(format!(
                "server chose subprotocol {} instead of {subprotocol}",
                shown(p)
            ));
        }
        None => return fail(format!("server did not accept subprotocol {subprotocol}")),
    }
    if let Some(ext) = extensions {
        return fail(format!(
            "server enabled extension {} that was not offered",
            shown(ext)
        ));
    }
    Ok(())
}

/// Server-supplied text for an error message: escaped and cut to 120 chars.
fn shown(text: &str) -> String {
    let escaped: String = text.escape_debug().collect();
    match escaped.char_indices().nth(120) {
        Some((cut, _)) => format!("\"{}…\"", &escaped[..cut]),
        None => format!("\"{escaped}\""),
    }
}

// ─── One owner ───────────────────────────────────────────────────────────────

/// An open WebSocket owned by one thread.
pub struct WsConn {
    sock: UnixStream,
    ctx: WebSocketContext,
}

impl fmt::Debug for WsConn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsConn").finish_non_exhaustive()
    }
}

impl WsConn {
    /// Bound each read; `None` blocks until data arrives.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), WsError> {
        peer_gone_is_ok(self.sock.set_read_timeout(socket_timeout(timeout)))
            .map_err(|e| WsError::Broken(format!("set read timeout: {e}")))
    }

    /// Make reads return at once: with `true`, a [`Self::recv`] that finds no
    /// whole message already received is [`WsError::Timeout`] without
    /// waiting, and a message cut short keeps its bytes for the next read.
    pub fn set_nonblocking(&self, nonblocking: bool) -> Result<(), WsError> {
        self.sock
            .set_nonblocking(nonblocking)
            .map_err(|e| WsError::Broken(format!("set non-blocking: {e}")))
    }

    /// Bound each write; `None` blocks until the peer takes the bytes.
    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> Result<(), WsError> {
        peer_gone_is_ok(self.sock.set_write_timeout(socket_timeout(timeout)))
            .map_err(|e| WsError::Broken(format!("set write timeout: {e}")))
    }

    /// The largest message (and frame) accepted from the peer.
    pub fn set_max_message_size(&mut self, bytes: usize) {
        self.ctx.set_config(|c| {
            c.max_message_size = Some(bytes);
            c.max_frame_size = Some(bytes);
        });
    }

    /// The next text or binary message, answering pings on the way.
    pub fn recv(&mut self) -> Result<WsMessage, WsError> {
        loop {
            match self.ctx.read(&mut self.sock) {
                Ok(Message::Text(text)) => return Ok(WsMessage::Text(text.as_str().to_owned())),
                Ok(Message::Binary(bytes)) => return Ok(WsMessage::Binary(bytes.to_vec())),
                Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => {
                    // Push the queued pong out now rather than on the next call.
                    match self.ctx.flush(&mut self.sock) {
                        Ok(()) => {}
                        Err(tungstenite::Error::Io(e)) if is_timeout(&e) => {}
                        Err(e) => return Err(map_err(e)),
                    }
                }
                Ok(Message::Close(frame)) => {
                    let _ = self.ctx.flush(&mut self.sock);
                    return Err(closed_by(frame));
                }
                Err(e) => return Err(map_err(e)),
            }
        }
    }

    /// Send one text message.
    pub fn send_text(&mut self, text: &str) -> Result<(), WsError> {
        self.send(Message::text(text))
    }

    /// Send one binary message.
    pub fn send_binary(&mut self, bytes: &[u8]) -> Result<(), WsError> {
        self.send(Message::binary(bytes.to_vec()))
    }

    fn send(&mut self, message: Message) -> Result<(), WsError> {
        self.ctx
            .write(&mut self.sock, message)
            .and_then(|()| self.ctx.flush(&mut self.sock))
            .map_err(map_err)
    }

    /// Send a normal close frame (best effort) and drop the connection.
    pub fn close(mut self) {
        let frame = CloseFrame {
            code: CloseCode::Normal,
            reason: "".into(),
        };
        if self.ctx.close(&mut self.sock, Some(frame)).is_ok() {
            let _ = self.ctx.flush(&mut self.sock);
        }
        let _ = self.sock.shutdown(Shutdown::Both);
    }

    /// Divide the connection into a reader for one thread and a writer any
    /// thread can send through.
    ///
    /// A writer thread drains the outbox; a frame write that does not finish
    /// within `write_stall` (or fails) shuts the socket down. A send waits for
    /// room in the outbox (`max_outbox_bytes`, a single frame always fits an
    /// empty one) until its deadline. The read timeout set on this connection
    /// carries over to the reader.
    pub fn split(
        self,
        write_stall: Duration,
        max_outbox_bytes: usize,
    ) -> Result<(WsReader, WsWriter), WsError> {
        let clone = |what: &str| {
            self.sock
                .try_clone()
                .map_err(|e| WsError::Broken(format!("clone socket for {what}: {e}")))
        };
        let write_sock = clone("the writer")?;
        let control_sock = clone("shutdown")?;
        peer_gone_is_ok(write_sock.set_write_timeout(socket_timeout(Some(write_stall))))
            .map_err(|e| WsError::Broken(format!("set write timeout: {e}")))?;
        let shared = Arc::new(Shared {
            ctx: Mutex::new(self.ctx),
            outbox: Mutex::new(Outbox::default()),
            changed: Condvar::new(),
            sock: control_sock,
        });
        let writer_shared = Arc::clone(&shared);
        let thread = thread::Builder::new()
            .name("rex-ws-writer".into())
            .spawn(move || writer_loop(write_sock, &writer_shared))
            .map_err(|e| WsError::Broken(format!("spawn writer thread: {e}")))?;
        let reader = WsReader {
            sock: self.sock,
            shared: Arc::clone(&shared),
            input: Vec::new(),
            pos: 0,
        };
        let writer = WsWriter {
            shared,
            max_outbox_bytes,
            thread: Some(thread),
        };
        Ok((reader, writer))
    }
}

// ─── Split ───────────────────────────────────────────────────────────────────

/// State both halves of a split connection share.
struct Shared {
    /// The one frame codec. Never held across socket I/O.
    ctx: Mutex<WebSocketContext>,
    outbox: Mutex<Outbox>,
    /// Signalled on every outbox change (frame queued or taken, state change).
    changed: Condvar,
    /// A handle used only to shut the socket down.
    sock: UnixStream,
}

#[derive(Default)]
struct Outbox {
    frames: VecDeque<Vec<u8>>,
    bytes: usize,
    /// No more sends; the writer exits once the queue is empty.
    closing: bool,
    /// The connection failed: why. Every later send fails with it.
    broken: Option<String>,
    /// The writer thread has exited.
    finished: bool,
}

impl Shared {
    /// Queue `frame`, waiting for room until `deadline`. `force` queues it
    /// regardless of the bound (pongs and close frames).
    fn enqueue(
        &self,
        frame: Vec<u8>,
        cap: usize,
        deadline: Option<Instant>,
        force: bool,
    ) -> Result<(), WsError> {
        if frame.is_empty() {
            return Ok(());
        }
        let mut outbox = lock(&self.outbox);
        loop {
            if let Some(why) = &outbox.broken {
                return Err(WsError::Closed {
                    code: None,
                    reason: why.clone(),
                });
            }
            if outbox.closing {
                return Err(WsError::Closed {
                    code: None,
                    reason: "connection is closing".to_owned(),
                });
            }
            if force || outbox.bytes == 0 || outbox.bytes + frame.len() <= cap {
                outbox.bytes += frame.len();
                outbox.frames.push_back(frame);
                self.changed.notify_all();
                return Ok(());
            }
            let Some(wait) = deadline.and_then(remaining) else {
                return Err(WsError::Timeout);
            };
            outbox = self
                .changed
                .wait_timeout(outbox, wait)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Mark the connection failed and shut the socket down, which ends the
    /// reader's blocking read and the writer's loop.
    fn abort(&self, why: &str) {
        {
            let mut outbox = lock(&self.outbox);
            if outbox.broken.is_none() {
                outbox.broken = Some(why.to_owned());
            }
            outbox.frames.clear();
            outbox.bytes = 0;
            self.changed.notify_all();
        }
        let _ = self.sock.shutdown(Shutdown::Both);
    }
}

fn writer_loop(mut sock: UnixStream, shared: &Shared) {
    loop {
        let frame = {
            let mut outbox = lock(&shared.outbox);
            loop {
                if outbox.broken.is_some() {
                    break None;
                }
                if let Some(frame) = outbox.frames.pop_front() {
                    outbox.bytes -= frame.len();
                    shared.changed.notify_all();
                    break Some(frame);
                }
                if outbox.closing {
                    break None;
                }
                outbox = shared
                    .changed
                    .wait(outbox)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };
        let Some(frame) = frame else { break };
        if let Err(e) = sock.write_all(&frame) {
            let why = if is_timeout(&e) {
                "write stalled: the server stopped reading".to_owned()
            } else {
                format!("write failed: {e}")
            };
            log::debug!("rex websocket: {why}");
            shared.abort(&why);
            break;
        }
    }
    let mut outbox = lock(&shared.outbox);
    outbox.finished = true;
    shared.changed.notify_all();
}

/// An in-memory stream that feeds already-read bytes to the codec and
/// collects what the codec writes.
struct Feed<'a> {
    input: &'a [u8],
    pos: usize,
    output: Vec<u8>,
}

impl<'a> Feed<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            pos: 0,
            output: Vec::new(),
        }
    }
}

impl Read for Feed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rest = &self.input[self.pos..];
        if rest.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let n = rest.len().min(buf.len());
        buf[..n].copy_from_slice(&rest[..n]);
        self.pos += n;
        Ok(n)
    }
}

impl Write for Feed<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.output.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The receiving half of a split connection; one thread owns it.
pub struct WsReader {
    sock: UnixStream,
    shared: Arc<Shared>,
    /// Bytes read from the socket that the codec has not taken yet.
    input: Vec<u8>,
    pos: usize,
}

impl fmt::Debug for WsReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsReader").finish_non_exhaustive()
    }
}

impl WsReader {
    /// Bound each socket read; `None` blocks until data arrives or the
    /// connection is shut down.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), WsError> {
        peer_gone_is_ok(self.sock.set_read_timeout(socket_timeout(timeout)))
            .map_err(|e| WsError::Broken(format!("set read timeout: {e}")))
    }

    /// The next text or binary message. Pongs and close replies go out
    /// through the writer's outbox.
    pub fn recv(&mut self) -> Result<WsMessage, WsError> {
        loop {
            let (result, consumed, output) = {
                let mut ctx = lock(&self.shared.ctx);
                let mut feed = Feed::new(&self.input[self.pos..]);
                let result = ctx.read(&mut feed);
                if !matches!(&result, Err(e) if !is_would_block(e)) {
                    // A ping or close just read queued a reply: encode it now.
                    let _ = ctx.flush(&mut feed);
                }
                (result, feed.pos, feed.output)
            };
            self.pos += consumed;
            if self.pos == self.input.len() {
                self.input.clear();
                self.pos = 0;
            }
            if !output.is_empty() {
                // Best effort: a failed queue means the connection is already
                // gone, which the next read reports.
                let _ = self.shared.enqueue(output, 0, None, true);
            }
            match result {
                Ok(Message::Text(text)) => return Ok(WsMessage::Text(text.as_str().to_owned())),
                Ok(Message::Binary(bytes)) => return Ok(WsMessage::Binary(bytes.to_vec())),
                Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => {}
                Ok(Message::Close(frame)) => return Err(closed_by(frame)),
                Err(e) if is_would_block(&e) => self.fill()?,
                Err(e) => return Err(map_err(e)),
            }
        }
    }

    /// Read more bytes from the socket into `input`.
    fn fill(&mut self) -> Result<(), WsError> {
        let mut chunk = vec![0u8; READ_CHUNK];
        loop {
            match self.sock.read(&mut chunk) {
                Ok(0) => {
                    let why = lock(&self.shared.outbox).broken.clone();
                    return Err(WsError::Closed {
                        code: None,
                        reason: why
                            .unwrap_or_else(|| "connection closed without a close frame".into()),
                    });
                }
                Ok(n) => {
                    self.input.extend_from_slice(&chunk[..n]);
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) if is_timeout(&e) => return Err(WsError::Timeout),
                Err(e) => return Err(WsError::Broken(format!("read failed: {e}"))),
            }
        }
    }

    /// Fail the connection with `why` and shut the socket down.
    pub fn abort(&self, why: &str) {
        self.shared.abort(why);
    }
}

fn is_would_block(e: &tungstenite::Error) -> bool {
    matches!(e, tungstenite::Error::Io(io) if io.kind() == io::ErrorKind::WouldBlock)
}

/// The sending half of a split connection; any thread can send through it.
/// Dropping it sends a close frame (best effort), shuts the socket down and
/// joins the writer thread.
pub struct WsWriter {
    shared: Arc<Shared>,
    max_outbox_bytes: usize,
    thread: Option<JoinHandle<()>>,
}

impl fmt::Debug for WsWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsWriter").finish_non_exhaustive()
    }
}

impl WsWriter {
    /// Queue one text message, waiting for outbox room until `deadline`.
    pub fn send_text(&self, text: &str, deadline: Instant) -> Result<(), WsError> {
        let frame = self.encode(Message::text(text))?;
        self.shared
            .enqueue(frame, self.max_outbox_bytes, Some(deadline), false)
    }

    fn encode(&self, message: Message) -> Result<Vec<u8>, WsError> {
        let mut ctx = lock(&self.shared.ctx);
        let mut feed = Feed::new(&[]);
        ctx.write(&mut feed, message)
            .and_then(|()| ctx.flush(&mut feed))
            .map_err(map_err)?;
        Ok(feed.output)
    }

    /// Fail the connection with `why` and shut the socket down.
    #[cfg(test)]
    pub fn abort(&self, why: &str) {
        self.shared.abort(why);
    }

    /// Queue a normal close frame, let the writer drain for a short grace
    /// period, then shut the socket down and join the writer.
    fn shutdown(&mut self) {
        let close = {
            let mut ctx = lock(&self.shared.ctx);
            let mut feed = Feed::new(&[]);
            let frame = CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            };
            match ctx
                .close(&mut feed, Some(frame))
                .and_then(|()| ctx.flush(&mut feed))
            {
                Ok(()) => feed.output,
                Err(_) => Vec::new(),
            }
        };
        let _ = self.shared.enqueue(close, 0, None, true);
        let grace_end = Instant::now() + SHUTDOWN_GRACE;
        {
            let mut outbox = lock(&self.shared.outbox);
            outbox.closing = true;
            self.shared.changed.notify_all();
            while !outbox.finished {
                let Some(wait) = remaining(grace_end) else {
                    break;
                };
                outbox = self
                    .shared
                    .changed
                    .wait_timeout(outbox, wait)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }
        // Unblocks a stalled writer and the reader's blocking read alike.
        let _ = self.shared.sock.shutdown(Shutdown::Both);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for WsWriter {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tungstenite::WebSocket;
    use tungstenite::handshake::server::{ErrorResponse, Request, Response};

    static CASE: AtomicUsize = AtomicUsize::new(0);

    /// A fresh owner-only directory under the system temp dir, removed on drop.
    pub(crate) struct Scratch(pub(crate) PathBuf);

    impl Scratch {
        pub(crate) fn new(tag: &str) -> Self {
            use std::os::unix::fs::PermissionsExt;
            let dir = std::env::temp_dir().join(format!(
                "muxrd-rex-{tag}-{}-{}",
                std::process::id(),
                CASE.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            Self(dir)
        }

        /// A listener on [`Self::sock`], owner-only (`0600`) as Rex makes
        /// its own, so it passes the check every dial runs.
        pub(crate) fn listen(&self) -> UnixListener {
            use std::os::unix::fs::PermissionsExt;
            let listener = UnixListener::bind(self.sock()).unwrap();
            std::fs::set_permissions(self.sock(), std::fs::Permissions::from_mode(0o600)).unwrap();
            listener
        }

        pub(crate) fn sock(&self) -> PathBuf {
            self.0.join("server.sock")
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Accept one connection on `path` and run the server-side WebSocket
    /// handshake, requiring `endpoint` and offering back `subprotocol`
    /// (refusing the upgrade with 400 when the client did not ask for it).
    #[allow(clippy::result_large_err)] // tungstenite's handshake callback returns its large HTTP error response
    pub(crate) fn accept_ws(
        listener: &UnixListener,
        endpoint: &'static str,
        subprotocol: &'static str,
    ) -> WebSocket<UnixStream> {
        let (stream, _) = listener.accept().unwrap();
        accept_ws_stream(stream, endpoint, subprotocol)
    }

    /// [`accept_ws`] on a connection already accepted.
    #[allow(clippy::result_large_err)] // tungstenite's handshake callback returns its large HTTP error response
    pub(crate) fn accept_ws_stream(
        stream: UnixStream,
        endpoint: &'static str,
        subprotocol: &'static str,
    ) -> WebSocket<UnixStream> {
        let callback = move |req: &Request, mut resp: Response| {
            let asked = req
                .headers()
                .get("Sec-WebSocket-Protocol")
                .and_then(|v| v.to_str().ok());
            let refuse = |why: &str| {
                let mut r = ErrorResponse::new(Some(why.to_owned()));
                *r.status_mut() = tungstenite::http::StatusCode::BAD_REQUEST;
                Err(r)
            };
            if req.uri().path() != endpoint {
                return refuse("wrong endpoint");
            }
            if asked != Some(subprotocol) {
                return refuse("wrong subprotocol");
            }
            if req.headers().contains_key("Sec-WebSocket-Extensions") {
                return refuse("compression offered");
            }
            resp.headers_mut()
                .insert("Sec-WebSocket-Protocol", subprotocol.parse().unwrap());
            Ok(resp)
        };
        tungstenite::accept_hdr(stream, callback).unwrap()
    }

    /// A raw server that answers the upgrade with `response` (its key line
    /// filled in when `{accept}` appears) and then writes `after`.
    fn raw_server(response: &'static str, after: &'static [u8]) -> (Scratch, JoinHandle<()>) {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            while find_head_end(&buf).is_none() {
                let n = s.read(&mut chunk).unwrap();
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            let key = head
                .lines()
                .find_map(|l| l.strip_prefix("Sec-WebSocket-Key: "))
                .unwrap()
                .trim()
                .to_owned();
            let resp = response.replace("{accept}", &derive_accept_key(key.as_bytes()));
            s.write_all(resp.as_bytes()).unwrap();
            s.write_all(after).unwrap();
            // Hold the connection open until the client goes away.
            let _ = s.read(&mut chunk);
        });
        (scratch, handle)
    }

    const OK_HEAD: &str = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                           Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\
                           Sec-WebSocket-Protocol: rex.control.v1\r\n\r\n";

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[test]
    fn a_socket_others_can_reach_is_refused_before_it_is_dialled() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |path: &Path, mode: u32| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        for (what, dir_mode, sock_mode) in [
            ("group-accessible directory", 0o750, 0o600),
            ("other-accessible directory", 0o705, 0o600),
            ("group-accessible socket", 0o700, 0o660),
        ] {
            let scratch = Scratch::new("ws");
            let listener = scratch.listen();
            listener.set_nonblocking(true).unwrap();
            set_mode(&scratch.0, dir_mode);
            set_mode(&scratch.sock(), sock_mode);
            let err = connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT)
                .expect_err(what);
            let WsError::Refused(why) = &err else {
                panic!("{what}: {err}");
            };
            assert!(why.contains("unsafe permissions"), "{what}: {why}");
            assert!(
                why.contains(&scratch.sock().display().to_string()),
                "{what}: the error names the path: {why}"
            );
            // Not even a connection reached the listener, let alone a byte.
            assert!(
                matches!(listener.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock),
                "{what}: the socket was dialled"
            );
            set_mode(&scratch.0, 0o700);
        }
    }

    #[test]
    fn a_timeout_change_refused_because_the_peer_is_gone_is_not_an_error() {
        // What macOS answers on a socket whose peer has closed.
        assert!(peer_gone_is_ok(Err(io::Error::from_raw_os_error(EINVAL))).is_ok());
        assert!(peer_gone_is_ok(Ok(())).is_ok());
        // Any other refusal stays an error, std's own zero-duration one included.
        let other = io::Error::from_raw_os_error(9);
        assert!(peer_gone_is_ok(Err(other)).is_err());
        let zero = io::Error::new(io::ErrorKind::InvalidInput, "zero duration");
        assert!(peer_gone_is_ok(Err(zero)).is_err());
    }

    #[test]
    fn upgrade_offers_the_subprotocol_and_keeps_trailing_bytes() {
        // A text frame "hi" (unmasked, server to client) right behind the head.
        let (scratch, handle) = raw_server(OK_HEAD, b"\x81\x02hi");
        let mut conn =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).expect("upgrade");
        conn.set_read_timeout(Some(TIMEOUT)).unwrap();
        assert_eq!(conn.recv().unwrap(), WsMessage::Text("hi".into()));
        drop(conn);
        handle.join().unwrap();
    }

    #[test]
    fn tungstenite_server_accepts_our_upgrade() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, DATA_ENDPOINT, "rex.data.terminal.v1");
            ws.send(Message::binary(vec![1u8, 2, 3])).unwrap();
            // The client's message comes back as a check of masking.
            match ws.read().unwrap() {
                Message::Text(t) => assert_eq!(t.as_str(), "ping?"),
                other => panic!("unexpected {other:?}"),
            }
        });
        let mut conn = connect(
            &scratch.sock(),
            DATA_ENDPOINT,
            "rex.data.terminal.v1",
            TIMEOUT,
        )
        .expect("upgrade");
        assert_eq!(conn.recv().unwrap(), WsMessage::Binary(vec![1, 2, 3]));
        conn.send_text("ping?").unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn a_refused_upgrade_reports_the_status() {
        let (scratch, handle) =
            raw_server("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\n", b"{}");
        let err =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap_err();
        assert!(
            matches!(&err, WsError::Handshake(w) if w.contains("403")),
            "{err}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn a_wrong_accept_key_is_refused() {
        let (scratch, handle) = raw_server(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: bm90IHRoZSBrZXk=\r\nSec-WebSocket-Protocol: rex.control.v1\r\n\r\n",
            b"",
        );
        let err =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap_err();
        assert!(
            matches!(&err, WsError::Handshake(w) if w.contains("Accept")),
            "{err}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn a_missing_or_different_subprotocol_is_refused() {
        let (scratch, handle) = raw_server(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n",
            b"",
        );
        let err =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap_err();
        assert!(
            matches!(&err, WsError::Handshake(w) if w.contains("subprotocol")),
            "{err}"
        );
        handle.join().unwrap();

        let (scratch, handle) = raw_server(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: rex.data.terminal.v1\r\n\r\n",
            b"",
        );
        let err =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap_err();
        assert!(
            matches!(&err, WsError::Handshake(w) if w.contains("instead of")),
            "{err}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn an_unoffered_extension_is_refused() {
        let (scratch, handle) = raw_server(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: rex.control.v1\r\n\
             Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n",
            b"",
        );
        let err =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap_err();
        assert!(
            matches!(&err, WsError::Handshake(w) if w.contains("extension")),
            "{err}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn a_silent_server_times_the_upgrade_out() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            while s.read(&mut buf).map(|n| n > 0).unwrap_or(false) {}
        });
        let started = Instant::now();
        let err = connect(
            &scratch.sock(),
            CONTROL_ENDPOINT,
            "rex.control.v1",
            Duration::from_millis(200),
        )
        .unwrap_err();
        assert_eq!(err, WsError::Handshake("timed out".into()));
        assert!(started.elapsed() < Duration::from_secs(2));
        handle.join().unwrap();
    }

    #[test]
    fn request_parts_that_could_inject_headers_are_refused() {
        assert!(validate_request_parts("/api/control", "rex.control.v1").is_ok());
        for (endpoint, proto) in [
            ("api/control", "p"),
            ("/a b", "p"),
            ("/a\r\nX: y", "p"),
            ("/api", ""),
            ("/api", "a, b"),
            ("/api", "p\r\nX: y"),
        ] {
            assert!(
                validate_request_parts(endpoint, proto).is_err(),
                "{endpoint:?} {proto:?}"
            );
        }
    }

    #[test]
    fn recv_answers_pings_and_times_out_cleanly() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, CONTROL_ENDPOINT, "rex.control.v1");
            ws.send(Message::Ping(b"are you there".to_vec().into()))
                .unwrap();
            ws.send(Message::text("after ping")).unwrap();
            loop {
                match ws.read().unwrap() {
                    Message::Pong(p) => {
                        assert_eq!(&p[..], b"are you there");
                        break;
                    }
                    Message::Ping(_) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
            ws.send(Message::text("pong seen")).unwrap();
        });
        let mut conn =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap();
        conn.set_read_timeout(Some(TIMEOUT)).unwrap();
        assert_eq!(conn.recv().unwrap(), WsMessage::Text("after ping".into()));
        assert_eq!(conn.recv().unwrap(), WsMessage::Text("pong seen".into()));
        handle.join().unwrap();
        // The server is gone: the next read reports the close, not a hang.
        conn.set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        assert!(matches!(
            conn.recv(),
            Err(WsError::Closed { .. }) | Err(WsError::Timeout)
        ));
    }

    #[test]
    fn a_read_timeout_leaves_the_connection_usable() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, CONTROL_ENDPOINT, "rex.control.v1");
            go_rx.recv().unwrap();
            ws.send(Message::text("late")).unwrap();
        });
        let mut conn =
            connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap();
        conn.set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        assert_eq!(conn.recv(), Err(WsError::Timeout));
        go_tx.send(()).unwrap();
        conn.set_read_timeout(Some(TIMEOUT)).unwrap();
        assert_eq!(conn.recv().unwrap(), WsMessage::Text("late".into()));
        handle.join().unwrap();
    }

    #[test]
    fn split_halves_read_and_write_concurrently_and_answer_pings() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let handle = thread::spawn(move || {
            let mut ws = accept_ws(&listener, CONTROL_ENDPOINT, "rex.control.v1");
            ws.send(Message::Ping(b"p1".to_vec().into())).unwrap();
            let mut seen_pong = false;
            let mut seen_text = false;
            while !(seen_pong && seen_text) {
                match ws.read().unwrap() {
                    Message::Pong(p) => {
                        assert_eq!(&p[..], b"p1");
                        seen_pong = true;
                    }
                    Message::Text(t) => {
                        assert_eq!(t.as_str(), "from writer");
                        seen_text = true;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
            ws.send(Message::text("done")).unwrap();
            // Expect the writer's close frame when the client drops it.
            loop {
                match ws.read() {
                    Ok(Message::Close(frame)) => {
                        assert_eq!(frame.map(|f| u16::from(f.code)), Some(1000));
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => panic!("no close frame: {e}"),
                }
            }
        });
        let conn = connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap();
        let (mut reader, writer) = conn.split(TIMEOUT, 64 * 1024).unwrap();
        let reading = thread::spawn(move || {
            let got = reader.recv();
            (reader, got)
        });
        writer
            .send_text("from writer", Instant::now() + TIMEOUT)
            .unwrap();
        let (mut reader, got) = reading.join().unwrap();
        assert_eq!(got.unwrap(), WsMessage::Text("done".into()));
        drop(writer);
        handle.join().unwrap();
        assert!(matches!(reader.recv(), Err(WsError::Closed { .. })));
    }

    #[test]
    fn a_full_outbox_times_a_send_out_and_abort_fails_later_sends() {
        let scratch = Scratch::new("ws");
        let listener = scratch.listen();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let handle = thread::spawn(move || {
            let _ws = accept_ws(&listener, CONTROL_ENDPOINT, "rex.control.v1");
            // Never read: the client's writer stalls once the socket fills.
            let _ = done_rx.recv();
        });
        let conn = connect(&scratch.sock(), CONTROL_ENDPOINT, "rex.control.v1", TIMEOUT).unwrap();
        let (_reader, writer) = conn.split(TIMEOUT, 4096).unwrap();
        let big = "x".repeat(3000);
        let started = Instant::now();
        let mut timed_out = false;
        for _ in 0..10_000 {
            match writer.send_text(&big, Instant::now() + Duration::from_millis(100)) {
                Ok(()) => {}
                Err(WsError::Timeout) => {
                    timed_out = true;
                    break;
                }
                Err(e) => panic!("unexpected {e}"),
            }
        }
        assert!(timed_out, "the outbox never filled");
        assert!(started.elapsed() < Duration::from_secs(4));
        writer.abort("test abort");
        assert!(matches!(
            writer.send_text("x", Instant::now() + TIMEOUT),
            Err(WsError::Closed { reason, .. }) if reason == "test abort"
        ));
        done_tx.send(()).unwrap();
        drop(writer);
        handle.join().unwrap();
    }
}
