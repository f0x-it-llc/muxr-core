//! A terminal block's live output over a Rex data connection: plain VT bytes,
//! with Rex's own in-band messages taken out and delivered typed.
//!
//! ## The handshake
//! [`request_ticket`] calls `data.connect` on an attached control connection
//! for a single-use [`Ticket`]. [`DataConnection::open`] upgrades
//! `/api/data` with the subprotocol `rex.data.terminal.v1`, sends HELLO
//! (`0x01` + the 16 ticket bytes) and reads one binary reply: a WELCOME
//! (exactly 32 bytes: `0x81`, a 16-byte reconnect token, 3 zero bytes, the
//! resume window in ms as u32 LE, the channel nonce as u64 LE, never zero) or
//! a REJECT (`0x82` + a [`RejectReason`]). [`DataConnection::resume`] sends
//! RESUME (`0x02` + the latest token + the stream bytes consumed so far, u64
//! LE) on a new socket and requires the same nonce back. The consumed count
//! is every stream byte handed to the parser, across every connection of the
//! stream, never the WELCOME: [`StreamParser::bytes_fed`].
//!
//! ## The stream: [`StreamParser`]
//! Pure and incremental; chunk boundaries carry no meaning. The stream opens
//! with a Ghostty snapshot of the screen, which muxrd does not render: the
//! parser discards everything up to the first `ESC _ rex1;<nonce>;` (up to a
//! cap, 96 MiB by default) and treats that APC — the `resize` the server sends
//! right after the snapshot — as the first message. From then on bytes pass
//! through unchanged except for APCs of the exact form
//! `ESC _ rex1;<nonce>;<json> ESC \` with this connection's nonce, which are
//! removed and emitted as [`RexStreamMsg`] in stream order. Anything else —
//! another nonce, another APC, any escape — is program output. Bytes are held
//! back only while they are a strict prefix of the marker, or a marked
//! message of at most [`MAX_REX_MESSAGE_BYTES`] still waiting for its `ESC \`;
//! an over-long or broken candidate is released as program output.
//!
//! ## The connection: [`DataConnection`]
//! Owns the socket and the parser. [`DataConnection::recv`] yields
//! [`Chunk`]s, answers pings while it waits (a caller that stops calling it
//! stops answering, and the server closes with 1001 `keepalive timeout`), and
//! maps the close status to a [`CloseReason`] whose [`Recovery`] says whether
//! to stop, resume, or start over with a new ticket. [`DataConnection::close`]
//! (and drop) sends status 1000, which ends the stream on the server; a
//! resume instead drops the old socket without a close frame.
//!
//! Tickets, reconnect tokens and stream bytes are never logged.

use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::Value;

use super::api::{DATA_TERMINAL_PROTOCOL, DataConnectRequest, DataConnectResult, method};
use super::control::{ControlClient, RexError};
use super::ws::{self, DATA_ENDPOINT, WsConn, WsError, WsMessage};

/// How long a peer may take to answer the HELLO or RESUME; the server's own
/// bound on the client's first message.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Snapshot bytes discarded before the first Rex message is an error.
pub const DEFAULT_SNAPSHOT_CAP: u64 = 96 * 1024 * 1024;
/// The longest JSON body of one Rex message; a longer candidate is program
/// output.
pub const MAX_REX_MESSAGE_BYTES: usize = 64 * 1024;
/// How long a close frame or handshake message may wait for the socket.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

const TICKET_LEN: usize = 16;
const TOKEN_LEN: usize = 16;
const WELCOME_LEN: usize = 32;
const HELLO: u8 = 0x01;
const RESUME: u8 = 0x02;
const WELCOME: u8 = 0x81;
const REJECT: u8 = 0x82;
const ESC: u8 = 0x1b;

// ─── Errors ──────────────────────────────────────────────────────────────────

/// Why opening, resuming or reading a data connection failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    /// The WebSocket failed: socket, upgrade or transport.
    Ws(WsError),
    /// The handshake did not complete: no reply in time, a malformed reply,
    /// or the server closed instead of answering.
    Handshake(String),
    /// The server refused the HELLO or RESUME. Either way the ticket or token
    /// is spent: start over with a new ticket.
    Rejected(RejectReason),
    /// The server broke the protocol (or a ticket was malformed).
    Protocol(String),
    /// The snapshot ran past the cap without a Rex message.
    SnapshotTooLarge { limit: u64 },
    /// `data.connect` failed on the control connection.
    Control(RexError),
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ws(e) => write!(f, "rex data connection: {e}"),
            Self::Handshake(why) => write!(f, "rex data handshake failed: {why}"),
            Self::Rejected(reason) => write!(f, "rex data handshake rejected: {reason}"),
            Self::Protocol(why) => write!(f, "rex data protocol error: {why}"),
            Self::SnapshotTooLarge { limit } => write!(
                f,
                "rex terminal snapshot passed {limit} bytes without a stream message"
            ),
            Self::Control(e) => write!(f, "rex data.connect: {e}"),
        }
    }
}

impl std::error::Error for StreamError {}

// ─── Tickets and handshake messages ─────────────────────────────────────────

/// A `data.connect` ticket: 16 bytes, single use. A credential; its `Debug`
/// is redacted.
#[derive(Clone, PartialEq, Eq)]
pub struct Ticket([u8; TICKET_LEN]);

impl Ticket {
    /// Decode the 22 base64url characters (no padding) `data.connect` returns.
    pub fn parse(text: &str) -> Result<Self, StreamError> {
        decode_base64url_16(text).map(Self).ok_or_else(|| {
            StreamError::Protocol("ticket is not 22 base64url characters".to_owned())
        })
    }
}

impl fmt::Debug for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Ticket(<redacted>)")
    }
}

/// The value of one base64url character.
fn base64url_value(c: u8) -> Option<u32> {
    let v = match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => return None,
    };
    Some(u32::from(v))
}

/// 16 bytes from exactly 22 base64url characters without padding; the 4
/// unused trailing bits must be zero, as a canonical encoder writes them.
fn decode_base64url_16(text: &str) -> Option<[u8; 16]> {
    let chars = text.as_bytes();
    if chars.len() != 22 {
        return None;
    }
    let mut out = [0u8; 16];
    let mut n = 0;
    let mut acc: u32 = 0;
    let mut bits = 0;
    for &c in chars {
        acc = (acc << 6) | base64url_value(c)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            *out.get_mut(n)? = (acc >> bits) as u8;
            n += 1;
            acc &= (1 << bits) - 1;
        }
    }
    (n == 16 && acc == 0).then_some(out)
}

/// The latest WELCOME's reconnect token, for a RESUME. A credential; its
/// `Debug` is redacted.
#[derive(Clone, PartialEq, Eq)]
pub struct ReconnectToken([u8; TOKEN_LEN]);

impl fmt::Debug for ReconnectToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReconnectToken(<redacted>)")
    }
}

/// A decoded WELCOME.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Welcome {
    pub token: ReconnectToken,
    /// How long the server keeps the stream for a resume, in milliseconds.
    pub keep_ms: u32,
    /// The channel nonce marking Rex's own messages; never zero.
    pub nonce: u64,
}

/// Why the server refused a HELLO or RESUME.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    /// 0x01: the ticket or token is unknown, expired, used, someone else's,
    /// or its session is gone.
    UnknownTicket,
    /// 0x02: this client already streams this source; resume instead.
    AlreadyConnected,
    /// 0x03: the stream is gone (block closed, or a RESUME counted too few).
    Unavailable,
    /// 0x04: a server limit; try again later.
    LimitReached,
    /// 0x05: a malformed or late handshake (or a RESUME counted too many).
    Malformed,
    /// 0x06: the server failed.
    ServerFailed,
    /// 0x07: the ticket was issued for another subprotocol.
    WrongSubprotocol,
    /// A reason this client does not know: a failure all the same.
    Unknown(u8),
}

impl RejectReason {
    pub fn from_byte(b: u8) -> Self {
        match b {
            0x01 => Self::UnknownTicket,
            0x02 => Self::AlreadyConnected,
            0x03 => Self::Unavailable,
            0x04 => Self::LimitReached,
            0x05 => Self::Malformed,
            0x06 => Self::ServerFailed,
            0x07 => Self::WrongSubprotocol,
            other => Self::Unknown(other),
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownTicket => f.write_str("unknown, expired or used ticket (0x01)"),
            Self::AlreadyConnected => f.write_str("already connected to this stream (0x02)"),
            Self::Unavailable => f.write_str("stream unavailable (0x03)"),
            Self::LimitReached => f.write_str("server limit reached (0x04)"),
            Self::Malformed => f.write_str("malformed or late handshake (0x05)"),
            Self::ServerFailed => f.write_str("server failure (0x06)"),
            Self::WrongSubprotocol => f.write_str("ticket issued for another subprotocol (0x07)"),
            Self::Unknown(b) => write!(f, "unknown reason 0x{b:02x}"),
        }
    }
}

/// The server's answer to a HELLO or RESUME.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandshakeReply {
    Welcome(Welcome),
    Reject(RejectReason),
}

/// Decode the one binary message that answers a HELLO or RESUME.
pub fn decode_handshake_reply(msg: &[u8]) -> Result<HandshakeReply, StreamError> {
    let bad = |why: String| Err(StreamError::Handshake(why));
    match msg.first() {
        Some(&WELCOME) => {
            if msg.len() != WELCOME_LEN {
                return bad(format!(
                    "WELCOME of {} bytes; it is always {WELCOME_LEN}",
                    msg.len()
                ));
            }
            if msg[17..20] != [0, 0, 0] {
                return bad("WELCOME padding is not zero".to_owned());
            }
            let mut token = [0u8; TOKEN_LEN];
            token.copy_from_slice(&msg[1..17]);
            let mut keep = [0u8; 4];
            keep.copy_from_slice(&msg[20..24]);
            let mut nonce = [0u8; 8];
            nonce.copy_from_slice(&msg[24..32]);
            let nonce = u64::from_le_bytes(nonce);
            if nonce == 0 {
                return bad("WELCOME carries a zero channel nonce".to_owned());
            }
            Ok(HandshakeReply::Welcome(Welcome {
                token: ReconnectToken(token),
                keep_ms: u32::from_le_bytes(keep),
                nonce,
            }))
        }
        Some(&REJECT) => match msg.get(1) {
            Some(&reason) => Ok(HandshakeReply::Reject(RejectReason::from_byte(reason))),
            None => bad("REJECT without a reason".to_owned()),
        },
        Some(other) => bad(format!("unexpected handshake message type 0x{other:02x}")),
        None => bad("empty handshake message".to_owned()),
    }
}

/// HELLO: `0x01` + the ticket.
pub fn encode_hello(ticket: &Ticket) -> [u8; 1 + TICKET_LEN] {
    let mut msg = [0u8; 1 + TICKET_LEN];
    msg[0] = HELLO;
    msg[1..].copy_from_slice(&ticket.0);
    msg
}

/// RESUME: `0x02` + the latest reconnect token + the stream bytes consumed.
pub fn encode_resume(token: &ReconnectToken, consumed: u64) -> [u8; 1 + TOKEN_LEN + 8] {
    let mut msg = [0u8; 1 + TOKEN_LEN + 8];
    msg[0] = RESUME;
    msg[1..17].copy_from_slice(&token.0);
    msg[17..].copy_from_slice(&consumed.to_le_bytes());
    msg
}

// ─── Stream messages ─────────────────────────────────────────────────────────

/// One of Rex's in-band messages.
#[derive(Debug, Clone, PartialEq)]
pub enum RexStreamMsg {
    /// The terminal's size: one right after the snapshot, one per change.
    Resize(StreamResize),
    /// The terminal's default colours, kept as the raw JSON; each replaces
    /// the one before.
    Theme(Value),
    /// The program exited; the stream stays open but no output follows.
    ChildExited(ChildExited),
}

/// A `resize` message.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct StreamResize {
    #[serde(default)]
    pub cols: u32,
    #[serde(default)]
    pub rows: u32,
    /// 0 when unknown.
    #[serde(default)]
    pub cell_width_px: u32,
    /// 0 when unknown.
    #[serde(default)]
    pub cell_height_px: u32,
    /// The block's owner when the size was set.
    #[serde(default)]
    pub owner: Option<String>,
}

/// A `child_exited` message.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ChildExited {
    #[serde(default)]
    pub exit_code: i64,
}

/// Decode a marked message's JSON; `None` for a type this client skips.
fn parse_rex_message(body: &[u8]) -> Result<Option<RexStreamMsg>, serde_json::Error> {
    let value: Value = serde_json::from_slice(body)?;
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(match kind.as_str() {
        "resize" => Some(RexStreamMsg::Resize(serde_json::from_value(value)?)),
        "theme" => Some(RexStreamMsg::Theme(value)),
        "child_exited" => Some(RexStreamMsg::ChildExited(serde_json::from_value(value)?)),
        _ => None,
    })
}

// ─── The parser ──────────────────────────────────────────────────────────────

/// What the parser produced, in stream order.
#[derive(Debug, Clone, PartialEq)]
pub enum StreamItem {
    /// Program output, byte-identical to the stream minus Rex's messages.
    Bytes(Vec<u8>),
    Message(RexStreamMsg),
}

/// Items being collected for one feed; adjacent bytes share one item.
#[derive(Default)]
struct Out {
    items: Vec<StreamItem>,
}

impl Out {
    fn bytes(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        match self.items.last_mut() {
            Some(StreamItem::Bytes(run)) => run.extend_from_slice(bytes),
            _ => self.items.push(StreamItem::Bytes(bytes.to_vec())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Discarding the snapshot; `matched` bytes of the marker seen so far.
    Snapshot {
        matched: usize,
    },
    Live,
}

/// The terminal stream parser for one channel nonce. See the module docs.
#[derive(Debug)]
pub struct StreamParser {
    nonce: u64,
    /// `ESC _ rex1;<nonce>;`. Its only ESC is its first byte.
    marker: Vec<u8>,
    phase: Phase,
    snapshot_cap: u64,
    /// Bytes fed while in the snapshot phase, before the current feed.
    snapshot_seen: u64,
    /// Snapshot bytes discarded, once the snapshot has ended.
    discarded: Option<u64>,
    /// Live: the withheld candidate — a strict prefix of `marker`, or the
    /// whole marker plus a JSON body (ending in ESC once `held_esc`).
    held: Vec<u8>,
    held_esc: bool,
    fed: u64,
}

impl StreamParser {
    /// A parser for a stream with channel `nonce`, discarding at most
    /// `snapshot_cap` snapshot bytes.
    pub fn new(nonce: u64, snapshot_cap: u64) -> Self {
        Self {
            nonce,
            marker: format!("\x1b_rex1;{nonce};").into_bytes(),
            phase: Phase::Snapshot { matched: 0 },
            snapshot_cap,
            snapshot_seen: 0,
            discarded: None,
            held: Vec::new(),
            held_esc: false,
            fed: 0,
        }
    }

    /// The channel nonce.
    pub fn nonce(&self) -> u64 {
        self.nonce
    }

    /// Every byte fed so far: the count a RESUME reports.
    pub fn bytes_fed(&self) -> u64 {
        self.fed
    }

    /// Snapshot bytes discarded, once the first Rex message has been found.
    pub fn snapshot_discarded(&self) -> Option<u64> {
        self.discarded
    }

    /// True once the snapshot is behind.
    #[cfg(test)]
    pub fn is_live(&self) -> bool {
        self.phase == Phase::Live
    }

    /// Bytes currently withheld as a possible Rex message.
    #[cfg(test)]
    pub fn held_len(&self) -> usize {
        self.held.len()
    }

    /// Feed the next stream bytes; returns what they complete, in order.
    pub fn feed(&mut self, data: &[u8]) -> Result<Vec<StreamItem>, StreamError> {
        self.fed += data.len() as u64;
        let mut out = Out::default();
        let mut start = 0;
        if let Phase::Snapshot { matched } = self.phase {
            match self.scan_snapshot(data, matched)? {
                Some(end) => start = end,
                None => return Ok(Vec::new()),
            }
        }
        self.live(&data[start..], &mut out);
        Ok(out.items)
    }

    /// Release anything withheld as program output: for the stream's end.
    pub fn finish(&mut self) -> Vec<StreamItem> {
        let mut out = Out::default();
        if self.phase == Phase::Live {
            self.release(&mut out);
        }
        out.items
    }

    /// Look for the marker in `data`. `Some(end)` when it completes at
    /// `end` (the parser is then live, holding the marker); `None` when
    /// `data` is all snapshot.
    fn scan_snapshot(
        &mut self,
        data: &[u8],
        mut matched: usize,
    ) -> Result<Option<usize>, StreamError> {
        let mut i = 0;
        let mut found = None;
        while i < data.len() {
            if matched == 0 {
                match data[i..].iter().position(|&b| b == ESC) {
                    Some(p) => i += p,
                    None => break,
                }
            }
            if data[i] == self.marker[matched] {
                matched += 1;
                i += 1;
                if matched == self.marker.len() {
                    found = Some(i);
                    break;
                }
            } else if matched > 0 {
                // The marker holds no ESC past its first byte, so a failed
                // partial match restarts at this byte.
                matched = 0;
            } else {
                i += 1;
            }
        }
        let too_large = Err(StreamError::SnapshotTooLarge {
            limit: self.snapshot_cap,
        });
        match found {
            Some(end) => {
                let total = self.snapshot_seen + end as u64;
                let discarded = total.saturating_sub(self.marker.len() as u64);
                if discarded > self.snapshot_cap {
                    return too_large;
                }
                self.discarded = Some(discarded);
                self.phase = Phase::Live;
                self.held.clear();
                self.held.extend_from_slice(&self.marker);
                Ok(Some(end))
            }
            None => {
                self.snapshot_seen += data.len() as u64;
                self.phase = Phase::Snapshot { matched };
                if self.snapshot_seen - matched as u64 > self.snapshot_cap {
                    return too_large;
                }
                Ok(None)
            }
        }
    }

    fn live(&mut self, data: &[u8], out: &mut Out) {
        let mlen = self.marker.len();
        let mut i = 0;
        while i < data.len() {
            if self.held.is_empty() {
                // Program output up to the next ESC.
                let rest = &data[i..];
                match rest.iter().position(|&b| b == ESC) {
                    None => {
                        out.bytes(rest);
                        return;
                    }
                    Some(p) => {
                        out.bytes(&rest[..p]);
                        self.held.push(ESC);
                        i += p + 1;
                    }
                }
                continue;
            }
            let b = data[i];
            if self.held.len() < mlen {
                if b == self.marker[self.held.len()] {
                    self.held.push(b);
                    i += 1;
                } else {
                    // Not ours: release it and look at this byte afresh.
                    self.release(out);
                }
                continue;
            }
            if self.held_esc {
                self.held_esc = false;
                if b == b'\\' {
                    i += 1;
                    self.complete(out);
                } else {
                    // An ESC that is not the terminator ends the candidate
                    // as program output and may itself start a new one.
                    self.held.pop();
                    self.release(out);
                    self.held.push(ESC);
                }
                continue;
            }
            // The JSON body: take bytes up to the next ESC within the cap.
            let room = MAX_REX_MESSAGE_BYTES.saturating_sub(self.held.len() - mlen);
            let rest = &data[i..];
            let esc = rest.iter().position(|&b| b == ESC);
            let run = esc.unwrap_or(rest.len());
            if run > room {
                self.held.extend_from_slice(&rest[..room]);
                i += room;
                self.release(out);
                continue;
            }
            self.held.extend_from_slice(&rest[..run]);
            i += run;
            if esc.is_some() {
                self.held.push(ESC);
                self.held_esc = true;
                i += 1;
            }
        }
    }

    /// Release the withheld candidate as program output.
    fn release(&mut self, out: &mut Out) {
        out.bytes(&self.held);
        self.held.clear();
        self.held_esc = false;
    }

    /// A marked message ended (`held` is marker + body + ESC): emit it.
    fn complete(&mut self, out: &mut Out) {
        let mlen = self.marker.len();
        let body = &self.held[mlen..self.held.len().saturating_sub(1)];
        match parse_rex_message(body) {
            Ok(Some(msg)) => out.items.push(StreamItem::Message(msg)),
            Ok(None) => log::debug!("rex data: skipping a stream message of an unknown type"),
            Err(e) => log::debug!(
                "rex data: skipping an undecodable stream message ({} bytes, {:?})",
                body.len(),
                e.classify()
            ),
        }
        self.held.clear();
    }
}

// ─── Closing ─────────────────────────────────────────────────────────────────

/// What to do after a data connection closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    /// The stream is over; do not reconnect.
    Stop,
    /// The stream waits: [`DataConnection::resume`].
    Resume,
    /// The stream is gone: get a new ticket and open a new one.
    NewTicket,
}

/// Why a data connection closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseReason {
    /// 1000: the stream ended.
    Ended,
    /// 1001 `keepalive timeout`: pings went unanswered.
    KeepaliveTimeout,
    /// 1001 otherwise (`data provider canceled`): the server stopped the
    /// stream.
    ProviderCanceled(String),
    /// 1008: the block has no such data source or subprotocol.
    ProviderUnavailable(String),
    /// 1011: the block failed.
    ProviderFailed(String),
    /// 1013: start a new stream with a new ticket.
    ReconnectRequired,
    /// 4000: the block closed.
    BlockClosed,
    /// The socket ended without a close frame.
    Dropped(String),
    /// Any other status.
    Other { code: u16, reason: String },
}

impl CloseReason {
    /// Map a close frame's status (`None`: no close frame) and reason.
    pub fn from_close(code: Option<u16>, reason: &str) -> Self {
        match code {
            None => Self::Dropped(reason.to_owned()),
            Some(1000) => Self::Ended,
            Some(1001) if reason.contains("keepalive") => Self::KeepaliveTimeout,
            Some(1001) => Self::ProviderCanceled(reason.to_owned()),
            Some(1008) => Self::ProviderUnavailable(reason.to_owned()),
            Some(1011) => Self::ProviderFailed(reason.to_owned()),
            Some(1013) => Self::ReconnectRequired,
            Some(4000) => Self::BlockClosed,
            Some(code) => Self::Other {
                code,
                reason: reason.to_owned(),
            },
        }
    }

    pub fn recovery(&self) -> Recovery {
        match self {
            Self::Ended
            | Self::BlockClosed
            | Self::ProviderUnavailable(_)
            | Self::ProviderFailed(_) => Recovery::Stop,
            Self::KeepaliveTimeout | Self::Dropped(_) => Recovery::Resume,
            Self::ProviderCanceled(_) | Self::ReconnectRequired | Self::Other { .. } => {
                Recovery::NewTicket
            }
        }
    }
}

// ─── The connection ──────────────────────────────────────────────────────────

/// What [`DataConnection::recv`] yields.
#[derive(Debug, Clone, PartialEq)]
pub enum Chunk {
    /// Program output.
    Bytes(Vec<u8>),
    /// A Rex message, in its place in the output.
    Message(RexStreamMsg),
    /// Nothing arrived within the timeout.
    Idle,
    /// The connection is closed; every later call answers the same.
    Closed(CloseReason),
}

impl From<StreamItem> for Chunk {
    fn from(item: StreamItem) -> Self {
        match item {
            StreamItem::Bytes(b) => Self::Bytes(b),
            StreamItem::Message(m) => Self::Message(m),
        }
    }
}

/// Ask an attached control connection for a ticket to `block_id`'s terminal
/// output. The connection must be attached to `session_id`.
pub fn request_ticket(
    client: &ControlClient,
    session_id: &str,
    block_id: &str,
    timeout: Duration,
) -> Result<Ticket, StreamError> {
    let payload = serde_json::to_value(DataConnectRequest::terminal(session_id, block_id))
        .map_err(|e| StreamError::Protocol(format!("encode data.connect: {e}")))?;
    let value = client
        .call_timeout(method::DATA_CONNECT, payload, timeout)
        .map_err(StreamError::Control)?;
    // The result holds the ticket: never echo it in an error.
    let result: DataConnectResult = serde_json::from_value(value)
        .map_err(|_| StreamError::Protocol("undecodable data.connect result".to_owned()))?;
    Ticket::parse(&result.ticket)
}

fn remaining(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
}

/// Open `/api/data`, send `first` (a HELLO or RESUME) and read the reply.
fn handshake(
    socket: &Path,
    first: &[u8],
    timeout: Duration,
) -> Result<(WsConn, Welcome), StreamError> {
    let deadline = Instant::now() + timeout;
    let timed_out = || StreamError::Handshake(format!("no answer within {timeout:?}"));
    let mut conn = ws::connect(socket, DATA_ENDPOINT, DATA_TERMINAL_PROTOCOL, timeout).map_err(
        |e| match e {
            WsError::Handshake(why) if why == "timed out" => timed_out(),
            other => StreamError::Ws(other),
        },
    )?;
    conn.set_write_timeout(Some(remaining(deadline).ok_or_else(timed_out)?))
        .map_err(StreamError::Ws)?;
    conn.send_binary(first).map_err(|e| match e {
        WsError::Timeout => timed_out(),
        other => StreamError::Ws(other),
    })?;
    conn.set_read_timeout(Some(remaining(deadline).ok_or_else(timed_out)?))
        .map_err(StreamError::Ws)?;
    // The reply is the server's first message; anything else fails.
    let welcome = match conn.recv() {
        Ok(WsMessage::Binary(msg)) => match decode_handshake_reply(&msg)? {
            HandshakeReply::Welcome(w) => w,
            HandshakeReply::Reject(reason) => return Err(StreamError::Rejected(reason)),
        },
        Ok(WsMessage::Text(_)) => {
            return Err(StreamError::Handshake(
                "text message in place of a WELCOME".to_owned(),
            ));
        }
        Err(WsError::Timeout) => return Err(timed_out()),
        Err(WsError::Closed { code, reason }) => {
            return Err(StreamError::Handshake(format!(
                "the server closed the connection instead of answering (status {}{}{})",
                code.map_or_else(|| "none".to_owned(), |c| c.to_string()),
                if reason.is_empty() { "" } else { ": " },
                reason
            )));
        }
        Err(e) => return Err(StreamError::Ws(e)),
    };
    conn.set_write_timeout(Some(WRITE_TIMEOUT))
        .map_err(StreamError::Ws)?;
    Ok((conn, welcome))
}

/// One terminal stream over a data connection. See the module docs.
pub struct DataConnection {
    conn: Option<WsConn>,
    parser: StreamParser,
    token: ReconnectToken,
    keep_ms: u32,
    pending: VecDeque<StreamItem>,
    closed: Option<CloseReason>,
}

impl fmt::Debug for DataConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataConnection")
            .field("nonce", &self.parser.nonce())
            .field("consumed", &self.parser.bytes_fed())
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl DataConnection {
    /// Open a stream on `socket` with a fresh `ticket`, through to the
    /// WELCOME, within `timeout`.
    pub fn open(socket: &Path, ticket: &Ticket, timeout: Duration) -> Result<Self, StreamError> {
        Self::open_with_cap(socket, ticket, timeout, DEFAULT_SNAPSHOT_CAP)
    }

    /// [`Self::open`] with a snapshot cap other than the default.
    pub fn open_with_cap(
        socket: &Path,
        ticket: &Ticket,
        timeout: Duration,
        snapshot_cap: u64,
    ) -> Result<Self, StreamError> {
        let (conn, welcome) = handshake(socket, &encode_hello(ticket), timeout)?;
        Ok(Self {
            conn: Some(conn),
            parser: StreamParser::new(welcome.nonce, snapshot_cap),
            token: welcome.token,
            keep_ms: welcome.keep_ms,
            pending: VecDeque::new(),
            closed: None,
        })
    }

    /// Resume the stream on a new socket: drop the old one without a close
    /// frame (which would end the stream), send RESUME with the latest token
    /// and the exact consumed count, and require the same nonce back. Items
    /// already parsed stay queued. A refused resume spends the stream: start
    /// over with a new ticket.
    pub fn resume(&mut self, socket: &Path, timeout: Duration) -> Result<(), StreamError> {
        drop(self.conn.take());
        let resume = encode_resume(&self.token, self.parser.bytes_fed());
        let (conn, welcome) = handshake(socket, &resume, timeout)?;
        if welcome.nonce != self.parser.nonce() {
            return Err(StreamError::Protocol(
                "the resumed stream carries a different channel nonce".to_owned(),
            ));
        }
        self.token = welcome.token;
        self.keep_ms = welcome.keep_ms;
        self.conn = Some(conn);
        self.closed = None;
        Ok(())
    }

    /// The channel nonce.
    #[cfg(test)]
    pub fn nonce(&self) -> u64 {
        self.parser.nonce()
    }

    /// Stream bytes consumed across every connection of this stream.
    pub fn consumed(&self) -> u64 {
        self.parser.bytes_fed()
    }

    /// How long the server keeps the stream for a resume, in milliseconds.
    pub fn keep_ms(&self) -> u32 {
        self.keep_ms
    }

    /// Snapshot bytes discarded, once the first Rex message has arrived.
    pub fn snapshot_discarded(&self) -> Option<u64> {
        self.parser.snapshot_discarded()
    }

    /// The next chunk, waiting up to `timeout`; pings are answered while it
    /// waits. A failed parse (the snapshot cap) ends the stream.
    pub fn recv(&mut self, timeout: Duration) -> Result<Chunk, StreamError> {
        self.next_chunk(Some(Instant::now() + timeout))
    }

    /// The next chunk this end has already received, without waiting:
    /// [`Chunk::Idle`] as soon as nothing more is buffered, however soon more
    /// would arrive.
    pub fn recv_buffered(&mut self) -> Result<Chunk, StreamError> {
        if let Some(conn) = self.conn.as_ref() {
            conn.set_nonblocking(true).map_err(StreamError::Ws)?;
        }
        let chunk = self.next_chunk(None);
        if let Some(conn) = self.conn.as_ref() {
            conn.set_nonblocking(false).map_err(StreamError::Ws)?;
        }
        chunk
    }

    /// [`Self::recv`] until `deadline`, or of what is buffered when `None`
    /// (the socket is then non-blocking).
    fn next_chunk(&mut self, deadline: Option<Instant>) -> Result<Chunk, StreamError> {
        if let Some(item) = self.pending.pop_front() {
            return Ok(item.into());
        }
        if let Some(reason) = &self.closed {
            return Ok(Chunk::Closed(reason.clone()));
        }
        loop {
            let Some(conn) = self.conn.as_mut() else {
                return Ok(self.end(CloseReason::Dropped("connection closed".to_owned())));
            };
            if let Some(deadline) = deadline {
                let Some(wait) = remaining(deadline) else {
                    return Ok(Chunk::Idle);
                };
                conn.set_read_timeout(Some(wait)).map_err(StreamError::Ws)?;
            }
            match conn.recv() {
                Ok(WsMessage::Binary(bytes)) => match self.parser.feed(&bytes) {
                    Ok(items) => {
                        self.pending.extend(items);
                        if let Some(item) = self.pending.pop_front() {
                            return Ok(item.into());
                        }
                    }
                    Err(e) => {
                        log::warn!("rex data: {e}; ending the stream");
                        if let Some(conn) = self.conn.take() {
                            conn.close();
                        }
                        self.closed = Some(CloseReason::Ended);
                        return Err(e);
                    }
                },
                Ok(WsMessage::Text(_)) => {
                    log::debug!("rex data: skipping a text message on a data connection");
                }
                Err(WsError::Timeout) => return Ok(Chunk::Idle),
                Err(WsError::Closed { code, reason }) => {
                    return Ok(self.end(CloseReason::from_close(code, &reason)));
                }
                Err(e) => return Ok(self.end(CloseReason::Dropped(e.to_string()))),
            }
        }
    }

    /// The connection ended for `reason`: at a final end, release what the
    /// parser withheld before reporting the close.
    fn end(&mut self, reason: CloseReason) -> Chunk {
        drop(self.conn.take());
        if reason.recovery() == Recovery::Stop {
            self.pending.extend(self.parser.finish());
        }
        log::debug!("rex data: connection closed ({reason:?})");
        self.closed = Some(reason.clone());
        match self.pending.pop_front() {
            Some(item) => item.into(),
            None => Chunk::Closed(reason),
        }
    }

    /// Close with status 1000, which ends the stream on the server.
    pub fn close(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.close();
        }
    }
}

impl Drop for DataConnection {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::net::UnixListener;
    use std::thread::{self, JoinHandle};

    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use serde_json::json;
    use tungstenite::protocol::CloseFrame;
    use tungstenite::protocol::frame::coding::CloseCode;
    use tungstenite::{Message, WebSocket};

    use super::super::control::tests::{Fake, drain, next_json, response, send};
    use super::super::ws::tests::{Scratch, accept_ws};

    const NONCE: u64 = 7_340_912_664_150_123_456;
    const T: Duration = Duration::from_secs(5);

    fn marker(nonce: u64) -> Vec<u8> {
        format!("\x1b_rex1;{nonce};").into_bytes()
    }

    fn apc(nonce: u64, json: &Value) -> Vec<u8> {
        let mut v = marker(nonce);
        v.extend_from_slice(json.to_string().as_bytes());
        v.extend_from_slice(b"\x1b\\");
        v
    }

    fn resize_json(cols: u32, rows: u32) -> Value {
        json!({"type": "resize", "cols": cols, "rows": rows,
               "cell_width_px": 0, "cell_height_px": 0, "owner": null})
    }

    fn resize(cols: u32, rows: u32) -> RexStreamMsg {
        RexStreamMsg::Resize(StreamResize {
            cols,
            rows,
            ..StreamResize::default()
        })
    }

    /// A snapshot-shaped prefix: a Ghostty header and binary junk.
    fn snapshot() -> Vec<u8> {
        let mut s = b"GHOSTSNP\x01\x00\x00\x00".to_vec();
        s.extend((0u16..600).map(|i| (i * 7 % 251) as u8));
        s
    }

    /// Merge adjacent byte items, as a consumer joining them would.
    fn merged(items: impl IntoIterator<Item = StreamItem>) -> Vec<StreamItem> {
        let mut out = Out::default();
        for item in items {
            match item {
                StreamItem::Bytes(b) => out.bytes(&b),
                m => out.items.push(m),
            }
        }
        out.items
    }

    /// A parser already past the snapshot.
    fn live_parser(nonce: u64) -> StreamParser {
        let mut p = StreamParser::new(nonce, DEFAULT_SNAPSHOT_CAP);
        assert!(!p.is_live());
        let items = p.feed(&apc(nonce, &resize_json(1, 1))).unwrap();
        assert_eq!(items, [StreamItem::Message(resize(1, 1))]);
        assert!(p.is_live());
        p
    }

    fn welcome_bytes(token: [u8; 16], keep_ms: u32, nonce: u64) -> Vec<u8> {
        let mut w = vec![WELCOME];
        w.extend_from_slice(&token);
        w.extend_from_slice(&[0, 0, 0]);
        w.extend_from_slice(&keep_ms.to_le_bytes());
        w.extend_from_slice(&nonce.to_le_bytes());
        w
    }

    // ─── Handshake encoding ──────────────────────────────────────────────

    #[test]
    fn a_ticket_decodes_from_base64url_and_a_malformed_one_is_refused() {
        let t = Ticket::parse("AAECAwQFBgcICQoLDA0ODw").unwrap();
        assert_eq!(t.0, std::array::from_fn(|i| i as u8));
        let t = Ticket::parse("_-_-_-_-_-_-_-_-_-_-_w").unwrap();
        assert_eq!(t.0[0], 0xff);
        assert!(!format!("{t:?}").contains("ff"));
        for bad in [
            "",
            "AAECAwQFBgcICQoLDA0OD",
            "AAECAwQFBgcICQoLDA0ODw==",
            "AAECAwQFBgcICQoLDA0OD+",
            "AAECAwQFBgcICQoLDA0ODx",
        ] {
            assert!(Ticket::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn hello_and_resume_have_the_documented_layout() {
        let ticket = Ticket::parse("AAECAwQFBgcICQoLDA0ODw").unwrap();
        let hello = encode_hello(&ticket);
        assert_eq!(hello.len(), 17);
        assert_eq!(hello[0], 0x01);
        assert_eq!(&hello[1..], &ticket.0);
        let token = ReconnectToken([9; 16]);
        let resume = encode_resume(&token, 0x0102_0304_0506_0708);
        assert_eq!(resume.len(), 25);
        assert_eq!(resume[0], 0x02);
        assert_eq!(&resume[1..17], &[9; 16]);
        assert_eq!(&resume[17..], &[8, 7, 6, 5, 4, 3, 2, 1]);
    }

    #[test]
    fn welcome_and_reject_decode_and_wrong_sizes_fail() {
        let w = welcome_bytes([3; 16], 60_000, NONCE);
        let HandshakeReply::Welcome(welcome) = decode_handshake_reply(&w).unwrap() else {
            panic!("not a welcome")
        };
        assert_eq!(welcome.nonce, NONCE);
        assert_eq!(welcome.keep_ms, 60_000);
        assert_eq!(welcome.token, ReconnectToken([3; 16]));
        assert!(!format!("{welcome:?}").contains("[3,"));

        assert!(decode_handshake_reply(&w[..31]).is_err(), "31 bytes");
        let mut long = w.clone();
        long.push(0);
        assert!(decode_handshake_reply(&long).is_err(), "33 bytes");
        assert!(
            decode_handshake_reply(&welcome_bytes([3; 16], 1, 0)).is_err(),
            "zero nonce"
        );
        let mut padded = w.clone();
        padded[18] = 1;
        assert!(decode_handshake_reply(&padded).is_err(), "padding");
        assert!(decode_handshake_reply(&[]).is_err());
        assert!(decode_handshake_reply(&[0x83, 1]).is_err());
        assert!(decode_handshake_reply(&[REJECT]).is_err());

        let table = [
            (0x01, RejectReason::UnknownTicket),
            (0x02, RejectReason::AlreadyConnected),
            (0x03, RejectReason::Unavailable),
            (0x04, RejectReason::LimitReached),
            (0x05, RejectReason::Malformed),
            (0x06, RejectReason::ServerFailed),
            (0x07, RejectReason::WrongSubprotocol),
            (0x2a, RejectReason::Unknown(0x2a)),
        ];
        for (byte, reason) in table {
            assert_eq!(
                decode_handshake_reply(&[REJECT, byte]).unwrap(),
                HandshakeReply::Reject(reason)
            );
        }
    }

    #[test]
    fn close_codes_map_to_their_recovery() {
        let cases = [
            (Some(1000), "", CloseReason::Ended, Recovery::Stop),
            (
                Some(1001),
                "keepalive timeout",
                CloseReason::KeepaliveTimeout,
                Recovery::Resume,
            ),
            (
                Some(1001),
                "data provider canceled",
                CloseReason::ProviderCanceled("data provider canceled".into()),
                Recovery::NewTicket,
            ),
            (
                Some(1008),
                "data provider unavailable",
                CloseReason::ProviderUnavailable("data provider unavailable".into()),
                Recovery::Stop,
            ),
            (
                Some(1011),
                "data provider failed",
                CloseReason::ProviderFailed("data provider failed".into()),
                Recovery::Stop,
            ),
            (
                Some(1013),
                "data reconnect required",
                CloseReason::ReconnectRequired,
                Recovery::NewTicket,
            ),
            (
                Some(4000),
                "block closed",
                CloseReason::BlockClosed,
                Recovery::Stop,
            ),
            (
                None,
                "gone",
                CloseReason::Dropped("gone".into()),
                Recovery::Resume,
            ),
            (
                Some(1002),
                "x",
                CloseReason::Other {
                    code: 1002,
                    reason: "x".into(),
                },
                Recovery::NewTicket,
            ),
        ];
        for (code, why, reason, recovery) in cases {
            let got = CloseReason::from_close(code, why);
            assert_eq!(got, reason);
            assert_eq!(got.recovery(), recovery, "{code:?}");
        }
    }

    // ─── The parser ──────────────────────────────────────────────────────

    #[test]
    fn the_marker_is_found_when_split_at_every_position() {
        let snap = snapshot();
        let mut stream = snap.clone();
        stream.extend(apc(NONCE, &resize_json(80, 24)));
        stream.extend_from_slice(b"hello");
        for cut in 0..=stream.len() {
            let mut p = StreamParser::new(NONCE, DEFAULT_SNAPSHOT_CAP);
            let mut items = p.feed(&stream[..cut]).unwrap();
            items.extend(p.feed(&stream[cut..]).unwrap());
            assert_eq!(
                merged(items),
                [
                    StreamItem::Message(resize(80, 24)),
                    StreamItem::Bytes(b"hello".to_vec())
                ],
                "cut at {cut}"
            );
            assert_eq!(
                p.snapshot_discarded(),
                Some(snap.len() as u64),
                "cut at {cut}"
            );
            assert_eq!(p.bytes_fed(), stream.len() as u64);
        }
    }

    #[test]
    fn a_wrong_nonce_marker_in_the_snapshot_is_skipped_as_snapshot() {
        let mut snap = snapshot();
        snap.extend(apc(NONCE + 1, &resize_json(1, 1)));
        // A prefix of the right nonce, then a different digit.
        snap.extend_from_slice(format!("\x1b_rex1;{}9;", NONCE / 10).as_bytes());
        snap.extend_from_slice(b"\x1b\x1b_rex1");
        snap.extend(snapshot());
        let mut stream = snap.clone();
        stream.extend(apc(NONCE, &resize_json(80, 24)));
        let mut p = StreamParser::new(NONCE, DEFAULT_SNAPSHOT_CAP);
        let items = p.feed(&stream).unwrap();
        assert_eq!(items, [StreamItem::Message(resize(80, 24))]);
        assert_eq!(p.snapshot_discarded(), Some(snap.len() as u64));
    }

    #[test]
    fn a_snapshot_past_the_cap_is_an_error() {
        let mut p = StreamParser::new(NONCE, 100);
        assert!(p.feed(&[b'x'; 60]).unwrap().is_empty());
        assert!(p.feed(&[b'x'; 40]).unwrap().is_empty());
        assert_eq!(
            p.feed(b"x").unwrap_err(),
            StreamError::SnapshotTooLarge { limit: 100 }
        );

        // Exactly the cap, then the marker: fine.
        let mut p = StreamParser::new(NONCE, 100);
        let mut stream = vec![b'x'; 100];
        stream.extend(apc(NONCE, &resize_json(2, 2)));
        assert_eq!(p.feed(&stream).unwrap().len(), 1);
        // One past the cap with the marker in the same chunk: an error.
        let mut p = StreamParser::new(NONCE, 99);
        assert!(p.feed(&stream).is_err());
    }

    #[test]
    fn a_matching_resize_mid_output_is_removed_and_emitted_in_order() {
        let mut p = live_parser(NONCE);
        let mut stream = b"before\x1b[31m".to_vec();
        stream.extend(apc(NONCE, &resize_json(60, 14)));
        stream.extend_from_slice(b"after");
        stream.extend(apc(NONCE, &json!({"type": "child_exited", "exit_code": 3})));
        stream.extend(apc(
            NONCE,
            &json!({"type": "theme", "background": "#000000"}),
        ));
        stream.extend(apc(NONCE, &json!({"type": "from_the_future", "x": 1})));
        stream.extend_from_slice(b"\x1b_rex1;");
        stream.extend_from_slice(NONCE.to_string().as_bytes());
        stream.extend_from_slice(b";not json\x1b\\tail");
        assert_eq!(
            p.feed(&stream).unwrap(),
            [
                StreamItem::Bytes(b"before\x1b[31m".to_vec()),
                StreamItem::Message(resize(60, 14)),
                StreamItem::Bytes(b"after".to_vec()),
                StreamItem::Message(RexStreamMsg::ChildExited(ChildExited { exit_code: 3 })),
                StreamItem::Message(RexStreamMsg::Theme(
                    json!({"type": "theme", "background": "#000000"})
                )),
                StreamItem::Bytes(b"tail".to_vec()),
            ]
        );
        assert_eq!(p.held_len(), 0);
    }

    #[test]
    fn a_foreign_nonce_apc_and_other_escapes_pass_through() {
        let mut p = live_parser(NONCE);
        let mut stream = apc(NONCE + 1, &resize_json(9, 9));
        stream.extend_from_slice(b"\x1b_other;x\x1b\\\x1b]0;title\x07\x1b[H");
        // The right nonce as a prefix of a longer number.
        stream.extend_from_slice(format!("\x1b_rex1;{NONCE}1;{{}}\x1b\\").as_bytes());
        assert_eq!(
            p.feed(&stream).unwrap(),
            [StreamItem::Bytes(stream.clone())]
        );
        assert_eq!(p.held_len(), 0);
    }

    #[test]
    fn an_unterminated_or_over_long_candidate_flushes_as_output() {
        // An ESC that is not ST ends the candidate; the ESC starts output.
        let mut p = live_parser(NONCE);
        let mut cand = marker(NONCE);
        cand.extend_from_slice(br#"{"type":"resize""#);
        let mut stream = cand.clone();
        stream.extend_from_slice(b"\x1b[0m");
        assert_eq!(
            p.feed(&stream).unwrap(),
            [StreamItem::Bytes(stream.clone())]
        );

        // ... and the ESC may start a real message.
        let mut p = live_parser(NONCE);
        let mut stream = cand.clone();
        stream.extend(apc(NONCE, &resize_json(5, 6)));
        assert_eq!(
            p.feed(&stream).unwrap(),
            [
                StreamItem::Bytes(cand.clone()),
                StreamItem::Message(resize(5, 6))
            ]
        );

        // Over the cap: released, and the rest is plain output.
        let mut p = live_parser(NONCE);
        let mut stream = marker(NONCE);
        stream.extend(std::iter::repeat_n(b'a', MAX_REX_MESSAGE_BYTES + 10));
        stream.extend_from_slice(b"\x1b\\");
        let items = merged(p.feed(&stream).unwrap());
        assert_eq!(items, [StreamItem::Bytes(stream.clone())]);
        assert_eq!(p.held_len(), 0);

        // A body of exactly the cap is still a message.
        let mut p = live_parser(NONCE);
        let pad = MAX_REX_MESSAGE_BYTES - r#"{"type":"resize","cols":4,"rows":4,"p":""}"#.len();
        let body = json!({"type": "resize", "cols": 4, "rows": 4, "p": "x".repeat(pad)});
        let msg = apc(NONCE, &body);
        assert_eq!(msg.len(), marker(NONCE).len() + MAX_REX_MESSAGE_BYTES + 2);
        assert_eq!(p.feed(&msg).unwrap(), [StreamItem::Message(resize(4, 4))]);

        // At the stream's end, a dangling candidate is released by finish.
        let mut p = live_parser(NONCE);
        assert!(p.feed(&cand).unwrap().is_empty());
        assert_eq!(p.held_len(), cand.len());
        assert_eq!(p.finish(), [StreamItem::Bytes(cand.clone())]);
        assert_eq!(p.held_len(), 0);
    }

    #[test]
    fn bytes_are_withheld_only_while_they_could_be_a_marker() {
        let mut p = live_parser(NONCE);
        let m = marker(NONCE);
        for (i, &b) in m.iter().enumerate() {
            assert!(p.feed(&[b]).unwrap().is_empty());
            assert_eq!(p.held_len(), i + 1);
        }
        // A prefix that turns out not to be one is released at once.
        let mut p = live_parser(NONCE);
        assert!(p.feed(b"\x1b_rex").unwrap().is_empty());
        assert_eq!(
            p.feed(b"2").unwrap(),
            [StreamItem::Bytes(b"\x1b_rex2".to_vec())]
        );
        assert_eq!(p.held_len(), 0);
        assert_eq!(
            p.feed(b"x\x1b").unwrap(),
            [StreamItem::Bytes(b"x".to_vec())]
        );
        assert_eq!(p.held_len(), 1);
    }

    /// Noise drawn mostly from the marker's own alphabet, to exercise
    /// partial matches.
    fn noise(rng: &mut StdRng, len: usize) -> Vec<u8> {
        const ALPHABET: &[u8] = b"\x1b\x1b\x1b_rex1;;\\0123456789[mHa";
        (0..len)
            .map(|_| {
                if rng.gen_bool(0.8) {
                    ALPHABET[rng.gen_range(0..ALPHABET.len())]
                } else {
                    rng.r#gen()
                }
            })
            .collect()
    }

    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn live_output_is_byte_identical_over_random_chunkings() {
        let mut rng = StdRng::seed_from_u64(0x5eed_4e78);
        let nonce = 42;
        let m = marker(nonce);
        let mut cases = 0;
        while cases < 400 {
            let mut input = Vec::new();
            let mut expect_out = Vec::new();
            let mut expect_msgs = Vec::new();
            for _ in 0..rng.gen_range(1..8) {
                let len = rng.gen_range(0..300);
                let n = noise(&mut rng, len);
                input.extend_from_slice(&n);
                expect_out.extend_from_slice(&n);
                if rng.gen_bool(0.5) {
                    let (c, r) = (rng.gen_range(1..500), rng.gen_range(1..200));
                    input.extend(apc(nonce, &resize_json(c, r)));
                    expect_msgs.push(resize(c, r));
                }
            }
            // A case whose noise forms a marker by chance is not "no markers".
            if contains(&expect_out, &m) {
                continue;
            }
            cases += 1;
            let mut p = live_parser(nonce);
            let fed_before = p.bytes_fed();
            let mut items = Vec::new();
            let mut at = 0;
            while at < input.len() {
                let len = rng.gen_range(1..=(input.len() - at).min(64));
                items.extend(p.feed(&input[at..at + len]).unwrap());
                at += len;
            }
            items.extend(p.finish());
            assert_eq!(p.bytes_fed() - fed_before, input.len() as u64);
            let mut out = Vec::new();
            let mut msgs = Vec::new();
            for item in items {
                match item {
                    StreamItem::Bytes(b) => {
                        assert!(!b.is_empty());
                        out.extend(b);
                    }
                    StreamItem::Message(msg) => msgs.push(msg),
                }
            }
            assert_eq!(out, expect_out, "case {cases}");
            assert_eq!(msgs, expect_msgs, "case {cases}");
        }
    }

    // ─── Against a fake server ───────────────────────────────────────────

    type ServerWs = WebSocket<std::os::unix::net::UnixStream>;
    /// One accepted connection's server side.
    type Script = Box<dyn FnOnce(&mut ServerWs) + Send>;

    /// A fake data endpoint: `script` runs on each accepted connection in
    /// turn, on one thread.
    struct FakeData {
        _scratch: Scratch,
        path: std::path::PathBuf,
        handle: Option<JoinHandle<()>>,
    }

    impl FakeData {
        fn start(scripts: Vec<Script>) -> Self {
            let scratch = Scratch::new("data");
            let path = scratch.sock();
            let listener = UnixListener::bind(&path).unwrap();
            let handle = thread::spawn(move || {
                for script in scripts {
                    let mut ws = accept_ws(&listener, "/api/data", "rex.data.terminal.v1");
                    script(&mut ws);
                }
            });
            Self {
                _scratch: scratch,
                path,
                handle: Some(handle),
            }
        }

        fn join(mut self) {
            if let Some(h) = self.handle.take() {
                h.join().expect("fake data server panicked");
            }
        }
    }

    fn read_binary(ws: &mut ServerWs) -> Vec<u8> {
        loop {
            match ws.read().expect("server read") {
                Message::Binary(b) => return b.to_vec(),
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    fn send_bin(ws: &mut ServerWs, bytes: &[u8]) {
        ws.send(Message::binary(bytes.to_vec())).unwrap();
    }

    const TICKET: &str = "AAECAwQFBgcICQoLDA0ODw";

    /// Collect chunks until the close, merging adjacent bytes.
    fn collect(conn: &mut DataConnection) -> (Vec<StreamItem>, CloseReason) {
        let mut items = Vec::new();
        loop {
            match conn.recv(T).unwrap() {
                Chunk::Bytes(b) => items.push(StreamItem::Bytes(b)),
                Chunk::Message(m) => items.push(StreamItem::Message(m)),
                Chunk::Idle => panic!("idle before the close"),
                Chunk::Closed(reason) => return (merged(items), reason),
            }
        }
    }

    #[test]
    fn a_scripted_stream_yields_the_expected_chunks_and_pings_are_answered() {
        let mut first = snapshot();
        first.extend(apc(NONCE, &resize_json(80, 24)));
        first.extend_from_slice(b"$ echo live-42\r\n");
        let second = b"live-42\r\n$ ".to_vec();
        let third = apc(NONCE, &resize_json(60, 14));
        let total = (first.len() + second.len() + third.len()) as u64;
        let script: Script = Box::new(move |ws| {
            let hello = read_binary(ws);
            assert_eq!(hello, encode_hello(&Ticket::parse(TICKET).unwrap()));
            send_bin(ws, &welcome_bytes([1; 16], 60_000, NONCE));
            // Split the first message at an odd place, mid-marker.
            let cut = first.len() - 30;
            send_bin(ws, &first[..cut]);
            send_bin(ws, &first[cut..]);
            send_bin(ws, &second);
            ws.send(Message::Ping(b"alive?".to_vec().into())).unwrap();
            loop {
                match ws.read().unwrap() {
                    Message::Pong(p) => {
                        assert_eq!(&p[..], b"alive?");
                        break;
                    }
                    Message::Ping(_) | Message::Frame(_) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
            send_bin(ws, &third);
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }));
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![script]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let mut conn = DataConnection::open(&fake.path, &ticket, T).unwrap();
        assert_eq!(conn.nonce(), NONCE);
        assert_eq!(conn.keep_ms(), 60_000);
        let (items, reason) = collect(&mut conn);
        assert_eq!(
            items,
            [
                StreamItem::Message(resize(80, 24)),
                StreamItem::Bytes(b"$ echo live-42\r\nlive-42\r\n$ ".to_vec()),
                StreamItem::Message(resize(60, 14)),
            ]
        );
        assert_eq!(reason, CloseReason::Ended);
        assert_eq!(reason.recovery(), Recovery::Stop);
        assert_eq!(conn.consumed(), total);
        assert_eq!(conn.snapshot_discarded(), Some(snapshot().len() as u64));
        // Closed stays closed.
        assert_eq!(conn.recv(T).unwrap(), Chunk::Closed(CloseReason::Ended));
        conn.close();
        fake.join();
    }

    #[test]
    fn a_reject_surfaces_as_an_error() {
        let script: Script = Box::new(|ws| {
            let _hello = read_binary(ws);
            send_bin(ws, &[REJECT, 0x01]);
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::Policy,
                reason: "data handshake rejected".into(),
            }));
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![script]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let err = DataConnection::open(&fake.path, &ticket, T).unwrap_err();
        assert_eq!(err, StreamError::Rejected(RejectReason::UnknownTicket));
        fake.join();
    }

    #[test]
    fn a_silent_server_times_the_handshake_out() {
        let script: Script = Box::new(|ws| {
            let _hello = read_binary(ws);
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![script]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let started = Instant::now();
        let err =
            DataConnection::open(&fake.path, &ticket, Duration::from_millis(200)).unwrap_err();
        assert!(matches!(err, StreamError::Handshake(_)), "{err}");
        assert!(started.elapsed() < Duration::from_secs(2));
        fake.join();
    }

    #[test]
    fn a_dropped_connection_resumes_with_the_exact_consumed_count() {
        let mut first = snapshot();
        first.extend(apc(NONCE, &resize_json(80, 24)));
        first.extend_from_slice(b"one ");
        // Ends inside a held-back candidate: those bytes count as consumed.
        let partial = b"two \x1b_re".to_vec();
        let sent = (first.len() + partial.len()) as u64;
        let opening: Script = Box::new(move |ws| {
            let _hello = read_binary(ws);
            send_bin(ws, &welcome_bytes([1; 16], 60_000, NONCE));
            send_bin(ws, &first);
            send_bin(ws, &partial);
            // Drop the socket without a close frame.
        });
        let resumed: Script = Box::new(move |ws| {
            let resume = read_binary(ws);
            assert_eq!(resume, encode_resume(&ReconnectToken([1; 16]), sent));
            send_bin(ws, &welcome_bytes([2; 16], 30_000, NONCE));
            send_bin(ws, b"set\x1b[0m three");
            let _ = ws.close(Some(CloseFrame {
                code: CloseCode::from(4000),
                reason: "block closed".into(),
            }));
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![opening, resumed]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let mut conn = DataConnection::open(&fake.path, &ticket, T).unwrap();
        let (items, reason) = collect(&mut conn);
        assert_eq!(
            items,
            [
                StreamItem::Message(resize(80, 24)),
                StreamItem::Bytes(b"one two ".to_vec())
            ]
        );
        assert!(matches!(reason, CloseReason::Dropped(_)), "{reason:?}");
        assert_eq!(reason.recovery(), Recovery::Resume);
        assert_eq!(conn.consumed(), sent);

        conn.resume(&fake.path, T).unwrap();
        assert_eq!(conn.keep_ms(), 30_000);
        let (items, reason) = collect(&mut conn);
        assert_eq!(
            items,
            [StreamItem::Bytes(b"\x1b_reset\x1b[0m three".to_vec())]
        );
        assert_eq!(reason, CloseReason::BlockClosed);
        conn.close();
        fake.join();
    }

    #[test]
    fn a_resume_answered_with_another_nonce_is_refused() {
        let opening: Script = Box::new(|ws| {
            let _hello = read_binary(ws);
            send_bin(ws, &welcome_bytes([1; 16], 60_000, NONCE));
        });
        let resumed: Script = Box::new(|ws| {
            let _resume = read_binary(ws);
            send_bin(ws, &welcome_bytes([2; 16], 60_000, NONCE + 1));
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![opening, resumed]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let mut conn = DataConnection::open(&fake.path, &ticket, T).unwrap();
        let err = conn.resume(&fake.path, T).unwrap_err();
        assert!(matches!(err, StreamError::Protocol(_)), "{err}");
        drop(conn);
        fake.join();
    }

    #[test]
    fn recv_buffered_takes_only_what_has_arrived_and_never_waits() {
        let (go, gone) = std::sync::mpsc::channel::<()>();
        let (sent, arrived) = std::sync::mpsc::channel::<()>();
        let script: Script = Box::new(move |ws| {
            let _hello = read_binary(ws);
            send_bin(ws, &welcome_bytes([1; 16], 60_000, NONCE));
            let mut first = snapshot();
            first.extend(apc(NONCE, &resize_json(80, 24)));
            first.extend_from_slice(b"early");
            send_bin(ws, &first);
            sent.send(()).unwrap();
            gone.recv().unwrap();
            send_bin(ws, b"late");
            while ws.read().is_ok() {}
        });
        let fake = FakeData::start(vec![script]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let mut conn = DataConnection::open(&fake.path, &ticket, T).unwrap();
        arrived.recv_timeout(T).unwrap();
        // The message is on the socket: wait until the reader can see it.
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            conn.recv_buffered().unwrap(),
            Chunk::Message(resize(80, 24))
        );
        assert_eq!(
            conn.recv_buffered().unwrap(),
            Chunk::Bytes(b"early".to_vec())
        );
        let started = Instant::now();
        assert_eq!(conn.recv_buffered().unwrap(), Chunk::Idle);
        // Blocking, it would sit out the handshake's 5 s read timeout.
        assert!(started.elapsed() < Duration::from_millis(250));
        go.send(()).unwrap();
        // Blocking reads work as before.
        assert_eq!(conn.recv(T).unwrap(), Chunk::Bytes(b"late".to_vec()));
        conn.close();
        fake.join();
    }

    #[test]
    fn close_sends_status_1000() {
        let script: Script = Box::new(|ws| {
            let _hello = read_binary(ws);
            send_bin(ws, &welcome_bytes([1; 16], 60_000, NONCE));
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
        let fake = FakeData::start(vec![script]);
        let ticket = Ticket::parse(TICKET).unwrap();
        let mut conn = DataConnection::open(&fake.path, &ticket, T).unwrap();
        assert_eq!(conn.recv(Duration::from_millis(50)).unwrap(), Chunk::Idle);
        conn.close();
        fake.join();
    }

    #[test]
    fn request_ticket_calls_data_connect_for_the_terminal() {
        let fake = Fake::start(|ws| {
            let req = next_json(ws);
            assert_eq!(req["method"], "data.connect");
            assert_eq!(
                req["payload"],
                json!({"session_id": "session:s", "block_id": "block:b",
                       "data_ref_id": "terminal", "subprotocol": "rex.data.terminal.v1"})
            );
            send(
                ws,
                response(
                    &req["id"],
                    json!({"ticket": TICKET, "expires_in_ms": 60000}),
                ),
            );
            let req = next_json(ws);
            send(
                ws,
                response(&req["id"], json!({"ticket": "short", "expires_in_ms": 1})),
            );
            drain(ws);
        });
        let client = ControlClient::connect(&fake.path, T).unwrap();
        let ticket = request_ticket(&client, "session:s", "block:b", T).unwrap();
        assert_eq!(ticket, Ticket::parse(TICKET).unwrap());
        let err = request_ticket(&client, "session:s", "block:b", T).unwrap_err();
        assert!(
            matches!(err, StreamError::Protocol(ref w) if !w.contains("short")),
            "{err}"
        );
        drop(client);
        fake.join();
    }

    // ─── Live smoke ──────────────────────────────────────────────────────

    /// Destroys the smoke session however the test ends.
    struct SmokeSession<'a> {
        client: &'a ControlClient,
        id: String,
    }

    impl Drop for SmokeSession<'_> {
        fn drop(&mut self) {
            let result = self.client.call_timeout(
                method::SESSION_DESTROY,
                json!({"session_id": self.id}),
                T,
            );
            println!("session.destroy {}: {:?}", self.id, result.map(|_| ()));
        }
    }

    /// Wait up to `within` for a chunk `want` accepts, keeping every byte
    /// chunk seen on the way.
    fn wait_for(
        conn: &mut DataConnection,
        within: Duration,
        seen: &mut Vec<Vec<u8>>,
        mut want: impl FnMut(&Chunk) -> bool,
    ) -> Option<Chunk> {
        let deadline = Instant::now() + within;
        while let Some(left) = remaining(deadline) {
            let chunk = conn.recv(left).expect("recv");
            if let Chunk::Bytes(b) = &chunk {
                seen.push(b.clone());
            }
            if want(&chunk) {
                return Some(chunk);
            }
            if let Chunk::Closed(reason) = chunk {
                panic!("stream closed early: {reason:?}");
            }
        }
        None
    }

    /// Run against a live Rex server on devbox:
    /// `MUXRD_REX_SOCKET=/path/to/server.sock cargo test -p muxrd live_stream_smoke -- --ignored --nocapture`
    /// It creates one session labelled `muxr-smoke` and destroys it at the
    /// end, on a failed assertion too; no other session is touched.
    #[test]
    #[ignore = "requires a live rex server (set MUXRD_REX_SOCKET)"]
    fn live_stream_smoke() {
        let socket = super::super::paths::RexSocket::resolve_checked()
            .expect("MUXRD_REX_SOCKET must name a rex socket that passes the ownership check");
        let client = ControlClient::connect(&socket.path, T).expect("control connect");
        let created = client
            .call_timeout(
                method::SESSION_CREATE,
                json!({"label": "muxr-smoke", "initial_windows": [
                    {"layout": {"block": {"flavor": super::super::api::SHELL_FLAVOR}}}]}),
                T,
            )
            .expect("session.create");
        let created: super::super::api::CreateSessionResult =
            serde_json::from_value(created).expect("session.create result");
        let session = SmokeSession {
            client: &client,
            id: created.session_id.clone(),
        };
        client
            .call_timeout(method::SESSION_ATTACH, json!({"session_id": session.id}), T)
            .expect("session.attach");
        let block = created
            .initial_windows
            .first()
            .and_then(|w| w.block_ids.first().cloned().flatten())
            .expect("the new window's terminal block");
        println!("session {} block {block}", session.id);

        let ticket = request_ticket(&client, &session.id, &block, T).expect("data.connect");
        let mut conn = DataConnection::open(&socket.path, &ticket, T).expect("open data");
        assert_ne!(conn.nonce(), 0);
        let nonce = conn.nonce();
        let marker = marker(nonce);
        let mut seen = Vec::new();

        let first = wait_for(&mut conn, T, &mut seen, |c| !matches!(c, Chunk::Idle))
            .expect("a first chunk");
        println!(
            "first chunk {first:?}; snapshot discarded: {:?} bytes",
            conn.snapshot_discarded()
        );
        let Chunk::Message(RexStreamMsg::Resize(size)) = first else {
            panic!("the first chunk is not a resize: {first:?}");
        };
        assert!(conn.snapshot_discarded().is_some());

        let block_payload =
            |args: Value| super::super::api::block_call_payload(&session.id, &block, args);
        client
            .call_timeout(
                method::TERMINAL_WRITE,
                block_payload(json!({"data": "echo live-$((6*7))\n"})),
                T,
            )
            .expect("terminal write");
        let mut output = Vec::new();
        let found = wait_for(&mut conn, T, &mut seen, |c| {
            if let Chunk::Bytes(b) = c {
                output.extend_from_slice(b);
            }
            contains(&output, b"live-42")
        });
        println!("output: {:?}", String::from_utf8_lossy(&output));
        assert!(found.is_some(), "live-42 did not arrive within 5 s");

        client
            .call_timeout(
                "session.own_block",
                json!({"session_id": session.id, "block_ids": [block]}),
                T,
            )
            .expect("session.own_block");
        let (cols, rows) = if size.cols == 61 { (62, 15) } else { (61, 15) };
        client
            .call_timeout(
                "com.superlogical.terminal.resize",
                block_payload(json!({"columns": cols, "rows": rows})),
                T,
            )
            .expect("terminal resize");
        let resized = wait_for(&mut conn, T, &mut seen, |c| {
            matches!(c, Chunk::Message(RexStreamMsg::Resize(_)))
        });
        println!("second resize: {resized:?}");
        let Some(Chunk::Message(RexStreamMsg::Resize(r))) = resized else {
            panic!("no second resize within 5 s");
        };
        assert_eq!((r.cols, r.rows), (cols, rows));
        for chunk in &seen {
            assert!(
                !contains(chunk, &marker),
                "a delivered chunk carries a rex message"
            );
        }
        println!("consumed {} stream bytes", conn.consumed());
        conn.close();
        drop(session);
    }
}
