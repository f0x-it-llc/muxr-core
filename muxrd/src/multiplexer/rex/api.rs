//! Serde types for Rex's control protocol at API revision 31, and the method
//! results muxrd reads.
//!
//! Written from the protocol page a Rex 1.0.1 server serves (`/llms.txt`,
//! "The Control Connection" and the method and event references) and its
//! `/api/help` JSON Schemas; no rex code is linked.
//!
//! The spec asks a client to ignore what it does not know, so every struct
//! here tolerates unknown fields (serde's default), optional and nullable
//! fields default instead of failing, and every enum-like string keeps an
//! unknown value verbatim in a fallback arm rather than refusing the message.
//! Where the spec says how to treat an unknown value ("draw a kind you don't
//! know as floating"), the type has a method that applies that rule. Server
//! messages and events are decoded in two steps — the `type` tag first, then
//! the payload for a known tag — so an unknown message or event type decodes
//! to an `Unknown` arm the caller skips.
//!
//! The welcome's `reconnect_token` is deliberately not modelled: muxrd never
//! resumes a client, and a token it never holds is one it cannot log.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// The control API revision muxrd speaks, as both newest and oldest.
pub const API_REVISION: u32 = 31;
/// The control connection's subprotocol.
pub const CONTROL_PROTOCOL: &str = "rex.control.v1";
/// The spec's bound on a hello, which also must not be compressed.
pub const HELLO_MAX_BYTES: usize = 512;
/// The subprotocol of a terminal's data connection.
pub const DATA_TERMINAL_PROTOCOL: &str = "rex.data.terminal.v1";
/// The `data_ref_id` of a terminal block's output.
pub const TERMINAL_DATA_REF: &str = "terminal";

/// Method names muxrd calls.
pub mod method {
    pub const SERVER_VERSION: &str = "server.version";
    pub const SESSION_LIST: &str = "session.list";
    pub const SESSION_VIEW: &str = "session.view";
    pub const SESSION_LIST_BLOCKS: &str = "session.list_blocks";
    pub const SESSION_OWN_BLOCK: &str = "session.own_block";
    pub const SESSION_DISOWN_BLOCK: &str = "session.disown_block";
    pub const TERMINAL_SIZE: &str = "com.superlogical.terminal.size";
    pub const TERMINAL_MODES: &str = "com.superlogical.terminal.modes";
    pub const TERMINAL_PROCESS: &str = "com.superlogical.terminal.process";
    pub const TERMINAL_FORMAT: &str = "com.superlogical.terminal.format";
    pub const TERMINAL_BLOB_READ: &str = "com.superlogical.terminal.blob_read";
    pub const TERMINAL_RESIZE: &str = "com.superlogical.terminal.resize";
    pub const TERMINAL_PROGRAM_STATUS: &str = "com.superlogical.terminal.program_status";
    pub const TERMINAL_TITLE: &str = "com.superlogical.terminal.title";
    pub const TERMINAL_WRITE: &str = "com.superlogical.terminal.write";
    pub const SESSION_ATTACH: &str = "session.attach";
    pub const SESSION_ATTACH_ALL: &str = "session.attach_all";
    pub const SESSION_CREATE: &str = "session.create";
    pub const SESSION_DESTROY: &str = "session.destroy";
    pub const SESSION_SET_LABEL: &str = "session.set_label";
    pub const SESSION_FOCUS_BLOCK: &str = "session.focus_block";
    pub const SESSION_SET_BLOCK_LABEL: &str = "session.set_block_label";
    pub const SESSION_NEW_SPLIT: &str = "session.new_split";
    pub const SESSION_NEW_LAYER: &str = "session.new_layer";
    pub const SESSION_FLOAT_BLOCK: &str = "session.float_block";
    pub const SESSION_MOVE_BLOCK: &str = "session.move_block";
    pub const SESSION_ZOOM_BLOCK: &str = "session.zoom_block";
    pub const SESSION_RESIZE_PANE: &str = "session.resize_pane";
    pub const SESSION_NEW_WINDOW: &str = "session.new_window";
    pub const SESSION_CLOSE_WINDOW: &str = "session.close_window";
    pub const SESSION_FOCUS_WINDOW: &str = "session.focus_window";
    pub const SESSION_SET_WINDOW_LABEL: &str = "session.set_window_label";
    pub const BLOCK_CLOSE: &str = "block.close";
    pub const DATA_CONNECT: &str = "data.connect";
}

/// The flavor of a plain shell terminal block.
pub const SHELL_FLAVOR: &str = "com.superlogical.terminal.shell";

/// The payload of a block method call: the block, and the method's own
/// arguments under `args`.
pub fn block_call_payload(session_id: &str, block_id: &str, args: Value) -> Value {
    serde_json::json!({ "session_id": session_id, "block_id": block_id, "args": args })
}

/// The payload of a method that names only a session.
pub fn session_payload(session_id: &str) -> Value {
    serde_json::json!({ "session_id": session_id })
}

/// `null` or absent decodes as the type's default (for "array or null").
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

// ─── Enum-like strings ───────────────────────────────────────────────────────

/// An enum over a wire string: the known values, plus a fallback arm that
/// keeps any other value verbatim. A missing value defaults to the fallback
/// with an empty string.
macro_rules! wire_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident fallback $fallback:ident {
            $($(#[$vmeta:meta])* $variant:ident => $wire:literal,)+
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// A value this client does not know, kept verbatim.
            $fallback(String),
        }

        impl $name {
            /// The value as the wire spells it.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::$fallback(other) => other,
                }
            }

            /// Decode a wire value; an unknown one lands in the fallback arm.
            pub fn from_wire(value: &str) -> Self {
                match value {
                    $($wire => Self::$variant,)+
                    other => Self::$fallback(other.to_owned()),
                }
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::$fallback(String::new())
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let value = Option::<String>::deserialize(d)?.unwrap_or_default();
                Ok(Self::from_wire(&value))
            }
        }
    };
}

wire_enum! {
    /// What sort of program a client is.
    pub enum ClientKind fallback Unknown {
        App => "app",
        Cli => "cli",
        Agent => "agent",
        Other => "other",
    }
}

wire_enum! {
    /// What a client runs on.
    pub enum Platform fallback Unknown {
        Macos => "macos",
        Ios => "ios",
        Linux => "linux",
        Windows => "windows",
        Freebsd => "freebsd",
        Web => "web",
        Other => "other",
    }
}

impl Platform {
    /// The platform this build runs on, as a hello names it.
    pub fn current() -> Self {
        if cfg!(target_os = "linux") {
            Self::Linux
        } else if cfg!(target_os = "macos") {
            Self::Macos
        } else if cfg!(target_os = "freebsd") {
            Self::Freebsd
        } else {
            Self::Other
        }
    }
}

wire_enum! {
    /// A failed response's `code`. Branch on it; for a code this client does
    /// not know, go by the response's `status`.
    pub enum ErrorCode fallback Other {
        BadRequest => "bad_request",
        NotFound => "not_found",
        MethodNotFound => "method_not_found",
        SessionNotFound => "session_not_found",
        Conflict => "conflict",
        NotSupported => "not_supported",
        Refused => "refused",
        ClientUnavailable => "client_unavailable",
        TooLarge => "too_large",
        RevisionTooLow => "revision_too_low",
        Timeout => "timeout",
        Internal => "internal",
    }
}

wire_enum! {
    /// How a layer is placed. Draw an unknown kind as floating.
    pub enum LayerKind fallback Unknown {
        Tiled => "tiled",
        Floating => "floating",
    }
}

impl LayerKind {
    /// Only a known `tiled` is tiled.
    pub fn is_tiled(&self) -> bool {
        matches!(self, Self::Tiled)
    }
}

wire_enum! {
    /// How a layer is presented. Draw an unknown state as normal.
    pub enum LayerState fallback Unknown {
        Minimized => "minimized",
    }
}

impl LayerState {
    pub fn is_minimized(&self) -> bool {
        matches!(self, Self::Minimized)
    }
}

wire_enum! {
    /// How a split divides its space. Draw an unknown direction as horizontal.
    pub enum SplitDirection fallback Unknown {
        /// `before` on the left, `after` on the right.
        Horizontal => "horizontal",
        /// `before` above `after`.
        Vertical => "vertical",
    }
}

impl SplitDirection {
    /// Only a known `vertical` stacks; anything else is side by side.
    pub fn is_vertical(&self) -> bool {
        matches!(self, Self::Vertical)
    }
}

wire_enum! {
    /// Whether a block is in a window. Treat an unknown value as detached.
    pub enum Placement fallback Unknown {
        Placed => "placed",
        Detached => "detached",
    }
}

impl Placement {
    #[cfg(test)]
    pub fn is_placed(&self) -> bool {
        matches!(self, Self::Placed)
    }
}

wire_enum! {
    /// Which screen a terminal shows. Treat an unknown value as primary.
    pub enum Screen fallback Unknown {
        Primary => "primary",
        Alternate => "alternate",
    }
}

impl Screen {
    #[cfg(test)]
    pub fn is_alternate(&self) -> bool {
        matches!(self, Self::Alternate)
    }
}

wire_enum! {
    /// A program status record's state. Treat an unknown value as idle.
    pub enum ProgramState fallback Unknown {
        Idle => "idle",
        Working => "working",
        Done => "done",
        Blocked => "blocked",
        Error => "error",
    }
}

impl ProgramState {
    /// The state with the spec's rule applied: unknown is idle.
    pub fn effective(&self) -> Self {
        match self {
            Self::Unknown(_) => Self::Idle,
            known => known.clone(),
        }
    }
}

wire_enum! {
    /// What a blocked program waits for. Treat an unknown value as absent.
    pub enum BlockedKind fallback Unknown {
        Permission => "permission",
        Question => "question",
        Auth => "auth",
    }
}

impl BlockedKind {
    /// `None` for an unknown kind, as if the program had not said.
    pub fn known(&self) -> Option<&Self> {
        match self {
            Self::Unknown(_) => None,
            known => Some(known),
        }
    }
}

// ─── Client messages ─────────────────────────────────────────────────────────

/// The first message a client sends.
#[derive(Debug, Clone, Serialize)]
pub struct Hello {
    #[serde(rename = "type")]
    kind: &'static str,
    pub api_revision: u32,
    pub api_min_revision: u32,
    pub client: HelloClient,
}

/// What the connecting program is.
#[derive(Debug, Clone, Serialize)]
pub struct HelloClient {
    pub kind: ClientKind,
    pub name: String,
    pub version: String,
    pub platform: Platform,
}

impl Hello {
    /// muxrd's hello: revision 31 only, `kind: other`, this crate's version.
    pub fn muxrd() -> Self {
        Self {
            kind: "hello",
            api_revision: API_REVISION,
            api_min_revision: API_REVISION,
            client: HelloClient {
                kind: ClientKind::Other,
                name: "muxrd".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                platform: Platform::current(),
            },
        }
    }

    /// The hello as JSON, refused when it reaches [`HELLO_MAX_BYTES`].
    pub fn to_json(&self) -> Result<String, String> {
        let json = serde_json::to_string(self).map_err(|e| format!("encode hello: {e}"))?;
        if json.len() >= HELLO_MAX_BYTES {
            return Err(format!(
                "hello is {} bytes; the limit is under {HELLO_MAX_BYTES}",
                json.len()
            ));
        }
        Ok(json)
    }
}

/// A method call.
#[derive(Debug, Clone, Serialize)]
pub struct Request<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    pub id: &'a str,
    pub method: &'a str,
    /// Left out for a method that takes no arguments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<&'a Value>,
}

impl<'a> Request<'a> {
    /// A request; a `null` payload is left out.
    pub fn new(id: &'a str, method: &'a str, payload: &'a Value) -> Self {
        Self {
            kind: "request",
            id,
            method,
            payload: (!payload.is_null()).then_some(payload),
        }
    }
}

// ─── Server messages ─────────────────────────────────────────────────────────

/// A message from the server, by its `type`.
#[derive(Debug, Clone, PartialEq)]
pub enum ServerMessage {
    Welcome(Welcome),
    Response(Response),
    Event(EventEnvelope),
    /// A message type this client does not know: skip it.
    Unknown(String),
}

/// The server's first message.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Welcome {
    pub protocol: String,
    pub limits: Limits,
    #[serde(default)]
    pub client: Option<WelcomeClient>,
    #[serde(default, deserialize_with = "null_default")]
    pub features: Vec<String>,
    #[serde(default)]
    pub api_revision: u32,
    #[serde(default)]
    pub api_server_revision: u32,
    #[serde(default)]
    pub api_min_revision: u32,
}

/// The limits of one connection.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Limits {
    /// The largest message the server sends or accepts, after decompression.
    pub max_message_bytes: u64,
}

/// The client a connection serves. Its `reconnect_token` is not kept.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WelcomeClient {
    pub id: String,
    #[serde(default)]
    pub resumed: bool,
}

/// The answer to one request: `payload` on success, `error` on failure.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Response {
    pub id: String,
    /// The last event `seq` queued before the request started.
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub payload: Option<Value>,
    #[serde(default)]
    pub error: Option<ErrorBody>,
}

/// Why a request failed.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ErrorBody {
    #[serde(default)]
    pub code: ErrorCode,
    #[serde(default)]
    pub message: String,
    /// An HTTP-like status, the guide for an unknown `code`.
    #[serde(default)]
    pub status: u16,
}

/// An event message: its place in the connection's event order and the event.
#[derive(Debug, Clone, PartialEq)]
pub struct EventEnvelope {
    pub seq: u64,
    pub event: Event,
}

impl EventEnvelope {
    /// True when the event, or the session event inside it, is of a type
    /// this client does not model and should skip.
    pub fn is_unknown(&self) -> bool {
        matches!(
            self.event,
            Event::Unknown(_)
                | Event::Session(SessionEventEnvelope {
                    event: SessionEvent::Unknown(_),
                    ..
                })
        )
    }
}

/// A `{ "type": ..., "payload": ... }` pair before its payload is decoded.
#[derive(Deserialize)]
struct Tagged {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    payload: Value,
}

/// Decode `payload` as `T`, an absent payload counting as `{}`.
fn decode<T: DeserializeOwned>(payload: Value) -> Result<T, serde_json::Error> {
    let payload = match payload {
        Value::Null => Value::Object(serde_json::Map::new()),
        other => other,
    };
    serde_json::from_value(payload)
}

/// Decode one text message from the server.
pub fn parse_server_message(text: &str) -> Result<ServerMessage, serde_json::Error> {
    let value: Value = serde_json::from_str(text)?;
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(match kind.as_str() {
        "welcome" => ServerMessage::Welcome(serde_json::from_value(value)?),
        "response" => ServerMessage::Response(serde_json::from_value(value)?),
        "event" => {
            #[derive(Deserialize)]
            struct Raw {
                #[serde(default)]
                seq: u64,
                #[serde(default)]
                payload: Value,
            }
            let raw: Raw = serde_json::from_value(value)?;
            ServerMessage::Event(EventEnvelope {
                seq: raw.seq,
                event: parse_event(raw.payload)?,
            })
        }
        _ => ServerMessage::Unknown(kind),
    })
}

// ─── Events ──────────────────────────────────────────────────────────────────

/// A server event (the `payload` of an event message).
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    SessionCreated(SessionCreated),
    SessionDestroyed(SessionRef),
    SessionMoved(SessionMoved),
    EventDropped(EventDropped),
    /// An event inside one session.
    Session(SessionEventEnvelope),
    /// An event type this client does not model: skip it.
    Unknown(String),
}

/// A `session_event`: which session, and the event inside it.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionEventEnvelope {
    pub session_id: String,
    pub event: SessionEvent,
}

/// An event inside a session.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionEvent {
    ActiveWindowChanged(ActiveWindowChanged),
    BlockCreated(BlockRef),
    BlockClosed(BlockRef),
    BlockEvent(BlockEvent),
    BlockOwnerChanged(BlockOwnerChanged),
    SessionLabelChanged(LabelChanged),
    SessionViewChanged(ViewChanged),
    WindowCreated(WindowLabel),
    WindowClosed(WindowRef),
    WindowLabelChanged(WindowLabel),
    /// An event type this client does not model: skip it.
    Unknown(String),
}

/// Decode an event (`{type, payload}`).
pub fn parse_event(value: Value) -> Result<Event, serde_json::Error> {
    let tagged: Tagged = serde_json::from_value(value)?;
    Ok(match tagged.kind.as_str() {
        "session_created" => Event::SessionCreated(decode(tagged.payload)?),
        "session_destroyed" => Event::SessionDestroyed(decode(tagged.payload)?),
        "session_moved" => Event::SessionMoved(decode(tagged.payload)?),
        "event_dropped" => Event::EventDropped(decode(tagged.payload)?),
        "session_event" => {
            #[derive(Deserialize)]
            struct Raw {
                session_id: String,
                #[serde(default)]
                event: Value,
            }
            let raw: Raw = decode(tagged.payload)?;
            Event::Session(SessionEventEnvelope {
                session_id: raw.session_id,
                event: parse_session_event(raw.event)?,
            })
        }
        _ => Event::Unknown(tagged.kind),
    })
}

/// Decode the event inside a `session_event`.
pub fn parse_session_event(value: Value) -> Result<SessionEvent, serde_json::Error> {
    let tagged: Tagged = serde_json::from_value(value)?;
    let p = tagged.payload;
    Ok(match tagged.kind.as_str() {
        "active_window_changed" => SessionEvent::ActiveWindowChanged(decode(p)?),
        "block_created" => SessionEvent::BlockCreated(decode(p)?),
        "block_closed" => SessionEvent::BlockClosed(decode(p)?),
        "block_event" => SessionEvent::BlockEvent(decode(p)?),
        "block_owner_changed" => SessionEvent::BlockOwnerChanged(decode(p)?),
        "session_label_changed" => SessionEvent::SessionLabelChanged(decode(p)?),
        "session_view_changed" => SessionEvent::SessionViewChanged(decode(p)?),
        "window_created" => SessionEvent::WindowCreated(decode(p)?),
        "window_closed" => SessionEvent::WindowClosed(decode(p)?),
        "window_label_changed" => SessionEvent::WindowLabelChanged(decode(p)?),
        _ => SessionEvent::Unknown(tagged.kind),
    })
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SessionCreated {
    pub session: SessionSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SessionRef {
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SessionMoved {
    pub session_id: String,
    #[serde(default)]
    pub before_session_id: Option<String>,
}

/// Sent in place of an event too large to send: re-read what it was about.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EventDropped {
    #[serde(default)]
    pub event_type: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub block_id: Option<String>,
    #[serde(default)]
    pub creator_name: Option<String>,
    #[serde(default)]
    pub block_event_name: Option<String>,
    #[serde(default)]
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ActiveWindowChanged {
    /// Absent when the session has no windows.
    #[serde(default)]
    pub window_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BlockRef {
    pub block_id: String,
}

/// An event a block sends, such as a terminal's bell.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BlockEvent {
    pub block_id: String,
    #[serde(default)]
    pub creator_name: Option<String>,
    pub name: String,
    #[serde(default)]
    pub payload: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BlockOwnerChanged {
    pub block_id: String,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub previous: Option<String>,
    /// `create`, `take`, `request`, `disown`, `lost`, `disconnect`, `restore`,
    /// or a value to ignore.
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LabelChanged {
    #[serde(default)]
    pub label: String,
}

/// Something `session.view` reports changed; re-read when `revision` is newer.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ViewChanged {
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct WindowRef {
    pub window_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct WindowLabel {
    pub window_id: String,
    #[serde(default)]
    pub label: String,
}

// ─── Method results ──────────────────────────────────────────────────────────

/// `server.version`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ServerVersion {
    #[serde(default)]
    pub rex_version: String,
    #[serde(default)]
    pub platform: String,
    #[serde(default)]
    pub commit: Option<String>,
    #[serde(default)]
    pub built_at: Option<String>,
    #[serde(default)]
    pub dirty: bool,
    /// Absent means 0.
    #[serde(default)]
    pub api_revision: u32,
    #[serde(default)]
    pub api_min_revision: u32,
}

/// `session.list`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct SessionList {
    #[serde(default, deserialize_with = "null_default")]
    pub sessions: Vec<SessionSummary>,
}

/// One session, as `session.list` reports it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SessionSummary {
    pub session_id: String,
    #[serde(default)]
    pub label: String,
}

/// `[x, y, w, h]` as fractions of the window's width and height.
pub type Rect = [f64; 4];

/// `session.view`: the session's windows, layouts and placed blocks.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct SessionView {
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub active_window_id: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub windows: Vec<Window>,
}

/// A window (a tab).
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct Window {
    #[serde(default)]
    pub window_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub focused_block_id: Option<String>,
    /// The focused block when zoomed; if it differs from
    /// `tiled_zoomed_block_id` it sits in a floating layer.
    #[serde(default)]
    pub zoomed_block_id: Option<String>,
    #[serde(default)]
    pub tiled_zoomed_block_id: Option<String>,
    /// Back to front; the first is the tiled layer.
    #[serde(default, deserialize_with = "null_default")]
    pub layers: Vec<Layer>,
}

/// A layer of a window.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct Layer {
    #[serde(default)]
    pub layer_id: Option<String>,
    #[serde(default)]
    pub kind: LayerKind,
    #[serde(default)]
    pub bounds: Rect,
    /// Absent for a normal layer.
    #[serde(default)]
    pub state: Option<LayerState>,
    /// `None` when the layer is empty.
    #[serde(default)]
    pub layout: Option<LayoutNode>,
    #[serde(default, deserialize_with = "null_default")]
    pub blocks: Vec<ViewBlock>,
}

/// A node of a layer's layout tree: a block, or a split of two nodes.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct LayoutNode {
    #[serde(default)]
    pub rect: Rect,
    /// Set only when `split` is not.
    #[serde(default)]
    pub block_id: Option<String>,
    /// Set only when `block_id` is not.
    #[serde(default)]
    pub split: Option<Box<Split>>,
}

/// How a layout node divides in two.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct Split {
    #[serde(default)]
    pub split_id: Option<String>,
    #[serde(default)]
    pub direction: SplitDirection,
    /// The fraction of the space `before` gets.
    #[serde(default)]
    pub ratio: f64,
    /// Left or top.
    #[serde(default)]
    pub before: LayoutNode,
    /// Right or bottom.
    #[serde(default)]
    pub after: LayoutNode,
}

/// A block as `session.view` lists it in a layer.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ViewBlock {
    #[serde(default)]
    pub block_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub creator_name: Option<String>,
    #[serde(default)]
    pub flavor: Option<String>,
    #[serde(default)]
    pub host_id: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// `session.list_blocks`: every block, detached ones included.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct BlockList {
    #[serde(default, deserialize_with = "null_default")]
    pub blocks: Vec<BlockInfo>,
}

/// One block as `session.list_blocks` reports it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct BlockInfo {
    #[serde(default)]
    pub block_id: Option<String>,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub creator_name: Option<String>,
    #[serde(default)]
    pub flavor: Option<String>,
    #[serde(default)]
    pub host_id: Option<String>,
    #[serde(default)]
    pub placement: Placement,
    /// Absent when the block is detached.
    #[serde(default)]
    pub window_id: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// `com.superlogical.terminal.size`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct TerminalSize {
    #[serde(default)]
    pub columns: u32,
    #[serde(default)]
    pub rows: u32,
    #[serde(default)]
    pub cell_width_px: u32,
    #[serde(default)]
    pub cell_height_px: u32,
    /// The client whose size the terminal uses; `None` without an owner.
    #[serde(default)]
    pub owner: Option<String>,
    /// The last size each client requested, newest first.
    #[serde(default, deserialize_with = "null_default")]
    pub desired: Vec<DesiredSize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct DesiredSize {
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub columns: u32,
    #[serde(default)]
    pub rows: u32,
    #[serde(default)]
    pub updated_at: String,
}

/// `com.superlogical.terminal.title`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct TerminalTitle {
    /// Empty when no program set one.
    #[serde(default)]
    pub title: String,
}

/// `session.create`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct CreateSessionResult {
    pub session_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub initial_windows: Vec<CreatedWindow>,
}

/// A window `session.create` made, or `session.new_window`'s result.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct CreatedWindow {
    #[serde(default)]
    pub window_id: Option<String>,
    /// In layout order.
    #[serde(default, deserialize_with = "null_default")]
    pub block_ids: Vec<Option<String>>,
    #[serde(default)]
    pub revision: u64,
}

/// `session.new_split`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct NewSplitResult {
    /// The block or split that was split.
    #[serde(default)]
    pub anchor_id: Option<String>,
    /// In layout order.
    #[serde(default, deserialize_with = "null_default")]
    pub block_ids: Vec<Option<String>>,
    #[serde(default, deserialize_with = "null_default")]
    pub split_ids: Vec<Option<String>>,
    #[serde(default)]
    pub revision: u64,
}

/// `session.new_layer`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct NewLayerResult {
    #[serde(default)]
    pub layer_id: Option<String>,
    /// In layout order.
    #[serde(default, deserialize_with = "null_default")]
    pub block_ids: Vec<Option<String>>,
    #[serde(default)]
    pub revision: u64,
}

/// `data.connect`'s arguments: which block's data source, for which
/// subprotocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DataConnectRequest<'a> {
    pub session_id: &'a str,
    pub block_id: &'a str,
    pub data_ref_id: &'a str,
    /// Binds the ticket to this subprotocol; always sent.
    pub subprotocol: &'a str,
}

impl<'a> DataConnectRequest<'a> {
    /// The request for a terminal block's output stream.
    pub fn terminal(session_id: &'a str, block_id: &'a str) -> Self {
        Self {
            session_id,
            block_id,
            data_ref_id: TERMINAL_DATA_REF,
            subprotocol: DATA_TERMINAL_PROTOCOL,
        }
    }
}

/// `data.connect`: a single-use ticket for the data connection's HELLO. The
/// ticket is a credential: never log it.
#[derive(Clone, PartialEq, Eq, Default, Deserialize)]
pub struct DataConnectResult {
    /// 16 bytes as 22 base64url characters, no padding.
    #[serde(default)]
    pub ticket: String,
    #[serde(default)]
    pub expires_in_ms: u64,
}

impl std::fmt::Debug for DataConnectResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataConnectResult")
            .field("ticket", &"<redacted>")
            .field("expires_in_ms", &self.expires_in_ms)
            .finish()
    }
}

/// `session.attach`: this connection's client id and the session's view.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
pub struct AttachResult {
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub view: SessionView,
}

/// `session.own_block`: each claimed block and its owner after the call.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct OwnBlockResult {
    #[serde(default, deserialize_with = "null_default")]
    pub blocks: Vec<BlockOwner>,
}

/// One block of an [`OwnBlockResult`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BlockOwner {
    #[serde(default)]
    pub block_id: Option<String>,
    /// Absent when the block has no owner.
    #[serde(default)]
    pub owner: Option<String>,
}

impl OwnBlockResult {
    /// `Some(owner)` of `block` when the result lists it (the owner itself
    /// `None` when the block has none), `None` when it does not.
    pub fn owner_of(&self, block: &str) -> Option<Option<&str>> {
        self.blocks
            .iter()
            .find(|b| b.block_id.as_deref() == Some(block))
            .map(|b| b.owner.as_deref())
    }
}

/// The largest page `format` and `blob_read` return, measured as a JSON
/// string; a larger `max_bytes` is lowered to it.
pub const MAX_PAGE_BYTES: u64 = 983_040;

/// The arguments of a `com.superlogical.terminal.format` that reads a
/// terminal's output as plain text, the first `max_bytes` of it in `content`
/// (the rest through `blob_read`).
pub fn text_format_args(max_bytes: u64) -> Value {
    serde_json::json!({ "format": "text", "max_bytes": max_bytes })
}

/// `com.superlogical.terminal.format`. With `max_bytes` set, `content` may be
/// only the first part: `id` is then set and the rest is read with
/// `blob_read`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct FormatResult {
    #[serde(default)]
    pub content: String,
    /// Set only when more output remains.
    #[serde(default)]
    pub id: Option<u64>,
    /// The whole output's length in bytes; sent only with `max_bytes`.
    #[serde(default)]
    pub total: Option<u64>,
    #[serde(default)]
    pub eof: Option<bool>,
}

/// `com.superlogical.terminal.blob_read`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct BlobReadResult {
    #[serde(default)]
    pub id: u64,
    /// Never ends partway through a character.
    #[serde(default)]
    pub data: String,
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub eof: bool,
}

/// `com.superlogical.terminal.modes`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct TerminalModes {
    #[serde(default)]
    pub screen: Screen,
    #[serde(default, deserialize_with = "null_default")]
    pub modes: Vec<TerminalMode>,
}

impl TerminalModes {
    /// Whether the mode named `name` is on; an unlisted mode is off.
    #[cfg(test)]
    pub fn is_set(&self, name: &str) -> bool {
        self.modes.iter().any(|m| m.name == name && m.set)
    }

    /// Whether the DEC private mode `number` is on.
    pub fn is_dec_set(&self, number: u32) -> bool {
        self.modes
            .iter()
            .any(|m| !m.ansi && m.number == number && m.set)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct TerminalMode {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub number: u32,
    /// True for an ANSI mode; absent (false) for a DEC private mode.
    #[serde(default)]
    pub ansi: bool,
    #[serde(default)]
    pub set: bool,
    /// On in a new terminal; absent when off.
    #[serde(default, rename = "default")]
    pub on_by_default: bool,
}

/// `com.superlogical.terminal.process`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct TerminalProcess {
    /// `None` while the program runs.
    #[serde(default)]
    pub last_exit: Option<LastExit>,
    #[serde(default)]
    pub child: Option<ProcessInfo>,
    #[serde(default)]
    pub foreground: Option<ProcessInfo>,
    /// Between `foreground` and `child`, nearest first.
    #[serde(default, deserialize_with = "null_default")]
    pub ancestors: Vec<ProcessInfo>,
    #[serde(default)]
    pub home: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct LastExit {
    /// -1 when there is none (a signal ended the program).
    #[serde(default)]
    pub exit_code: i64,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ProcessInfo {
    #[serde(default)]
    pub pid: i64,
    #[serde(default)]
    pub user_id: i64,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub invoked_path: Option<String>,
    #[serde(default)]
    pub argv0: Option<String>,
    #[serde(default)]
    pub script: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
}

impl ProcessInfo {
    /// The label the spec recommends: the first of script, argv0 and name.
    #[cfg(test)]
    pub fn label(&self) -> &str {
        self.script
            .as_deref()
            .or(self.argv0.as_deref())
            .unwrap_or(&self.name)
    }
}

/// `com.superlogical.terminal.program_status`: OSC 7501 reports.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ProgramStatus {
    /// Sorted by id; the root record first, parents before children.
    #[serde(default, deserialize_with = "null_default")]
    pub records: Vec<StatusRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct StatusRecord {
    /// Absent for the root record.
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub state: ProgramState,
    #[serde(default)]
    pub kind: Option<BlockedKind>,
    #[serde(default)]
    pub progress: Option<u32>,
    #[serde(default)]
    pub app: Option<String>,
    #[serde(default)]
    pub effective_app: Option<String>,
    /// Program-supplied: show as plain text.
    #[serde(default)]
    pub title: Option<String>,
    /// Program-supplied: show as plain text.
    #[serde(default)]
    pub msg: Option<String>,
    /// The terminal's foreground process when the report arrived.
    #[serde(default)]
    pub owner: Option<StatusOwner>,
}

impl StatusRecord {
    /// True for the root record: no `id`, or an empty one.
    pub fn is_root(&self) -> bool {
        self.id.as_deref().is_none_or(str::is_empty)
    }
}

/// The process that made a report; only its name is read.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct StatusOwner {
    #[serde(default)]
    pub name: String,
}

/// The terminal block events muxrd reads, by the `name` of their
/// `block_event`.
pub mod terminal_event {
    /// A program reported or updated a status record.
    pub const PROGRAM_STATUS_CHANGED: &str = "program_status_changed";
    /// Status records were removed.
    pub const PROGRAM_STATUS_REMOVED: &str = "program_status_removed";
}

/// A terminal `block_event`'s name without the `terminal.` or
/// `com.superlogical.terminal.` prefix a server may spell it with.
pub fn terminal_event_name(name: &str) -> &str {
    name.strip_prefix("com.superlogical.terminal.")
        .or_else(|| name.strip_prefix("terminal."))
        .unwrap_or(name)
}

/// The payload of `program_status_changed`: the record's id (absent or empty
/// for the root) and the record as it now stands.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ProgramStatusChanged {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub record: Option<StatusRecord>,
}

impl ProgramStatusChanged {
    /// True when the event is about the root record.
    pub fn is_root(&self) -> bool {
        self.id.as_deref().is_none_or(str::is_empty)
            && self.record.as_ref().is_none_or(StatusRecord::is_root)
    }
}

/// The payload of `program_status_removed`: the ids of the removed records,
/// the root's absent or empty.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct ProgramStatusRemoved {
    #[serde(default, deserialize_with = "null_default")]
    pub ids: Vec<Option<String>>,
}

impl ProgramStatusRemoved {
    /// True when the root record may be among the removed: an empty or
    /// absent id, or no list at all.
    pub fn may_include_root(&self) -> bool {
        self.ids.is_empty()
            || self
                .ids
                .iter()
                .any(|id| id.as_deref().is_none_or(str::is_empty))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hello_matches_the_spec_and_stays_under_512_bytes() {
        let json = Hello::muxrd().to_json().unwrap();
        assert!(json.len() < HELLO_MAX_BYTES, "{} bytes", json.len());
        let v: Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "hello");
        assert_eq!(v["api_revision"], 31);
        assert_eq!(v["api_min_revision"], 31);
        assert_eq!(v["client"]["kind"], "other");
        assert_eq!(v["client"]["name"], "muxrd");
        assert_eq!(v["client"]["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(v["client"]["platform"], Platform::current().as_str());
        assert!(v.get("reconnect_token").is_none());
    }

    #[test]
    fn an_oversized_hello_is_refused() {
        let mut hello = Hello::muxrd();
        hello.client.version = "9".repeat(HELLO_MAX_BYTES);
        assert!(hello.to_json().is_err());
    }

    #[test]
    fn request_leaves_out_a_null_payload() {
        let none = Value::Null;
        let req = serde_json::to_value(Request::new("m1", "session.list", &none)).unwrap();
        assert_eq!(
            req,
            json!({"type": "request", "id": "m1", "method": "session.list"})
        );
        let p = json!({"session_id": "session:1"});
        let req = serde_json::to_value(Request::new("m2", "session.view", &p)).unwrap();
        assert_eq!(req["payload"], p);
    }

    #[test]
    fn block_call_payload_nests_args() {
        assert_eq!(
            block_call_payload("session:s", "block:b", json!({})),
            json!({"session_id": "session:s", "block_id": "block:b", "args": {}})
        );
    }

    #[test]
    fn text_format_asks_for_plain_text_in_pages() {
        assert_eq!(
            text_format_args(4096),
            json!({"format": "text", "max_bytes": 4096})
        );
    }

    #[test]
    fn welcome_parses_and_ignores_unknown_fields() {
        let text = r#"{"type":"welcome","protocol":"rex.control.v1",
            "limits":{"max_message_bytes":1048576,"future":1},
            "client":{"id":"client:1","reconnect_token":"SECRET","resumed":false},
            "features":null,"api_revision":31,"api_server_revision":31,
            "api_min_revision":0,"carriers":[{"carrier":"quic","port":1,"alpn":null}],
            "brand_new":{"x":1}}"#;
        let ServerMessage::Welcome(w) = parse_server_message(text).unwrap() else {
            panic!("not a welcome");
        };
        assert_eq!(w.protocol, CONTROL_PROTOCOL);
        assert_eq!(w.limits.max_message_bytes, 1_048_576);
        assert_eq!(w.api_revision, 31);
        assert!(w.features.is_empty());
        assert_eq!(w.client.as_ref().map(|c| c.id.as_str()), Some("client:1"));
        // The token is not kept anywhere in the decoded value.
        assert!(!format!("{w:?}").contains("SECRET"));
    }

    #[test]
    fn response_with_payload_or_error() {
        let ok = parse_server_message(
            r#"{"type":"response","id":"1","seq":4,"payload":{"a":1},"extra":true}"#,
        )
        .unwrap();
        let ServerMessage::Response(r) = ok else {
            panic!()
        };
        assert_eq!((r.id.as_str(), r.seq), ("1", 4));
        assert_eq!(r.payload, Some(json!({"a": 1})));
        assert!(r.error.is_none());

        let err = parse_server_message(
            r#"{"type":"response","id":"2","seq":0,
                "error":{"code":"not_found","message":"block not found","status":404}}"#,
        )
        .unwrap();
        let ServerMessage::Response(r) = err else {
            panic!()
        };
        let e = r.error.unwrap();
        assert_eq!(e.code, ErrorCode::NotFound);
        assert_eq!(e.status, 404);
    }

    #[test]
    fn every_documented_error_code_maps_and_an_unknown_one_is_kept() {
        let table = [
            ("bad_request", ErrorCode::BadRequest),
            ("not_found", ErrorCode::NotFound),
            ("method_not_found", ErrorCode::MethodNotFound),
            ("session_not_found", ErrorCode::SessionNotFound),
            ("conflict", ErrorCode::Conflict),
            ("not_supported", ErrorCode::NotSupported),
            ("refused", ErrorCode::Refused),
            ("client_unavailable", ErrorCode::ClientUnavailable),
            ("too_large", ErrorCode::TooLarge),
            ("revision_too_low", ErrorCode::RevisionTooLow),
            ("timeout", ErrorCode::Timeout),
            ("internal", ErrorCode::Internal),
        ];
        for (wire, code) in table {
            let parsed: ErrorCode = serde_json::from_value(json!(wire)).unwrap();
            assert_eq!(parsed, code);
            assert_eq!(parsed.as_str(), wire);
        }
        let other: ErrorCode = serde_json::from_value(json!("teapot")).unwrap();
        assert_eq!(other, ErrorCode::Other("teapot".into()));
    }

    #[test]
    fn unknown_message_and_event_types_decode_to_unknown() {
        assert_eq!(
            parse_server_message(r#"{"type":"gossip","x":1}"#).unwrap(),
            ServerMessage::Unknown("gossip".into())
        );
        let ServerMessage::Event(e) = parse_server_message(
            r#"{"type":"event","seq":3,"payload":{"type":"future","payload":{}}}"#,
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(e.seq, 3);
        assert!(e.is_unknown());
        let ServerMessage::Event(e) = parse_server_message(
            r#"{"type":"event","seq":4,"payload":{"type":"session_event","payload":
                {"session_id":"session:s","event":{"type":"brand_new","payload":{"z":1}}}}}"#,
        )
        .unwrap() else {
            panic!()
        };
        assert!(e.is_unknown());
    }

    #[test]
    fn session_events_decode_with_unknown_fields() {
        let ServerMessage::Event(e) = parse_server_message(
            r#"{"type":"event","seq":2,"payload":{"type":"session_event","payload":{
                "session_id":"session:s","later":1,
                "event":{"type":"block_event","payload":{"block_id":"block:b",
                    "creator_name":"com.superlogical.terminal","name":"bell","new":true}}}}}"#,
        )
        .unwrap() else {
            panic!()
        };
        assert!(!e.is_unknown());
        let Event::Session(s) = e.event else { panic!() };
        assert_eq!(s.session_id, "session:s");
        let SessionEvent::BlockEvent(b) = s.event else {
            panic!()
        };
        assert_eq!((b.block_id.as_str(), b.name.as_str()), ("block:b", "bell"));
        assert!(b.payload.is_none());

        let view =
            parse_session_event(json!({"type":"session_view_changed","payload":{"revision":9}}))
                .unwrap();
        assert_eq!(
            view,
            SessionEvent::SessionViewChanged(ViewChanged { revision: 9 })
        );
        let active = parse_session_event(json!({"type":"active_window_changed"})).unwrap();
        assert_eq!(
            active,
            SessionEvent::ActiveWindowChanged(ActiveWindowChanged { window_id: None })
        );
        let created = parse_event(json!({"type":"session_created","payload":
            {"session":{"session_id":"session:n","label":"work"}}}))
        .unwrap();
        assert!(matches!(created, Event::SessionCreated(c) if c.session.label == "work"));
    }

    #[test]
    fn server_version_parses_with_missing_revisions() {
        let v: ServerVersion = serde_json::from_value(json!({
            "rex_version": "1.0.1", "platform": "linux_amd64", "dirty": false, "x": 1
        }))
        .unwrap();
        assert_eq!(v.rex_version, "1.0.1");
        assert_eq!((v.api_revision, v.api_min_revision), (0, 0));
    }

    #[test]
    fn session_list_tolerates_null() {
        let l: SessionList = serde_json::from_value(json!({"sessions": null})).unwrap();
        assert!(l.sessions.is_empty());
        let l: SessionList = serde_json::from_value(json!({"sessions": [
            {"session_id": "session:a", "label": "work", "new": 1}
        ]}))
        .unwrap();
        assert_eq!(l.sessions[0].label, "work");
    }

    #[test]
    fn session_view_parses_the_spec_example_recursively() {
        let v: SessionView = serde_json::from_value(json!({
          "revision": 7, "session_id": "session:s", "label": "work",
          "active_window_id": "window:w",
          "windows": [{
            "window_id": "window:w", "label": "editor", "focused_block_id": "block:1",
            "layers": [{
              "layer_id": "layer:l", "kind": "tiled", "bounds": [0, 0, 1, 1],
              "layout": {
                "rect": [0, 0, 1, 1],
                "split": {
                  "split_id": "split:s", "direction": "horizontal", "ratio": 0.5,
                  "before": {"rect": [0, 0, 0.5, 1], "block_id": "block:1"},
                  "after": {"rect": [0.5, 0, 0.5, 1], "split": {
                    "split_id": "split:t", "direction": "vertical", "ratio": 0.25,
                    "before": {"rect": [0.5, 0, 0.5, 0.25], "block_id": "block:2"},
                    "after": {"rect": [0.5, 0.25, 0.5, 0.75], "block_id": "block:3"}
                  }}
                }
              },
              "blocks": [{"block_id": "block:1", "owner": "client:c"},
                         {"block_id": "block:2"}, {"block_id": "block:3"}]
            }, {
              "layer_id": "layer:f", "kind": "hovering", "bounds": [0.1, 0.1, 0.5, 0.5],
              "state": "folded", "layout": null, "blocks": null
            }]
          }]
        }))
        .unwrap();
        assert_eq!(v.revision, 7);
        let w = &v.windows[0];
        let tiled = &w.layers[0];
        assert!(tiled.kind.is_tiled());
        let root = tiled.layout.as_ref().unwrap();
        let split = root.split.as_ref().unwrap();
        assert!(!split.direction.is_vertical());
        assert_eq!(split.before.block_id.as_deref(), Some("block:1"));
        let inner = split.after.split.as_ref().unwrap();
        assert!(inner.direction.is_vertical());
        assert_eq!(inner.after.rect, [0.5, 0.25, 0.5, 0.75]);
        assert_eq!(tiled.blocks.len(), 3);

        let floating = &w.layers[1];
        assert_eq!(floating.kind, LayerKind::Unknown("hovering".into()));
        assert!(
            !floating.kind.is_tiled(),
            "an unknown kind draws as floating"
        );
        let state = floating.state.as_ref().unwrap();
        assert!(!state.is_minimized(), "an unknown state draws as normal");
        assert!(floating.layout.is_none());
        assert!(floating.blocks.is_empty());
    }

    #[test]
    fn create_and_new_block_results_parse_the_spec_examples() {
        let c: CreateSessionResult = serde_json::from_value(json!({
            "session_id": "session:s",
            "initial_windows": [{"window_id": "window:w", "block_ids": ["block:b"], "revision": 1}]
        }))
        .unwrap();
        assert_eq!(c.session_id, "session:s");
        assert_eq!(c.initial_windows[0].block_ids, [Some("block:b".to_owned())]);
        let bare: CreateSessionResult =
            serde_json::from_value(json!({"session_id": "session:t", "initial_windows": null}))
                .unwrap();
        assert!(bare.initial_windows.is_empty());

        let s: NewSplitResult = serde_json::from_value(json!({
            "anchor_id": "block:a", "block_ids": ["block:b"], "split_ids": ["split:s"],
            "revision": 42
        }))
        .unwrap();
        assert_eq!(s.block_ids, [Some("block:b".to_owned())]);
        let l: NewLayerResult = serde_json::from_value(json!({
            "layer_id": "layer:l", "block_ids": ["block:c", null], "revision": 42
        }))
        .unwrap();
        assert_eq!(l.block_ids, [Some("block:c".to_owned()), None]);
        let w: CreatedWindow = serde_json::from_value(json!({
            "window_id": "window:w", "block_ids": ["block:1", "block:2"], "revision": 42
        }))
        .unwrap();
        assert_eq!(w.window_id.as_deref(), Some("window:w"));
        let t: TerminalTitle =
            serde_json::from_value(json!({"title": "vim", "owner": {"pid": 1, "name": "vim"}}))
                .unwrap();
        assert_eq!(t.title, "vim");
    }

    #[test]
    fn data_connect_matches_the_spec_example_and_redacts_the_ticket() {
        let req =
            serde_json::to_value(DataConnectRequest::terminal("session:s", "block:b")).unwrap();
        assert_eq!(
            req,
            json!({"session_id": "session:s", "block_id": "block:b",
                   "data_ref_id": "terminal", "subprotocol": "rex.data.terminal.v1"})
        );
        let r: DataConnectResult = serde_json::from_value(
            json!({"ticket": "AAECAwQFBgcICQoLDA0ODw", "expires_in_ms": 60000, "new": 1}),
        )
        .unwrap();
        assert_eq!(r.ticket, "AAECAwQFBgcICQoLDA0ODw");
        assert_eq!(r.expires_in_ms, 60_000);
        assert!(!format!("{r:?}").contains("AAECAw"));
    }

    #[test]
    fn list_blocks_unknown_placement_counts_as_detached() {
        let l: BlockList = serde_json::from_value(json!({"blocks": [
            {"block_id": "block:1", "label": "shell", "placement": "placed", "window_id": "window:w"},
            {"block_id": "block:2", "label": "logs", "placement": "orbiting"}
        ]}))
        .unwrap();
        assert!(l.blocks[0].placement.is_placed());
        assert!(!l.blocks[1].placement.is_placed());
    }

    #[test]
    fn own_block_result_names_each_blocks_owner() {
        let r: OwnBlockResult = serde_json::from_value(json!({"blocks": [
            {"block_id": "block:1", "owner": "client:c"},
            {"block_id": "block:2"}
        ]}))
        .unwrap();
        assert_eq!(r.owner_of("block:1"), Some(Some("client:c")));
        assert_eq!(r.owner_of("block:2"), Some(None));
        assert_eq!(r.owner_of("block:3"), None);
        let none: OwnBlockResult = serde_json::from_value(json!({"blocks": null})).unwrap();
        assert!(none.blocks.is_empty());
    }

    #[test]
    fn terminal_payloads_parse() {
        let size: TerminalSize = serde_json::from_value(json!({
            "columns": 80, "rows": 24, "cell_width_px": 0, "cell_height_px": 0,
            "owner": null, "desired": [{"client_id": "client:c", "columns": 50, "rows": 12,
            "updated_at": "2026-12-05T00:00:00Z"}]
        }))
        .unwrap();
        assert_eq!((size.columns, size.rows, size.desired.len()), (80, 24, 1));

        let modes: TerminalModes = serde_json::from_value(json!({
            "screen": "alternate",
            "modes": [
                {"name": "insert", "number": 4, "ansi": true, "set": false},
                {"name": "bracketed_paste", "number": 2004, "set": true},
                {"name": "mouse_event_normal", "number": 1000, "set": false, "default": false}
            ]
        }))
        .unwrap();
        assert!(modes.screen.is_alternate());
        assert!(modes.is_set("bracketed_paste"));
        assert!(modes.is_dec_set(2004));
        assert!(!modes.is_dec_set(4));
        let odd: TerminalModes =
            serde_json::from_value(json!({"screen": "tertiary", "modes": null})).unwrap();
        assert!(!odd.screen.is_alternate());

        let process: TerminalProcess = serde_json::from_value(json!({
            "last_exit": null,
            "child": {"pid": 10, "user_id": 1000, "name": "bash", "argv0": "-bash"},
            "foreground": {"pid": 11, "user_id": 1000, "name": "node",
                           "script": "/srv/app.js", "argv0": "node"}
        }))
        .unwrap();
        assert!(process.last_exit.is_none());
        assert_eq!(process.child.as_ref().unwrap().label(), "-bash");
        assert_eq!(process.foreground.as_ref().unwrap().label(), "/srv/app.js");

        let status: ProgramStatus = serde_json::from_value(json!({"records": [
            {"state": "working", "app": "cargo", "progress": 40, "updated_at": "t"},
            {"id": "build/test", "state": "blocked", "kind": "telepathy", "updated_at": "t"},
            {"id": "x", "state": "dreaming", "updated_at": "t"}
        ]}))
        .unwrap();
        assert_eq!(status.records[0].state, ProgramState::Working);
        assert_eq!(status.records[0].progress, Some(40));
        assert_eq!(
            status.records[1].kind.as_ref().and_then(BlockedKind::known),
            None
        );
        assert_eq!(status.records[2].state.effective(), ProgramState::Idle);
        assert!(status.records[0].is_root());
        assert!(!status.records[1].is_root());
    }

    #[test]
    fn program_status_events_decode_and_find_the_root() {
        let root: ProgramStatusChanged = serde_json::from_value(json!({
            "record": {"state": "blocked", "kind": "permission", "app": "claude",
                       "owner": {"pid": 7, "name": "node"}, "updated_at": "t"},
            "reason": "report", "later": 1
        }))
        .unwrap();
        assert!(root.is_root());
        let record = root.record.unwrap();
        assert_eq!(record.state, ProgramState::Blocked);
        assert_eq!(record.kind, Some(BlockedKind::Permission));
        assert_eq!(record.owner.unwrap().name, "node");
        let empty_id: ProgramStatusChanged =
            serde_json::from_value(json!({"id": "", "record": {"state": "idle"}})).unwrap();
        assert!(empty_id.is_root());
        let child: ProgramStatusChanged = serde_json::from_value(
            json!({"id": "build/test", "record": {"id": "build/test", "state": "working"}}),
        )
        .unwrap();
        assert!(!child.is_root());

        let removed: ProgramStatusRemoved =
            serde_json::from_value(json!({"ids": ["a", null], "reason": "clear"})).unwrap();
        assert!(removed.may_include_root());
        let children: ProgramStatusRemoved =
            serde_json::from_value(json!({"ids": ["a", "a/b"]})).unwrap();
        assert!(!children.may_include_root());
        let bare: ProgramStatusRemoved = serde_json::from_value(json!({})).unwrap();
        assert!(bare.may_include_root());

        for name in [
            "program_status_changed",
            "terminal.program_status_changed",
            "com.superlogical.terminal.program_status_changed",
        ] {
            assert_eq!(
                terminal_event_name(name),
                terminal_event::PROGRAM_STATUS_CHANGED
            );
        }
    }
}
