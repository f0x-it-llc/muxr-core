//! The interop boundary against an installed, unmodified Rex server (1.0.1 or
//! newer, control API revision 31), driven only over its Unix socket. No rex
//! code is linked and the `rex` CLI is never spawned.
//!
//! - [`paths`] — resolves the server socket (`MUXRD_REX_SOCKET`, then
//!   `$XDG_RUNTIME_DIR/rex/server.sock`, then on macOS
//!   `~/Library/Application Support/rex/server.sock`, then
//!   `~/.local/state/rex/run/server.sock`)
//!   and refuses one another user could have planted.
//! - [`ws`] — a blocking WebSocket over a `UnixStream`: the HTTP upgrade with a
//!   required subprotocol, no compression, settable timeouts, pings answered;
//!   and a split into a reader and an outbox-backed writer for the control
//!   connection.
//! - [`api`] — serde types for the control protocol's messages and the
//!   payloads muxrd reads, every one tolerant of unknown fields and values.
//! - [`control`] — [`control::ControlClient`], one control connection: hello and
//!   welcome, id-correlated calls with deadlines, events on a bounded channel.
//! - [`registry`] — stable numeric pane and tab ids for Rex's block and window
//!   ids, each remembering the session it was seen in.
//! - [`layout`] — `session.view` to the neutral `LayoutSnapshot` (pure), and the
//!   layout queries the pane operations need.
//! - [`backend`] — [`backend::RexBackend`], the `MuxBackend` control surface
//!   over one shared control connection, the agent inventory included. That
//!   connection calls `session.attach_all` once per connection, so it can
//!   name every session, later ones included, without joining any.
//! - [`stream`] — a terminal block's data connection: `data.connect` ticket,
//!   HELLO/WELCOME/RESUME handshake, and the stream parser that skips the
//!   snapshot and lifts Rex's nonce-marked APC messages out of the VT bytes.
//! - [`relay`] — the attach: one block as a `DualHandle` on a control
//!   connection of its own, the only one that joins its session
//!   (`session.attach`, which `data.connect` and block ownership need),
//!   seeded from `format`, forwarded from the block's data connection,
//!   re-pointed on focus moves.
//! - [`panes`] — pane streams (`WatchPanes`): read-only mirrors of a
//!   window's blocks, one data connection each on one control connection per
//!   stream, the layout re-read from `session.view` on Rex's hints, each
//!   mirror held to the per-pane byte budget.
//! - [`subscribe`] — the event kernel: one control connection watching every
//!   session, keeping the agent rows from terminal `program_status` and
//!   publishing status, pane-close and layout events on the event bus.
//!
//! The module sits under `multiplexer`, imports neither `relay` nor `grpc`, and
//! is free of `zellij_utils`.

pub mod api;
pub mod backend;
pub mod control;
pub mod layout;
pub mod panes;
pub mod paths;
pub mod registry;
pub mod relay;
pub mod stream;
pub mod subscribe;
pub mod ws;
