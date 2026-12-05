//! The interop boundary against an installed, unmodified Rex server (1.0.1 or
//! newer, control API revision 31), driven only over its Unix socket. No rex
//! code is linked and the `rex` CLI is never spawned.
//!
//! - [`paths`] — resolves the server socket (`MUXRD_REX_SOCKET`, then
//!   `$XDG_RUNTIME_DIR/rex/server.sock`, then `~/.local/state/rex/run/server.sock`)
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
//!   over one shared control connection (no attach, agents or events yet).
//!
//! The module sits under `multiplexer`, imports neither `relay` nor `grpc`, and
//! is free of `zellij_utils`.

// Nothing outside this module constructs the backend yet: the wiring card
// removes this allow when it routes a backend kind to it.
#![allow(dead_code)]

pub mod api;
pub mod backend;
pub mod control;
pub mod layout;
pub mod paths;
pub mod registry;
pub mod ws;
