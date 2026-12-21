//! herdr's wire relay socket, driven as muxrd's terminal data plane —
//! **derived from herdr, and modified**.
//!
//! The message types this module builds live in [`wire`](super::wire), which is
//! derived from `src/protocol/wire.rs` at tag `v0.9.0` of the upstream herdr
//! repository (<https://github.com/herdrdev/herdr>), licensed **Apache-2.0**;
//! this file's handshake and attach sequence are derived from the same source and
//! **modified** — the relay logic, threading model, reconnect ladder and tests
//! around them are muxrd's own. Attribution is retained per Apache-2.0 §4, with
//! the repository-level notice in `THIRD-PARTY-NOTICES.md`. herdr itself remains a
//! separate, unmodified, user-installed binary driven only over its public sockets.
//!
//! # herdr **data plane** — the wire terminal relay (P2.03)
//!
//! This module is the herdr analogue of zellij's `ipc::AttachHandle` split: it
//! satisfies the neutral [`MuxSender`] / [`MuxReceiver`] traits and the
//! [`DualHandle`] the Phase-1 relay (`relay/*`, untouched) drives. The keystone
//! was proven live in the spike (`research/SPIKE_RESULT.md`).
//!
//! ## Single-pane attach model (load-bearing design call)
//!
//! herdr's wire [`AttachTerminal`](wire::ClientMessage::AttachTerminal) streams
//! **one pane's** ANSI content (not the whole composited tab, unlike zellij). So
//! the relay is attached to exactly **one pane's `terminal_id` at a time** —
//! initially the session's **focused pane**, or the pane a client's resume hint
//! names ([`resolve_attach_target`]):
//!
//! - [`HerdrMuxReceiver`] forwards that pane's [`TerminalFrame`](wire::TerminalFrame)
//!   bytes (full-on-attach, then incrementals) verbatim into the gRPC
//!   `AttachTerminal` stream → kterm renders them unchanged.
//! - **Focus = release-then-reconnect.** [`HerdrMuxSender::focus_pane`] /
//!   [`go_to_tab`] / [`switch_space`] re-point the stream to a new pane via
//!   [`HerdrMuxSender::reattach`], which **`Detach`es the old connection and opens a
//!   fresh one** for the new terminal (see [`HerdrMuxSender::reattach`] for the
//!   why). herdr replies on the new connection with a `full = true` frame for the
//!   new pane — the same downstream contract the old same-connection re-point path
//!   relied on.
//! - The **pane strip / layout** comes from herdr's JSON-API
//!   ([`HerdrControl::query_layout`], surfaced out-of-band via
//!   [`MuxSender::query_layout_result`]) — geometry for all panes, live content for
//!   the attached one. This needs **no client change**.
//! - **Read-only attaches observe.** A read-only client opens the same pane with
//!   `ObserveTerminal` instead of `AttachTerminal`, so herdr itself refuses its
//!   writes and it never takes the pane away from whoever owns it. [`AttachMode`]
//!   carries what an observer may and may not do, determined live.
//!
//! ## One terminal per wire connection (the resize-lock leak fix)
//!
//! herdr (v0.7.1 and master) **leaks** the previous terminal's
//! `direct_attach_resize_locks` / `terminal_attach_owners` entries when the SAME
//! wire client re-points with `AttachTerminal { takeover: true }`: every pane the
//! mobile client visits stays stuck at mobile size on co-attached desktop clients.
//! herdr only cleans up on `Detach`. Upstream closed our issue as won't-fix on the
//! legacy direct-attach path and declared the sanctioned model **one terminal per
//! connection: attach → Detach (release) → fresh connection for the next terminal**.
//! So [`HerdrMuxSender::reattach`] is release-then-reconnect, not same-connection
//! re-pointing. Root cause + reproduction:
//! `workflow/plans/bug/herdr-pane-resize-leak/BUG.md`.
//!
//! ## Threading / split (parallel to `ZellijMux{Sender,Receiver}`)
//!
//! One wire [`UnixStream`] is `try_clone`d into two independently-owned fds:
//! [`HerdrMuxReceiver`] owns the **read** half (blocking [`recv`](MuxReceiver::recv)
//! on the relay reader std-thread); [`HerdrMuxSender`] owns the **write** half (an
//! `Arc<Mutex<UnixStream>>`, shared with `ShutdownGuard` clones) plus an
//! `Arc<HerdrControl>` for the JSON-API control/layout calls. The read half has
//! **no read timeout** (it must block on the reader thread); the write half carries
//! a short write timeout so a wedged socket can never stall the inbound task.
//!
//! Because a `reattach` swaps the whole socket, the write half is shared through a
//! mutex (a swap replaces it under every handle at once) and the reader is handed
//! its new read half over an `mpsc` channel, arming a [`swap_pending`](HerdrMuxSender)
//! flag so the old connection's end during a swap — EOF, or herdr's
//! `ServerShutdown { "detached" }` reply to the `Detach` — is adopted rather than
//! treated as a disconnect.
//!
//! ## P2.04 wiring
//!
//! [`open_attach`] is the single entry point `HerdrBackend::open_attach` (P2.04)
//! calls: it performs the handshake, attaches the pane
//! [`resolve_attach_target`]'s resume ladder picks — the client's best-effort
//! resume target when it still resolves, the workspace's focused pane otherwise
//! — and returns the split [`DualHandle`]. P2.04 owns the `Arc<HerdrControl>`
//! (and, through it, the shared registries) and the resolved wire socket path;
//! it maps the muxrd `session` name to a herdr `workspace_id` before calling.

use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};

use crate::multiplexer::types::ActionAck;
use crate::multiplexer::types::{
    FullscreenHint, LayoutSnapshot, MuxEvent, MuxMouseKind, MuxServerMsg, PaneRef, ResumeTarget,
    ResumedView,
};
use crate::multiplexer::{
    CreateOutcome, CreateOutcomeUnknown, CreatedView, DualHandle, MuxReceiver, MuxSender,
    PANE_EXITED_REASON,
};

use super::api::{PaneInfo, PaneZoomMode};
use super::backend::herdr_split_direction;
use super::control::{HerdrControl, READ_TIMEOUT};
use super::registry::{HerdrPaneRegistry, HerdrTabRegistry};
use super::wire::{
    AttachScrollDirection, AttachScrollSource, ClientMessage, FramingError,
    HERDR_MAX_TESTED_PROTOCOL, HERDR_MIN_PROTOCOL, RenderEncoding, ServerMessage, WireFrame,
    read_server_message, write_message,
};

/// Bound on the blocking handshake (`TerminalHello`/`Welcome`/`AttachTerminal`) and on
/// every wire write. herdr is co-located on a local Unix socket, so this is a
/// safety ceiling rather than an expected latency — it guarantees `open_attach`
/// and the sender's writes never wedge indefinitely. The reader half deliberately
/// has **no** read timeout (it blocks on the reader thread, which is correct).
pub(super) const WIRE_TIMEOUT: Duration = Duration::from_secs(3);

/// Cell pixel dimensions advertised in `TerminalHello`. `0` disables Kitty graphics
/// negotiation — muxrd relays raw ANSI to kterm, which carries its own renderer,
/// so we never request herdr-side graphics frames (matching the spike).
pub(super) const CELL_PX_DISABLED: u32 = 0;

/// Value muxrd sends for herdr's `pixel_mouse` flag (`TerminalHello` and `Resize`).
/// It advertises that the client sends coherent exact geometry for SGR pixel mouse
/// input — muxrd sends zero cell dimensions ([`CELL_PX_DISABLED`]) and forwards
/// wheel events as `AttachScroll`, so it has no pixel geometry to offer.
pub(super) const PIXEL_MOUSE_DISABLED: bool = false;

/// Number of connect+handshake attempts a single [`HerdrMuxSender::reattach`]
/// makes before giving up and tearing down the AttachTerminal stream. The old
/// terminal is already `Detach`ed by the time we reconnect, so a single transient
/// failure — one 3 s [`WIRE_TIMEOUT`] handshake-op timeout against a slow/loaded
/// herdr is enough — would otherwise be unrecoverable. We therefore retry the full
/// connect+handshake once on a **fresh** connection (total = 2 attempts) before
/// sending the `None` sentinel. Also bounds [`SWAP_GRACE`].
///
/// **Deliberate resilience-vs-latency trade-off:** `reattach` runs to completion
/// inside one `run_sender_op` on the relay's inbound `select!` loop (serialized —
/// see the module header), so a stuck herdr can block that loop — and therefore
/// keystrokes and detach-detection on THIS relay — for roughly
/// `RECONNECT_ATTEMPTS × 3 × WIRE_TIMEOUT` (≈10 s → ≈20 s versus a hypothetical
/// single-attempt version) before the retries give up. We accept this because a
/// torn-down stream costs a full client-side reconnect (worse for the user) and
/// herdr is co-located/local, so a stuck attempt is the rare case the retry exists
/// to survive.
const RECONNECT_ATTEMPTS: usize = 2;

/// Per-attempt time budget folded into [`SWAP_GRACE`] for [`UnixStream::connect`],
/// which is itself **unbounded** (a kernel-local Unix-socket connect; normally
/// instant). This is an allowance, not an enforced bound — adding a real connect
/// timeout (e.g. via `socket2`) is out of scope.
const CONNECT_SLACK: Duration = Duration::from_secs(1);

/// Final slack folded into [`SWAP_GRACE`] on top of the per-attempt worst case, so
/// the reader never abandons a swap that is a hair from completing.
const SWAP_SLACK: Duration = Duration::from_secs(1);

/// How long [`HerdrMuxReceiver::recv`] waits for a reconnect's new read half after
/// it hits EOF **while a swap is in flight** (`swap_pending` set). It must cover the
/// worst-case [`HerdrMuxSender::reattach`]: [`RECONNECT_ATTEMPTS`] attempts, each of
/// which may spend up to three [`WIRE_TIMEOUT`]-bounded handshake ops
/// (`TerminalHello` write, `Welcome` read, `AttachTerminal` write) plus a
/// [`CONNECT_SLACK`] allowance
/// for the (unbounded) connect — i.e.
/// `RECONNECT_ATTEMPTS × (3 × WIRE_TIMEOUT + CONNECT_SLACK)` — plus [`SWAP_SLACK`].
/// With `WIRE_TIMEOUT = 3 s` that is `2 × (3×3 + 1) + 1 = 21 s`. Note that
/// `UnixStream::connect` is not timeout-bounded (kernel-local, normally instant);
/// `CONNECT_SLACK` is only an allowance. A genuine disconnect (no swap pending)
/// never waits this out: the reader returns `None` immediately, so the client-side
/// auto-reattach latency does not regress.
///
/// **Coupling to `ShutdownGuard` (relay/reader.rs):** `ShutdownGuard::drop` joins
/// the reader's std thread, which can be parked inside this same grace wait if a
/// teardown races an in-flight swap. Today the inbound task's `select!` serializes
/// `run_sender_op`s, so a `reattach` and a client-exit teardown on the same relay
/// cannot overlap in practice — but if a future refactor relaxes that
/// serialization, `ShutdownGuard::drop`'s join becomes transitively bounded by
/// `SWAP_GRACE` (worst case ~21 s to tear down a relay). A change to either this
/// constant or the `select!` serialization in `relay/reader.rs` should re-check
/// that this race stays unreachable.
const SWAP_GRACE: Duration = Duration::from_secs(
    RECONNECT_ATTEMPTS as u64 * (3 * WIRE_TIMEOUT.as_secs() + CONNECT_SLACK.as_secs())
        + SWAP_SLACK.as_secs(),
);

/// Worst case of ONE JSON-API control call ([`HerdrControl`]'s connection per
/// request): the request write and the response read are each bounded by
/// [`READ_TIMEOUT`], and the (unbounded, kernel-local) connect gets the same
/// [`CONNECT_SLACK`] allowance the wire path uses. `3 + 3 + 1 = 7 s`.
const CONTROL_CALL_WORST: Duration =
    Duration::from_secs(2 * READ_TIMEOUT.as_secs() + CONNECT_SLACK.as_secs());

/// Worst case of one [`HerdrMuxSender::reattach`], step by step as the code runs
/// it: the `Detach` write on the old connection ([`WIRE_TIMEOUT`]), then
/// [`RECONNECT_ATTEMPTS`] attempts, each a protocol re-discovery (one `ping`
/// control call, [`CONTROL_CALL_WORST`]) plus a connect ([`CONNECT_SLACK`]) and
/// three [`WIRE_TIMEOUT`]-bounded handshake ops. `3 + 2 × (7 + 1 + 9) = 37 s`.
const REATTACH_WORST: Duration = Duration::from_secs(
    WIRE_TIMEOUT.as_secs()
        + RECONNECT_ATTEMPTS as u64
            * (CONTROL_CALL_WORST.as_secs() + CONNECT_SLACK.as_secs() + 3 * WIRE_TIMEOUT.as_secs()),
);

/// The most control calls a relay-routed re-point makes BEFORE its reattach:
/// `NewPane` lists the workspace's panes and then splits (2); `NewTab`,
/// `CreateSpace` and `SwitchSpace` make one (`tab.create`, `workspace.create`,
/// `pane.list`).
const MAX_CONTROL_CALLS_BEFORE_REPOINT: u64 = 2;

/// Worst case of one relay-routed re-point op on the herdr sender — a create
/// (`NewPane` / `NewTab` / `CreateSpace`) or a `SwitchSpace` — from the moment the
/// relay starts it to its answer: [`MAX_CONTROL_CALLS_BEFORE_REPOINT`] control
/// calls plus one [`REATTACH_WORST`]. `2 × 7 + 37 = 51 s`.
///
/// Derived, not chosen: the gRPC layer's reply budget for those RPCs is built on
/// it, so a change to any timeout or to the retry count above moves the budget
/// with it. It covers the op itself, not time queued behind an earlier op on the
/// same relay (the inbound loop serializes them) — a create the budget still
/// cannot cover answers "outcome unknown".
pub(crate) const ROUTED_REPOINT_WORST_CASE: Duration = Duration::from_secs(
    MAX_CONTROL_CALLS_BEFORE_REPOINT * CONTROL_CALL_WORST.as_secs() + REATTACH_WORST.as_secs(),
);

// ─── open_attach (P2.04 entry point) ──────────────────────────────────────────

/// Open a herdr wire attach for `workspace_id`, returning the split
/// [`DualHandle`]. Performs the direct-terminal handshake at the protocol the
/// server itself reports (never a compiled-in one), surfaces any handshake error
/// herdr returns, and attaches the pane [`resolve_attach_target`] picks — the workspace's
/// **focused pane** by default, or the client's resume target when `resume`
/// carries a usable hint (the single-pane attach model either way).
///
/// `session_name` is the neutral muxrd session name echoed back in
/// [`DualHandle::session_name`]; `workspace_id` is the already-resolved herdr
/// workspace id (the daemon's active-or-first), used as the **fallback** when the
/// resume hint names no usable workspace. `control` shares the JSON-API client +
/// registries with the backend (P2.04). `wire_socket` is herdr's binary relay
/// socket ([`HerdrSocketPaths::wire`](super::paths::HerdrSocketPaths)); P2.04
/// resolves it once alongside the api socket so both planes agree on the instance.
///
/// `resume` is best-effort: a stale/unknown hint can never fail the attach (see
/// [`resolve_attach_target`]). When it is non-empty the resolved view is reported
/// through [`DualHandle::resumed_view`] so the relay can seed its per-connection
/// view state from the pane we actually landed on.
///
/// `read_only` selects the herdr terminal mode this connection opens in
/// ([`AttachMode`]): a read-only attach observes, a read-write attach takes
/// ownership. The mode is carried on the sender so every later re-point
/// ([`HerdrMuxSender::reattach`]) opens the new connection in the same mode. The
/// teardown nudge is `Detach` ([`MuxSender::send_client_exited`]) for both.
// One argument over clippy's threshold: this is the single P2.04 attach entry
// point and every parameter is an independent input to the handshake (matching
// the `#[allow]`s the relay's own `attach_relay`/`inbound_loop` carry).
#[allow(clippy::too_many_arguments)]
pub fn open_attach(
    control: Arc<HerdrControl>,
    wire_socket: PathBuf,
    workspace_id: String,
    session_name: String,
    rows: u16,
    cols: u16,
    read_only: bool,
    resume: &ResumeTarget,
) -> Result<DualHandle> {
    log::debug!(
        "herdr open_attach workspace='{workspace_id}' session='{session_name}' \
         {rows}x{cols} read_only={read_only} resume={resume:?}"
    );

    // Resolve the pane to attach — the resume target if it still resolves, else
    // the focused pane (four-rung ladder). Also populates the pane registry so
    // later focus_pane(PaneRef{id}) resolves. Done before opening the wire socket.
    let target = resolve_attach_target(&control, &workspace_id, resume)?;

    // Ask this herdr which wire protocol it speaks — never assume a version.
    let protocol = discover_protocol(&control)?;

    // Connect + handshake + attach on a fresh wire connection, then split into the
    // blocking read half and the bounded write half.
    // A read-only attach OBSERVES; only a read-write attach takes ownership.
    let mode = AttachMode::for_read_only(read_only);
    let stream = connect_and_attach(
        &wire_socket,
        rows,
        cols,
        &target.terminal_id,
        protocol,
        mode,
    )?;
    let (read_half, write_half) = split_wire(stream)?;

    // Shared, swappable connection state. The write half lives behind a mutex so a
    // reattach's socket swap is seen by every `box_clone`d ShutdownGuard handle at
    // once; the reader is handed its post-swap read half over `swap_tx`, gated by
    // the `swap_pending` flag so an EOF mid-swap is adopted, not misread as EOF.
    let swap_pending = Arc::new(AtomicBool::new(false));
    let (swap_tx, swap_rx) = mpsc::channel();
    let write = Arc::new(Mutex::new(write_half));

    let resumed_view = resumed_view_for(resume, &target);

    // The reader's stream-end probe asks about the pane the sender is attached to
    // NOW (a reattach moves it), so both halves share one slot.
    let attached = Arc::new(Mutex::new(AttachedPane {
        workspace_id: target.workspace_id.clone(),
        terminal_id: target.terminal_id.clone(),
    }));
    let probe = ControlPaneProbe {
        control: Arc::clone(&control),
        attached: Arc::clone(&attached),
    };
    // Raised when the relay ends this attach itself, so the reader's stream end
    // then skips the probe (teardown costs no control round trip).
    let teardown = Arc::new(AtomicBool::new(false));

    Ok(DualHandle {
        sender: Box::new(HerdrMuxSender {
            write: Arc::clone(&write),
            control,
            // The relay renders the workspace we RESOLVED, not the one we were
            // handed: query_layout_result() reads this field, so a resumed attach
            // into another space must report that space's tabs from the first poll.
            workspace_id: target.workspace_id,
            current_terminal_id: target.terminal_id,
            attached: Arc::clone(&attached),
            teardown: Arc::clone(&teardown),
            swap_pending: Arc::clone(&swap_pending),
            swap_tx,
            rows,
            cols,
            wire_socket,
            protocol,
            mode,
        }),
        receiver: Box::new(PaneExitReceiver::new(
            HerdrMuxReceiver {
                read: read_half,
                swap_rx,
                swap_pending,
            },
            probe,
            teardown,
        )),
        session_name,
        resumed_view,
    })
}

/// The view to report through [`DualHandle::resumed_view`] for an attach that
/// resolved `target` from `resume`.
///
/// `Some` **only** when the client actually asked to resume: an empty
/// [`ResumeTarget`] — a client that sent no `resume_*` fields, or one whose
/// value was malformed and dropped by `resume_target` (proto3 defaults ARE
/// the "unset" encoding) — yields `None`, which is what keeps the relay on
/// its usual view-state init and makes such an attach byte-identical to the
/// pre-resume behavior. Honoured identically on both tiers (see
/// `relay::resume_target_for`): a read-only attach with a valid hint
/// resolves `Some` exactly like a read-write one.
fn resumed_view_for(resume: &ResumeTarget, target: &AttachTarget) -> Option<ResumedView> {
    (!resume.is_empty()).then(|| ResumedView {
        space_id: target.workspace_id.clone(),
        tab_id: target.tab_id,
        // herdr has no plugin panes (the layout transcode reports is_plugin=false
        // for every pane), so a terminal PaneRef is the only correct shape here.
        pane: PaneRef::terminal(target.pane_id),
    })
}

/// Ask the connected herdr which wire protocol version it speaks.
///
/// muxrd never pins a version: herdr enforces strict equality on the relay handshake
/// and rejects clients that are older *or* newer than itself, so the only correct
/// value is whatever this specific server reports. The JSON-API socket used here is
/// stable across herdr releases and has reported `protocol` since 0.7.1.
///
/// A protocol above [`HERDR_MAX_TESTED_PROTOCOL`] is **not** an error — muxrd proceeds
/// and logs a warning. Refusing to attach would break every user the day herdr ships a
/// release, for a layout change that may not affect the direct-attach lane at all. The
/// warning is the tripwire that says: re-derive the layout from herdr's source. Unlike
/// the 14 → 17 era, a bump is **not** presumed additive — herdr deleted and retyped
/// variants between 17 and 22.
fn discover_protocol(control: &HerdrControl) -> Result<u32> {
    let info = control
        .ping()
        .context("discover herdr wire protocol version via JSON-API ping")?;

    if info.protocol < HERDR_MIN_PROTOCOL {
        log::warn!(
            "herdr {} reports wire protocol v{}, which is older than the protocol muxrd \
             mirrors (v{HERDR_MIN_PROTOCOL}). Proceeding, but frames may not decode — \
             upgrading herdr is the supported fix.",
            info.version,
            info.protocol,
        );
    } else if info.protocol > HERDR_MAX_TESTED_PROTOCOL {
        log::warn!(
            "herdr {} speaks wire protocol v{}, which is newer than the highest version \
             muxrd has been tested against (v{HERDR_MAX_TESTED_PROTOCOL}). Proceeding — \
             an unrecognised server frame is skipped, not fatal — but herdr has removed \
             and retyped messages before, so if terminal output misbehaves, this \
             mismatch is the first thing to check.",
            info.version,
            info.protocol,
        );
    } else {
        log::debug!(
            "herdr {} speaks wire protocol v{}",
            info.version,
            info.protocol
        );
    }
    Ok(info.protocol)
}

// ─── Attach mode: writable control vs. read-only observe ──────────────────────

/// Which herdr terminal mode a wire connection opens in after the handshake.
///
/// herdr reads the mode off the message that follows `TerminalHello`, and a
/// connection keeps that mode for its whole life — so a re-point
/// ([`HerdrMuxSender::reattach`]) has to re-select the same mode on the fresh
/// connection, which is why the sender carries this value rather than deriving it
/// once at attach time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AttachMode {
    /// Writable direct attach: muxrd becomes herdr's **owner** of that terminal.
    ///
    /// Sent as `AttachTerminal { takeover: true }`, which evicts whichever client
    /// owns the terminal already — herdr allows exactly one owner at a time.
    Control,
    /// Read-only observe: muxrd renders the terminal without owning it (herdr
    /// 0.9.0's server-enforced viewer mode, `ObserveTerminal`).
    ///
    /// # What an observer may do
    ///
    /// Determined by experiment against a live herdr 0.9.0 (wire protocol 22),
    /// not from its documentation: herdr's JSON API reports no attach clients and
    /// no terminal owner at all — `pane.list`, `session.snapshot` and
    /// `herdr status server` say nothing about who is attached — so ownership is
    /// observable only through behaviour. The `#[ignore]`d
    /// `muxrd/tests/herdr_integration.rs` cases named below are the experiment,
    /// each with the paired positive that makes its negative meaningful.
    ///
    /// | | observer | owner |
    /// |---|---|---|
    /// | receives full + incremental terminal frames | yes | yes |
    /// | holds the terminal's write ownership | **no** | yes |
    /// | evicts whoever attached before it | **no** | yes (`"terminal attach taken over"`) |
    /// | `Input` reaches the pty | **no**, dropped by herdr | yes |
    /// | `AttachScroll` (wheel) scrolls the pane | **no**, dropped by herdr | yes |
    /// | `Resize` resizes the pane's pty | **no** | yes |
    /// | `Resize` re-sizes what THIS connection is rendered at | yes | yes |
    /// | release-then-reconnect re-point (focus / tab / space) | yes | yes |
    ///
    /// - **(a) owner vs. observer** — `smoke_read_only_attach_observes_without_taking_ownership`.
    ///   An observe attach renders, leaves the pane at the owner's size, leaves the
    ///   owner's stream up, and its keystrokes never reach the pty; a second
    ///   read-write attach evicts the first with `"terminal attach taken over"`.
    ///   So the server, not just muxrd's inbound filter, now refuses a viewer's writes.
    /// - **(b) re-point** — `smoke_observer_repoints_across_tabs_and_panes`.
    ///   `go_to_tab` / `focus_pane` (a `Detach` plus a fresh connection) work in
    ///   observe mode, frames keep flowing, and no pane visited is resized — which
    ///   is why [`HerdrMuxSender`] carries the mode instead of re-deriving it.
    /// - **(c) resize** — `smoke_observer_resize_never_resizes_the_pane`.
    ///   herdr accepts the frame (no error, no teardown, and it repaints the
    ///   observer at its new size) but does not touch the pty; the pane keeps the
    ///   owner's size. muxrd therefore keeps forwarding `Resize` unconditionally —
    ///   a viewer resizing its own window is not a mutation — and this is a
    ///   documented backend difference, not an error path.
    ///
    /// Wheel scroll is the one place where muxrd's read-only boundary is wider
    /// than herdr's: muxrd treats a wheel event as a read-only-PERMITTED view
    /// change, herdr routes `AttachScroll` through the same owner-only path as
    /// input and drops it for an observer
    /// (`smoke_observer_wheel_scroll_does_not_reach_the_pane`). herdr's scroll
    /// position is pane state shared by every client, so honouring it for a viewer
    /// would move the owner's viewport too — the drop is coherent, not an
    /// oversight, and a read-only client simply cannot scroll on this backend.
    Observe,
}

impl AttachMode {
    /// The mode a `read_only` attach flag selects.
    fn for_read_only(read_only: bool) -> Self {
        if read_only {
            Self::Observe
        } else {
            Self::Control
        }
    }

    /// The message that puts a freshly handshaken connection into this mode for
    /// `terminal_id`.
    ///
    /// herdr resolves `ObserveTerminal.target` as a pane, terminal **or** agent
    /// target and tries a raw terminal id first, so one `terminal_id` addresses
    /// both variants.
    fn attach_message(self, terminal_id: &str) -> ClientMessage {
        match self {
            Self::Control => ClientMessage::AttachTerminal {
                terminal_id: terminal_id.to_string(),
                takeover: true,
            },
            Self::Observe => ClientMessage::ObserveTerminal {
                target: terminal_id.to_string(),
            },
        }
    }

    /// Wire name of [`Self::attach_message`], for logs and error context.
    fn wire_name(self) -> &'static str {
        match self {
            Self::Control => "AttachTerminal",
            Self::Observe => "ObserveTerminal",
        }
    }
}

/// Connect a fresh herdr wire socket and drive the full attach handshake for
/// `terminal_id`: set the handshake timeouts, send `TerminalHello` (carrying the
/// client's current `rows`×`cols`), read + assert `Welcome`, then send the message
/// `mode` selects — `AttachTerminal { takeover: true }` for a writer,
/// `ObserveTerminal` for a read-only viewer. Returns the connected stream with both
/// the read and write timeouts still at [`WIRE_TIMEOUT`] — the caller splits it via
/// [`split_wire`]. Shared by [`open_attach`] and [`HerdrMuxSender::reattach`] so the
/// initial attach and every reconnect run byte-for-byte the same handshake.
pub(super) fn connect_and_attach(
    wire_socket: &Path,
    rows: u16,
    cols: u16,
    terminal_id: &str,
    protocol: u32,
    mode: AttachMode,
) -> Result<UnixStream> {
    let stream = UnixStream::connect(wire_socket)
        .with_context(|| format!("connect herdr wire socket {}", wire_socket.display()))?;
    stream
        .set_read_timeout(Some(WIRE_TIMEOUT))
        .context("set herdr wire handshake read timeout")?;
    stream
        .set_write_timeout(Some(WIRE_TIMEOUT))
        .context("set herdr wire handshake write timeout")?;

    // herdr 0.9.0 dropped the requested-encoding, keybindings and launch-mode
    // fields: a direct attach is implied by this handshake plus the attach message
    // below, and herdr forces TerminalAnsi for every non-endpoint client — which is
    // exactly what muxrd wants. The same handshake precedes both modes; only the
    // message after `Welcome` differs.
    let hello = ClientMessage::TerminalHello {
        version: protocol,
        cols,
        rows,
        cell_width_px: CELL_PX_DISABLED,
        cell_height_px: CELL_PX_DISABLED,
        pixel_mouse: PIXEL_MOUSE_DISABLED,
    };
    write_message(&mut &stream, &hello).context("send herdr TerminalHello")?;

    let welcome = match read_server_message(&mut &stream).context("read herdr Welcome")? {
        WireFrame::Message(msg) => msg,
        WireFrame::Unknown { tag, .. } => {
            return Err(anyhow!(
                "herdr handshake: expected Welcome, got a frame muxrd does not decode \
                 (tag {tag}) — the server's wire layout is not one muxrd can interpret"
            ));
        }
    };
    assert_welcome(&welcome)?;

    let attach = mode.attach_message(terminal_id);
    write_message(&mut &stream, &attach)
        .with_context(|| format!("send herdr {}", mode.wire_name()))?;

    Ok(stream)
}

/// Split a connected wire stream into `(read_half, write_half)`. The reader blocks
/// indefinitely (clear its read timeout); the writer keeps the bounded write
/// timeout. SO_RCVTIMEO / SO_SNDTIMEO are independent, so clearing the read timeout
/// never un-bounds writes and vice versa.
pub(super) fn split_wire(stream: UnixStream) -> Result<(UnixStream, UnixStream)> {
    let read_half = stream.try_clone().context("clone herdr wire read half")?;
    read_half
        .set_read_timeout(None)
        .context("clear herdr wire reader timeout")?;
    let write_half = stream;
    write_half
        .set_write_timeout(Some(WIRE_TIMEOUT))
        .context("set herdr wire write timeout")?;
    Ok((read_half, write_half))
}

/// Assert herdr accepted the handshake: no `error`, and the negotiated encoding is
/// what we asked for.
///
/// There is deliberately **no protocol-version equality check** here. The version we
/// send is the one the server itself reported over the JSON-API `ping`, so a
/// client-side re-assertion could only ever fire if herdr contradicted itself — while
/// a hard-coded expectation would (and did) break muxrd on every herdr release that
/// bumps the protocol. herdr performs the authoritative check on its side and reports
/// any rejection through `error`, which is surfaced verbatim below.
fn assert_welcome(msg: &ServerMessage) -> Result<()> {
    let ServerMessage::Welcome {
        version,
        encoding,
        error,
    } = msg
    else {
        return Err(anyhow!(
            "herdr handshake: expected Welcome, got a different message first"
        ));
    };
    if let Some(err) = error {
        return Err(anyhow!("herdr rejected the handshake: {err}"));
    }
    log::debug!("herdr handshake: negotiated wire protocol v{version}");
    if *encoding != RenderEncoding::TerminalAnsi {
        // Not fatal — we still receive Terminal frames — but surface it: a
        // SemanticFrame negotiation would mean no ANSI bytes arrive.
        log::warn!("herdr negotiated unexpected encoding {encoding:?}, expected TerminalAnsi");
    }
    Ok(())
}

/// Resolve the workspace's focused pane to its `(u32 pane id, terminal_id)`,
/// registering every pane in the shared registry so subsequent
/// [`HerdrMuxSender::focus_pane`] (`u32 → terminal_id`) lookups resolve. Falls
/// back to the first listed pane when herdr reports no focus; errors only when the
/// workspace has no panes at all.
fn resolve_focused_terminal(control: &HerdrControl, workspace_id: &str) -> Result<(u32, String)> {
    let panes = control
        .list_panes(workspace_id)
        .with_context(|| format!("list herdr panes for workspace '{workspace_id}'"))?;
    let reg = control.pane_registry();

    let mut first: Option<(u32, String)> = None;
    let mut focused: Option<(u32, String)> = None;
    for pane in &panes {
        let id = reg.assign_or_get(&pane.pane_id, &pane.terminal_id);
        if first.is_none() {
            first = Some((id, pane.terminal_id.clone()));
        }
        if pane.focused {
            focused = Some((id, pane.terminal_id.clone()));
        }
    }

    focused
        .or(first)
        .ok_or_else(|| anyhow!("herdr workspace '{workspace_id}' has no panes to attach"))
}

/// Pure core of [`resolve_tab_focused_pane`]: given the full workspace pane list,
/// registers ALL panes in `reg` and returns the focused-or-first pane within
/// `herdr_tab_id`. Registering all panes (not only those in the target tab) ensures
/// subsequent [`HerdrMuxSender::focus_pane`] (`u32 → terminal_id`) lookups still
/// resolve for panes on other tabs. Separated from the I/O call for
/// unit-testability, mirroring the `transcode_layout` /
/// [`resolve_focused_terminal`] pattern.
fn pick_tab_pane(
    panes: &[PaneInfo],
    reg: &HerdrPaneRegistry,
    workspace_id: &str,
    herdr_tab_id: &str,
) -> Result<(u32, String)> {
    let mut first: Option<(u32, String)> = None;
    let mut focused: Option<(u32, String)> = None;
    for pane in panes {
        // Register ALL workspace panes so subsequent focus_pane u32→terminal_id
        // lookups still resolve even for panes on other tabs.
        let id = reg.assign_or_get(&pane.pane_id, &pane.terminal_id);
        if pane.tab_id == herdr_tab_id {
            if first.is_none() {
                first = Some((id, pane.terminal_id.clone()));
            }
            if pane.focused {
                focused = Some((id, pane.terminal_id.clone()));
            }
        }
    }
    focused.or(first).ok_or_else(|| {
        anyhow!("herdr tab '{herdr_tab_id}' (ws '{workspace_id}') has no panes to attach")
    })
}

// ─── Resume-target resolution (four-rung fallback) ────────────────────────────

/// The pane a fresh attach lands on, in every id the relay needs afterwards.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AttachTarget {
    /// herdr workspace the pane lives in — becomes the relay's `workspace_id`.
    workspace_id: String,
    /// Registry tab id (`u64`) of the pane's tab, as GetLayout emits it.
    tab_id: u64,
    /// Registry pane id (`u32`) of the pane, as GetLayout emits it.
    pane_id: u32,
    /// herdr `terminal_id` — the wire `AttachTerminal` attach key.
    terminal_id: String,
}

/// The focused pane among `scoped`, falling back to the first one listed
/// (`None` only when `scoped` is empty). The shared shape of every rung below
/// and of [`resolve_focused_terminal`] / [`pick_tab_pane`].
fn focused_or_first<'a>(scoped: impl Iterator<Item = &'a PaneInfo>) -> Option<&'a PaneInfo> {
    let mut first: Option<&PaneInfo> = None;
    let mut focused: Option<&PaneInfo> = None;
    for pane in scoped {
        if first.is_none() {
            first = Some(pane);
        }
        if pane.focused {
            focused = Some(pane);
        }
    }
    focused.or(first)
}

/// Pure core of the resume resolution **within one workspace's pane list**:
/// registers ALL panes (same contract as [`resolve_focused_terminal`] /
/// [`pick_tab_pane`], so a later `focus_pane(u32)` resolves for panes on any
/// tab) and then picks the target by falling down these rungs:
///
/// 1. `hint_pane` (a herdr `pane_id`) that is still present in this workspace
///    **and whose tab is `hint_tab`** — see the corroboration rule below;
/// 2. `hint_tab` (a herdr `tab_id`) → that tab's focused-or-first pane;
/// 3. the workspace's focused-or-first pane — today's behavior.
///
/// ## Rung 1 requires tab corroboration
///
/// The numeric hints reaching us have been translated through registries that
/// are **not** stable across a muxrd restart ([`hint_ids`]), so a pane hint on
/// its own can name a live-but-different pane. Rung 1 therefore fires only when
/// the client also sent a tab hint AND the pane it names sits in that very tab;
/// a pane-only hint is never honoured (it falls to rung 3), and a pane hint that
/// contradicts the tab hint falls past the pane rung (to the tab rung when the
/// tab hint translates, onward otherwise). What corroboration buys is narrow but
/// real: the pane hint alone can never dictate the landing *tab* — the landing
/// tab is whatever the tab hint resolves to, or daemon focus. It is NOT proof of
/// identity: the tab hint is itself uncorroborated, and after a restart both
/// registries shift together, so two translated ids can agree while both are
/// wrong ([`hint_ids`] records the honest bound and the accepted residual).
///
/// Every rung falls through silently on a stale/unknown/uncorroborated hint, so
/// the only failure is a workspace with **no panes at all**; the caller uses that
/// to fall back to the default workspace ([`resolve_attach_target_with`]'s rung
/// 4). Separated from the I/O call for unit-testability, mirroring
/// [`pick_tab_pane`].
fn pick_resume_pane(
    panes: &[PaneInfo],
    pane_reg: &HerdrPaneRegistry,
    tab_reg: &HerdrTabRegistry,
    workspace_id: &str,
    hint_pane: Option<&str>,
    hint_tab: Option<&str>,
) -> Result<AttachTarget> {
    for pane in panes {
        pane_reg.assign_or_get(&pane.pane_id, &pane.terminal_id);
    }

    // Rung 1, corroborated: the hinted pane, but only if the hinted tab is the
    // tab it actually lives in. `hint_tab` being None disarms this rung entirely.
    let corroborated = hint_pane.zip(hint_tab).and_then(|(hp, ht)| {
        let found = panes.iter().find(|p| p.pane_id == hp && p.tab_id == ht);
        if found.is_none() && panes.iter().any(|p| p.pane_id == hp) {
            log::debug!(
                "herdr attach: resume pane hint resolves in workspace '{workspace_id}' but not \
                 in the hinted tab — treating it as stale and falling back to the tab hint"
            );
        }
        found
    });

    let chosen = corroborated
        .or_else(|| {
            hint_tab.and_then(|ht| focused_or_first(panes.iter().filter(|p| p.tab_id == ht)))
        })
        .or_else(|| focused_or_first(panes.iter()))
        .ok_or_else(|| anyhow!("herdr workspace '{workspace_id}' has no panes to attach"))?;

    Ok(AttachTarget {
        workspace_id: workspace_id.to_string(),
        tab_id: tab_reg.assign_or_get(&chosen.tab_id),
        pane_id: pane_reg.assign_or_get(&chosen.pane_id, &chosen.terminal_id),
        terminal_id: chosen.terminal_id.clone(),
    })
}

/// Translate a [`ResumeTarget`]'s **numeric** pane/tab hints into herdr's opaque
/// string ids through the shared registries.
///
/// The lookups are deliberately read-only ([`HerdrPaneRegistry::herdr_pane_id`] /
/// [`HerdrTabRegistry::herdr_tab_id`] never assign), so translating a hint can
/// never itself mint an id — an id this process has genuinely never seen resolves
/// to `None` and the hint falls through.
///
/// ## What this does NOT guarantee
///
/// The registries are **process-lifetime**, not durable, and they are repopulated
/// eagerly: `transcode_layout` (`herdr/control.rs`) `assign_or_get`s every pane
/// and tab on *every* ephemeral `GetLayout`, and the mobile client polls layout on
/// a 3 s cadence straight through its reconnect backoff. So by the time a
/// reconnecting client's `AttachReq` arrives at a **restarted** muxrd, the
/// registries are typically well populated with ids assigned in a fresh order —
/// and a numeric hint minted by the previous process can translate to a live but
/// *different* pane or tab. Translation is an id lookup, not proof of identity.
///
/// [`pick_resume_pane`] narrows the damage but does not bound it to one tab: the
/// pane rung requires the tab hint to corroborate it, so the pane hint alone can
/// never drag the attach off the tab the tab hint resolved to. The tab hint
/// itself is uncorroborated, though — a cross-restart alias can land the client
/// on a live-but-different *tab*, and because both registries shift together
/// after a restart, corroboration can even pass with both ids wrong (a
/// correlated shift names a real pane inside a real-but-unrelated tab). The
/// **accepted residual** is therefore wrong-pane *or wrong-tab* landing within
/// the workspace the attach resolved; the genuinely stable axis is the space
/// hint (an opaque herdr id, not a registry number), which bounds every
/// mis-resolution to the workspace the client asked for. Same class of damage as
/// the daemon-global-focus default this feature replaces, never an
/// authorization step: `resume_target_for` honours a hint on both tiers, but
/// a read-only token already has pre-existing read access to every space's
/// tab/pane structure via `GetSpaces` and `SessionRef.space_id` on
/// `GetLayout` (neither gated for read-only), so landing on a hinted
/// pane/tab discloses nothing a read-only client could not already see.
///
/// The complete fix is to stamp ids with a **per-process epoch** (a value minted
/// at muxrd start, echoed in `GetLayout` and back in `AttachReq`) and drop any
/// hint whose epoch is not this process's — making a foreign id unusable rather
/// than merely improbable. That is an additive proto change and is not attempted
/// here.
fn hint_ids(
    pane_reg: &HerdrPaneRegistry,
    tab_reg: &HerdrTabRegistry,
    resume: &ResumeTarget,
) -> (Option<String>, Option<String>) {
    (
        resume.pane_id.and_then(|id| pane_reg.herdr_pane_id(id)),
        resume.tab_id.and_then(|id| tab_reg.herdr_tab_id(id)),
    )
}

/// Resolve the pane a fresh attach should land on, honouring a best-effort
/// [`ResumeTarget`]. Performs the `pane.list` I/O; see
/// [`resolve_attach_target_with`] for the (pure, unit-tested) ladder.
fn resolve_attach_target(
    control: &HerdrControl,
    default_workspace: &str,
    resume: &ResumeTarget,
) -> Result<AttachTarget> {
    let (hint_pane, hint_tab) = hint_ids(control.pane_registry(), control.tab_registry(), resume);
    resolve_attach_target_with(
        |workspace_id| {
            control
                .list_panes(workspace_id)
                .with_context(|| format!("list herdr panes for workspace '{workspace_id}'"))
        },
        control.pane_registry(),
        control.tab_registry(),
        default_workspace,
        resume.space_id.as_deref(),
        hint_pane.as_deref(),
        hint_tab.as_deref(),
    )
}

/// The four-rung resume ladder, parameterized over the pane-list query so it is
/// unit-testable without a live herdr:
///
/// 1. `hint_pane` — corroborated by `hint_tab` (see [`pick_resume_pane`]) —
///    inside `hint_space` (when set) else `default_workspace`;
/// 2. `hint_tab` → that tab's focused-or-first pane, same workspace;
/// 3. `hint_space` → that workspace's focused-or-first pane;
/// 4. nothing usable → `default_workspace`'s focused-or-first pane, i.e. exactly
///    what a hint-less attach has always done.
///
/// Rungs 1-3 all run against ONE `list_panes` of the hinted workspace; if that
/// query fails (unknown/closed workspace) or the workspace has no panes, the
/// whole thing retries against `default_workspace`, where rungs 1-2 are still
/// honoured before rung 4. **An unresolvable hint can therefore never fail the
/// attach** — only a herdr that cannot list the default workspace's panes can.
fn resolve_attach_target_with<F>(
    list_panes: F,
    pane_reg: &HerdrPaneRegistry,
    tab_reg: &HerdrTabRegistry,
    default_workspace: &str,
    hint_space: Option<&str>,
    hint_pane: Option<&str>,
    hint_tab: Option<&str>,
) -> Result<AttachTarget>
where
    F: Fn(&str) -> Result<Vec<PaneInfo>>,
{
    let resolve_in = |workspace_id: &str| -> Result<AttachTarget> {
        let panes = list_panes(workspace_id)?;
        pick_resume_pane(&panes, pane_reg, tab_reg, workspace_id, hint_pane, hint_tab)
    };

    // Rungs 1-3: the hinted space (skipped when it IS the default workspace —
    // the fallback below covers that case with one query instead of two).
    if let Some(space) = hint_space.filter(|s| *s != default_workspace) {
        match resolve_in(space) {
            Ok(target) => return Ok(target),
            Err(e) => log::debug!(
                "herdr attach: resume space '{space}' unusable ({e:#}); \
                 falling back to workspace '{default_workspace}'"
            ),
        }
    }

    // Rungs 1-2 in the default workspace, else rung 4 (today's focused pane).
    resolve_in(default_workspace)
}

/// Resolve the target tab's focused-or-first pane to its `(u32 pane id, terminal_id)`
/// for a per-connection wire re-attach — no daemon-global `tab.focus` called.
/// Registers ALL workspace panes in the shared registry (like [`resolve_focused_terminal`])
/// so subsequent [`HerdrMuxSender::focus_pane`] (`u32 → terminal_id`) lookups resolve
/// for panes on other tabs. The tab-scoped analogue of [`resolve_focused_terminal`].
fn resolve_tab_focused_pane(
    control: &HerdrControl,
    workspace_id: &str,
    herdr_tab_id: &str,
) -> Result<(u32, String)> {
    let panes = control
        .list_panes(workspace_id)
        .with_context(|| format!("list herdr panes for workspace '{workspace_id}'"))?;
    let reg = control.pane_registry();
    pick_tab_pane(&panes, reg, workspace_id, herdr_tab_id)
}

// ─── HerdrMuxSender (write half + control plane) ──────────────────────────────

/// The input/control half of a herdr [`DualHandle`]. Owns the wire **write** half
/// and an `Arc<HerdrControl>` for JSON-API control/layout calls. Focus operations
/// re-attach the wire stream to a new pane's `terminal_id`.
pub struct HerdrMuxSender {
    /// Write half of the CURRENT wire connection, shared with `box_clone`d
    /// ShutdownGuard handles so a reconnect swaps the socket under every handle at
    /// once. Locked per message (all sends are short, framed writes; the mutex also
    /// serializes the ShutdownGuard `Detach` nudge against an in-flight swap).
    write: Arc<Mutex<UnixStream>>,
    /// Shared JSON-API control client (tab focus, zoom, layout) + registries.
    control: Arc<HerdrControl>,
    /// herdr workspace id this attach renders (muxrd "session").
    workspace_id: String,
    /// `terminal_id` the wire stream is currently attached to (re-attach target).
    current_terminal_id: String,
    /// Mirror of `workspace_id` / `current_terminal_id` for the reader's
    /// stream-end pane-exit probe (see [`PaneExitReceiver`]). Written only by
    /// [`Self::publish_attached`], which sets both fields under one lock, so the
    /// probe never reads a terminal paired with another re-point's workspace.
    attached: Arc<Mutex<AttachedPane>>,
    /// Raised when the relay ends this attach itself (its teardown, or a
    /// [`MuxSender::send_client_exited`]), shared with the reader's
    /// [`PaneExitReceiver`] so that stream end runs no probe.
    teardown: Arc<AtomicBool>,
    /// Signals [`HerdrMuxReceiver`] that a connection swap is in flight, so the EOF
    /// on the old connection is adopted as a swap rather than misread as teardown.
    /// Set before the `Detach`, cleared once the new read half is handed over.
    swap_pending: Arc<AtomicBool>,
    /// Hands the reader its new read half after a reconnect (`None` = swap failed).
    swap_tx: mpsc::Sender<Option<UnixStream>>,
    /// Latest client dimensions — a reconnect's `TerminalHello` must carry them so
    /// the fresh attach opens at the client's current size.
    rows: u16,
    cols: u16,
    /// Wire socket path for reconnects (the same instance `open_attach` resolved).
    wire_socket: PathBuf,
    /// Wire protocol version negotiated on the CURRENT connection.
    ///
    /// A reconnect re-queries herdr (it may have been restarted, even upgraded, in
    /// the meantime) but falls back to this value if the JSON-API socket is briefly
    /// unreachable — a reconnect must not fail merely because the control plane
    /// blipped when the wire socket itself is fine.
    protocol: u32,
    /// Terminal mode every connection of this attach opens in, fixed at
    /// [`open_attach`] from the client's read-only flag.
    ///
    /// A herdr connection cannot change mode after its attach message, so the
    /// re-point in [`Self::reattach`] carries this value onto the fresh
    /// connection: navigation must never silently promote a read-only viewer to
    /// the terminal's owner.
    mode: AttachMode,
}

impl HerdrMuxSender {
    /// Publish the current attach position — workspace AND terminal, together,
    /// under one lock — to the reader's pane-exit probe.
    fn publish_attached(&self) {
        let mut a = self.attached.lock().unwrap_or_else(|e| e.into_inner());
        a.workspace_id.clone_from(&self.workspace_id);
        a.terminal_id.clone_from(&self.current_terminal_id);
    }

    /// Lock the shared write half, recovering from a poisoned mutex. The guarded
    /// critical sections are short framed writes + the reconnect swap, so a torn
    /// state left by a panicking holder cannot matter after teardown — recovering
    /// (rather than propagating the poison) keeps a panic from wedging the
    /// ShutdownGuard `Detach` nudge.
    fn lock_write(&self) -> MutexGuard<'_, UnixStream> {
        self.write.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write one [`ClientMessage`] to the current wire connection (bounded by the
    /// write timeout set in [`split_wire`]).
    fn send(&mut self, msg: &ClientMessage) -> Result<()> {
        let mut write = self.lock_write();
        write_message(&mut *write, msg).map_err(|e| anyhow!("herdr wire write failed: {e}"))
    }

    /// Re-point the relay at `terminal_id` via **release-then-reconnect** — the
    /// one-terminal-per-wire-connection model herdr sanctions (see the module
    /// header; `workflow/plans/bug/herdr-pane-resize-leak/BUG.md`). Same-connection
    /// re-pointing leaks the old terminal's resize lock, so we instead:
    ///
    /// 1. arm `swap_pending` **before** `Detach` so the reader adopts the imminent
    ///    end of the old connection (EOF, or herdr's `"detached"` shutdown reply) as a
    ///    swap rather than a disconnect;
    /// 2. best-effort `Detach` the old connection — herdr's `remove_client` then
    ///    frees the old terminal's owner entry + resize lock and the desktop layout
    ///    restores it (write errors are ignored: the server may already be gone);
    /// 3. open a **fresh** connection + handshake for `terminal_id` — retrying the
    ///    whole connect+handshake up to [`RECONNECT_ATTEMPTS`] times so a single
    ///    transient failure (e.g. one [`WIRE_TIMEOUT`] handshake-op timeout against a
    ///    loaded herdr) does not tear the stream down — then swap the write half
    ///    under the mutex, hand the new read half to the reader, and record the new
    ///    attach target.
    ///
    /// Only after **every** attempt fails is the old terminal (already released,
    /// Detach-first) unrecoverable: the reader is sent the `None` sentinel, sees EOF,
    /// ends the stream, and the client-side auto-reattach flow takes over — no
    /// half-attached state. Both the per-attempt failure (`warn!`) and the final
    /// teardown (`error!`) are logged so prod incidents are self-diagnosing.
    ///
    /// This form keeps the current workspace (a tab or pane move inside it); a
    /// re-point that lands in another workspace uses [`Self::reattach_into`].
    fn reattach(&mut self, terminal_id: String) -> Result<()> {
        let workspace_id = self.workspace_id.clone();
        self.reattach_into(workspace_id, terminal_id)
    }

    /// [`Self::reattach`] into `workspace_id`: on success the sender's workspace
    /// and terminal are updated and published to the pane-exit probe **together,
    /// in one step** — before the reader is handed the new connection — so the
    /// probe can never pair the new terminal with the old workspace.
    fn reattach_into(&mut self, workspace_id: String, terminal_id: String) -> Result<()> {
        // 1. Arm the swap BEFORE Detach: the reader must not misread the EOF as a
        //    genuine disconnect.
        self.swap_pending.store(true, Ordering::SeqCst);

        // 2. Best-effort Detach on the old connection (server cleans up the old
        //    terminal). Ignore write errors — the server may already be gone.
        //    Then shut the socket down ourselves: herdr removes the client on
        //    Detach but does NOT close the connection (its own CLI clients close
        //    their side), so without this the reader's blocking `read` on the old
        //    connection never sees EOF and the swap is never adopted (verified
        //    live: sizes restored but frames froze; the shutdown reaches the
        //    reader's dup'd fd because it acts on the socket, not the fd).
        {
            let mut write = self.lock_write();
            if let Err(e) = write_message(&mut *write, &ClientMessage::Detach) {
                log::debug!("herdr reattach: Detach on old connection failed (ignored): {e}");
            }
            if let Err(e) = write.shutdown(Shutdown::Both) {
                log::debug!("herdr reattach: old connection shutdown failed (ignored): {e}");
            }
        }

        // 3. Connect + handshake + attach a fresh connection for the new terminal,
        //    retrying the whole handshake up to RECONNECT_ATTEMPTS times. The old
        //    terminal is already Detached, so a single transient failure must not
        //    tear the stream down.
        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 1..=RECONNECT_ATTEMPTS {
            // Re-discover the protocol rather than blindly reusing the old value: a
            // reconnect is exactly when herdr may have been restarted — possibly
            // upgraded to a release speaking a new protocol — under a running muxrd.
            // If the control socket is momentarily unreachable, fall back to the
            // version already negotiated instead of failing the reconnect outright;
            // the wire socket is what actually matters here.
            let protocol = match discover_protocol(&self.control) {
                Ok(p) => {
                    self.protocol = p;
                    p
                }
                Err(e) => {
                    log::debug!(
                        "herdr reattach: protocol re-discovery failed ({e:#}); \
                         reusing negotiated v{}",
                        self.protocol
                    );
                    self.protocol
                }
            };
            match connect_and_attach(
                &self.wire_socket,
                self.rows,
                self.cols,
                &terminal_id,
                protocol,
                // Re-point in the SAME mode: a read-only viewer's focus/tab/space
                // move must not open the new connection as the terminal's owner.
                self.mode,
            )
            .and_then(split_wire)
            {
                Ok((read_half, write_half)) => {
                    // Swap the write half under the mutex so every ShutdownGuard clone
                    // now writes to the new connection.
                    *self.lock_write() = write_half;
                    self.current_terminal_id = terminal_id.clone();
                    self.workspace_id = workspace_id;
                    self.publish_attached();
                    // Hand the reader its new read half. A send error means the reader
                    // is already gone — the swap cannot complete.
                    if self.swap_tx.send(Some(read_half)).is_err() {
                        self.swap_pending.store(false, Ordering::SeqCst);
                        return Err(anyhow!(
                            "herdr reattach: relay reader gone, cannot adopt new connection"
                        ));
                    }
                    self.swap_pending.store(false, Ordering::SeqCst);
                    return Ok(());
                }
                Err(e) => {
                    log::warn!(
                        "herdr reattach: connect+handshake attempt {attempt}/{RECONNECT_ATTEMPTS} \
                         for terminal '{terminal_id}' failed: {e:#}"
                    );
                    last_err = Some(e);
                }
            }
        }

        // Every attempt failed; the old terminal is already Detached, so the stream
        // is unrecoverable. Send the None sentinel so the reader ends the stream at
        // its EOF, and log loudly with the last error and the operation.
        let err = last_err.unwrap_or_else(|| {
            anyhow!("herdr reattach: connect+handshake failed (no error captured)")
        });
        let _ = self.swap_tx.send(None);
        self.swap_pending.store(false, Ordering::SeqCst);
        log::error!(
            "herdr reattach: all {RECONNECT_ATTEMPTS} connect+handshake attempts to terminal \
             '{terminal_id}' failed (last error: {err:#}); sending None sentinel and tearing \
             down the AttachTerminal stream"
        );
        Err(err)
    }

    /// Finish a relay-routed create: register the new pane and its tab in the
    /// shared registries (so the ids reported back are the ones `GetLayout`
    /// emits), re-point THIS connection's stream at it, and adopt its workspace
    /// as the current one (a no-op for a pane or tab, the switch for a space).
    ///
    /// The create has already happened by the time a re-point fails, so that is
    /// not an error: it answers [`CreateOutcome::CreatedNotAttached`] with the
    /// created ids (the stream is torn down — see [`Self::reattach`] — and the
    /// client's auto-reattach takes over, but the new object exists and the
    /// caller must not create it again).
    fn adopt_created(&mut self, pane: &PaneInfo, op: &str) -> CreateOutcome {
        let pane_id = self
            .control
            .pane_registry()
            .assign_or_get(&pane.pane_id, &pane.terminal_id);
        let tab_id = self.control.tab_registry().assign_or_get(&pane.tab_id);
        let view = CreatedView {
            space_id: pane.workspace_id.clone(),
            tab_id,
            pane: PaneRef::terminal(pane_id),
        };
        match self.reattach_into(pane.workspace_id.clone(), pane.terminal_id.clone()) {
            Ok(()) => CreateOutcome::Attached(view),
            Err(e) => {
                log::warn!(
                    "herdr {op}: created pane {pane_id} (tab {tab_id}, space '{}') but could \
                     not re-point this connection at it: {e:#}",
                    view.space_id
                );
                CreateOutcome::CreatedNotAttached {
                    view,
                    cause: format!("{e:#}"),
                }
            }
        }
    }
}

/// A create call that broke off at the transport (`Err` from [`HerdrControl`]):
/// the request may already have reached herdr, so whether the object exists is
/// unknown — never reported as "nothing was created".
fn create_call_broke_off(op: &'static str, method: &str, err: &anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(CreateOutcomeUnknown {
        op,
        cause: format!("herdr {method} call broke off: {err:#}"),
    })
}

/// The herdr `pane_id` of the pane whose terminal THIS connection is attached to,
/// looked up in its workspace's live pane list (registering every pane, as
/// [`resolve_focused_terminal`] does).
///
/// The sender tracks only the attached `terminal_id`; `pane.split` addresses a
/// pane. An attached pane missing from the list (closed, or the workspace gone)
/// is an error — never a fallback to herdr's focused pane, which is exactly the
/// daemon-global target a relay-routed create must not use.
fn attached_herdr_pane(
    control: &HerdrControl,
    workspace_id: &str,
    terminal_id: &str,
) -> Result<String> {
    let panes = control
        .list_panes(workspace_id)
        .with_context(|| format!("list herdr panes for workspace '{workspace_id}'"))?;
    let reg = control.pane_registry();
    let mut attached = None;
    for pane in &panes {
        reg.assign_or_get(&pane.pane_id, &pane.terminal_id);
        if pane.terminal_id == terminal_id {
            attached = Some(pane.pane_id.clone());
        }
    }
    attached.ok_or_else(|| {
        anyhow!(
            "herdr: this connection's attached pane is no longer in workspace \
             '{workspace_id}' — reattach required"
        )
    })
}

/// A herdr refusal of a relay-routed create, as the error the RPC reports.
fn create_refused(method: &str, ack: &ActionAck) -> anyhow::Error {
    anyhow!(
        "herdr refused {method}: {}",
        ack.error.as_deref().unwrap_or("no reason given")
    )
}

impl MuxSender for HerdrMuxSender {
    /// Re-point THIS connection's wire stream at the target tab's focused-or-first
    /// pane WITHOUT calling herdr's daemon-global `tab.focus`. This matches the
    /// per-connection view implemented by [`switch_space`] (Decision 2): a
    /// co-attached desktop client must not follow the mobile client's tab switch.
    /// The wire is pane-addressed (`terminal_id`), so re-attaching to the right
    /// pane in a different tab is sufficient — no daemon-global focus call needed.
    fn go_to_tab(&mut self, tab_id: u64) -> Result<()> {
        let herdr_tab = self
            .control
            .tab_registry()
            .herdr_tab_id(tab_id)
            .ok_or_else(|| anyhow!("herdr go_to_tab: unknown tab id {tab_id}"))?;
        let (_pane_id, terminal_id) =
            resolve_tab_focused_pane(&self.control, &self.workspace_id, &herdr_tab)?;
        self.reattach(terminal_id)
    }

    fn focus_pane(&mut self, pane: PaneRef) -> Result<()> {
        // Focus IS re-attach: re-point the wire stream at the target pane's
        // terminal. The pane registry was populated by the prior layout query.
        let terminal_id = self
            .control
            .pane_registry()
            .terminal_id(pane.id)
            .ok_or_else(|| anyhow!("herdr focus_pane: unknown pane id {}", pane.id))?;
        // The registry id is global, so the target may live in another workspace
        // than `self.workspace_id`, and the registry does not say which. The
        // published (workspace, terminal) pair is therefore only a hint for the
        // pane-exit probe, which resolves the terminal across workspaces before
        // it reports a pane gone (`ControlPaneProbe`).
        self.reattach(terminal_id)
    }

    fn switch_space(&mut self, space_id: &str) -> Result<()> {
        // Space switch IS re-attach (Option A; Decision 2 — per-connection view):
        // resolve the target workspace's focused pane, re-point THIS connection's
        // wire stream at it, and record the new workspace as current — so the next
        // `query_layout_result()` (which reads `self.workspace_id`) returns the new
        // space's tabs. We deliberately do NOT call herdr's daemon-global
        // `workspace.focus`: that would yank every co-attached desktop client. The
        // wire is workspace-agnostic (terminal_ids are globally unique), so this
        // reuses the shared pane/tab registries safely across workspaces.
        let (_pane_id, terminal_id) = resolve_focused_terminal(&self.control, space_id)?;
        // Workspace and terminal are recorded and published together.
        self.reattach_into(space_id.to_string(), terminal_id)
    }

    /// Split THIS connection's attached pane — explicit `target_pane_id`, in
    /// `self.workspace_id`, `focus: false` — then re-point the stream at the new
    /// pane exactly as [`focus_pane`](Self::focus_pane) does. herdr's
    /// daemon-global focus never moves, so a co-attached desktop client keeps its
    /// pane; the legacy `HerdrBackend::new_pane` (split whatever herdr focused,
    /// focus it) is untouched.
    ///
    /// `floating` and `name` are ignored for the same reasons the legacy path
    /// ignores them: herdr has no floating layer and `pane.split` carries no label.
    ///
    /// Outcomes ([`MuxSender::new_pane`]): a refusal, or a failed lookup of the
    /// attached pane, creates nothing (`Err`); a `pane.split` call that breaks
    /// off at the transport is [`CreateOutcomeUnknown`]; a split followed by a
    /// failed re-point is [`CreateOutcome::CreatedNotAttached`].
    fn new_pane(
        &mut self,
        floating: bool,
        name: Option<String>,
        direction: Option<crate::multiplexer::SplitDirection>,
    ) -> Result<CreateOutcome> {
        if floating {
            log::debug!("herdr relay new_pane: ignoring floating=true (no floating layer)");
        }
        if name.is_some() {
            log::debug!("herdr relay new_pane: ignoring the pane name (pane.split has no label)");
        }
        let target =
            attached_herdr_pane(&self.control, &self.workspace_id, &self.current_terminal_id)?;
        let pane = self
            .control
            .split_pane_created(
                &self.workspace_id,
                &target,
                herdr_split_direction(direction),
                false, // never move herdr's daemon-global focus
            )
            .map_err(|e| create_call_broke_off("NewPane", "pane.split", &e))?
            .map_err(|ack| create_refused("pane.split", &ack))?;
        Ok(self.adopt_created(&pane, "NewPane"))
    }

    /// Create a tab in `self.workspace_id` with `focus: false`, then re-point the
    /// stream at its root pane — the tab is created where THIS connection is,
    /// never where herdr's focus is, and no other client follows.
    /// Outcomes as [`Self::new_pane`].
    fn new_tab(&mut self, name: Option<String>) -> Result<CreateOutcome> {
        let pane = self
            .control
            .create_tab_created(&self.workspace_id, name, false)
            .map_err(|e| create_call_broke_off("NewTab", "tab.create", &e))?
            .map_err(|ack| create_refused("tab.create", &ack))?;
        Ok(self.adopt_created(&pane, "NewTab"))
    }

    /// Create a workspace with `focus: false`, then switch THIS connection to it
    /// as [`switch_space`](Self::switch_space) does: re-point the stream at the
    /// new workspace's root pane and record it as the current workspace. The
    /// daemon-global focus — every desktop client's view — stays where it was.
    /// Outcomes as [`Self::new_pane`].
    fn create_space(&mut self, label: Option<String>) -> Result<CreateOutcome> {
        let pane = self
            .control
            .create_workspace_created(label, false)
            .map_err(|e| create_call_broke_off("CreateSpace", "workspace.create", &e))?
            .map_err(|ack| create_refused("workspace.create", &ack))?;
        Ok(self.adopt_created(&pane, "CreateSpace"))
    }

    fn toggle_fullscreen(&mut self, pane: PaneRef, hint: FullscreenHint) -> Result<()> {
        // herdr has no floating layer; the FullscreenHint floating fields are
        // ignored. Zoom maps to herdr's pane.zoom toggle (JSON-API).
        let _ = hint;
        let ack = self
            .control
            .zoom_pane(Some(pane.id), PaneZoomMode::Toggle)?;
        if !ack.ok {
            log::debug!(
                "herdr pane.zoom({}) reported failure: {:?}",
                pane.id,
                ack.error
            );
        }
        Ok(())
    }

    fn has_sync_layout(&self) -> bool {
        // herdr answers layout out-of-band (see query_layout_result), so the relay
        // routes the query onto the blocking pool instead of arming the in-band
        // Log path. (B1 fix: keeps the blocking JSON-API round-trips off the
        // inbound select! task.)
        true
    }

    fn query_layout_result(&mut self) -> Option<Result<LayoutSnapshot>> {
        // The P2.00 payoff: herdr answers layout out-of-band over its JSON-API
        // socket, bounded by HerdrControl's per-call timeout — so the relay never
        // arms the in-band Log path nor waits out the 18 s relay query timeout.
        // B1: the relay invokes this from spawn_blocking (has_sync_layout == true),
        // never inline on the inbound task.
        Some(self.control.query_layout(&self.workspace_id))
    }

    fn query_layout(&mut self) -> Result<()> {
        // herdr answers layout via query_layout_result (out-of-band), so the relay
        // never falls through to this in-band fire. No-op if it ever does.
        log::debug!("herdr query_layout() in-band fire ignored (answered out-of-band)");
        Ok(())
    }

    fn send_input_chars(&mut self, text: &str) -> Result<()> {
        self.send(&ClientMessage::Input {
            data: text.as_bytes().to_vec(),
        })
    }

    fn send_input_bytes(&mut self, bytes: Vec<u8>) -> Result<()> {
        self.send(&ClientMessage::Input { data: bytes })
    }

    fn send_mouse(&mut self, kind: MuxMouseKind, col: u16, row: u16) -> Result<()> {
        // Wheel events in direct-attach mode go over `AttachScroll` — herdr's
        // dedicated attach-mode scroll message (scrollback scrolling, and the
        // wheel source + position let herdr forward to a mouse-capturing app
        // in the attached pane). Its payload is unchanged in protocol 22, and
        // herdr 0.9.0's richer `AttachMouse` is deliberately NOT adopted here:
        // this path works, and a structured-mouse client is a separate decision.
        let direction = match kind {
            MuxMouseKind::WheelUp => AttachScrollDirection::Up,
            MuxMouseKind::WheelDown => AttachScrollDirection::Down,
        };
        self.send(&ClientMessage::AttachScroll {
            source: AttachScrollSource::Wheel,
            direction,
            lines: 1,
            column: Some(col),
            row: Some(row),
            modifiers: 0,
        })
    }

    fn send_resize(&mut self, rows: u16, cols: u16) -> Result<()> {
        // Record the latest dimensions so a subsequent reattach's TerminalHello
        // opens the fresh connection at the client's current size.
        self.rows = rows;
        self.cols = cols;
        // `pixel_mouse` is protocol 22's fifth field. bincode is positional, so
        // omitting it would leave herdr's decoder one field short of the declared
        // frame length — a hard decode failure, not a default.
        self.send(&ClientMessage::Resize {
            cols,
            rows,
            cell_width_px: CELL_PX_DISABLED,
            cell_height_px: CELL_PX_DISABLED,
            pixel_mouse: PIXEL_MOUSE_DISABLED,
        })
    }

    fn send_client_exited(&mut self) -> Result<()> {
        // The relay is ending this attach itself: the stream end this causes is
        // not a pane exit, so the reader must not spend a probe on it. Raised
        // BEFORE the Detach so the reader cannot see that end first.
        self.teardown.store(true, Ordering::SeqCst);
        // Detach, then close the socket ourselves — herdr does not close a
        // Detached client's connection, so without the shutdown the relay's
        // blocking reader thread would never see EOF at teardown.
        let sent = self.send(&ClientMessage::Detach);
        if let Err(e) = self.lock_write().shutdown(Shutdown::Both) {
            log::debug!("herdr client-exit: connection shutdown failed (ignored): {e}");
        }
        sent
    }

    fn relay_teardown_flag(&self) -> Option<Arc<AtomicBool>> {
        Some(Arc::clone(&self.teardown))
    }

    /// The pane whose terminal THIS connection is attached to right now: the
    /// registry id recorded for [`Self::current_terminal_id`], which every
    /// re-point (focus, tab, space, create) updates. A lock and a scan of the
    /// shared registry, no I/O. `None` only when the terminal was never
    /// registered, which an attach target always is.
    fn attached_pane(&self) -> Option<PaneRef> {
        self.control
            .pane_registry()
            .id_for_terminal(&self.current_terminal_id)
            .map(PaneRef::terminal)
    }

    fn box_clone(&self) -> Box<dyn MuxSender> {
        // Share the mutex-guarded write half (an `Arc` clone, NOT a dup'd fd) so a
        // reattach's socket swap is seen by this ShutdownGuard clone too — its
        // teardown `Detach` nudge always targets the CURRENT connection. The swap
        // channel + pending flag are shared for the same reason.
        Box::new(HerdrMuxSender {
            write: Arc::clone(&self.write),
            control: Arc::clone(&self.control),
            workspace_id: self.workspace_id.clone(),
            current_terminal_id: self.current_terminal_id.clone(),
            attached: Arc::clone(&self.attached),
            teardown: Arc::clone(&self.teardown),
            swap_pending: Arc::clone(&self.swap_pending),
            swap_tx: self.swap_tx.clone(),
            rows: self.rows,
            cols: self.cols,
            wire_socket: self.wire_socket.clone(),
            protocol: self.protocol,
            mode: self.mode,
        })
    }
}

// ─── HerdrMuxReceiver (read half) ─────────────────────────────────────────────

/// The render/event half of a herdr [`DualHandle`]. Owns the wire **read** half
/// and runs on the relay's blocking reader std-thread.
pub struct HerdrMuxReceiver {
    /// Read half of the CURRENT wire connection (blocking). Replaced in place when a
    /// [`HerdrMuxSender::reattach`] swaps the connection under us.
    read: UnixStream,
    /// Receives the post-reconnect read half from [`HerdrMuxSender::reattach`]
    /// (`Some` = adopt it, `None` = the reconnect failed → end the stream).
    swap_rx: mpsc::Receiver<Option<UnixStream>>,
    /// Set by the sender while a swap is in flight (shared). A bare EOF with this
    /// clear is a genuine disconnect and propagates immediately.
    swap_pending: Arc<AtomicBool>,
}

impl MuxReceiver for HerdrMuxReceiver {
    fn recv(&mut self) -> Option<MuxServerMsg> {
        loop {
            match recv_from(&mut self.read) {
                Some(MuxServerMsg::Event(MuxEvent::Exit { reason })) => {
                    // herdr answers a reattach's `Detach` with
                    // `ServerShutdown { reason: "detached" }` on the OLD connection
                    // whenever its reply lands before our socket shutdown (a race,
                    // seen live against 0.9.0). That is the end of the released
                    // connection, not of the stream: adopt the swap.
                    if let Some(read) = self.adopt_swap_after_shutdown(&reason) {
                        self.read = read?;
                        continue;
                    }
                    return Some(MuxServerMsg::Event(MuxEvent::Exit { reason }));
                }
                Some(msg) => return Some(msg),
                // The current connection ended. Adopt a swapped-in connection if a
                // reattach is in flight; otherwise this is a genuine disconnect
                // (`?` propagates the `None` and ends the stream).
                None => self.read = self.try_adopt_swap()?,
            }
        }
    }
}

impl HerdrMuxReceiver {
    /// Decide what a `ServerShutdown` read off the current connection means.
    ///
    /// - `None`: no reattach is involved — a genuine shutdown the caller surfaces.
    /// - `Some(Some(stream))`: the shutdown released a connection a reattach is
    ///   replacing — adopt the new read half and carry on.
    /// - `Some(None)`: it did, but the reconnect failed — end the stream, exactly
    ///   as an EOF during that failed swap would.
    ///
    /// The flag is read **before** the channel: a swap that completes in between
    /// leaves its read half queued, so the swap is never missed. A swap that
    /// already completed (flag clear, read half queued) is the late-read case —
    /// the reply sat in the old socket while the reconnect finished.
    fn adopt_swap_after_shutdown(&self, reason: &str) -> Option<Option<UnixStream>> {
        if self.swap_pending.load(Ordering::SeqCst) {
            log::debug!(
                "herdr wire swap: old connection shut down ({reason:?}) mid-swap; adopting"
            );
            return Some(self.try_adopt_swap());
        }
        match self.swap_rx.try_recv() {
            Ok(Some(stream)) => {
                log::debug!(
                    "herdr wire swap: old connection shut down ({reason:?}) after the swap; \
                     adopting the queued connection"
                );
                Some(Some(stream))
            }
            Ok(None) => {
                log::warn!(
                    "herdr wire swap: reconnect failed after retries (None sentinel); \
                     ending the AttachTerminal stream"
                );
                Some(None)
            }
            Err(_) => None,
        }
    }

    /// On EOF of the current connection, decide whether a reconnect handed us a new
    /// read half to adopt. Checks the channel **first** (the swap may have completed
    /// before we noticed EOF); on an empty channel, waits up to [`SWAP_GRACE`] only
    /// while `swap_pending` says a reattach is running. A genuine disconnect with no
    /// swap pending returns `None` immediately (no grace wait) so the client-side
    /// auto-reattach latency does not regress.
    fn try_adopt_swap(&self) -> Option<UnixStream> {
        self.try_adopt_swap_within(SWAP_GRACE)
    }

    /// [`Self::try_adopt_swap`] parameterized by the grace window, so tests can drive
    /// the bounded-wait path with a short grace without a real [`SWAP_GRACE`] sleep.
    /// Production always calls it with [`SWAP_GRACE`].
    fn try_adopt_swap_within(&self, grace: Duration) -> Option<UnixStream> {
        match self.swap_rx.try_recv() {
            // A reconnect already delivered its new read half — adopt it.
            Ok(Some(stream)) => Some(stream),
            // A reconnect exhausted its retries (sentinel) — end the stream. This is
            // one of the two observable death paths (the other is grace expiry).
            Ok(None) => {
                log::warn!(
                    "herdr wire swap: reconnect failed after retries (None sentinel); \
                     ending the AttachTerminal stream"
                );
                None
            }
            // The sender (and all its clones) dropped — nothing more will arrive.
            // Genuine teardown: stay silent.
            Err(mpsc::TryRecvError::Disconnected) => None,
            Err(mpsc::TryRecvError::Empty) => {
                if self.swap_pending.load(Ordering::SeqCst) {
                    // A swap is in flight but its result has not landed yet: wait,
                    // bounded, for the reconnect to complete (or fail).
                    match self.swap_rx.recv_timeout(grace) {
                        Ok(Some(stream)) => Some(stream),
                        // Reconnect exhausted its retries mid-wait.
                        Ok(None) => {
                            log::warn!(
                                "herdr wire swap: reconnect failed after retries (None sentinel); \
                                 ending the AttachTerminal stream"
                            );
                            None
                        }
                        // The swap did not complete within the grace: abandon it.
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            log::warn!(
                                "herdr wire swap: no reconnect completed within the {grace:?} \
                                 grace; ending the AttachTerminal stream"
                            );
                            None
                        }
                        // Sender dropped mid-wait — genuine teardown, stay silent.
                        Err(mpsc::RecvTimeoutError::Disconnected) => None,
                    }
                } else {
                    // Genuine disconnect — propagate immediately (stay silent).
                    None
                }
            }
        }
    }
}

// ─── PaneExitReceiver (pane-exit detection) ───────────────────────────────────

/// Where a sender's wire stream is attached, shared with the reader's probe.
#[derive(Debug, Default)]
struct AttachedPane {
    workspace_id: String,
    terminal_id: String,
}

/// What the daemon says about the attached pane once a stream has ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PaneState {
    /// The daemon answered and the pane still exists (in any workspace).
    Present,
    /// The daemon answered for every workspace and the pane is in none of them.
    Absent,
    /// The daemon did not answer (or the recorded workspace is gone): no verdict.
    Unknown,
}

/// Asks the daemon whether the attached pane still exists. Called at most once
/// per stream end, never per frame, and never for a stream the relay ended.
trait PaneProbe: Send {
    fn attached_pane_state(&self) -> PaneState;
}

/// [`PaneProbe`] over the JSON-API control channel: is the attached terminal
/// still in the workspace it lives in?
///
/// The published workspace is where the terminal is looked up first (one
/// `pane.list`, the common case). It is not proof of absence, though: a
/// `focus_pane` re-points by a global registry id whose workspace the sender does
/// not know, so on a miss the probe resolves the terminal across every workspace
/// (`workspace.list`, then `pane.list` per other workspace) and reports
/// [`PaneState::Absent`] only when the daemon answered every one of those reads
/// and the terminal is in none.
struct ControlPaneProbe {
    control: Arc<HerdrControl>,
    attached: Arc<Mutex<AttachedPane>>,
}

impl PaneProbe for ControlPaneProbe {
    fn attached_pane_state(&self) -> PaneState {
        let (workspace_id, terminal_id) = {
            let a = self.attached.lock().unwrap_or_else(|e| e.into_inner());
            (a.workspace_id.clone(), a.terminal_id.clone())
        };
        terminal_state(&self.control, &workspace_id, &terminal_id)
    }
}

/// Where `terminal_id` is, asked of the daemon: `workspace_id` first, then every
/// other workspace (see [`ControlPaneProbe`]).
fn terminal_state(control: &HerdrControl, workspace_id: &str, terminal_id: &str) -> PaneState {
    let holds = |panes: &[PaneInfo]| panes.iter().any(|p| p.terminal_id == terminal_id);
    match control.list_panes(workspace_id) {
        Ok(panes) if holds(&panes) => return PaneState::Present,
        Ok(_) => {}
        Err(e) => {
            log::debug!("herdr pane-exit probe: pane.list failed (no verdict): {e:#}");
            return PaneState::Unknown;
        }
    }
    let workspaces = match control.list_workspaces() {
        Ok(workspaces) => workspaces,
        Err(e) => {
            log::debug!("herdr pane-exit probe: workspace.list failed (no verdict): {e:#}");
            return PaneState::Unknown;
        }
    };
    let mut unanswered = false;
    for ws in workspaces
        .iter()
        .filter(|ws| ws.workspace_id != workspace_id)
    {
        match control.list_panes(&ws.workspace_id) {
            Ok(panes) if holds(&panes) => {
                log::debug!(
                    "herdr pane-exit probe: attached terminal found in workspace '{}', not \
                     the recorded '{workspace_id}'",
                    ws.workspace_id
                );
                return PaneState::Present;
            }
            Ok(_) => {}
            Err(e) => {
                log::debug!(
                    "herdr pane-exit probe: pane.list of '{}' failed: {e:#}",
                    ws.workspace_id
                );
                unanswered = true;
            }
        }
    }
    if unanswered {
        PaneState::Unknown
    } else {
        PaneState::Absent
    }
}

/// Wraps the wire receiver and, when the stream ends because the attached pane
/// is gone while the daemon still answers, reports
/// `Exit { reason: PANE_EXITED_REASON }` — for both a `ServerShutdown` and a
/// bare EOF. Every other ending is passed through unchanged. The end of a
/// connection a swap is replacing (EOF or `ServerShutdown`) never reaches this
/// layer: the inner receiver adopts the swap. Nor is a stream the relay ended
/// itself probed: with `teardown` raised the ending passes through as is.
struct PaneExitReceiver<R, P> {
    inner: R,
    probe: P,
    /// Raised by the relay before it ends the stream itself (the sender's
    /// [`HerdrMuxSender::teardown`]).
    teardown: Arc<AtomicBool>,
    /// The stream ended and the verdict was delivered; further reads end it.
    done: bool,
}

impl<R: MuxReceiver, P: PaneProbe> PaneExitReceiver<R, P> {
    fn new(inner: R, probe: P, teardown: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            probe,
            teardown,
            done: false,
        }
    }

    fn pane_exited() -> MuxServerMsg {
        MuxServerMsg::Event(MuxEvent::Exit {
            reason: PANE_EXITED_REASON.to_string(),
        })
    }

    /// The probe's verdict for a stream end, or `None` when the relay ended the
    /// stream itself (no probe: teardown costs no control round trip).
    fn verdict(&self, wire: &str) -> Option<PaneState> {
        if self.teardown.load(Ordering::SeqCst) {
            log::debug!("herdr stream end: wire delivered {wire} during relay teardown; no probe");
            return None;
        }
        let state = self.probe.attached_pane_state();
        log::debug!("herdr stream end: wire delivered {wire}; attached pane {state:?}");
        Some(state)
    }
}

impl<R: MuxReceiver, P: PaneProbe> MuxReceiver for PaneExitReceiver<R, P> {
    fn recv(&mut self) -> Option<MuxServerMsg> {
        if self.done {
            return None;
        }
        // Each ending logs the wire's own signal before it is mapped, so a run
        // records what herdr actually sent (the live pane-exit test prints it).
        match self.inner.recv() {
            Some(MuxServerMsg::Event(MuxEvent::Exit { reason })) => {
                self.done = true;
                let wire = format!("ServerShutdown {{ reason: {reason:?} }}");
                if self.verdict(&wire) == Some(PaneState::Absent) {
                    Some(Self::pane_exited())
                } else {
                    Some(MuxServerMsg::Event(MuxEvent::Exit { reason }))
                }
            }
            Some(msg) => Some(msg),
            None => {
                self.done = true;
                (self.verdict("EOF") == Some(PaneState::Absent)).then(Self::pane_exited)
            }
        }
    }
}

/// Read + map one wire message from `reader`, generic over the transport so the
/// EOF / mapping behaviour is unit-testable without a live socket.
///
/// Returns `None` on a clean stream close (graceful EOF, which ends the relay) and
/// on any framing/decode error (logged at debug) — the relay cannot continue past
/// a corrupt frame.
fn recv_from<R: io::Read>(reader: &mut R) -> Option<MuxServerMsg> {
    match read_server_message(reader) {
        Ok(WireFrame::Message(msg)) => Some(map_server_message(*msg)),
        // A frame muxrd does not decode: a variant a newer herdr appended, or one of
        // the client-owned shell payloads `wire` deliberately does not mirror. The
        // frame was fully consumed using its length prefix, so the stream is still
        // aligned — drain it like any other message we do not act on. This must NOT
        // end the relay: doing so would turn every future additive herdr change into
        // a silently dying terminal.
        Ok(WireFrame::Unknown { tag, len }) => {
            log::debug!("herdr wire: skipping undecoded message tag {tag} ({len} bytes)");
            Some(MuxServerMsg::Other)
        }
        Err(FramingError::UnexpectedEof) => None,
        Err(e) => {
            log::debug!("herdr wire recv ended on framing error: {e}");
            None
        }
    }
}

/// Pure [`ServerMessage`] → [`MuxServerMsg`] mapping (no I/O; unit-tested).
///
/// | herdr `ServerMessage` | neutral `MuxServerMsg` |
/// |---|---|
/// | `Terminal(frame)` (tag 1) | `Render(frame.bytes)` — ANSI forwarded verbatim (full or incremental) |
/// | `ServerShutdown { reason }` (tag 3) | `Event(Exit { reason })` (`reason` defaulted to `""`) |
/// | every other decoded variant | `Other` (drained, loop cadence preserved) |
///
/// The drain arm is exhaustive **by variant, not by wildcard**: a herdr rebaseline
/// that adds a variant must come here and decide, and the compiler says so. What it
/// must never do is end the relay — an unhandled message is drained, because turning
/// an upstream addition into a dead terminal is precisely the failure this relay has
/// already suffered once. Frames muxrd does not decode at all (a newer herdr's tag,
/// or a client-owned shell payload) never reach this function: [`recv_from`] drains
/// them from the [`WireFrame::Unknown`] arm.
///
/// EOF / framing errors are handled one level up in [`recv_from`] (→ `None`), as
/// they are transport conditions, not `ServerMessage` values.
fn map_server_message(msg: ServerMessage) -> MuxServerMsg {
    match msg {
        // The primary render payload: raw ANSI bytes kterm writes directly. Full
        // (on attach / re-attach) and incremental diffs are both just bytes.
        ServerMessage::Terminal(frame) => MuxServerMsg::Render(frame.bytes),
        // herdr is shutting down — surface as a neutral Exit event.
        ServerMessage::ServerShutdown { reason } => MuxServerMsg::Event(MuxEvent::Exit {
            reason: reason.unwrap_or_default(),
        }),
        // No remote-client semantics for the single-pane ANSI relay: drain them,
        // preserving the per-message reader cadence (parallel to zellij's `Other`).
        //
        // TerminalBell (9) and DirectTerminalKeyboardProtocol (16) are the two a
        // direct attach genuinely receives from herdr 0.9.0 — kterm owns its own
        // bell and keyboard protocol, so both are drained. The rest belong to the
        // graphics path muxrd never enables or to the client-owned shell lane.
        ServerMessage::Welcome { .. }
        | ServerMessage::Graphics { .. }
        | ServerMessage::Notify { .. }
        | ServerMessage::Clipboard { .. }
        | ServerMessage::WindowTitle { .. }
        | ServerMessage::ReloadSoundConfig
        | ServerMessage::MouseCapture { .. }
        | ServerMessage::TerminalBell { .. }
        | ServerMessage::GraphicsFile { .. }
        | ServerMessage::GraphicsTransmissionRetired { .. }
        | ServerMessage::ClientShellSnapshot
        | ServerMessage::PaneSurface
        | ServerMessage::SemanticNotification
        | ServerMessage::ClientShellError { .. }
        | ServerMessage::DirectTerminalKeyboardProtocol { .. }
        | ServerMessage::ClientShellKeyboardReportAll { .. }
        | ServerMessage::ClientShellEndpointResponseChunk { .. }
        | ServerMessage::PaneSurfacePatch
        | ServerMessage::EndpointControl { .. } => MuxServerMsg::Other,
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::multiplexer::herdr::registry::{HerdrPaneRegistry, HerdrTabRegistry};
    use crate::multiplexer::herdr::wire::{NotifyKind, TerminalFrame};
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::AtomicUsize;

    // ── Release-then-reconnect test harness ───────────────────────────────────

    /// A `HerdrControl` over a nonexistent JSON-API socket.
    ///
    /// The layout tests want the query to fail fast — and this doubles as coverage
    /// for the reconnect fallback: `reattach` re-queries the protocol over this
    /// socket, so with it unreachable the reconnect must still succeed using the
    /// version negotiated on the original attach.
    fn test_control() -> Arc<HerdrControl> {
        Arc::new(HerdrControl::new(
            PathBuf::from("/nonexistent/herdr.sock"),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ))
    }

    /// Build a `HerdrMuxSender` over `write` with a throwaway swap channel, for the
    /// sender-in-isolation tests that never exercise a reconnect.
    fn dummy_sender(write: UnixStream) -> HerdrMuxSender {
        let (swap_tx, _swap_rx) = mpsc::channel();
        HerdrMuxSender {
            write: Arc::new(Mutex::new(write)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-1".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending: Arc::new(AtomicBool::new(false)),
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: PathBuf::from("/nonexistent/herdr.sock"),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        }
    }

    /// A process-unique wire socket path under the temp dir (Unix socket paths are
    /// length-limited, so keep the prefix short).
    fn unique_socket_path(tag: &str) -> PathBuf {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "mxr_hr_{tag}_{}_{nanos}_{n}.sock",
            std::process::id()
        ))
    }

    /// Length-prefix + bincode-encode a [`ServerMessage`] as a wire frame.
    fn frame_server_message(msg: &ServerMessage) -> Vec<u8> {
        let payload = bincode::serde::encode_to_vec(msg, bincode::config::standard()).unwrap();
        let mut framed = Vec::with_capacity(4 + payload.len());
        framed.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        framed.extend_from_slice(&payload);
        framed
    }

    /// Read + decode one [`ClientMessage`] frame from `reader` (test server side).
    fn read_client_message<R: Read>(reader: &mut R) -> ClientMessage {
        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf).unwrap();
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut payload = vec![0u8; len];
        reader.read_exact(&mut payload).unwrap();
        bincode::serde::decode_from_slice::<ClientMessage, _>(&payload, bincode::config::standard())
            .unwrap()
            .0
    }

    /// Fake herdr server side of one attach handshake: read `TerminalHello`, reply
    /// `Welcome{echoed version, TerminalAnsi, no error}`, read `AttachTerminal`.
    /// Returns both.
    ///
    /// The version is echoed back from the client's `TerminalHello` exactly as a real
    /// herdr does — it accepts only a client whose version equals its own, so an echo
    /// is the faithful stand-in and keeps these fixtures free of any pinned constant.
    fn serve_handshake(stream: &mut UnixStream) -> (ClientMessage, ClientMessage) {
        let hello = read_client_message(stream);
        let hello_version = match &hello {
            ClientMessage::TerminalHello { version, .. } => *version,
            other => panic!("expected TerminalHello first, got {other:?}"),
        };
        stream
            .write_all(&frame_server_message(&ServerMessage::Welcome {
                version: hello_version,
                encoding: RenderEncoding::TerminalAnsi,
                error: None,
            }))
            .unwrap();
        stream.flush().unwrap();
        let attach = read_client_message(stream);
        (hello, attach)
    }

    /// A full-repaint `Terminal` frame carrying `seq`.
    fn term_frame(seq: u64) -> ServerMessage {
        ServerMessage::Terminal(TerminalFrame {
            seq,
            width: 80,
            height: 24,
            full: true,
            bytes: b"x".to_vec(),
        })
    }

    // ── ServerMessage → MuxServerMsg mapping ──────────────────────────────────

    #[test]
    fn terminal_frame_maps_to_render_bytes_verbatim() {
        let bytes = b"\x1b[2J\x1b[1;1Hhello".to_vec();
        let msg = map_server_message(ServerMessage::Terminal(TerminalFrame {
            seq: 1,
            width: 80,
            height: 24,
            full: true,
            bytes: bytes.clone(),
        }));
        match msg {
            MuxServerMsg::Render(out) => assert_eq!(out, bytes),
            other => panic!("expected Render, got {other:?}"),
        }
    }

    #[test]
    fn incremental_terminal_frame_also_maps_to_render() {
        // full=false (incremental diff) is forwarded identically to full=true.
        let msg = map_server_message(ServerMessage::Terminal(TerminalFrame {
            seq: 2,
            width: 80,
            height: 24,
            full: false,
            bytes: b"\x1b[5;1Hx".to_vec(),
        }));
        assert!(matches!(msg, MuxServerMsg::Render(_)));
    }

    #[test]
    fn server_shutdown_maps_to_exit_event_with_reason() {
        let msg = map_server_message(ServerMessage::ServerShutdown {
            reason: Some("going down".into()),
        });
        match msg {
            MuxServerMsg::Event(MuxEvent::Exit { reason }) => assert_eq!(reason, "going down"),
            other => panic!("expected Exit event, got {other:?}"),
        }
    }

    #[test]
    fn server_shutdown_without_reason_defaults_to_empty() {
        let msg = map_server_message(ServerMessage::ServerShutdown { reason: None });
        match msg {
            MuxServerMsg::Event(MuxEvent::Exit { reason }) => assert!(reason.is_empty()),
            other => panic!("expected Exit event, got {other:?}"),
        }
    }

    /// Every decoded variant muxrd does not act on must drain to `Other` — never
    /// end the relay. The list is deliberately exhaustive over protocol 22's
    /// non-render, non-shutdown variants, including the ones herdr 0.9.0 added
    /// (`TerminalBell`, `DirectTerminalKeyboardProtocol`, the endpoint lane) and the
    /// payload-free placeholders `wire` keeps only to hold their tags.
    #[test]
    fn drained_variants_map_to_other() {
        for msg in [
            ServerMessage::Welcome {
                version: HERDR_MIN_PROTOCOL,
                encoding: RenderEncoding::TerminalAnsi,
                error: None,
            },
            ServerMessage::Graphics { bytes: vec![] },
            ServerMessage::Notify {
                kind: NotifyKind::Toast,
                message: "hi".into(),
                body: None,
            },
            ServerMessage::Clipboard { data: "x".into() },
            ServerMessage::WindowTitle {
                title: Some("t".into()),
            },
            ServerMessage::ReloadSoundConfig,
            ServerMessage::MouseCapture {
                enabled: true,
                sgr_pixels: true,
            },
            ServerMessage::TerminalBell { count: 3 },
            ServerMessage::GraphicsFile {
                path: "/tmp/x.rgba".into(),
                expected_len: 0,
                image_id: 1,
                transfer_id: 2,
                leading: vec![],
                control: String::new(),
                surface_asset: None,
            },
            ServerMessage::GraphicsTransmissionRetired {
                transfer_id: 2,
                image_id: 1,
            },
            ServerMessage::ClientShellSnapshot,
            ServerMessage::PaneSurface,
            ServerMessage::SemanticNotification,
            ServerMessage::ClientShellError {
                message: "nope".into(),
            },
            ServerMessage::DirectTerminalKeyboardProtocol {
                flags: 1,
                modify_other_keys_level: 2,
            },
            ServerMessage::ClientShellKeyboardReportAll { enabled: true },
            ServerMessage::ClientShellEndpointResponseChunk {
                boot_id: "b".into(),
                request_id: "r".into(),
                final_chunk: true,
                data: vec![],
            },
            ServerMessage::PaneSurfacePatch,
            ServerMessage::EndpointControl {
                kind: "k".into(),
                data: "d".into(),
            },
        ] {
            assert!(
                matches!(map_server_message(msg.clone()), MuxServerMsg::Other),
                "{msg:?} should map to Other"
            );
        }
    }

    // ── recv_from: EOF and framed-message paths ───────────────────────────────

    #[test]
    fn recv_from_empty_stream_returns_none() {
        // A clean EOF (no bytes) ends the relay gracefully.
        let mut empty: &[u8] = &[];
        assert!(recv_from(&mut empty).is_none());
    }

    #[test]
    fn recv_from_truncated_length_prefix_returns_none() {
        // Partial frame (EOF mid length-prefix) → UnexpectedEof → None.
        let mut partial: &[u8] = &[0x01, 0x02];
        assert!(recv_from(&mut partial).is_none());
    }

    #[test]
    fn recv_from_framed_shutdown_maps_to_exit() {
        let payload = bincode::serde::encode_to_vec(
            &ServerMessage::ServerShutdown {
                reason: Some("bye".into()),
            },
            bincode::config::standard(),
        )
        .unwrap();
        let mut framed = Vec::new();
        framed.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        framed.extend_from_slice(&payload);

        let mut cursor: &[u8] = &framed;
        match recv_from(&mut cursor) {
            Some(MuxServerMsg::Event(MuxEvent::Exit { reason })) => assert_eq!(reason, "bye"),
            other => panic!("expected Exit event, got {other:?}"),
        }
    }

    /// A frame `wire` skips — a tag from a newer herdr, or one of the client-owned
    /// shell payloads muxrd does not mirror — must drain to `Other` and leave the
    /// stream aligned for the next frame. Returning `None` here would end the
    /// AttachTerminal stream, which is exactly how an upstream addition becomes a
    /// dead terminal.
    #[test]
    fn recv_from_skipped_frame_drains_without_ending_the_relay() {
        // Tag 13 is `PaneSurface`, declared by herdr 0.9.0 but not mirrored; 99 is
        // a variant only a future herdr could send. Neither may end the relay.
        let mut stream = Vec::new();
        for tag in [13u8, 99u8] {
            let payload = [&[tag][..], &[0xFF; 6][..]].concat();
            stream.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            stream.extend_from_slice(&payload);
        }
        let render = bincode::serde::encode_to_vec(term_frame(7), bincode::config::standard())
            .expect("encode terminal frame");
        stream.extend_from_slice(&(render.len() as u32).to_le_bytes());
        stream.extend_from_slice(&render);

        let mut cursor: &[u8] = &stream;
        assert!(
            matches!(recv_from(&mut cursor), Some(MuxServerMsg::Other)),
            "an unmirrored herdr 0.9.0 tag must drain, not end the relay"
        );
        assert!(
            matches!(recv_from(&mut cursor), Some(MuxServerMsg::Other)),
            "a future herdr's tag must drain, not end the relay"
        );
        assert!(
            matches!(recv_from(&mut cursor), Some(MuxServerMsg::Render(_))),
            "the frame after two skipped ones must still decode — the stream stays aligned"
        );
    }

    // ── assert_welcome: error-driven, NOT version-gated ───────────────────────

    #[test]
    fn assert_welcome_accepts_no_error() {
        assert!(
            assert_welcome(&ServerMessage::Welcome {
                version: HERDR_MIN_PROTOCOL,
                encoding: RenderEncoding::TerminalAnsi,
                error: None,
            })
            .is_ok()
        );
    }

    /// The regression that broke muxrd on herdr 0.7.2+: a client-side equality check
    /// on the protocol version. muxrd now echoes the version the server itself
    /// reported, so *any* version in a clean `Welcome` must be accepted — including
    /// ones newer than anything muxrd has been tested against. herdr performs the
    /// authoritative check and signals rejection via `error`.
    #[test]
    fn assert_welcome_accepts_any_version_when_server_reports_no_error() {
        for version in [13, HERDR_MIN_PROTOCOL, 16, HERDR_MAX_TESTED_PROTOCOL, 99] {
            assert!(
                assert_welcome(&ServerMessage::Welcome {
                    version,
                    encoding: RenderEncoding::TerminalAnsi,
                    error: None,
                })
                .is_ok(),
                "version {version} must not be rejected client-side"
            );
        }
    }

    #[test]
    fn assert_welcome_rejects_handshake_error() {
        assert!(
            assert_welcome(&ServerMessage::Welcome {
                version: HERDR_MIN_PROTOCOL,
                encoding: RenderEncoding::TerminalAnsi,
                error: Some("no such terminal".into()),
            })
            .is_err()
        );
    }

    #[test]
    fn assert_welcome_rejects_non_welcome_first_message() {
        assert!(assert_welcome(&ServerMessage::ReloadSoundConfig).is_err());
    }

    // ── query_layout_result is the bounded override (returns Some) ─────────────

    #[test]
    fn query_layout_result_returns_some_and_is_bounded() {
        // Construct a sender over a socketpair (no live herdr). query_layout_result
        // must return Some (the override, not the None default) and must RETURN
        // (bounded) — here it returns Some(Err) because the JSON-API socket path
        // does not exist, proving it neither hangs nor falls through to None.
        let (a, _b) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(a);
        let result = sender.query_layout_result();
        assert!(
            result.is_some(),
            "herdr sender must override query_layout_result with Some(...)"
        );
        // It returned (did not hang): the inner Result is an Err (no socket).
        assert!(result.unwrap().is_err());
    }

    #[test]
    fn default_query_layout_in_band_is_noop() {
        let (a, _b) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(a);
        assert!(sender.query_layout().is_ok());
    }

    // ── pick_tab_pane: tab-scoped pane resolution ─────────────────────────────

    /// Construct a minimal [`PaneInfo`] fixture, mirroring the control.rs test helpers.
    fn make_pane(
        pane_id: &str,
        terminal_id: &str,
        tab_id: &str,
        focused: bool,
    ) -> crate::multiplexer::herdr::api::PaneInfo {
        serde_json::from_value(serde_json::json!({
            "pane_id": pane_id,
            "terminal_id": terminal_id,
            "workspace_id": "ws-1",
            "tab_id": tab_id,
            "focused": focused,
            "agent_status": "idle",
            "state_labels": {},
            "revision": 1,
        }))
        .expect("PaneInfo fixture")
    }

    #[test]
    fn pick_tab_pane_returns_focused_pane_of_target_tab_not_other_tab() {
        // tab-A: one pane (not focused). tab-B: two panes (second is focused).
        // pick_tab_pane for "tab-B" must return tab-B's focused pane, never tab-A's.
        let reg = HerdrPaneRegistry::new();
        let panes = vec![
            make_pane("pane-a1", "term-a1", "tab-A", false),
            make_pane("pane-b1", "term-b1", "tab-B", false),
            make_pane("pane-b2", "term-b2", "tab-B", true), // focused
        ];

        let (_id, terminal_id) = pick_tab_pane(&panes, &reg, "ws-1", "tab-B").unwrap();
        assert_eq!(
            terminal_id, "term-b2",
            "focused pane in tab-B must win over the first pane in tab-B"
        );

        // ALL workspace panes must be registered (focus_pane lookups across tabs must resolve).
        assert_eq!(
            reg.terminal_id(reg.assign_or_get("pane-a1", "term-a1"))
                .as_deref(),
            Some("term-a1"),
            "tab-A pane must be registered even though it was not returned"
        );
        assert_eq!(
            reg.terminal_id(reg.assign_or_get("pane-b1", "term-b1"))
                .as_deref(),
            Some("term-b1"),
        );
        assert_eq!(
            reg.terminal_id(reg.assign_or_get("pane-b2", "term-b2"))
                .as_deref(),
            Some("term-b2"),
        );
    }

    #[test]
    fn pick_tab_pane_falls_back_to_first_when_none_focused() {
        // tab-B has two panes, neither focused; must return the first one.
        let reg = HerdrPaneRegistry::new();
        let panes = vec![
            make_pane("pane-a1", "term-a1", "tab-A", false),
            make_pane("pane-b1", "term-b1", "tab-B", false), // first in tab-B
            make_pane("pane-b2", "term-b2", "tab-B", false),
        ];

        let (_id, terminal_id) = pick_tab_pane(&panes, &reg, "ws-1", "tab-B").unwrap();
        assert_eq!(
            terminal_id, "term-b1",
            "first pane in tab-B returned when no pane is focused"
        );
    }

    #[test]
    fn pick_tab_pane_errors_when_target_tab_has_no_panes() {
        // Panes exist but none belong to the requested tab.
        let reg = HerdrPaneRegistry::new();
        let panes = vec![make_pane("pane-a1", "term-a1", "tab-A", false)];

        let result = pick_tab_pane(&panes, &reg, "ws-1", "tab-X");
        assert!(result.is_err(), "must error when target tab has no panes");
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("tab-X"),
            "error message must name the missing tab, got: {msg}"
        );
    }

    // ── resume resolution: the four-rung fallback ladder ──────────────────────

    /// A two-tab workspace: tab-A holds one pane, tab-B two (the second focused).
    /// The workspace-wide focused-or-first pane is therefore `term-b2`.
    fn resume_panes() -> Vec<PaneInfo> {
        vec![
            make_pane("pane-a1", "term-a1", "tab-A", false),
            make_pane("pane-b1", "term-b1", "tab-B", false),
            make_pane("pane-b2", "term-b2", "tab-B", true), // focused (daemon-global)
        ]
    }

    /// Rung 1: a live pane hint **corroborated by its own tab hint** wins over the
    /// tab's focused-or-first pane AND the workspace's focused pane — this is the
    /// whole point of a resumable attach.
    #[test]
    fn resume_picks_the_exact_hinted_pane_when_the_tab_corroborates() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-b1"),
            Some("tab-B"), // pane-b1 really is in tab-B → corroborated
        )
        .unwrap();

        assert_eq!(
            target.terminal_id, "term-b1",
            "a corroborated pane hint must beat the tab's focused pane (term-b2) \
             AND the daemon-global focus"
        );
        assert_eq!(
            target.tab_id,
            tab_reg.assign_or_get("tab-B"),
            "the reported tab id must be the hinted pane's OWN tab"
        );
        assert_eq!(target.pane_id, pane_reg.assign_or_get("pane-b1", "term-b1"));
        assert_eq!(target.workspace_id, "ws-1");
    }

    /// Defect B: a pane hint that resolves to a pane in a DIFFERENT tab than the
    /// tab hint is not corroborated — the two ids disagree, so the pane id is
    /// treated as stale and the ladder falls to rung 2 (the tab hint). This is the
    /// cross-restart aliasing case: a foreign pane id that happens to translate to
    /// a live pane cannot drag the attach off the hinted tab.
    #[test]
    fn uncorroborated_pane_hint_falls_to_the_tab_rung() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-a1"), // live, but in tab-A …
            Some("tab-B"),   // … while the client asked for tab-B
        )
        .unwrap();

        assert_eq!(
            target.terminal_id, "term-b2",
            "a pane hint contradicting the tab hint must fall to the tab's focused pane"
        );
        assert_eq!(target.tab_id, tab_reg.assign_or_get("tab-B"));
    }

    /// Defect B: a pane hint with NO tab hint is never honoured — there is nothing
    /// to corroborate it, so the ladder skips rung 1 (and rung 2, absent a tab
    /// hint) and lands on the workspace's focused-or-first pane.
    #[test]
    fn pane_only_hint_is_not_honoured() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-a1"),
            None,
        )
        .unwrap();

        assert_eq!(
            target.terminal_id, "term-b2",
            "an uncorroborated pane-only hint must fall through to today's behavior"
        );
        assert_eq!(target.tab_id, tab_reg.assign_or_get("tab-B"));
    }

    /// Rung 2: a stale pane hint (pane closed since the client last saw it) falls
    /// through to the tab hint, which resolves to that tab's focused pane.
    #[test]
    fn stale_pane_hint_falls_through_to_the_tab_hint() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-gone"),
            Some("tab-B"),
        )
        .unwrap();

        assert_eq!(
            target.terminal_id, "term-b2",
            "a closed pane must fall through to the tab hint's focused pane"
        );
        assert_eq!(target.tab_id, tab_reg.assign_or_get("tab-B"));
    }

    /// Rung 2, no focus: the tab hint resolves to the tab's FIRST pane when herdr
    /// reports none of its panes focused (same rule as `pick_tab_pane`).
    #[test]
    fn tab_hint_without_focus_falls_back_to_the_tabs_first_pane() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let panes = vec![
            make_pane("pane-a1", "term-a1", "tab-A", true), // focused, other tab
            make_pane("pane-b1", "term-b1", "tab-B", false),
            make_pane("pane-b2", "term-b2", "tab-B", false),
        ];
        let target =
            pick_resume_pane(&panes, &pane_reg, &tab_reg, "ws-1", None, Some("tab-B")).unwrap();
        assert_eq!(target.terminal_id, "term-b1");
    }

    /// Rung 3/4: both a stale pane hint AND a stale tab hint fall all the way
    /// through to the workspace's focused pane — the attach still happens.
    #[test]
    fn stale_tab_hint_falls_through_to_the_workspace_focused_pane() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-gone"),
            Some("tab-gone"),
        )
        .unwrap();

        assert_eq!(
            target.terminal_id, "term-b2",
            "a fully stale hint must land on the workspace's focused pane"
        );
    }

    /// Unset hints = unchanged behavior: identical to `resolve_focused_terminal`
    /// (focused pane, else the first listed). This is the backward-compatibility
    /// pin for every client that never sends the resume fields.
    #[test]
    fn no_resume_hints_pick_the_focused_pane_like_today() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let focused =
            pick_resume_pane(&resume_panes(), &pane_reg, &tab_reg, "ws-1", None, None).unwrap();
        assert_eq!(focused.terminal_id, "term-b2", "focused pane wins");

        // No pane focused at all → the first listed, exactly like today.
        let unfocused_panes = vec![
            make_pane("pane-a1", "term-a1", "tab-A", false),
            make_pane("pane-b1", "term-b1", "tab-B", false),
        ];
        let first =
            pick_resume_pane(&unfocused_panes, &pane_reg, &tab_reg, "ws-1", None, None).unwrap();
        assert_eq!(first.terminal_id, "term-a1", "first listed pane wins");
    }

    /// An arbitrary garbage hint still attaches (acceptance criterion 2): unknown
    /// ids on every axis degrade to the current behavior instead of erroring.
    #[test]
    fn garbage_hints_never_fail_the_attach() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("../../etc/passwd"),
            Some("💥 not a tab"),
        )
        .expect("a garbage hint must never fail the attach");
        assert_eq!(target.terminal_id, "term-b2");
    }

    /// The resolution keeps `resolve_focused_terminal`'s registration contract:
    /// EVERY workspace pane is registered (so a later `focus_pane(u32)` resolves
    /// for panes on other tabs), and the reported ids are the registry ids
    /// GetLayout emits.
    #[test]
    fn resume_registers_every_pane_and_reports_registry_ids() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let target = pick_resume_pane(
            &resume_panes(),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("pane-b1"),
            Some("tab-B"),
        )
        .unwrap();

        for (pane, terminal) in [
            ("pane-a1", "term-a1"),
            ("pane-b1", "term-b1"),
            ("pane-b2", "term-b2"),
        ] {
            let id = pane_reg
                .id_for_herdr_pane(pane)
                .unwrap_or_else(|| panic!("{pane} must be registered"));
            assert_eq!(pane_reg.terminal_id(id).as_deref(), Some(terminal));
        }
        assert_eq!(
            pane_reg.terminal_id(target.pane_id).as_deref(),
            Some("term-b1"),
            "the reported pane id must round-trip to the attached terminal"
        );
        assert_eq!(
            tab_reg.herdr_tab_id(target.tab_id).as_deref(),
            Some("tab-B")
        );
    }

    /// A workspace with no panes is the ONLY failure of the pure picker — the
    /// caller uses it to fall back to the default workspace (rung 4).
    #[test]
    fn pick_resume_pane_errors_when_the_workspace_has_no_panes() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let err = pick_resume_pane(&[], &pane_reg, &tab_reg, "ws-empty", None, None)
            .expect_err("an empty workspace has nothing to attach");
        assert!(
            err.to_string().contains("ws-empty"),
            "error must name the workspace, got: {err}"
        );
    }

    // ── hint_ids: numeric hints are translated BEFORE registration ────────────

    #[test]
    fn hint_ids_translate_registered_numeric_hints() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let pane_id = pane_reg.assign_or_get("pane-b2", "term-b2");
        let tab_id = tab_reg.assign_or_get("tab-B");

        let (hint_pane, hint_tab) = hint_ids(
            &pane_reg,
            &tab_reg,
            &ResumeTarget {
                space_id: None,
                tab_id: Some(tab_id),
                pane_id: Some(pane_id),
            },
        );
        assert_eq!(hint_pane.as_deref(), Some("pane-b2"));
        assert_eq!(hint_tab.as_deref(), Some("tab-B"));
    }

    /// A numeric hint this process has never assigned resolves to `None` and falls
    /// through, and the read-only lookup must not mint an id on the way past.
    /// (This is only half the story — an id this process HAS assigned, to some
    /// other entity, translates fine; [`pick_resume_pane`]'s tab corroboration is
    /// what bounds that case. See [`hint_ids`].)
    #[test]
    fn hint_ids_drop_unknown_numeric_hints() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let (hint_pane, hint_tab) = hint_ids(
            &pane_reg,
            &tab_reg,
            &ResumeTarget {
                space_id: Some("ws-1".into()),
                tab_id: Some(999),
                pane_id: Some(999),
            },
        );
        assert!(hint_pane.is_none() && hint_tab.is_none());
        // A read-only lookup must not have assigned anything either.
        assert!(pane_reg.herdr_pane_id(1).is_none());
    }

    // ── resumed_view_for: only a real hint reports a resumed view ─────────────

    fn sample_target() -> AttachTarget {
        AttachTarget {
            workspace_id: "ws-2".into(),
            tab_id: 7,
            pane_id: 21,
            terminal_id: "term-c1".into(),
        }
    }

    /// An empty [`ResumeTarget`] reports NO resumed view, so the relay keeps its
    /// usual view-state init and the attach is byte-identical to the pre-resume
    /// behavior. This is what a read-only attach relies on: `relay::mod`'s gate
    /// hands the backend an empty target, and the difference stops here.
    #[test]
    fn empty_resume_target_reports_no_resumed_view() {
        assert!(resumed_view_for(&ResumeTarget::default(), &sample_target()).is_none());
    }

    /// A hinted attach reports the view it actually landed on (the RESOLVED ids,
    /// not the hinted ones) so the relay seeds a truthful B-FOCUS override.
    #[test]
    fn hinted_resume_target_reports_the_resolved_view() {
        let view = resumed_view_for(
            &ResumeTarget {
                space_id: Some("ws-2".into()),
                tab_id: Some(1),
                pane_id: Some(2),
            },
            &sample_target(),
        )
        .expect("a non-empty hint must report the resolved view");
        assert_eq!(view.space_id, "ws-2");
        assert_eq!(view.tab_id, 7);
        assert_eq!(view.pane, PaneRef::terminal(21));
    }

    // ── resolve_attach_target_with: the space rung + its fallback ─────────────

    /// Fixture lister: two workspaces, everything else unknown (herdr errors on a
    /// workspace id it does not have).
    fn fixture_lister(
        queried: &std::cell::RefCell<Vec<String>>,
    ) -> impl Fn(&str) -> Result<Vec<PaneInfo>> {
        move |workspace_id: &str| {
            queried.borrow_mut().push(workspace_id.to_string());
            match workspace_id {
                "ws-1" => Ok(resume_panes()),
                "ws-2" => Ok(vec![
                    make_pane("pane-c1", "term-c1", "tab-C", false),
                    make_pane("pane-c2", "term-c2", "tab-C", true), // focused in ws-2
                ]),
                other => Err(anyhow!("herdr: no workspace '{other}'")),
            }
        }
    }

    /// Rung 3: a live space hint resolves inside THAT workspace (not the default),
    /// and the resolved workspace is what the relay will render.
    #[test]
    fn space_hint_resolves_inside_the_hinted_workspace() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("ws-2"),
            None,
            None,
        )
        .unwrap();

        assert_eq!(target.workspace_id, "ws-2");
        assert_eq!(target.terminal_id, "term-c2");
        assert_eq!(queried.borrow().as_slice(), ["ws-2"]);
    }

    /// Rungs 1-2 are evaluated INSIDE the hinted space, not the default one.
    #[test]
    fn pane_hint_resolves_within_the_hinted_space() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("ws-2"),
            Some("pane-c1"),
            Some("tab-C"), // corroborates the pane hint (rung 1)
        )
        .unwrap();
        assert_eq!(target.workspace_id, "ws-2");
        assert_eq!(target.terminal_id, "term-c1");
    }

    /// Rung 4: a stale space hint (workspace closed) falls back to the default
    /// workspace's focused pane — today's behavior — instead of failing.
    #[test]
    fn stale_space_hint_falls_back_to_the_default_workspace() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("ws-vanished"),
            None,
            None,
        )
        .expect("a stale space hint must never fail the attach");

        assert_eq!(target.workspace_id, "ws-1");
        assert_eq!(target.terminal_id, "term-b2");
        assert_eq!(
            queried.borrow().as_slice(),
            ["ws-vanished", "ws-1"],
            "the hinted space is tried first, then the default workspace"
        );
    }

    /// A stale space hint does not disarm the other rungs: the (corroborated) pane
    /// hint is still honoured in the workspace we fell back to.
    #[test]
    fn stale_space_hint_still_honours_the_pane_hint_in_the_fallback() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("ws-vanished"),
            Some("pane-a1"),
            Some("tab-A"),
        )
        .unwrap();
        assert_eq!(target.workspace_id, "ws-1");
        assert_eq!(target.terminal_id, "term-a1");
    }

    /// A space hint naming the workspace we would use anyway costs ONE query, not
    /// two (the ladder skips the redundant hinted-space attempt).
    #[test]
    fn space_hint_equal_to_the_default_queries_once() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            Some("ws-1"),
            None,
            None,
        )
        .unwrap();
        assert_eq!(target.workspace_id, "ws-1");
        assert_eq!(queried.borrow().as_slice(), ["ws-1"]);
    }

    /// A hint-less attach queries only the default workspace and lands on its
    /// focused pane — the pre-resume behavior, unchanged.
    #[test]
    fn no_hints_query_only_the_default_workspace() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let target = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-1",
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(target.workspace_id, "ws-1");
        assert_eq!(target.terminal_id, "term-b2");
        assert_eq!(queried.borrow().as_slice(), ["ws-1"]);
    }

    /// The only hard failure left: herdr cannot list the DEFAULT workspace's panes
    /// (a dead daemon / vanished workspace) — the attach must still surface that.
    #[test]
    fn unusable_default_workspace_is_the_only_hard_failure() {
        let (pane_reg, tab_reg) = (HerdrPaneRegistry::new(), HerdrTabRegistry::new());
        let queried = std::cell::RefCell::new(Vec::new());
        let err = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-dead",
            Some("ws-2"),
            None,
            None,
        );
        // The hinted space resolved, so this variant must SUCCEED …
        assert!(err.is_ok(), "a live space hint rescues a dead default");

        let queried = std::cell::RefCell::new(Vec::new());
        let err = resolve_attach_target_with(
            fixture_lister(&queried),
            &pane_reg,
            &tab_reg,
            "ws-dead",
            None,
            None,
            None,
        );
        assert!(
            err.is_err(),
            "with no usable workspace at all the attach must fail loudly"
        );
    }

    // ── reattach: release-then-reconnect (one terminal per connection) ─────────

    /// Happy path: `reattach` `Detach`es the old connection, opens a fresh one for
    /// the new terminal, and the reconnect's `TerminalHello` carries the sender's LATEST
    /// dimensions (changed via `send_resize` before the switch).
    #[test]
    fn reattach_releases_old_then_reconnects_with_latest_dims() {
        let sock = unique_socket_path("happy");
        let listener = UnixListener::bind(&sock).unwrap();

        // Fake herdr server: conn1 (attach A → Resize → Detach), then conn2 (attach B).
        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            let (_hello1, attach1) = serve_handshake(&mut c1);
            let resize = read_client_message(&mut c1);
            let detach = read_client_message(&mut c1);

            let (mut c2, _) = listener.accept().unwrap();
            let (hello2, attach2) = serve_handshake(&mut c2);
            // Keep the server ends open: dropping one while the client is still
            // in `split_wire` makes its setsockopt fail (EINVAL on macOS).
            (attach1, resize, detach, hello2, attach2, c1, c2)
        });

        // Establish conn1 as the sender's current connection.
        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Control,
        )
        .unwrap();
        let (_read1, write1) = split_wire(conn1).unwrap();

        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending,
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };

        // Change client dimensions, then switch to terminal B.
        sender.send_resize(50, 200).unwrap();
        sender.reattach("term-B".into()).unwrap();

        // The reader was handed conn2's read half; the attach target advanced.
        assert!(
            matches!(swap_rx.try_recv(), Ok(Some(_))),
            "reader must receive the swapped-in read half"
        );
        assert_eq!(sender.current_terminal_id, "term-B");

        let (attach1, resize, detach, hello2, attach2, _c1, _c2) = server.join().unwrap();
        assert!(
            matches!(attach1, ClientMessage::AttachTerminal { ref terminal_id, takeover: true } if terminal_id == "term-A"),
            "conn1 must have attached term-A, got {attach1:?}"
        );
        assert!(
            matches!(
                resize,
                ClientMessage::Resize {
                    rows: 50,
                    cols: 200,
                    ..
                }
            ),
            "conn1 must carry the resize, got {resize:?}"
        );
        assert!(
            matches!(detach, ClientMessage::Detach),
            "conn1 must receive Detach before the reconnect, got {detach:?}"
        );
        match hello2 {
            ClientMessage::TerminalHello {
                rows,
                cols,
                cell_width_px,
                cell_height_px,
                pixel_mouse,
                ..
            } => {
                assert_eq!(
                    (rows, cols),
                    (50, 200),
                    "reconnect TerminalHello must carry the latest client dimensions"
                );
                // The direct-attach mode herdr 0.9.0 dropped `launch_mode` for is
                // implied by TerminalHello + AttachTerminal; what remains to pin is
                // that muxrd still advertises no pixel geometry.
                assert_eq!((cell_width_px, cell_height_px), (0, 0));
                assert!(
                    !pixel_mouse,
                    "muxrd must not claim SGR pixel-mouse geometry"
                );
            }
            other => panic!("expected TerminalHello on conn2, got {other:?}"),
        }
        assert!(
            matches!(attach2, ClientMessage::AttachTerminal { ref terminal_id, takeover: true } if terminal_id == "term-B"),
            "conn2 must attach term-B with takeover, got {attach2:?}"
        );

        let _ = std::fs::remove_file(&sock);
    }

    /// Live-herdr regression: herdr does NOT close a Detached client's socket
    /// (its own CLI clients close their side), so the sender's post-Detach
    /// `shutdown` is what unblocks the reader. A reader blocked on conn1 must
    /// still adopt conn2 and deliver its frame even though the SERVER never
    /// closes conn1 (verified live: without the shutdown, pane sizes restored
    /// but frames froze after the first switch).
    #[test]
    fn reattach_unblocks_reader_when_server_keeps_old_socket_open() {
        let sock = unique_socket_path("keepopen");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c1);
            let (mut c2, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c2);
            c2.write_all(&frame_server_message(&term_frame(2))).unwrap();
            c2.flush().unwrap();
            // Keep BOTH server ends open until the test ends — herdr's behavior.
            (c1, c2)
        });

        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Control,
        )
        .unwrap();
        let (read1, write1) = split_wire(conn1).unwrap();

        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::clone(&swap_pending),
        };
        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending,
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };

        // Reader blocked on conn1 in a background thread, as in the real relay.
        let reader = std::thread::spawn(move || receiver.recv());

        sender.reattach("term-B".into()).unwrap();

        let msg = reader.join().unwrap();
        assert!(
            matches!(msg, Some(MuxServerMsg::Render(_))),
            "reader must adopt conn2 and return its frame, got {msg:?}"
        );

        let _ = server.join();
        let _ = std::fs::remove_file(&sock);
    }

    /// Reader continuity: a frame arrives on conn1, then conn1 closes AFTER the
    /// swap is armed and the new read half is delivered — `recv` returns conn2's
    /// frame next, with no `None` in between.
    #[test]
    fn recv_adopts_swapped_connection_without_none() {
        let (recv_read, mut srv1) = UnixStream::pair().unwrap();
        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: recv_read,
            swap_rx,
            swap_pending: Arc::clone(&swap_pending),
        };

        // Frame 1 on conn1.
        srv1.write_all(&frame_server_message(&term_frame(1)))
            .unwrap();
        srv1.flush().unwrap();
        assert!(matches!(receiver.recv(), Some(MuxServerMsg::Render(_))));

        // Arm the swap, hand over conn2's read half, queue frame 2 on conn2, then
        // close conn1 → the reader's next recv sees EOF and adopts conn2.
        let (recv_read2, mut srv2) = UnixStream::pair().unwrap();
        swap_pending.store(true, Ordering::SeqCst);
        swap_tx.send(Some(recv_read2)).unwrap();
        srv2.write_all(&frame_server_message(&term_frame(2)))
            .unwrap();
        srv2.flush().unwrap();
        drop(srv1);

        assert!(
            matches!(receiver.recv(), Some(MuxServerMsg::Render(_))),
            "recv must adopt the swapped-in connection and return its frame (no None)"
        );
    }

    /// A genuine disconnect (no swap pending) returns `None` immediately — it must
    /// NOT block on the swap grace (client-side auto-reattach must not regress).
    #[test]
    fn recv_genuine_disconnect_returns_none_immediately() {
        let (recv_read, srv) = UnixStream::pair().unwrap();
        // Keep the sender end of the channel alive so try_recv sees Empty (not
        // Disconnected) — this exercises the "no swap pending" fast path exactly.
        let (_swap_tx, swap_rx) = mpsc::channel::<Option<UnixStream>>();
        let mut receiver = HerdrMuxReceiver {
            read: recv_read,
            swap_rx,
            swap_pending: Arc::new(AtomicBool::new(false)),
        };

        drop(srv); // close → EOF, no swap in flight
        let start = std::time::Instant::now();
        assert!(receiver.recv().is_none());
        assert!(
            start.elapsed() < SWAP_GRACE / 2,
            "genuine disconnect must not wait out the swap grace"
        );
    }

    /// herdr's reply to a reattach's `Detach`: `ServerShutdown { "detached" }`
    /// on the old connection, then EOF.
    fn detached_reply(peer: &mut UnixStream) {
        peer.write_all(&frame_server_message(&ServerMessage::ServerShutdown {
            reason: Some("detached".into()),
        }))
        .unwrap();
        peer.flush().unwrap();
    }

    /// Live herdr 0.9.0 regression: herdr answers the `Detach` a reattach sends
    /// with `ServerShutdown { "detached" }` on the OLD connection when the reply
    /// beats our socket shutdown. Read mid-swap, that is the released
    /// connection's end — the reader must adopt the new connection, not surface
    /// an `Exit` that ends the relay (which dropped the reader, so the sender's
    /// hand-over failed with "relay reader gone"). Fails against the pre-fix
    /// receiver, which returned `Exit("detached")`.
    #[test]
    fn recv_adopts_the_swap_across_the_old_connections_detached_shutdown() {
        let (read1, mut peer1) = UnixStream::pair().unwrap();
        let (read2, mut peer2) = UnixStream::pair().unwrap();
        let swap_pending = Arc::new(AtomicBool::new(true));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::clone(&swap_pending),
        };

        detached_reply(&mut peer1);
        drop(peer1);
        peer2
            .write_all(&frame_server_message(&term_frame(2)))
            .unwrap();
        // The reconnect lands while the reader is already waiting on it.
        let deliver = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            swap_tx.send(Some(read2)).unwrap();
            swap_pending.store(false, Ordering::SeqCst);
            swap_tx
        });

        let msg = receiver.recv();
        assert!(
            matches!(msg, Some(MuxServerMsg::Render(_))),
            "a mid-swap ServerShutdown must be adopted as the old connection's end, got {msg:?}"
        );
        let _swap_tx = deliver.join().unwrap();
    }

    /// The same reply read LATE — the reconnect already finished (flag clear,
    /// new read half queued) while the reply sat in the old socket. Still the
    /// old connection's end: adopt the queued connection.
    #[test]
    fn recv_adopts_a_completed_swap_when_the_detached_reply_is_read_late() {
        let (read1, mut peer1) = UnixStream::pair().unwrap();
        let (read2, mut peer2) = UnixStream::pair().unwrap();
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::new(AtomicBool::new(false)),
        };

        detached_reply(&mut peer1);
        swap_tx.send(Some(read2)).unwrap();
        peer2
            .write_all(&frame_server_message(&term_frame(2)))
            .unwrap();

        let msg = receiver.recv();
        assert!(
            matches!(msg, Some(MuxServerMsg::Render(_))),
            "a ServerShutdown with a completed swap queued must adopt it, got {msg:?}"
        );
    }

    /// A `ServerShutdown` mid-swap whose reconnect then fails ends the stream,
    /// exactly as an EOF during that failed swap does.
    #[test]
    fn shutdown_during_a_failed_swap_ends_the_stream() {
        let (read1, mut peer1) = UnixStream::pair().unwrap();
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::new(AtomicBool::new(true)),
        };

        detached_reply(&mut peer1);
        swap_tx.send(None).unwrap();

        assert!(
            receiver.recv().is_none(),
            "a failed swap must end the stream"
        );
    }

    /// With no reattach involved, a `ServerShutdown` is genuine: it surfaces as
    /// `Exit` with its reason, immediately (no swap grace).
    #[test]
    fn shutdown_without_a_swap_still_surfaces_the_exit() {
        let (read1, mut peer1) = UnixStream::pair().unwrap();
        let (_swap_tx, swap_rx) = mpsc::channel::<Option<UnixStream>>();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::new(AtomicBool::new(false)),
        };

        detached_reply(&mut peer1);
        let start = std::time::Instant::now();
        let msg = receiver.recv();
        assert!(
            matches!(msg, Some(MuxServerMsg::Event(MuxEvent::Exit { ref reason })) if reason == "detached"),
            "a ServerShutdown outside a swap must surface as Exit, got {msg:?}"
        );
        assert!(
            start.elapsed() < SWAP_GRACE / 2,
            "a genuine shutdown must not wait out the swap grace"
        );
    }

    /// Failed reconnect: the wire socket does not exist, so **both**
    /// [`RECONNECT_ATTEMPTS`] connects fail fast, `reattach` returns `Err`, sends the
    /// `None` sentinel, and the reader at EOF ends the stream.
    #[test]
    fn reattach_failed_reconnect_errors_and_reader_ends() {
        let (client, server) = UnixStream::pair().unwrap();
        let read_half = client.try_clone().unwrap();
        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();

        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(client)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending: Arc::clone(&swap_pending),
            swap_tx,
            rows: 24,
            cols: 80,
            // Nonexistent socket → the reconnect connect fails.
            wire_socket: PathBuf::from("/nonexistent/mxr_hr_missing.sock"),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };
        let mut receiver = HerdrMuxReceiver {
            read: read_half,
            swap_rx,
            swap_pending,
        };

        assert!(
            sender.reattach("term-B".into()).is_err(),
            "reattach must fail when the wire socket is unreachable"
        );

        // The old connection was Detached; close it so the reader hits EOF, finds
        // the None sentinel, and ends the stream.
        drop(server);
        assert!(
            receiver.recv().is_none(),
            "reader must end the stream after a failed reconnect"
        );
    }

    /// Retry-succeeds (F1 fix): the FIRST reconnect attempt fails (server accepts
    /// then closes before `Welcome`), the SECOND is served normally → `reattach`
    /// returns `Ok`, the reader adopts the second connection and delivers its frame,
    /// so the stream survives a single transient failure. **Fails against the
    /// pre-fix single-attempt code** (`reattach` would `Err` and `.unwrap()` panics).
    #[test]
    fn reattach_retries_once_then_succeeds() {
        let sock = unique_socket_path("retry_ok");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            // Initial attach on conn1.
            let (mut c1, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c1);
            // First reconnect attempt: accept then close before Welcome → fails.
            let (c2, _) = listener.accept().unwrap();
            drop(c2);
            // Second reconnect attempt: serve normally and deliver a frame.
            let (mut c3, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c3);
            c3.write_all(&frame_server_message(&term_frame(2))).unwrap();
            c3.flush().unwrap();
            (c1, c3) // keep both server ends open
        });

        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Control,
        )
        .unwrap();
        let (read1, write1) = split_wire(conn1).unwrap();

        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::clone(&swap_pending),
        };
        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending,
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };

        // Reader blocked on conn1 in a background thread, as in the real relay.
        let reader = std::thread::spawn(move || receiver.recv());

        // First attempt fails, second succeeds → Ok, target advances.
        sender.reattach("term-B".into()).unwrap();
        assert_eq!(sender.current_terminal_id, "term-B");

        let msg = reader.join().unwrap();
        assert!(
            matches!(msg, Some(MuxServerMsg::Render(_))),
            "reader must adopt the second (successful) reconnect and return its frame, got {msg:?}"
        );

        let _ = server.join();
        let _ = std::fs::remove_file(&sock);
    }

    /// Retry-exhausted: BOTH reconnect attempts fail (server accepts then closes
    /// before `Welcome` each time) → `reattach` returns `Err`, the attach target is
    /// unchanged, and the reader (unblocked by the sender's post-Detach shutdown)
    /// ends the stream. Preserves the pre-fix teardown behavior once retries run out.
    #[test]
    fn reattach_retries_exhausted_ends_stream() {
        let sock = unique_socket_path("retry_fail");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            // Initial attach on conn1.
            let (mut c1, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c1);
            // Both reconnect attempts: accept then close before Welcome → all fail.
            let (a, _) = listener.accept().unwrap();
            drop(a);
            let (b, _) = listener.accept().unwrap();
            drop(b);
            c1 // keep the initial server end open; the sender's shutdown ends the reader
        });

        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Control,
        )
        .unwrap();
        let (read1, write1) = split_wire(conn1).unwrap();

        let swap_pending = Arc::new(AtomicBool::new(false));
        let (swap_tx, swap_rx) = mpsc::channel();
        let mut receiver = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::clone(&swap_pending),
        };
        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending,
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };

        let reader = std::thread::spawn(move || receiver.recv());

        assert!(
            sender.reattach("term-B".into()).is_err(),
            "reattach must fail after both reconnect attempts fail"
        );
        assert_eq!(
            sender.current_terminal_id, "term-A",
            "attach target must be unchanged after a fully-failed reattach"
        );

        assert!(
            reader.join().unwrap().is_none(),
            "reader must end the stream once the retries are exhausted"
        );

        let _ = server.join();
        let _ = std::fs::remove_file(&sock);
    }

    /// F2 fix (fails against the old `SWAP_GRACE`): the grace must cover the true
    /// worst-case reattach — `RECONNECT_ATTEMPTS × (3 × WIRE_TIMEOUT + CONNECT_SLACK)`.
    /// The pre-fix value `2 × WIRE_TIMEOUT + 1 = 7 s` was smaller than even a single
    /// slow-but-successful attempt (`3 × WIRE_TIMEOUT = 9 s`) and abandoned
    /// about-to-succeed swaps; both assertions below fail against that old constant.
    ///
    /// Because every handshake op is capped at `WIRE_TIMEOUT = 3 s`, a real >7 s
    /// single-attempt handshake cannot be staged without violating `WIRE_TIMEOUT`,
    /// so the constant's adequacy is asserted directly here (deterministic, instant)
    /// and the reader's grace-wait mechanism is exercised separately in
    /// [`adopt_swap_waits_out_a_slow_reconnect`] with a scaled grace.
    #[test]
    fn swap_grace_covers_reconnect_worst_case() {
        let worst_case_per_attempt = 3 * WIRE_TIMEOUT + CONNECT_SLACK;
        let worst_case = RECONNECT_ATTEMPTS as u32 * worst_case_per_attempt;
        assert!(
            SWAP_GRACE >= worst_case,
            "SWAP_GRACE ({SWAP_GRACE:?}) must cover the worst-case reattach ({worst_case:?})"
        );
        // Regression guard: the old 7 s grace could not even cover one slow attempt.
        assert!(
            SWAP_GRACE > 3 * WIRE_TIMEOUT,
            "SWAP_GRACE ({SWAP_GRACE:?}) must exceed a single slow attempt (3×WIRE_TIMEOUT)"
        );
    }

    /// The reader's bounded grace-wait actually blocks for a late-arriving
    /// reconnect **long enough that a regression to the OLD `SWAP_GRACE` formula
    /// (`2 × WIRE_TIMEOUT + 1`) would fail it**, not merely that the wait mechanism
    /// blocks at all: both the grace and the delivery delay are derived from the
    /// real constants and scaled down by [`GRACE_TEST_SCALE_DOWN`] to stay
    /// fast+deterministic (a real 21 s `SWAP_GRACE` wait would be far too slow for
    /// the suite). The delay is chosen to exceed the OLD formula at the same scale
    /// but fit comfortably inside the NEW one, so this test — unlike a version
    /// pinned to arbitrary literals — actually exercises the F2 magnitude fix.
    /// [`swap_grace_covers_reconnect_worst_case`] is the const-level companion
    /// guard (asserts the unscaled relationship directly).
    #[test]
    fn adopt_swap_waits_out_a_slow_reconnect() {
        const GRACE_TEST_SCALE_DOWN: u32 = 10;

        // Scaled-down NEW grace (from the real, derived SWAP_GRACE): ≈2.1 s.
        let scaled_grace = SWAP_GRACE / GRACE_TEST_SCALE_DOWN;
        // Scaled-down OLD (pre-fix) formula (`2 × WIRE_TIMEOUT + 1` = 7 s): ≈0.7 s.
        let old_formula_scaled =
            (2 * WIRE_TIMEOUT + Duration::from_secs(1)) / GRACE_TEST_SCALE_DOWN;
        // Just over the old bound, comfortably under the new one.
        let delay = old_formula_scaled + Duration::from_millis(50);
        assert!(
            delay > old_formula_scaled && delay < scaled_grace,
            "test setup: delay ({delay:?}) must exceed the scaled OLD grace \
             ({old_formula_scaled:?}) but fit inside the scaled NEW grace ({scaled_grace:?})"
        );

        let (recv_read, _srv1) = UnixStream::pair().unwrap();
        let swap_pending = Arc::new(AtomicBool::new(true));
        let (swap_tx, swap_rx) = mpsc::channel();
        let receiver = HerdrMuxReceiver {
            read: recv_read,
            swap_rx,
            swap_pending,
        };

        // Deliver the new read half after `delay` (kept alive via _srv2).
        let (recv_read2, _srv2) = UnixStream::pair().unwrap();
        let deliver = std::thread::spawn(move || {
            std::thread::sleep(delay);
            let _ = swap_tx.send(Some(recv_read2));
            _srv2 // keep the peer alive so the adopted read half stays valid
        });

        let start = std::time::Instant::now();
        let adopted = receiver.try_adopt_swap_within(scaled_grace);
        let waited = start.elapsed();

        assert!(
            adopted.is_some(),
            "reader must adopt a reconnect that lands within the scaled grace — a \
             regression to the old SWAP_GRACE formula would time out here (waited {waited:?})"
        );
        assert!(
            waited >= delay.saturating_sub(Duration::from_millis(30)),
            "reader must have waited for the slow reconnect, waited {waited:?}, delay {delay:?}"
        );
        assert!(
            waited < scaled_grace,
            "reader must not wait the full grace once the reconnect lands, waited {waited:?}"
        );

        let _srv2 = deliver.join().unwrap();
    }

    // ── Pane-exit detection ───────────────────────────────────────────────────

    struct ScriptedReceiver(std::collections::VecDeque<Option<MuxServerMsg>>);

    impl MuxReceiver for ScriptedReceiver {
        fn recv(&mut self) -> Option<MuxServerMsg> {
            self.0.pop_front().flatten()
        }
    }

    struct FixedProbe {
        state: PaneState,
        calls: Arc<AtomicUsize>,
    }

    impl PaneProbe for FixedProbe {
        fn attached_pane_state(&self) -> PaneState {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.state
        }
    }

    fn exit_msg(reason: &str) -> Option<MuxServerMsg> {
        Some(MuxServerMsg::Event(MuxEvent::Exit {
            reason: reason.into(),
        }))
    }

    fn exit_reason(msg: Option<MuxServerMsg>) -> Option<String> {
        match msg {
            Some(MuxServerMsg::Event(MuxEvent::Exit { reason })) => Some(reason),
            _ => None,
        }
    }

    fn exit_receiver(
        script: Vec<Option<MuxServerMsg>>,
        state: PaneState,
    ) -> (
        PaneExitReceiver<ScriptedReceiver, FixedProbe>,
        Arc<AtomicUsize>,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let rx = PaneExitReceiver::new(
            ScriptedReceiver(script.into()),
            FixedProbe {
                state,
                calls: Arc::clone(&calls),
            },
            Arc::default(),
        );
        (rx, calls)
    }

    #[test]
    fn shutdown_with_pane_absent_reports_pane_exited() {
        let (mut rx, _) = exit_receiver(vec![exit_msg("bye")], PaneState::Absent);
        assert_eq!(exit_reason(rx.recv()).as_deref(), Some(PANE_EXITED_REASON));
        assert!(rx.recv().is_none());
    }

    #[test]
    fn eof_with_pane_absent_reports_pane_exited() {
        let (mut rx, _) = exit_receiver(vec![None], PaneState::Absent);
        assert_eq!(exit_reason(rx.recv()).as_deref(), Some(PANE_EXITED_REASON));
        assert!(rx.recv().is_none());
    }

    #[test]
    fn shutdown_with_pane_present_keeps_the_original_reason() {
        let (mut rx, _) = exit_receiver(vec![exit_msg("going down")], PaneState::Present);
        assert_eq!(exit_reason(rx.recv()).as_deref(), Some("going down"));
    }

    #[test]
    fn eof_with_pane_present_ends_silently() {
        let (mut rx, _) = exit_receiver(vec![None], PaneState::Present);
        assert!(rx.recv().is_none());
    }

    #[test]
    fn unanswered_probe_keeps_todays_behaviour() {
        let (mut rx, _) = exit_receiver(vec![exit_msg("bye")], PaneState::Unknown);
        assert_eq!(exit_reason(rx.recv()).as_deref(), Some("bye"));
        let (mut rx, _) = exit_receiver(vec![None], PaneState::Unknown);
        assert!(rx.recv().is_none());
    }

    #[test]
    fn healthy_stream_never_probes() {
        let (mut rx, calls) = exit_receiver(
            vec![
                Some(MuxServerMsg::Render(b"x".to_vec())),
                Some(MuxServerMsg::Other),
            ],
            PaneState::Absent,
        );
        assert!(matches!(rx.recv(), Some(MuxServerMsg::Render(_))));
        assert!(matches!(rx.recv(), Some(MuxServerMsg::Other)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    /// An EOF caused by an in-flight swap is adopted by the inner receiver, so
    /// the probe never runs and the stream carries on over the new connection.
    #[test]
    fn in_flight_swap_eof_is_adopted_not_probed() {
        let (read1, peer1) = UnixStream::pair().unwrap();
        let (read2, mut peer2) = UnixStream::pair().unwrap();
        let swap_pending = Arc::new(AtomicBool::new(true));
        let (swap_tx, swap_rx) = mpsc::channel();
        swap_tx.send(Some(read2)).unwrap();
        drop(peer1); // EOF on the old connection
        let inner = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut rx = PaneExitReceiver::new(
            inner,
            FixedProbe {
                state: PaneState::Absent,
                calls: Arc::clone(&calls),
            },
            Arc::default(),
        );
        let payload = bincode::serde::encode_to_vec(
            &ServerMessage::TerminalBell { count: 1 },
            bincode::config::standard(),
        )
        .unwrap();
        peer2
            .write_all(&(payload.len() as u32).to_le_bytes())
            .unwrap();
        peer2.write_all(&payload).unwrap();
        assert!(matches!(rx.recv(), Some(MuxServerMsg::Other)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    /// The old connection's `ServerShutdown { "detached" }` during a swap never
    /// reaches the pane-exit layer either: no probe, no `Exit`, the stream
    /// carries on over the new connection.
    #[test]
    fn in_flight_swap_detached_shutdown_is_adopted_not_probed() {
        let (read1, mut peer1) = UnixStream::pair().unwrap();
        let (read2, mut peer2) = UnixStream::pair().unwrap();
        let (swap_tx, swap_rx) = mpsc::channel();
        swap_tx.send(Some(read2)).unwrap();
        detached_reply(&mut peer1);
        let inner = HerdrMuxReceiver {
            read: read1,
            swap_rx,
            swap_pending: Arc::new(AtomicBool::new(true)),
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut rx = PaneExitReceiver::new(
            inner,
            FixedProbe {
                state: PaneState::Present,
                calls: Arc::clone(&calls),
            },
            Arc::default(),
        );
        peer2
            .write_all(&frame_server_message(&term_frame(2)))
            .unwrap();
        assert!(matches!(rx.recv(), Some(MuxServerMsg::Render(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    // ── Attach mode: read-only observes, read-write owns ──────────────────────

    /// A read-only attach must open the terminal in herdr's **observe** mode, so
    /// the server itself refuses the writes rather than muxrd's inbound filter
    /// being the only thing between a viewer and someone else's terminal. The
    /// observer must also never displace the terminal's owner, which is what
    /// `AttachTerminal { takeover: true }` does.
    #[test]
    fn read_only_attach_opens_the_terminal_in_observe_mode() {
        let sock = unique_socket_path("observe");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            serve_handshake(&mut c1).1
        });

        let conn = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Observe,
        )
        .unwrap();

        let attach = server.join().unwrap();
        assert!(
            matches!(attach, ClientMessage::ObserveTerminal { ref target } if target == "term-A"),
            "a read-only attach must send ObserveTerminal for the target terminal, got {attach:?}"
        );

        drop(conn);
        let _ = std::fs::remove_file(&sock);
    }

    /// The paired positive: a read-write attach still claims ownership, takeover
    /// included. Without this the observe change could silently turn every attach
    /// into a viewer.
    #[test]
    fn read_write_attach_still_claims_ownership_with_takeover() {
        let sock = unique_socket_path("control");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            serve_handshake(&mut c1).1
        });

        let conn = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Control,
        )
        .unwrap();

        let attach = server.join().unwrap();
        assert!(
            matches!(
                attach,
                ClientMessage::AttachTerminal { ref terminal_id, takeover: true }
                    if terminal_id == "term-A"
            ),
            "a read-write attach must still send AttachTerminal with takeover, got {attach:?}"
        );

        drop(conn);
        let _ = std::fs::remove_file(&sock);
    }

    /// `for_read_only` is the single place the attach flag becomes a mode.
    #[test]
    fn attach_mode_follows_the_read_only_flag() {
        assert_eq!(AttachMode::for_read_only(true), AttachMode::Observe);
        assert_eq!(AttachMode::for_read_only(false), AttachMode::Control);
    }

    /// `attached_pane` names the pane of the terminal the connection is on, by
    /// the shared registry, so the relay can tell a pane stream which pane its
    /// attach shows after any re-point; an unregistered terminal is unknown.
    #[test]
    fn attached_pane_is_the_registry_pane_of_the_current_terminal() {
        let (write, _peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(write);
        assert_eq!(sender.attached_pane(), None, "term-1 is not registered yet");
        let reg = sender.control.pane_registry();
        let first = reg.assign_or_get("w1:p1", "term-1");
        let second = reg.assign_or_get("w1:p2", "term-2");
        assert_eq!(sender.attached_pane(), Some(PaneRef::terminal(first)));
        // A re-point moves `current_terminal_id`; the answer follows it.
        sender.current_terminal_id = "term-2".into();
        assert_eq!(sender.attached_pane(), Some(PaneRef::terminal(second)));
    }

    /// The regression that matters most: a read-only viewer navigating (focus,
    /// tab or space — all of which are a release-then-reconnect) must come back
    /// up as an OBSERVER. A mode carried only at attach time, or re-derived as
    /// the default, would promote the viewer to the new pane's owner on its
    /// first tab switch — the exact ownership seizure observe mode exists to stop.
    #[test]
    fn reattach_keeps_a_read_only_connection_in_observe_mode() {
        let sock = unique_socket_path("reobserve");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            let (_hello1, observe1) = serve_handshake(&mut c1);
            let detach = read_client_message(&mut c1);

            let (mut c2, _) = listener.accept().unwrap();
            let (_hello2, observe2) = serve_handshake(&mut c2);
            // Keep the server ends open: dropping one while the client is still
            // in `split_wire` makes its setsockopt fail (EINVAL on macOS).
            (observe1, detach, observe2, c2)
        });

        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Observe,
        )
        .unwrap();
        let (_read1, write1) = split_wire(conn1).unwrap();

        let (swap_tx, swap_rx) = mpsc::channel();
        let mut sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control: test_control(),
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending: Arc::new(AtomicBool::new(false)),
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Observe,
        };

        sender.reattach("term-B".into()).unwrap();
        assert!(
            matches!(swap_rx.try_recv(), Ok(Some(_))),
            "reader must receive the swapped-in read half"
        );

        let (observe1, detach, observe2, _c2) = server.join().unwrap();
        assert!(
            matches!(observe1, ClientMessage::ObserveTerminal { ref target } if target == "term-A"),
            "conn1 must have observed term-A, got {observe1:?}"
        );
        assert!(
            matches!(detach, ClientMessage::Detach),
            "conn1 must be released before the reconnect, got {detach:?}"
        );
        assert!(
            matches!(observe2, ClientMessage::ObserveTerminal { ref target } if target == "term-B"),
            "the re-point must OBSERVE term-B, never attach as its owner, got {observe2:?}"
        );

        let _ = std::fs::remove_file(&sock);
    }

    /// `box_clone` (the handle the relay's `ShutdownGuard` holds) must carry the
    /// mode too — a clone that reconnected as a writer would reintroduce the
    /// seizure through a second code path. Asserted behaviourally, through a real
    /// `focus_pane` on the clone: the registry resolves the target with no
    /// JSON-API call, so the fake herdr below sees the whole re-point.
    #[test]
    fn box_clone_keeps_reattaching_as_an_observer() {
        let sock = unique_socket_path("cloneobs");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            let (mut c1, _) = listener.accept().unwrap();
            let _ = serve_handshake(&mut c1);
            let detach = read_client_message(&mut c1);

            let (mut c2, _) = listener.accept().unwrap();
            let (_hello2, observe2) = serve_handshake(&mut c2);
            // Keep the server ends open: dropping one while the client is still
            // in `split_wire` makes its setsockopt fail (EINVAL on macOS).
            (detach, observe2, c2)
        });

        let conn1 = connect_and_attach(
            &sock,
            24,
            80,
            "term-A",
            HERDR_MAX_TESTED_PROTOCOL,
            AttachMode::Observe,
        )
        .unwrap();
        let (_read1, write1) = split_wire(conn1).unwrap();

        let control = test_control();
        let pane_id = control.pane_registry().assign_or_get("w1:p2", "term-B");

        let (swap_tx, swap_rx) = mpsc::channel();
        let sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(write1)),
            control,
            workspace_id: "ws-1".into(),
            current_terminal_id: "term-A".into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending: Arc::new(AtomicBool::new(false)),
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Observe,
        };

        let mut cloned = sender.box_clone();
        cloned
            .focus_pane(PaneRef::terminal(pane_id))
            .expect("focus_pane on the cloned handle failed");
        assert!(
            matches!(swap_rx.try_recv(), Ok(Some(_))),
            "reader must receive the swapped-in read half"
        );

        let (detach, observe2, _c2) = server.join().unwrap();
        assert!(
            matches!(detach, ClientMessage::Detach),
            "the clone must release the old connection first, got {detach:?}"
        );
        assert!(
            matches!(observe2, ClientMessage::ObserveTerminal { ref target } if target == "term-B"),
            "a cloned handle's re-point must stay in observe mode, got {observe2:?}"
        );

        let _ = std::fs::remove_file(&sock);
    }

    // ── Relay-routed creates (NewPane / NewTab / CreateSpace) ─────────────────
    //
    // Driven over a scripted fake herdr: a JSON-API socket that answers each
    // connection-per-request call from a `method → result` table and records
    // every request, plus a wire socket that serves the re-attach handshake.
    // The assertions pin what the bug was about: the create names THIS
    // connection's workspace (and, for a split, its attached pane — not herdr's
    // focused one), carries `focus: false`, and the stream follows the result.

    impl CreateOutcome {
        /// The view of a create the connection followed; panics otherwise.
        fn attached(self) -> CreatedView {
            match self {
                CreateOutcome::Attached(view) => view,
                other => panic!("expected the connection to follow the create, got {other:?}"),
            }
        }
    }

    /// Scripted fake herdr JSON-API: answers `n` sequential requests from the
    /// `method → "result":{…}` table (anything else gets `invalid_request`) and
    /// returns every request it saw, in order.
    fn fake_api(
        sock: &std::path::Path,
        n: usize,
        responses: Vec<(&'static str, String)>,
    ) -> std::thread::JoinHandle<Vec<serde_json::Value>> {
        use std::io::{BufRead, BufReader};
        let listener = UnixListener::bind(sock).expect("bind fake herdr API socket");
        std::thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..n {
                let Ok((conn, _)) = listener.accept() else {
                    break;
                };
                let mut line = String::new();
                if BufReader::new(&conn).read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let req: serde_json::Value =
                    serde_json::from_str(line.trim_end()).expect("request must be JSON");
                let method = req["method"].as_str().unwrap_or_default().to_string();
                let id = req["id"].as_str().unwrap_or("muxrd-0").to_string();
                let body = responses
                    .iter()
                    .find(|(m, _)| *m == method)
                    .map(|(_, b)| b.clone())
                    .unwrap_or_else(|| {
                        r#""error":{"code":"invalid_request","message":"unscripted"}"#.to_string()
                    });
                let _ = (&conn).write_all(format!("{{\"id\":\"{id}\",{body}}}\n").as_bytes());
                seen.push(req);
            }
            seen
        })
    }

    /// herdr's `PaneInfo` JSON for one pane.
    fn pane_json(pane_id: &str, terminal_id: &str, ws: &str, tab: &str, focused: bool) -> String {
        serde_json::json!({
            "pane_id": pane_id, "terminal_id": terminal_id, "workspace_id": ws,
            "tab_id": tab, "focused": focused, "agent_status": "idle", "revision": 1
        })
        .to_string()
    }

    fn tab_json(tab_id: &str, ws: &str) -> String {
        serde_json::json!({
            "tab_id": tab_id, "workspace_id": ws, "number": 2, "label": "new",
            "focused": false, "pane_count": 1, "agent_status": "idle"
        })
        .to_string()
    }

    fn pong() -> (&'static str, String) {
        (
            "ping",
            format!(
                r#""result":{{"type":"pong","version":"0.9.5","protocol":{HERDR_MAX_TESTED_PROTOCOL}}}"#
            ),
        )
    }

    /// A sender attached to `attached_terminal` in `workspace_id`, whose control
    /// client talks to a scripted fake API answering `api_calls` requests and
    /// whose re-attach goes to a fake wire server. Returns the sender, the
    /// reader's swap channel, the API trace and the re-attach message.
    #[allow(clippy::type_complexity)]
    fn create_harness(
        tag: &str,
        workspace_id: &str,
        attached_terminal: &str,
        api_calls: usize,
        responses: Vec<(&'static str, String)>,
    ) -> (
        HerdrMuxSender,
        mpsc::Receiver<Option<UnixStream>>,
        std::thread::JoinHandle<Vec<serde_json::Value>>,
        std::thread::JoinHandle<(ClientMessage, UnixStream)>,
        UnixStream,
        Vec<PathBuf>,
    ) {
        let api_sock = unique_socket_path(&format!("{tag}a"));
        let wire_sock = unique_socket_path(&format!("{tag}w"));
        let api = fake_api(&api_sock, api_calls, responses);
        let listener = UnixListener::bind(&wire_sock).unwrap();
        let wire = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let (_hello, attach) = serve_handshake(&mut conn);
            // Keep the server ends open: dropping one while the client is still
            // in `split_wire` makes its setsockopt fail (EINVAL on macOS).
            (attach, conn)
        });

        let (old, old_peer) = UnixStream::pair().unwrap();
        let (swap_tx, swap_rx) = mpsc::channel();
        let sender = HerdrMuxSender {
            write: Arc::new(Mutex::new(old)),
            control: Arc::new(HerdrControl::new(
                api_sock.clone(),
                Arc::new(HerdrPaneRegistry::new()),
                Arc::new(HerdrTabRegistry::new()),
            )),
            workspace_id: workspace_id.into(),
            current_terminal_id: attached_terminal.into(),
            attached: Arc::default(),
            teardown: Arc::default(),
            swap_pending: Arc::new(AtomicBool::new(false)),
            swap_tx,
            rows: 24,
            cols: 80,
            wire_socket: wire_sock.clone(),
            protocol: HERDR_MAX_TESTED_PROTOCOL,
            mode: AttachMode::Control,
        };
        (
            sender,
            swap_rx,
            api,
            wire,
            old_peer,
            vec![api_sock, wire_sock],
        )
    }

    fn cleanup(socks: &[PathBuf]) {
        for sock in socks {
            let _ = std::fs::remove_file(sock);
        }
    }

    /// Drive a routed `NewPane` with `direction` and return the `pane.split`
    /// params herdr received. Shared by the direction cases below.
    fn routed_split_params(
        tag: &str,
        direction: Option<crate::multiplexer::SplitDirection>,
    ) -> serde_json::Value {
        let panes = format!(
            "[{},{}]",
            pane_json("w2:p1", "term-mine", "ws-b", "w2:t1", false),
            pane_json("w2:p2", "term-desktop", "ws-b", "w2:t1", true),
        );
        let (mut sender, _swap_rx, api, wire, _old_peer, socks) = create_harness(
            tag,
            "ws-b",
            "term-mine",
            3,
            vec![
                (
                    "pane.list",
                    format!(r#""result":{{"type":"pane_list","panes":{panes}}}"#),
                ),
                (
                    "pane.split",
                    format!(
                        r#""result":{{"type":"pane_info","pane":{}}}"#,
                        pane_json("w2:p3", "term-new", "ws-b", "w2:t1", false)
                    ),
                ),
                pong(),
            ],
        );

        sender
            .new_pane(false, None, direction)
            .expect("new_pane must succeed");

        let reqs = api.join().unwrap();
        let _ = wire.join();
        cleanup(&socks);
        let split = reqs[1]["params"].clone();
        assert_eq!(reqs[1]["method"], "pane.split");
        assert_eq!(split["target_pane_id"], "w2:p1", "target pane unchanged");
        assert_eq!(split["focus"], false, "herdr's focus must not move");
        split
    }

    #[test]
    fn routed_new_pane_without_direction_splits_right() {
        let split = routed_split_params("npd0", None);
        assert_eq!(split["direction"], "right");
    }

    #[test]
    fn routed_new_pane_right_splits_right() {
        let split = routed_split_params("npd1", Some(crate::multiplexer::SplitDirection::Right));
        assert_eq!(split["direction"], "right");
    }

    #[test]
    fn routed_new_pane_down_splits_down() {
        let split = routed_split_params("npd2", Some(crate::multiplexer::SplitDirection::Down));
        assert_eq!(split["direction"], "down");
    }

    /// NewPane splits the relay's OWN attached pane — not herdr's focused one —
    /// in its own workspace with `focus: false`, then re-points at the new pane.
    #[test]
    fn new_pane_splits_the_attached_pane_unfocused_and_follows_it() {
        let panes = format!(
            "[{},{}]",
            pane_json("w2:p1", "term-mine", "ws-b", "w2:t1", false),
            // herdr's focus is on ANOTHER pane (a desktop client's): never the target.
            pane_json("w2:p2", "term-desktop", "ws-b", "w2:t1", true),
        );
        let (mut sender, swap_rx, api, wire, _old_peer, socks) = create_harness(
            "np",
            "ws-b",
            "term-mine",
            3,
            vec![
                (
                    "pane.list",
                    format!(r#""result":{{"type":"pane_list","panes":{panes}}}"#),
                ),
                (
                    "pane.split",
                    format!(
                        r#""result":{{"type":"pane_info","pane":{}}}"#,
                        pane_json("w2:p3", "term-new", "ws-b", "w2:t1", false)
                    ),
                ),
                pong(),
            ],
        );

        let view = sender
            .new_pane(true, Some("ignored".into()), None)
            .expect("new_pane must succeed")
            .attached();

        let reqs = api.join().unwrap();
        let methods: Vec<&str> = reqs.iter().map(|r| r["method"].as_str().unwrap()).collect();
        assert_eq!(methods, vec!["pane.list", "pane.split", "ping"]);
        assert_eq!(reqs[0]["params"]["workspace_id"], "ws-b");
        let split = &reqs[1]["params"];
        assert_eq!(split["workspace_id"], "ws-b", "the relay's own workspace");
        assert_eq!(
            split["target_pane_id"], "w2:p1",
            "the relay's attached pane, never herdr's focused one"
        );
        assert_eq!(split["focus"], false, "herdr's focus must not move");
        assert_eq!(split["direction"], "right");

        let (attach, _conn) = wire.join().unwrap();
        assert!(
            matches!(attach, ClientMessage::AttachTerminal { ref terminal_id, .. } if terminal_id == "term-new"),
            "the stream must follow the new pane, got {attach:?}"
        );
        assert!(matches!(swap_rx.try_recv(), Ok(Some(_))));
        assert_eq!(sender.current_terminal_id, "term-new");
        assert_eq!(sender.workspace_id, "ws-b");

        let reg = sender.control.pane_registry();
        assert_eq!(view.space_id, "ws-b");
        assert_eq!(
            view.pane,
            PaneRef::terminal(reg.id_for_herdr_pane("w2:p3").unwrap())
        );
        assert_eq!(
            view.tab_id,
            sender.control.tab_registry().assign_or_get("w2:t1")
        );
        cleanup(&socks);
    }

    /// The attached pane vanished: refuse rather than fall back to splitting
    /// whatever herdr has focused. Nothing is split and the stream stays put.
    #[test]
    fn new_pane_refuses_when_the_attached_pane_is_gone() {
        let panes = format!(
            "[{}]",
            pane_json("w2:p2", "term-desktop", "ws-b", "w2:t1", true)
        );
        let api_sock = unique_socket_path("npg");
        let api = fake_api(
            &api_sock,
            1,
            vec![(
                "pane.list",
                format!(r#""result":{{"type":"pane_list","panes":{panes}}}"#),
            )],
        );
        let (old, _old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old);
        sender.control = Arc::new(HerdrControl::new(
            api_sock.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ));
        sender.workspace_id = "ws-b".into();
        sender.current_terminal_id = "term-mine".into();

        let err = sender.new_pane(false, None, None).expect_err("must refuse");
        assert!(format!("{err:#}").contains("reattach required"), "{err:#}");
        let methods: Vec<String> = api
            .join()
            .unwrap()
            .iter()
            .map(|r| r["method"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(methods, vec!["pane.list"], "no split may be sent");
        assert_eq!(sender.current_terminal_id, "term-mine");
        cleanup(&[api_sock]);
    }

    /// NewTab creates the tab in the relay's OWN workspace with `focus: false`
    /// and re-points at the new tab's root pane.
    #[test]
    fn new_tab_creates_in_the_relays_workspace_unfocused_and_follows_it() {
        let (mut sender, swap_rx, api, wire, _old_peer, socks) = create_harness(
            "nt",
            "ws-b",
            "term-mine",
            2,
            vec![
                (
                    "tab.create",
                    format!(
                        r#""result":{{"type":"tab_created","tab":{},"root_pane":{}}}"#,
                        tab_json("w2:t9", "ws-b"),
                        pane_json("w2:p9", "term-tab", "ws-b", "w2:t9", true)
                    ),
                ),
                pong(),
            ],
        );

        let view = sender
            .new_tab(Some("logs".into()))
            .expect("new_tab must succeed")
            .attached();

        let reqs = api.join().unwrap();
        assert_eq!(reqs[0]["method"], "tab.create");
        let params = &reqs[0]["params"];
        assert_eq!(params["workspace_id"], "ws-b", "the relay's own workspace");
        assert_eq!(params["focus"], false, "herdr's focus must not move");
        assert_eq!(params["label"], "logs");

        let (attach, _conn) = wire.join().unwrap();
        assert!(
            matches!(attach, ClientMessage::AttachTerminal { ref terminal_id, .. } if terminal_id == "term-tab"),
            "the stream must follow the new tab's pane, got {attach:?}"
        );
        assert!(matches!(swap_rx.try_recv(), Ok(Some(_))));
        assert_eq!(sender.current_terminal_id, "term-tab");
        assert_eq!(sender.workspace_id, "ws-b");
        assert_eq!(view.space_id, "ws-b");
        assert_eq!(
            view.tab_id,
            sender.control.tab_registry().assign_or_get("w2:t9")
        );
        cleanup(&socks);
    }

    /// CreateSpace creates the workspace with `focus: false` and switches THIS
    /// relay to it: the stream follows its root pane and the relay's workspace
    /// becomes the new one.
    #[test]
    fn create_space_creates_unfocused_and_switches_this_relay_to_it() {
        let workspace = serde_json::json!({
            "workspace_id": "ws-new", "number": 3, "label": "scratch", "focused": false,
            "pane_count": 1, "tab_count": 1, "active_tab_id": "w3:t1", "agent_status": "idle"
        });
        let (mut sender, swap_rx, api, wire, _old_peer, socks) = create_harness(
            "ns",
            "ws-b",
            "term-mine",
            2,
            vec![
                (
                    "workspace.create",
                    format!(
                        r#""result":{{"type":"workspace_created","workspace":{workspace},"tab":{},"root_pane":{}}}"#,
                        tab_json("w3:t1", "ws-new"),
                        pane_json("w3:p1", "term-space", "ws-new", "w3:t1", true)
                    ),
                ),
                pong(),
            ],
        );

        let view = sender
            .create_space(Some("scratch".into()))
            .expect("create_space must succeed")
            .attached();

        let reqs = api.join().unwrap();
        assert_eq!(reqs[0]["method"], "workspace.create");
        let params = &reqs[0]["params"];
        assert_eq!(params["focus"], false, "herdr's focus must not move");
        assert_eq!(params["label"], "scratch");

        let (attach, _conn) = wire.join().unwrap();
        assert!(
            matches!(attach, ClientMessage::AttachTerminal { ref terminal_id, .. } if terminal_id == "term-space"),
            "the stream must follow the new space's pane, got {attach:?}"
        );
        assert!(matches!(swap_rx.try_recv(), Ok(Some(_))));
        assert_eq!(
            sender.workspace_id, "ws-new",
            "this relay switched to the new space"
        );
        assert_eq!(view.space_id, "ws-new");
        cleanup(&socks);
    }

    /// A herdr refusal is the create's failure: nothing to re-point at, so no
    /// re-attach is attempted and the stream stays where it was.
    #[test]
    fn a_refused_create_does_not_touch_the_stream() {
        let api_sock = unique_socket_path("rf");
        let api = fake_api(
            &api_sock,
            1,
            vec![(
                "tab.create",
                r#""error":{"code":"invalid_request","message":"no such workspace"}"#.to_string(),
            )],
        );
        let (old, _old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old);
        sender.control = Arc::new(HerdrControl::new(
            api_sock.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ));

        let err = sender.new_tab(None).expect_err("a refusal is an error");
        assert!(format!("{err:#}").contains("no such workspace"), "{err:#}");
        assert!(!crate::multiplexer::CreateUnsupported::is(&err));
        assert_eq!(api.join().unwrap().len(), 1);
        assert_eq!(sender.current_terminal_id, "term-1");
        assert_eq!(sender.workspace_id, "ws-1");
        cleanup(&[api_sock]);
    }

    // ── A create that landed but could not be followed ────────────────────────
    //
    // The create call succeeds, then the re-attach to the new pane fails (no
    // wire socket): the sender must report the CREATED ids as
    // `CreatedNotAttached`, never a plain error a client would retry into a
    // duplicate. Fails against the pre-fix sender, which returned `Err`.

    /// A sender in `ws-b` attached to `term-mine`, whose control client talks to
    /// a fake API answering `responses` and whose re-attach cannot connect.
    fn sender_whose_reattach_fails(
        tag: &str,
        api_calls: usize,
        responses: Vec<(&'static str, String)>,
    ) -> (
        HerdrMuxSender,
        std::thread::JoinHandle<Vec<serde_json::Value>>,
        UnixStream,
        PathBuf,
    ) {
        let api_sock = unique_socket_path(tag);
        let api = fake_api(&api_sock, api_calls, responses);
        let (old, old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old);
        sender.control = Arc::new(HerdrControl::new(
            api_sock.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ));
        sender.workspace_id = "ws-b".into();
        sender.current_terminal_id = "term-mine".into();
        (sender, api, old_peer, api_sock)
    }

    fn not_attached(outcome: CreateOutcome) -> CreatedView {
        match outcome {
            CreateOutcome::CreatedNotAttached { view, cause } => {
                assert!(!cause.is_empty(), "the re-point failure is reported");
                view
            }
            other => panic!("expected CreatedNotAttached, got {other:?}"),
        }
    }

    #[test]
    fn new_pane_whose_reattach_fails_reports_the_created_pane() {
        let panes = format!(
            "[{}]",
            pane_json("w2:p1", "term-mine", "ws-b", "w2:t1", false)
        );
        let (mut sender, api, _old_peer, sock) = sender_whose_reattach_fails(
            "npf",
            2,
            vec![
                (
                    "pane.list",
                    format!(r#""result":{{"type":"pane_list","panes":{panes}}}"#),
                ),
                (
                    "pane.split",
                    format!(
                        r#""result":{{"type":"pane_info","pane":{}}}"#,
                        pane_json("w2:p3", "term-new", "ws-b", "w2:t1", false)
                    ),
                ),
            ],
        );

        let outcome = sender
            .new_pane(false, None, None)
            .expect("a landed create is not an error");

        let view = not_attached(outcome);
        let reg = sender.control.pane_registry();
        assert_eq!(
            view.pane,
            PaneRef::terminal(reg.id_for_herdr_pane("w2:p3").unwrap())
        );
        assert_eq!(view.space_id, "ws-b");
        assert_eq!(
            view.tab_id,
            sender.control.tab_registry().assign_or_get("w2:t1")
        );
        assert_eq!(
            sender.current_terminal_id, "term-mine",
            "the stream never moved"
        );
        api.join().unwrap();
        cleanup(&[sock]);
    }

    #[test]
    fn new_tab_whose_reattach_fails_reports_the_created_tab() {
        let (mut sender, api, _old_peer, sock) = sender_whose_reattach_fails(
            "ntf",
            1,
            vec![(
                "tab.create",
                format!(
                    r#""result":{{"type":"tab_created","tab":{},"root_pane":{}}}"#,
                    tab_json("w2:t9", "ws-b"),
                    pane_json("w2:p9", "term-tab", "ws-b", "w2:t9", true)
                ),
            )],
        );

        let view = not_attached(
            sender
                .new_tab(None)
                .expect("a landed create is not an error"),
        );

        assert_eq!(
            view.tab_id,
            sender.control.tab_registry().assign_or_get("w2:t9")
        );
        assert_eq!(view.space_id, "ws-b");
        assert_eq!(sender.current_terminal_id, "term-mine");
        api.join().unwrap();
        cleanup(&[sock]);
    }

    #[test]
    fn create_space_whose_reattach_fails_reports_the_created_space() {
        let workspace = serde_json::json!({
            "workspace_id": "ws-new", "number": 3, "label": "scratch", "focused": false,
            "pane_count": 1, "tab_count": 1, "active_tab_id": "w3:t1", "agent_status": "idle"
        });
        let (mut sender, api, _old_peer, sock) = sender_whose_reattach_fails(
            "nsf",
            1,
            vec![(
                "workspace.create",
                format!(
                    r#""result":{{"type":"workspace_created","workspace":{workspace},"tab":{},"root_pane":{}}}"#,
                    tab_json("w3:t1", "ws-new"),
                    pane_json("w3:p1", "term-space", "ws-new", "w3:t1", true)
                ),
            )],
        );

        let view = not_attached(
            sender
                .create_space(None)
                .expect("a landed create is not an error"),
        );

        assert_eq!(view.space_id, "ws-new");
        assert_eq!(
            sender.workspace_id, "ws-b",
            "a failed switch keeps the old workspace"
        );
        assert_eq!(sender.current_terminal_id, "term-mine");
        api.join().unwrap();
        cleanup(&[sock]);
    }

    /// A create call that breaks off at the transport (herdr unreachable mid-call)
    /// cannot say whether the object exists: `CreateOutcomeUnknown`, not a plain
    /// "failed".
    #[test]
    fn a_create_call_that_breaks_off_is_outcome_unknown() {
        let (old, _old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old); // control socket does not exist

        let err = sender.new_tab(None).expect_err("nothing answered");

        assert!(CreateOutcomeUnknown::is(&err), "{err:#}");
        assert_eq!(sender.current_terminal_id, "term-1");
    }

    /// The reply budget is derived from these timeouts, not chosen: pin the
    /// arithmetic so a change to a timeout or the retry count is a visible
    /// budget change.
    #[test]
    fn routed_repoint_worst_case_is_derived_from_the_timeouts() {
        assert_eq!(CONTROL_CALL_WORST, Duration::from_secs(7));
        assert_eq!(REATTACH_WORST, Duration::from_secs(37));
        assert_eq!(ROUTED_REPOINT_WORST_CASE, Duration::from_secs(51));
    }

    // ── Pane-exit probe across workspaces ─────────────────────────────────────

    /// Fake herdr JSON-API whose answer depends on the whole request (method
    /// AND params): answers `n` sequential requests with `answer(req)` (the
    /// `"result":…` / `"error":…` body) and returns every request seen.
    fn fake_api_by<F>(
        sock: &std::path::Path,
        n: usize,
        answer: F,
    ) -> std::thread::JoinHandle<Vec<serde_json::Value>>
    where
        F: Fn(&serde_json::Value) -> String + Send + 'static,
    {
        use std::io::{BufRead, BufReader};
        let listener = UnixListener::bind(sock).expect("bind fake herdr API socket");
        std::thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..n {
                let Ok((conn, _)) = listener.accept() else {
                    break;
                };
                let mut line = String::new();
                if BufReader::new(&conn).read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let req: serde_json::Value =
                    serde_json::from_str(line.trim_end()).expect("request must be JSON");
                let id = req["id"].as_str().unwrap_or("muxrd-0").to_string();
                let body = answer(&req);
                let _ = (&conn).write_all(format!("{{\"id\":\"{id}\",{body}}}\n").as_bytes());
                seen.push(req);
            }
            seen
        })
    }

    /// After a `focus_pane` into ANOTHER workspace (a global registry id), a
    /// normal stream end with that pane still alive must not read as
    /// `pane-exited`: the probe finds the terminal where it really lives. Fails
    /// against the pre-fix probe, which listed only the sender's old workspace.
    #[test]
    fn stream_end_after_a_cross_workspace_focus_with_the_pane_present_is_not_pane_exited() {
        let api_sock = unique_socket_path("xws");
        let wire_sock = unique_socket_path("xww");
        let workspace = |id: &str| {
            serde_json::json!({
                "workspace_id": id, "number": 1, "label": id, "focused": false,
                "pane_count": 1, "tab_count": 1, "active_tab_id": "t", "agent_status": "idle"
            })
        };
        let (ws_a, ws_b) = (workspace("ws-a"), workspace("ws-b"));
        let api = fake_api_by(&api_sock, 4, move |req| {
            let pane_list =
                |pane: String| format!(r#""result":{{"type":"pane_list","panes":[{pane}]}}"#);
            match (
                req["method"].as_str().unwrap_or_default(),
                req["params"]["workspace_id"].as_str(),
            ) {
                ("ping", _) => pong().1,
                ("pane.list", Some("ws-a")) => {
                    pane_list(pane_json("w1:p1", "term-a", "ws-a", "w1:t1", true))
                }
                ("pane.list", Some("ws-b")) => {
                    pane_list(pane_json("w2:p5", "term-b", "ws-b", "w2:t1", true))
                }
                ("workspace.list", _) => {
                    format!(r#""result":{{"type":"workspace_list","workspaces":[{ws_a},{ws_b}]}}"#)
                }
                _ => r#""error":{"code":"invalid_request","message":"unscripted"}"#.to_string(),
            }
        });
        let listener = UnixListener::bind(&wire_sock).unwrap();
        let wire = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let (_hello, attach) = serve_handshake(&mut conn);
            (attach, conn)
        });

        let (old, _old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old);
        sender.control = Arc::new(HerdrControl::new(
            api_sock.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        ));
        let (swap_tx, _swap_rx) = mpsc::channel();
        sender.swap_tx = swap_tx;
        sender.wire_socket = wire_sock.clone();
        sender.workspace_id = "ws-a".into();
        sender.current_terminal_id = "term-a".into();
        sender.publish_attached();
        // The pane in ws-b, known by its global registry id (a layout read of
        // ws-b registered it).
        let pane_b = sender
            .control
            .pane_registry()
            .assign_or_get("w2:p5", "term-b");

        sender
            .focus_pane(PaneRef::terminal(pane_b))
            .expect("cross-workspace focus must re-point");
        let (attach, _conn) = wire.join().unwrap();
        assert!(
            matches!(attach, ClientMessage::AttachTerminal { ref terminal_id, .. } if terminal_id == "term-b")
        );

        // The stream now ends normally (EOF) with the pane still alive in ws-b.
        let probe = ControlPaneProbe {
            control: Arc::clone(&sender.control),
            attached: Arc::clone(&sender.attached),
        };
        let mut rx = PaneExitReceiver::new(
            ScriptedReceiver(vec![None].into()),
            probe,
            Arc::clone(&sender.teardown),
        );
        let msg = rx.recv();

        assert!(
            exit_reason(msg.clone()).as_deref() != Some(PANE_EXITED_REASON),
            "a live pane in another workspace must not read as pane-exited, got {msg:?}"
        );
        assert!(
            msg.is_none(),
            "a bare EOF with the pane present ends silently"
        );
        let methods: Vec<String> = api
            .join()
            .unwrap()
            .iter()
            .map(|r| r["method"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            methods,
            vec!["ping", "pane.list", "workspace.list", "pane.list"],
            "the probe resolves the terminal across workspaces"
        );
        cleanup(&[api_sock, wire_sock]);
    }

    /// The probe still reports a real pane exit: every workspace answered and
    /// the terminal is in none of them.
    #[test]
    fn terminal_absent_from_every_workspace_is_absent() {
        let api_sock = unique_socket_path("abs");
        let ws = serde_json::json!({
            "workspace_id": "ws-b", "number": 2, "label": "b", "focused": false,
            "pane_count": 1, "tab_count": 1, "active_tab_id": "t", "agent_status": "idle"
        });
        let api = fake_api_by(&api_sock, 3, move |req| {
            match req["method"].as_str().unwrap_or_default() {
                "pane.list" => format!(
                    r#""result":{{"type":"pane_list","panes":[{}]}}"#,
                    pane_json("w9:p1", "term-other", "ws-x", "w9:t1", true)
                ),
                "workspace.list" => {
                    format!(r#""result":{{"type":"workspace_list","workspaces":[{ws}]}}"#)
                }
                _ => r#""error":{"code":"invalid_request","message":"unscripted"}"#.to_string(),
            }
        });
        let control = HerdrControl::new(
            api_sock.clone(),
            Arc::new(HerdrPaneRegistry::new()),
            Arc::new(HerdrTabRegistry::new()),
        );

        assert_eq!(
            terminal_state(&control, "ws-a", "term-gone"),
            PaneState::Absent
        );
        assert_eq!(api.join().unwrap().len(), 3);
        cleanup(&[api_sock]);
    }

    // ── Relay-initiated end: no probe ─────────────────────────────────────────

    /// When the relay ends the stream itself (its teardown detaches the client),
    /// the stream end that follows must cost no control round trip: no probe,
    /// and the ending passes through unchanged. Fails against the pre-fix
    /// receiver, which probed every stream end.
    #[test]
    fn a_relay_initiated_end_performs_no_probe() {
        let (old, _old_peer) = UnixStream::pair().unwrap();
        let mut sender = dummy_sender(old);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut eof = PaneExitReceiver::new(
            ScriptedReceiver(vec![None].into()),
            FixedProbe {
                state: PaneState::Absent,
                calls: Arc::clone(&calls),
            },
            Arc::clone(&sender.teardown),
        );
        let mut shutdown = PaneExitReceiver::new(
            ScriptedReceiver(vec![exit_msg("detached")].into()),
            FixedProbe {
                state: PaneState::Absent,
                calls: Arc::clone(&calls),
            },
            sender
                .relay_teardown_flag()
                .expect("herdr exposes its teardown flag"),
        );

        // The teardown nudge — the relay's own detach.
        let _ = sender.send_client_exited();

        assert!(eof.recv().is_none(), "an EOF passes through");
        assert_eq!(exit_reason(shutdown.recv()).as_deref(), Some("detached"));
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no probe at teardown");
    }
}
