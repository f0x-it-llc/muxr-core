//! multiplexer — the backend-agnostic seam between muxrd's gRPC/relay layer and
//! a concrete terminal multiplexer (P1.01).
//!
//! [`MuxBackend`] is the contract: methods take and return the neutral types in
//! [`types`] (`PaneRef`, `ResizeKind`/`ResizeDir`, `LayoutSnapshot`,
//! `MuxServerMsg`/`MuxEvent`, …) and never zellij's. [`ZellijBackend`] is the
//! first — and, in Phase 1, only — implementation; it translates neutral ↔
//! `zellij_utils` at its own boundary by delegating to the existing
//! `crate::{ipc, actions, query}` free functions. A Phase 2 *herdr* backend will
//! implement the same trait without any zellij coupling.
//!
//! ## Blocking, not async
//!
//! Every [`MuxBackend`] method is **blocking** — it wraps the blocking zellij IPC
//! free functions. Callers (the gRPC handlers and the relay) already run these on
//! `tokio::task::spawn_blocking`, exactly as they do today for the underlying
//! `ipc`/`actions`/`query` calls. The trait is deliberately NOT `async`: making
//! it so would force a `spawn_blocking` *inside* every impl method and buy
//! nothing.
//!
//! ## Object safety
//!
//! `MuxrService` holds an `Arc<dyn MuxBackend>`, so the trait must be
//! object-safe. The attach seam therefore uses **concrete boxed halves**
//! ([`DualHandle`] of `Box<dyn MuxSender>` + `Box<dyn MuxReceiver>`) rather than
//! generic associated types.
//!
//! ## Phase 1 status
//!
//! P1.01 is a **pure addition**: this module exists and `MuxrService` constructs
//! an `Arc<dyn MuxBackend>`, but no handler or the relay is rerouted through it
//! yet. P1.02 reroutes the ephemeral handlers; P1.03 drives the relay off
//! [`MuxBackend::open_attach`].

pub mod agent_state;
pub mod agent_status;
pub mod detect;
pub mod events;
pub(crate) mod herdr;
pub(crate) mod rex;
pub(crate) mod routing;
pub mod tmux;
pub mod types;
mod zellij;

pub use agent_state::{AgentSince, AgentState};
pub use rex::backend::RexBackend;
pub use tmux::backend::TmuxBackend;
pub use tmux::watch::spawn_tmux_event_kernel;
pub use types::{
    ActionAck, AgentMark, AgentSnapshot, AgentStatus, AgentSummary, BoundedPaneText,
    ExcludedAttach, FullscreenHint, LayoutSnapshot, MirrorSelection, MuxEvent, MuxMouseKind,
    MuxServerMsg, PANE_STREAM_BUDGET_WINDOW, PANE_STREAM_BYTE_BUDGET, PANE_STREAM_CHANNEL_BOUND,
    PANE_STREAM_DEFAULT_PANES, PANE_STREAM_MAX_PANES, PANE_STREAM_MAX_STREAMS,
    PANE_STREAM_MAX_STREAMS_PER_TOKEN, PANE_TEXT_UNSUPPORTED, PaneFullscreenContext, PaneGrid,
    PaneRef, PaneSnapshot, PaneStream, PaneStreamError, PaneStreamItem, PaneStreamLayout,
    PaneStreamRender, PaneStreamRequest, PaneStreamTab, PaneTextRead, PaneTextSnapshot,
    ReseedRequests, ResizeDir, ResizeKind, ResumeTarget, ResumedView, ScrollDir, SpaceSnapshot,
    SplitDirection, TabSnapshot, UnknownSession, UnknownSpace, bound_pane_text, pane_stream_cap,
    pane_stream_channel, pane_text_line_limit, select_mirrored_panes, sort_agents,
};
pub use zellij::ZellijBackend;

/// `MuxEvent::Exit` reason (sent to the app as control kind `exit`, payload exactly
/// this string) when a herdr attach stream ends because the attached pane no
/// longer exists while the daemon still answers. It tells the app "this pane is
/// gone" apart from "the session is gone" (whose exit carries herdr's own reason,
/// or no event at all on a bare EOF).
pub const PANE_EXITED_REASON: &str = "pane-exited";

// Re-export routing helpers at the multiplexer level so relay and grpc can
// import them as `crate::multiplexer::{make_id, resolve_session, …}` — the
// correct layer (relay depends on multiplexer, grpc depends on multiplexer;
// neither needs to reach into each other). S-M1 fix.
pub(crate) use routing::{
    is_collapsed_backend_session, make_id, resolve_session, resolve_session_kind, validate_session,
};

/// The canonical herdr session sentinel, re-exported so grpc and relay can
/// reference it as `crate::multiplexer::HERDR_SESSION` without reaching into
/// the herdr sub-module's internals directly (architecture seam).
pub(crate) use herdr::backend::HERDR_SESSION;
/// Re-exported for the P2.05 backend selector in `bin/muxrd.rs` and the
/// integration test harness.  The herdr sub-module remains `pub(crate)` to keep
/// its wire/API internals crate-private; only the public entry point is lifted.
pub use herdr::backend::HerdrBackend;
/// Worst case of one relay-routed re-point op (a create or a `SwitchSpace`),
/// derived from the herdr sender's own timeouts and retry count; the gRPC layer
/// builds its reply budget for those RPCs on it.
pub(crate) use herdr::relay::ROUTED_REPOINT_WORST_CASE;
/// The herdr event-kernel spawn entry point (task 01). Re-exported publicly so
/// `bin/muxrd.rs::serve()` can start the persistent `events.subscribe` consumer
/// without reaching into the crate-private `herdr` sub-module. Only spawned when
/// a herdr backend is present.
pub use herdr::subscribe::spawn_event_kernel;
/// The single zellij-JSON → [`LayoutSnapshot`] parse, shared by the ephemeral
/// [`MuxBackend::query_layout`] impl and the relay-routed `GetLayout` path
/// (`grpc/layout.rs`). `pub(crate)` so the gRPC layer can reuse it on the JSON
/// strings captured by the relay, instead of duplicating the deserialization.
pub(crate) use zellij::parse_zellij_layout;

use std::sync::Arc;
use std::time::Duration;

use crate::cli::BackendKind;

// ─── BackendSet ─────────────────────────────────────────────────────────────────

/// An ordered set of the multiplexer backends this server is driving.
///
/// Phase 3 lets one `muxrd` serve **every** detected backend simultaneously
/// (`zellij` and `herdr` side by side) instead of a single operator-selected one.
/// `MuxrService` holds a `BackendSet` instead of a lone `Arc<dyn MuxBackend>`;
/// `bin/muxrd.rs::cmd_start` builds it from [`detect::detect_backends`].
///
/// Insertion order is preserved (detection order: zellij first, then herdr) and
/// is significant: [`BackendSet::primary`] returns the first backend, which the
/// not-yet-id-aware handlers route through until T04 adds per-session id routing.
/// Cheap to clone — every entry is an `Arc`.
#[derive(Debug, Clone)]
pub struct BackendSet {
    /// `(kind, backend)` pairs in detection order. Small (≤ 2 today), so a `Vec`
    /// linear scan in [`BackendSet::get`] is cheaper than a hash map.
    backends: Vec<(BackendKind, Arc<dyn MuxBackend>)>,
}

impl BackendSet {
    /// Build a set from `(kind, backend)` pairs in the desired routing order.
    ///
    /// The caller (`cmd_start`) guarantees the vec is non-empty (detection
    /// fails fast when no backend is usable); [`BackendSet::primary`] relies on
    /// that invariant.
    pub fn new(backends: Vec<(BackendKind, Arc<dyn MuxBackend>)>) -> Self {
        debug_assert!(!backends.is_empty(), "BackendSet must hold ≥ 1 backend");
        Self { backends }
    }

    /// Convenience constructor for a single-backend set (used by
    /// [`MuxrService::new`](crate::grpc::MuxrService::new)'s zellij default).
    pub fn single(kind: BackendKind, backend: Arc<dyn MuxBackend>) -> Self {
        Self::new(vec![(kind, backend)])
    }

    /// The backend registered for `kind`, if present.
    pub fn get(&self, kind: BackendKind) -> Option<&Arc<dyn MuxBackend>> {
        self.backends
            .iter()
            .find(|(k, _)| *k == kind)
            .map(|(_, b)| b)
    }

    /// Iterate over `(kind, backend)` pairs in detection order.
    pub fn iter(&self) -> impl Iterator<Item = (BackendKind, &Arc<dyn MuxBackend>)> {
        self.backends.iter().map(|(k, b)| (*k, b))
    }

    /// The kinds in this set, in detection order.
    pub fn kinds(&self) -> impl Iterator<Item = BackendKind> + '_ {
        self.backends.iter().map(|(k, _)| *k)
    }

    /// Number of backends held.
    pub fn len(&self) -> usize {
        self.backends.len()
    }

    /// Whether the set is empty (never true for a `cmd_start`-built set).
    pub fn is_empty(&self) -> bool {
        self.backends.is_empty()
    }

    /// The primary (first / highest-priority) backend.
    ///
    /// Used by the not-yet-id-aware handlers via the `MuxrService::backend()`
    /// shim until T04 introduces `resolve_session(id)` routing. Panics on an
    /// empty set, which the non-empty construction invariant prevents.
    pub fn primary(&self) -> &Arc<dyn MuxBackend> {
        &self
            .backends
            .first()
            .expect("BackendSet invariant: at least one backend")
            .1
    }
}

// ─── MuxBackend ─────────────────────────────────────────────────────────────────

/// A terminal-multiplexer backend.
///
/// All methods are **blocking** (they wrap blocking IPC); call them from a
/// `spawn_blocking` context. `anyhow::Result` is used internally — handlers map
/// to `tonic::Status` at their own boundary (unchanged by this trait).
pub trait MuxBackend: Send + Sync + std::fmt::Debug {
    // ── Session lifecycle ───────────────────────────────────────────────────

    /// List live sessions as `(name, age)` pairs.
    fn list_sessions(&self) -> anyhow::Result<Vec<(String, Duration)>>;

    /// List live + resurrectable sessions as `(name, age_secs, resurrectable)`.
    fn list_sessions_with_resurrectables(&self) -> anyhow::Result<Vec<(String, u64, bool)>>;

    /// Validate a session name (path-traversal / allowlist guard). Returns the
    /// offending message on rejection.
    fn validate_session_name(&self, name: &str) -> Result<(), String>;

    /// Create a new detached session, optionally with a layout path.
    fn create_session(&self, name: &str, layout: Option<String>) -> anyhow::Result<ActionAck>;

    /// Kill a session.
    ///
    /// Returns a **failed** [`ActionAck`] when the backend DECLINES the kill — a
    /// logical refusal, such as herdr refusing to close a worktree-group primary
    /// or to remove the last remaining space. `Err` is reserved for IPC and join
    /// failures. A refusal must never reach the client as a transport error.
    fn kill_session(&self, session: &str) -> anyhow::Result<ActionAck>;

    /// Rename a session.
    fn rename_session(&self, session: &str, new_name: String) -> anyhow::Result<ActionAck>;

    // ── Ephemeral control actions ───────────────────────────────────────────

    /// Send raw bytes to the focused pane.
    fn write_to_pane(
        &self,
        session: &str,
        pane: PaneRef,
        bytes: Vec<u8>,
    ) -> anyhow::Result<ActionAck>;

    /// Whether [`Self::pane_text`] reads pane text at all. **Default `false`**;
    /// the `pane-text` capability is advertised when any served backend
    /// returns `true`. An override must agree with [`Self::pane_text`].
    fn supports_pane_text(&self) -> bool {
        false
    }

    /// Read the visible text of `pane` in `session`, without attaching a
    /// client, moving any focus or resizing anything.
    ///
    /// Returns the backend's raw text; the gRPC layer bounds it
    /// ([`bound_pane_text`]). A pane the session does not hold, or one the
    /// backend cannot read, is a [`PaneTextRead::Refused`]; `Err` is for
    /// transport failures and an unknown session ([`UnknownSession`]).
    ///
    /// The **default refuses** with the [`PANE_TEXT_UNSUPPORTED`] prefix.
    fn pane_text(&self, session: &str, pane: PaneRef) -> anyhow::Result<PaneTextRead> {
        let _ = (session, pane);
        Ok(PaneTextRead::Refused(format!(
            "{PANE_TEXT_UNSUPPORTED} this backend cannot read pane text"
        )))
    }

    /// Move keyboard focus to the specified pane.
    fn focus_pane(&self, session: &str, pane: PaneRef) -> anyhow::Result<ActionAck>;
    /// Close the specified pane.
    fn close_pane(&self, session: &str, pane: PaneRef) -> anyhow::Result<ActionAck>;
    /// Create a new pane in the active tab, optionally floating.
    fn new_pane(
        &self,
        session: &str,
        floating: bool,
        name: Option<String>,
        direction: Option<SplitDirection>,
    ) -> anyhow::Result<ActionAck>;
    /// Assign a display name to a pane.
    fn rename_pane(&self, session: &str, pane: PaneRef, name: String) -> anyhow::Result<ActionAck>;
    /// Resize a pane in the specified direction.
    fn resize_pane(
        &self,
        session: &str,
        pane: PaneRef,
        kind: ResizeKind,
        dir: Option<ResizeDir>,
    ) -> anyhow::Result<ActionAck>;
    /// Toggle a floating pane between floating and tiled layout.
    fn toggle_pane_floating(&self, session: &str, pane: PaneRef) -> anyhow::Result<ActionAck>;
    /// Toggle fullscreen for a pane (ephemeral; relay uses `MuxSender::toggle_fullscreen`).
    fn toggle_pane_fullscreen(&self, session: &str, pane: PaneRef) -> anyhow::Result<ActionAck>;
    /// Scroll a pane's scrollback buffer up or down.
    fn scroll_pane(
        &self,
        session: &str,
        pane: PaneRef,
        dir: ScrollDir,
    ) -> anyhow::Result<ActionAck>;
    /// Create a new tab in the session, optionally with a name.
    fn new_tab(&self, session: &str, name: Option<String>) -> anyhow::Result<ActionAck>;
    /// Close the specified tab.
    fn close_tab(&self, session: &str, tab_id: u64) -> anyhow::Result<ActionAck>;
    /// Switch the active tab to the specified tab id.
    fn go_to_tab(&self, session: &str, tab_id: u64) -> anyhow::Result<ActionAck>;
    /// Assign a display name to a tab.
    fn rename_tab(&self, session: &str, tab_id: u64, name: String) -> anyhow::Result<ActionAck>;

    // ── Spaces (herdr workspaces; default: unsupported) ──────────────────────

    /// Whether this backend has a **space** axis at all.
    ///
    /// A cheap, side-effect-free capability predicate (no I/O): the gRPC layer
    /// checks it before honouring an explicitly space-scoped request, so a client
    /// that names a space on a backend without one gets a clean
    /// `invalid_argument` instead of a silently space-less answer. The **default
    /// is `false`** (zellij and every mock); herdr overrides it to `true`.
    ///
    /// It is deliberately NOT derived from `list_spaces` — that performs IPC and
    /// an empty list is a legitimate answer for a live spaces backend.
    fn supports_spaces(&self) -> bool {
        false
    }

    /// Whether [`Self::new_pane`] honours its `direction` argument (right or
    /// below the split pane). **Default `false`**: such a backend ignores the
    /// direction. The `split-direction` capability is advertised only when
    /// every enabled backend returns `true`.
    fn supports_split_direction(&self) -> bool {
        false
    }

    /// Whether a live attach of this backend can create a pane, tab or space AS
    /// ITS OWN CONNECTION ([`MuxSender::new_pane`], [`MuxSender::new_tab`],
    /// [`MuxSender::create_space`]) — so a create RPC carrying a `connection_id`
    /// is worth routing into that connection's relay at all.
    ///
    /// A cheap, side-effect-free capability predicate (no I/O), asked by the gRPC
    /// create handlers BEFORE they touch the relay: a backend answering `false`
    /// takes the ephemeral [`MuxBackend`] create path immediately, with no relay
    /// round trip (and so no wait behind a busy relay loop).
    ///
    /// The **default is [`Self::supports_spaces`]**: a relay-routed create rests on
    /// the per-connection view model spaces already require — an attach that
    /// renders one connection's own pane and is re-pointed per connection (herdr).
    /// A backend whose attach follows the server's own focus (zellij, no spaces)
    /// has no per-connection create and answers `false`. An override must agree
    /// with the backend's sender: `true` only where its create methods do more
    /// than answer [`CreateUnsupported`].
    fn supports_relay_create(&self) -> bool {
        self.supports_spaces()
    }

    /// Build a neutral [`LayoutSnapshot`] for a **specific** space of `session`.
    ///
    /// `space_id`:
    /// - `None` → the session's ordinary layout; **byte-identical** to
    ///   [`Self::query_layout`] (that is exactly what the default does).
    /// - `Some(id)` → the layout of THAT space, read directly by its opaque id.
    ///
    /// **`space_id` supersedes `session`.** On a backend that returns `true` from
    /// [`Self::supports_spaces`], a `Some(id)` addresses the space *directly* and
    /// `session` contributes nothing to the answer — it is not a scope, a filter,
    /// or a tiebreak (herdr collapses the whole daemon onto one session, so there
    /// is no session axis left to disambiguate with). Implementations must not
    /// let `session` change which space is read; callers must not assume it does.
    ///
    /// **Read-only contract:** an override MUST NOT move any focus — not the
    /// connection's, not the daemon's. Naming a foreign space here is a *peek*
    /// (herdr's `workspace.*` reads are already workspace-scoped and
    /// side-effect-free); a backend that could only answer by focusing the space
    /// must return an error instead.
    ///
    /// **Unknown ids:** an id that names no live space must fail with
    /// [`UnknownSpace`] (wrapped in the returned `anyhow::Error`) — never with an
    /// `Ok` empty layout, which a client cannot tell from a real, empty space. The
    /// gRPC layer maps it to `not_found`.
    ///
    /// The **default ignores `space_id`** and delegates to [`Self::query_layout`],
    /// so zellij — and every mock/test impl — is untouched. Only a backend that
    /// returns `true` from [`Self::supports_spaces`] is ever handed a `Some(id)`
    /// by the gRPC layer.
    fn query_layout_for_space(
        &self,
        session: &str,
        space_id: Option<&str>,
    ) -> anyhow::Result<LayoutSnapshot> {
        let _ = space_id;
        self.query_layout(session)
    }

    /// List the backend's "spaces" for `session`.
    ///
    /// Spaces are a herdr-only axis (its workspaces, surfaced as in-place
    /// switchable sub-navigation within the single collapsed herdr session). The
    /// **default returns the empty vec** so zellij — and any backend without a
    /// space concept — is untouched. herdr overrides this to map
    /// `workspace.list` → [`SpaceSnapshot`].
    fn list_spaces(&self, session: &str) -> anyhow::Result<Vec<SpaceSnapshot>> {
        let _ = session;
        Ok(vec![])
    }

    /// Whether this backend reports per-pane agent state via
    /// [`Self::list_agents`]. Default `false`.
    fn supports_agents(&self) -> bool {
        false
    }

    /// List every agent in `session`, session-wide across spaces.
    ///
    /// Blocking like every other trait method. The default returns the empty
    /// vec for backends without an agent concept.
    fn list_agents(&self, session: &str) -> anyhow::Result<Vec<AgentSnapshot>> {
        let _ = session;
        Ok(Vec::new())
    }

    /// Create a new space with an optional label. Default: unsupported (zellij).
    fn create_space(&self, label: Option<String>) -> anyhow::Result<ActionAck> {
        let _ = label;
        Ok(space_unsupported_ack("create_space"))
    }

    /// Rename the space `space_id` to `label`. Default: unsupported (zellij).
    fn rename_space(&self, space_id: &str, label: &str) -> anyhow::Result<ActionAck> {
        let _ = (space_id, label);
        Ok(space_unsupported_ack("rename_space"))
    }

    /// Close the space `space_id`. Default: unsupported (zellij).
    ///
    /// `close_group` is the caller's **opt-in** group intent, threaded down from
    /// `CloseSpaceReq.close_group` (default `false`). On a backend whose spaces can
    /// form groups — herdr's worktree groups — `false` means "close only the named
    /// space, and refuse if that is impossible", and `true` means "close the named
    /// space together with the rest of its group". A backend with no group concept
    /// removes exactly the named space either way and may ignore the flag; the
    /// default impl discards it the same way it discards `space_id`.
    fn close_space(&self, space_id: &str, close_group: bool) -> anyhow::Result<ActionAck> {
        let _ = (space_id, close_group);
        Ok(space_unsupported_ack("close_space"))
    }

    /// The spaces a [`Self::close_space`] of `space_id` would remove, resolved
    /// **before** the close from the backend's own listing.
    ///
    /// The returned ids include `space_id` itself and are the complete removal set,
    /// so the gRPC layer can refuse a close that would leave the daemon with zero
    /// spaces *instead of* discovering it afterwards, and can report exactly what
    /// went away. It is a read: it must not mutate anything.
    ///
    /// The **default answers `[space_id]`** — a backend with no group concept
    /// removes exactly the space it was handed. A backend without spaces at all
    /// never reaches this: its [`Self::list_spaces`] is empty, so the last-space
    /// guard refuses first. herdr overrides it to resolve a worktree group's
    /// membership from `workspace.list`.
    ///
    /// Best-effort by contract: the answer is a snapshot, so a concurrent mutation
    /// can still invalidate it. Callers verify after the close as well.
    fn spaces_removed_by_close(
        &self,
        space_id: &str,
        close_group: bool,
    ) -> anyhow::Result<Vec<String>> {
        let _ = close_group;
        Ok(vec![space_id.to_owned()])
    }

    // ── Read-only queries ───────────────────────────────────────────────────

    /// Build a neutral [`LayoutSnapshot`] for `session` (raw queried values;
    /// no per-relay-client override, plugin panes included).
    ///
    /// Note: a backend MAY fail this with [`UnknownSpace`] if the session's
    /// backing workspace was closed concurrently (the herdr impl now does —
    /// `session` resolves to a workspace id that can go stale between the resolve
    /// and the query). Non-blocking: this arm is not currently given the
    /// `not_found` treatment [`Self::query_layout_for_space`]'s callers apply.
    fn query_layout(&self, session: &str) -> anyhow::Result<LayoutSnapshot>;

    /// Current `(rows, cols)` of the session's active tab display area.
    fn query_session_size(&self, session: &str) -> anyhow::Result<(u16, u16)>;

    /// `(is_floating, floating_panes_visible, focused_floating_pane)` for `pane`.
    fn pane_is_floating_with_visibility(
        &self,
        session: &str,
        pane: PaneRef,
    ) -> anyhow::Result<(bool, bool, Option<PaneRef>)>;

    /// Live fullscreen-toggle context for `pane`: whether it exists, its
    /// floating state, whether its tab is already fullscreen, and which tab
    /// holds it (and holds `relay_focus`, the calling relay's tracked focused
    /// pane, so the relay can tell whether the target is on ITS active tab).
    /// The relay's hint-less `ToggleFullscreen` arm uses it to refuse a target
    /// it must not act on and to choose the exit-vs-enter action sequence.
    ///
    /// The default derives the context from
    /// [`Self::pane_is_floating_with_visibility`] and reports the permissive
    /// value for what that query cannot see — `exists: true` (never refuse),
    /// `tab_fullscreen: false` (the focus-then-toggle sequence) and NO tab ids
    /// (`tab_id: None`, which is what keeps the relay's "is the target on my
    /// own tab" gate permissive; `tab_active` is diagnostic only) — so a
    /// backend with none of these notions (herdr) keeps its prior behaviour
    /// exactly. A backend that reports `tab_id` opts into the relay's
    /// fail-closed tab gate: an exit or floating hide whose tab the relay
    /// cannot place is refused. The zellij backend overrides it from one
    /// `ListTabs` + `ListPanes` read. Blocking — call from `spawn_blocking`.
    fn pane_fullscreen_context(
        &self,
        session: &str,
        pane: PaneRef,
        relay_focus: Option<PaneRef>,
    ) -> anyhow::Result<PaneFullscreenContext> {
        let _ = relay_focus;
        let (is_floating, floating_visible, focused_floating) =
            self.pane_is_floating_with_visibility(session, pane)?;
        Ok(PaneFullscreenContext {
            exists: true,
            is_floating,
            floating_visible,
            focused_floating,
            tab_fullscreen: false,
            tab_id: None,
            tab_active: true,
            relay_focus_tab_id: None,
        })
    }

    // ── Attach (the relay seam) ─────────────────────────────────────────────

    /// Open an attach to `session` at `rows`×`cols`, returning a [`DualHandle`]
    /// of boxed neutral sender/receiver halves. `read_only` is part of the
    /// contract for backends that vary the open by mode; for the zellij
    /// backend `rows`/`cols` are already this client's own dimensions on both
    /// tiers (the relay passes them through unchanged — see
    /// `crate::relay::attach_relay`), so the only place `read_only` matters to
    /// it is the shutdown path (`send_client_exited` vs resize nudge).
    fn open_attach(
        &self,
        session: &str,
        rows: u16,
        cols: u16,
        read_only: bool,
    ) -> anyhow::Result<DualHandle>;

    /// Open an attach that honours a client's best-effort [`ResumeTarget`],
    /// reporting the view it landed on via [`DualHandle::resumed_view`].
    ///
    /// **This is the fork where the resume hint stops mattering for every
    /// backend but herdr:** the default implementation *ignores* `resume` and
    /// delegates to [`Self::open_attach`], so zellij (whose attach streams the
    /// whole composited session and follows the server's own focus — there is no
    /// per-connection pane to resume) and any future backend without a resume
    /// concept keep byte-identical behavior. Only [`HerdrBackend`] overrides it.
    ///
    /// An override MUST NOT fail the attach on a stale/unknown hint: every field
    /// is best-effort and falls through to the backend's current focus.
    ///
    /// **Recursion trap:** this default delegates to [`Self::open_attach`], so a
    /// backend that implements [`Self::open_attach`] by delegating *here* — a
    /// natural way to funnel both entry points through one resume-aware code path
    /// — would recurse forever. Override **at least one** of the pair with a real
    /// implementation ([`HerdrBackend`] overrides this one and keeps its own
    /// `open_attach`).
    fn open_attach_with_resume(
        &self,
        session: &str,
        rows: u16,
        cols: u16,
        read_only: bool,
        resume: &ResumeTarget,
    ) -> anyhow::Result<DualHandle> {
        let _ = resume;
        self.open_attach(session, rows, cols, read_only)
    }

    // ── Pane streams (`WatchPanes`; default: unsupported) ───────────────────

    /// Whether this backend can serve [`Self::watch_panes`] at all. A cheap
    /// predicate (no I/O). **Default `false`**; the `pane-streams` capability is
    /// advertised when any served backend returns `true`, and the gRPC layer
    /// answers `UNIMPLEMENTED` for a session whose backend returns `false`
    /// without calling [`Self::watch_panes`]. A backend that answers `true` may
    /// still refuse a particular peer at open time with
    /// [`PaneStreamError::Unavailable`] (a run-time capability check, never a
    /// version number).
    fn supports_pane_streams(&self) -> bool {
        false
    }

    /// Open a pane stream: read-only mirrors of the panes of one tab of
    /// `req.session`, as [`PaneStreamItem`]s on the returned [`PaneStream`].
    ///
    /// Blocking like every other trait method (it may open observer
    /// connections before it returns); call it on the blocking pool. An error
    /// returned here is mapped to a status before the stream opens; once the
    /// stream is open, a failure is its last item,
    /// [`PaneStreamItem::Failed`].
    ///
    /// Contract for an implementation:
    /// - the first item is a [`PaneStreamItem::Layout`], and every render
    ///   follows a layout that lists its pane; a pane's first render after it
    ///   becomes mirrored is a seed, and after a pane's grid size changes the
    ///   next render for it is a seed at the new size;
    /// - the excluded attach's pane ([`PaneStreamRequest::exclude`]) is listed
    ///   but never mirrored, and a move of it re-sends the layout;
    /// - a pane named by a reseed request ([`PaneStream::request_reseed`],
    ///   taken from the [`ReseedRequests`] of [`pane_stream_channel`]) that is
    ///   still mirrored gets a fresh seed before any further increment, quiet
    ///   or not: the gRPC layer dropped a render of it;
    /// - a [`PaneStreamTab::Fixed`] tab the session does not hold, or no
    ///   longer holds, is refused at open with [`PaneStreamError::UnknownTab`];
    /// - panes are chosen with [`select_mirrored_panes`] under
    ///   `req.max_panes`, and every mirrored pane is held to
    ///   [`PANE_STREAM_BYTE_BUDGET`];
    /// - observers are read-only: the stream never takes ownership of a pane,
    ///   resizes one or moves any focus;
    /// - dropping the returned [`PaneStream`] is the cancel signal: every
    ///   observer the stream opened is closed promptly.
    ///
    /// The **default refuses** with [`PaneStreamError::Unsupported`] (zellij,
    /// tmux).
    fn watch_panes(&self, req: PaneStreamRequest) -> Result<PaneStream, PaneStreamError> {
        let _ = req;
        Err(PaneStreamError::Unsupported(
            "this backend does not serve pane streams".to_owned(),
        ))
    }

    // ── Backend identity ────────────────────────────────────────────────────

    /// Backend version string. For zellij: the installed zellij binary's
    /// version, falling back to the linked crate version
    /// (`zellij_utils::consts::VERSION`) when no probe read one.
    fn backend_version(&self) -> String;

    /// The human label when it differs from the routing name. `bare` is the
    /// backend's own session name; `None` (the default) means the bare name is
    /// the label.
    fn session_display_name(&self, _bare: &str) -> Option<String> {
        None
    }
}

/// A failed [`ActionAck`] for a space operation on a backend that has no space
/// concept (the [`MuxBackend`] space-lifecycle defaults — zellij). Surfaced as a
/// failure so the client reports it rather than silently dropping the request.
fn space_unsupported_ack(op: &str) -> ActionAck {
    ActionAck {
        ok: false,
        error: Some(format!("{op}: spaces are not supported on this backend")),
        info: None,
    }
}

// ─── DualHandle + split halves ──────────────────────────────────────────────────

/// An open attach, split into a [`MuxSender`] (input/control) and a
/// [`MuxReceiver`] (render/event stream), plus the resolved session name.
///
/// Concrete boxed halves keep `dyn MuxBackend` object-safe (no generic
/// associated types) and let the relay move the receiver onto a dedicated
/// blocking reader thread while keeping the sender on the async side — exactly
/// the split it does today with `ipc::AttachHandle::split`.
pub struct DualHandle {
    pub sender: Box<dyn MuxSender>,
    pub receiver: Box<dyn MuxReceiver>,
    pub session_name: String,
    /// The view this attach resolved from a [`ResumeTarget`], when the backend
    /// honours resume hints (herdr). `None` for every hint-less attach and for
    /// backends that ignore the hint — the relay then initialises its view state
    /// exactly as it does today.
    pub resumed_view: Option<ResumedView>,
}

impl DualHandle {
    /// Consume the handle into its two halves.
    pub fn split(self) -> (Box<dyn MuxSender>, Box<dyn MuxReceiver>) {
        (self.sender, self.receiver)
    }
}

/// What a create made through a live attach ([`MuxSender::new_pane`],
/// [`MuxSender::new_tab`], [`MuxSender::create_space`]) created: the new pane,
/// that pane's tab and its space — where THIS connection now is when the
/// re-point succeeded ([`CreateOutcome::Attached`]).
///
/// The ids are the neutral ones a `GetLayout` emits (registry ids on herdr), so a
/// client can match them against its next layout read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedView {
    /// Opaque space id (herdr `workspace_id`) the new pane lives in.
    pub space_id: String,
    /// Neutral tab id of the new pane's tab.
    pub tab_id: u64,
    /// The new pane, which the connection's stream now renders.
    pub pane: PaneRef,
}

/// What a create made through a live attach did, once the backend created the
/// object: either this connection now renders it, or it exists but this
/// connection could not be re-pointed at it.
///
/// The second case is deliberately an `Ok` outcome, not an error: the object
/// EXISTS, so the caller must be told which one (a plain failure invites a retry
/// that creates a duplicate). A create that never happened is an `Err`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOutcome {
    /// Created, and this connection's stream now renders the new pane.
    Attached(CreatedView),
    /// Created, but re-pointing this connection at it failed (`cause`). `view`
    /// names the created object; the connection's stream is torn down and the
    /// client's auto-reattach takes over.
    CreatedNotAttached {
        /// The created pane, its tab and its space.
        view: CreatedView,
        /// Why the re-point failed (operator detail, already logged).
        cause: String,
    },
}

/// The error a relay-routed create answers with when it cannot say whether the
/// object was created: the create call itself broke off after it may have reached
/// the backend (a transport failure mid-call), or the op died mid-flight.
///
/// Typed so the gRPC layer answers the caller "outcome unknown" — never a wording
/// that implies nothing was created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateOutcomeUnknown {
    /// The create verb (`"NewPane"`, `"NewTab"`, `"CreateSpace"`).
    pub op: &'static str,
    /// What broke off (operator detail).
    pub cause: String,
}

impl std::fmt::Display for CreateOutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: outcome unknown ({}); it may have been created",
            self.op, self.cause
        )
    }
}

impl std::error::Error for CreateOutcomeUnknown {}

impl CreateOutcomeUnknown {
    /// `true` when `err` is (or wraps) a [`CreateOutcomeUnknown`].
    pub fn is(err: &anyhow::Error) -> bool {
        err.downcast_ref::<Self>().is_some()
    }
}

/// The error a [`MuxSender`] create default answers with: this backend cannot
/// create through a live attach, so the caller should take the ephemeral
/// [`MuxBackend`] path instead.
///
/// Typed (rather than a bare message) so the gRPC layer can tell "not supported
/// here, fall back" apart from "tried and failed" by downcasting, without
/// matching on error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateUnsupported {
    /// The create verb that was declined (`"NewPane"`, `"NewTab"`, `"CreateSpace"`).
    pub op: &'static str,
}

impl std::fmt::Display for CreateUnsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: unsupported through a live attach on this backend",
            self.op
        )
    }
}

impl std::error::Error for CreateUnsupported {}

impl CreateUnsupported {
    /// `true` when `err` is (or wraps) a [`CreateUnsupported`].
    pub fn is(err: &anyhow::Error) -> bool {
        err.downcast_ref::<Self>().is_some()
    }
}

/// The input/control half of a [`DualHandle`].
///
/// Exposes the neutral operations the relay's inbound task + `ShutdownGuard`
/// drive today (matching the current `AttachSender` call sites so P1.03 can
/// consume it). All sends are **blocking** but cheap.
pub trait MuxSender: Send {
    /// Switch the rendering client to the tab with this id.
    fn go_to_tab(&mut self, tab_id: u64) -> anyhow::Result<()>;

    /// Focus a specific pane (as this rendering client).
    fn focus_pane(&mut self, pane: PaneRef) -> anyhow::Result<()>;

    /// Switch this rendering client's view to the space `space_id` **in place**
    /// (per-connection view; no daemon-global focus change).
    ///
    /// Spaces are a herdr-only axis: the herdr sender re-points its wire stream at
    /// the target workspace's focused pane and records the new workspace as its
    /// current one, so a subsequent [`Self::query_layout_result`] returns that
    /// space's layout — all without calling herdr's daemon-global `workspace.focus`
    /// (so co-attached desktop clients are never yanked). The **default errors**:
    /// a backend with no space concept (zellij) cannot honour the request.
    fn switch_space(&mut self, space_id: &str) -> anyhow::Result<()> {
        let _ = space_id;
        Err(anyhow::anyhow!("this backend does not support spaces"))
    }

    /// Open a new pane next to THIS rendering client's attached pane, without
    /// moving any other client's focus, and re-point this connection at it.
    ///
    /// The herdr sender splits its own attached pane (explicit target, its own
    /// workspace, `focus=false`) and re-attaches its wire stream to the new pane.
    ///
    /// Outcomes: `Ok(`[`CreateOutcome::Attached`]`)` — created and followed;
    /// `Ok(`[`CreateOutcome::CreatedNotAttached`]`)` — created, but the re-point
    /// failed (the ids are still reported, so no caller retries into a
    /// duplicate); `Err` — nothing was created, or ([`CreateOutcomeUnknown`]) it
    /// cannot be said whether it was.
    ///
    /// The **default errors** with [`CreateUnsupported`]: a backend whose attach
    /// follows the server's own focus (zellij) has no per-connection create. The
    /// gRPC handler never routes there in the first place
    /// ([`MuxBackend::supports_relay_create`]); the typed error is the backstop.
    fn new_pane(
        &mut self,
        floating: bool,
        name: Option<String>,
        direction: Option<SplitDirection>,
    ) -> anyhow::Result<CreateOutcome> {
        let _ = (floating, name, direction);
        Err(anyhow::Error::new(CreateUnsupported { op: "NewPane" }))
    }

    /// Open a new tab in THIS rendering client's space, without moving any other
    /// client's focus, and re-point this connection at the new tab's pane.
    ///
    /// Outcomes and the **default** ([`CreateUnsupported`]) as [`Self::new_pane`].
    fn new_tab(&mut self, name: Option<String>) -> anyhow::Result<CreateOutcome> {
        let _ = name;
        Err(anyhow::Error::new(CreateUnsupported { op: "NewTab" }))
    }

    /// Create a new space without moving the daemon-global focus, and switch THIS
    /// rendering client's view to it in place (as [`Self::switch_space`] does).
    ///
    /// Outcomes and the **default** ([`CreateUnsupported`]) as [`Self::new_pane`].
    fn create_space(&mut self, label: Option<String>) -> anyhow::Result<CreateOutcome> {
        let _ = label;
        Err(anyhow::Error::new(CreateUnsupported { op: "CreateSpace" }))
    }

    /// The flag the relay raises when IT ends this attach — client detach,
    /// eviction, token revocation, any inbound-loop exit — before its teardown
    /// nudges the reader awake.
    ///
    /// A receiver that inspects the backend when its stream ends (herdr's
    /// pane-exit probe) reads it to skip that inspection: a stream the relay
    /// ended itself needs no verdict, and teardown must cost no control round
    /// trip. The **default is `None`** (no receiver of this backend probes).
    fn relay_teardown_flag(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        None
    }

    /// The pane this attach's stream shows right now, when the sender knows it
    /// exactly (a single-pane attach: herdr, rex). A cheap read of the sender's
    /// own state, no I/O.
    ///
    /// The relay publishes it after every routed control as the attach's pane
    /// for `WatchPanes` ([`ExcludedAttach`]), so a pane stream follows the
    /// attach across focus, tab and space moves. The **default is `None`**: the
    /// relay then publishes its tracked focused pane, which is unknown after a
    /// bare tab or space switch.
    fn attached_pane(&self) -> Option<PaneRef> {
        None
    }

    /// Toggle fullscreen / floating-fill for `pane`, given the resolved floating
    /// context `hint`. Encapsulates the fill-vs-hide-vs-tiled action sequence the
    /// relay performs today. The caller (relay) updates its own view state from
    /// the same `hint` it passes, so no return value is needed.
    fn toggle_fullscreen(&mut self, pane: PaneRef, hint: FullscreenHint) -> anyhow::Result<()>;

    /// Whether this backend answers layout **synchronously**, out-of-band of the
    /// render stream (via [`Self::query_layout_result`]).
    ///
    /// This is a cheap, side-effect-free predicate the relay's `QueryLayout` arm
    /// checks to choose its dispatch BEFORE doing any query work — we cannot
    /// "peek" by calling [`Self::query_layout_result`], since that call performs
    /// the (blocking) query. `true` routes the query onto the blocking pool;
    /// `false` (the default, zellij) takes the in-band `Log` path.
    ///
    /// The default is `false` — backends with an out-of-band layout channel
    /// (herdr's JSON-API socket) override it to `true`. Any override returning
    /// `true` MUST also return `Some(_)` from [`Self::query_layout_result`].
    fn has_sync_layout(&self) -> bool {
        false
    }

    /// Answer a layout query **synchronously**, out-of-band of the render stream.
    ///
    /// A backend whose layout lives behind a separate control channel (herdr's
    /// JSON-API socket) returns `Some(snapshot)`; the relay then fulfills the
    /// `QueryLayout` reply directly and never arms the in-band `Log` path. A
    /// backend whose layout query is answered **in-band** via the render stream's
    /// `Log` replies (zellij's `ListTabs`/`ListPanes`) returns `None` (the
    /// default) — the relay falls through to [`Self::query_layout`].
    ///
    /// **Contract for overrides:** this performs blocking local-socket I/O, so the
    /// relay runs it on the **blocking pool** (`spawn_blocking`), never inline on
    /// the inbound `select!` task — a backend selects that path by returning `true`
    /// from [`Self::has_sync_layout`]. It should still be bounded (a short
    /// request/response per the backend's own per-call timeout) so the blocking
    /// thread is freed promptly. The zellij default returns `None` immediately and
    /// pays nothing.
    fn query_layout_result(&mut self) -> Option<anyhow::Result<LayoutSnapshot>> {
        None
    }

    /// Fire a layout query over the persistent connection (ListTabs then
    /// ListPanes). The replies arrive as two [`MuxServerMsg::Log`] messages on
    /// the [`MuxReceiver`], which the relay's reader pairs (tabs then panes).
    /// Only used by backends that return `None` from [`Self::query_layout_result`].
    fn query_layout(&mut self) -> anyhow::Result<()>;

    /// Send UTF-8 text input to this client's focused pane.
    fn send_input_chars(&mut self, text: &str) -> anyhow::Result<()>;

    /// Send raw byte input (e.g. ESC sequences) to this client's focused pane.
    fn send_input_bytes(&mut self, bytes: Vec<u8>) -> anyhow::Result<()>;

    /// Forward a structured mouse event at zero-based (`col`,`row`) in THIS
    /// relay client's grid. The multiplexer resolves the pane under the
    /// position and either forwards the event to the pane's application (if
    /// it captured the mouse) or handles it itself (pane scrollback).
    fn send_mouse(&mut self, kind: MuxMouseKind, col: u16, row: u16) -> anyhow::Result<()>;

    /// Notify the server of a new terminal size.
    fn send_resize(&mut self, rows: u16, cols: u16) -> anyhow::Result<()>;

    /// Tell the server this client is leaving (read-only teardown nudge).
    fn send_client_exited(&mut self) -> anyhow::Result<()>;

    /// Clone an independent sender over the same underlying connection — used by
    /// the relay's `ShutdownGuard` to nudge a parked reader on teardown.
    fn box_clone(&self) -> Box<dyn MuxSender>;
}

/// The render/event half of a [`DualHandle`].
///
/// Moved onto the relay's dedicated blocking reader thread; [`Self::recv`] is
/// **blocking** and returns `None` on stream close (EOF / decode error).
pub trait MuxReceiver: Send {
    /// Receive the next neutral server message (blocking). `None` ends the stream.
    fn recv(&mut self) -> Option<MuxServerMsg>;
}
